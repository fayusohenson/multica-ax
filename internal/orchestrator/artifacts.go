package orchestrator

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/url"
	"path"
	"strings"
	"time"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/agentclient"
	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
	"github.com/fayusohenson/multica-ax/internal/prompt"
)

// Artifact delivery limits. Reads may be retried; uploads never are, because
// an ambiguous upload response may have succeeded.
const (
	maxArtifactsPerTurn  = 10
	maxArtifactBytes     = agentclient.MaxFileContentBytes
	artifactReadTimeout  = 20 * time.Second
	artifactReadAttempts = 3
)

var artifactReasonTooLarge = fmt.Sprintf("not attached because it exceeds the %d MB limit", maxArtifactBytes>>20)

// Notice reasons appended to the reply for files that were not attached.
const (
	artifactReasonUnconfirmed      = "delivery could not be confirmed; check the attachments before retrying"
	artifactReasonRefused          = "not attached because Multica refused the upload"
	artifactReasonNotOffered       = "not attached because the agent did not offer the file for download"
	artifactReasonUnreadable       = "not attached because the file could not be read"
	artifactReasonOutsideWorkspace = "not attached because it is outside the session workspace"
	// The task credential is never persisted, so a restarted bridge cannot
	// authenticate uploads.
	artifactReasonCredentialMissing = "not attached because the task credential is unavailable after a restart"
)

// deliverArtifacts reads the turn's unique files through the session and
// uploads them to Multica with the task credential. A file that cannot be
// attached gets a notice in the returned reply; only context cancellation is
// an error.
func (o *Orchestrator) deliverArtifacts(ctx context.Context, r *journal.Run, task multicaclient.Task, sess Session, reply string, files []agentapi.File) (string, error) {
	var notices []prompt.FileNotice
	for i, file := range files {
		if ctx.Err() != nil {
			break
		}
		source := resolveArtifactSource(file, sess.Workdir())
		name := artifactName(file, source)
		reason := source.reason
		switch {
		case i >= maxArtifactsPerTurn:
			reason = fmt.Sprintf("not attached because only %d files can be delivered per turn", maxArtifactsPerTurn)
		case reason == "":
			reason = o.deliverArtifact(ctx, task, sess, source, name)
		}
		if reason != "" {
			notices = append(notices, prompt.FileNotice{Name: name, Reason: reason})
		}
	}

	reply = prompt.WithFileNotices(reply, notices)
	if err := ctx.Err(); err != nil {
		return reply, fmt.Errorf("orchestrator: deliver artifacts for run %q: %w", r.ID, err)
	}
	return reply, nil
}

// deliverArtifact transfers one resolved file and returns a notice reason, or
// "" on success.
func (o *Orchestrator) deliverArtifact(ctx context.Context, task multicaclient.Task, sess Session, source artifactSource, name string) string {
	fctx, cancel := context.WithTimeout(ctx, artifactReadTimeout)
	defer cancel()

	data := source.data
	if !source.inline {
		var reason string
		if data, reason = readArtifact(ctx, fctx, sess, source.path); reason != "" {
			return reason
		}
	}
	if len(data) > maxArtifactBytes {
		return artifactReasonTooLarge
	}
	if ctx.Err() != nil {
		return ""
	}

	_, err := o.multica.UploadAttachment(fctx, task, name, data)
	switch {
	case errors.Is(err, multicaclient.ErrTaskCredentialRequired):
		// The upload was never sent, so this is a definite skip.
		return artifactReasonCredentialMissing
	case err != nil && definitivelyRefused(err):
		return artifactReasonRefused
	case err != nil:
		// The upload may have succeeded (an empty attachment id included);
		// never retry it.
		return artifactReasonUnconfirmed
	}
	return ""
}

// readArtifact reads a workspace file, retrying only clearly transient
// failures. A partial response is terminal: a timeout may hide a slow success.
func readArtifact(ctx, fctx context.Context, sess Session, p string) ([]byte, string) {
	var (
		data     []byte
		err      error
		attempts int
	)
	for attempts < artifactReadAttempts {
		attempts++
		data, err = sess.FileContent(fctx, p)
		if err == nil || len(data) > 0 || !transientArtifactReadError(fctx, ctx, err) {
			break
		}
	}
	switch {
	case err == nil:
		return data, ""
	case errors.Is(err, agentclient.ErrFileUnavailable):
		return nil, artifactReasonNotOffered
	case attempts == artifactReadAttempts:
		return nil, fmt.Sprintf("not attached because the file could not be read after %d attempts", artifactReadAttempts)
	default:
		return nil, artifactReasonUnreadable
	}
}

// transientArtifactReadError reports whether a read failure is worth another
// attempt. Timeouts, cancellation, a closed session and a refused file are
// terminal.
func transientArtifactReadError(fctx, ctx context.Context, err error) bool {
	return ctx.Err() == nil && fctx.Err() == nil &&
		!errors.Is(err, context.DeadlineExceeded) &&
		!errors.Is(err, context.Canceled) &&
		!errors.Is(err, agentclient.ErrSessionClosed) &&
		!errors.Is(err, agentclient.ErrFileUnavailable)
}

// artifactSource is what one file reference resolves to: inline data (a
// data: URI), a workspace path, or a reason it cannot be delivered.
type artifactSource struct {
	path   string
	data   []byte
	inline bool
	reason string
}

// resolveArtifactSource maps a provider file reference (a data: URI, a
// file:// URI or a plain path) to a transferable source. Only paths inside
// the workspace can be read through the session.
func resolveArtifactSource(file agentapi.File, workdir string) artifactSource {
	uri := strings.TrimSpace(file.URI)
	if rest, ok := strings.CutPrefix(uri, "data:"); ok {
		meta, payload, found := strings.Cut(rest, ",")
		if !found || !strings.HasSuffix(meta, ";base64") {
			return artifactSource{reason: artifactReasonUnreadable}
		}
		decoded, err := base64.StdEncoding.DecodeString(payload)
		if err != nil {
			return artifactSource{reason: artifactReasonUnreadable}
		}
		return artifactSource{data: decoded, inline: true}
	}

	p := uri
	if strings.HasPrefix(uri, "file://") {
		u, err := url.Parse(uri)
		if err != nil || u.Path == "" {
			return artifactSource{reason: artifactReasonUnreadable}
		}
		p = u.Path
	}
	switch {
	case p == workdir:
		p = "."
	case strings.HasPrefix(p, workdir+"/"):
		p = strings.TrimPrefix(p, workdir+"/")
	case strings.HasPrefix(p, "/"):
		return artifactSource{reason: artifactReasonOutsideWorkspace}
	}
	if p == "" {
		return artifactSource{reason: artifactReasonUnreadable}
	}
	cleaned := path.Clean(p)
	if cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return artifactSource{reason: artifactReasonOutsideWorkspace}
	}
	return artifactSource{path: cleaned}
}

func artifactName(file agentapi.File, source artifactSource) string {
	name := strings.TrimSpace(file.Name)
	if name == "" && source.path != "" {
		name = path.Base(source.path)
	}
	switch name {
	case "", ".", "..", "/":
		return "attachment"
	}
	return name
}

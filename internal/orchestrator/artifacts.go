package orchestrator

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/fayusohenson/multica-substrate/internal/journal"
	"github.com/fayusohenson/multica-substrate/internal/multicaclient"
	"github.com/fayusohenson/multica-substrate/internal/provider"
)

// Artifact delivery limits (spec §4.2): at most ten files per turn, each no
// larger than 10 MB, with a per-file 20s transfer budget and at most three read
// attempts. Uploads are never retried (an ambiguous response may have
// succeeded).
const (
	maxArtifactsPerTurn  = 10
	maxArtifactBytes     = 10 << 20
	artifactReadTimeout  = 20 * time.Second
	artifactReadAttempts = 3
)

// Delivery notice reasons. They are appended to the reply text so a user knows
// which files are missing and why.
const (
	artifactReasonUnconfirmed      = "delivery could not be confirmed; check the attachments before retrying"
	artifactReasonRefused          = "not attached because Multica refused the upload"
	artifactReasonNotSaved         = "not attached because Multica could not save the attachment"
	artifactReasonNotOffered       = "not attached because the actor did not offer the file for download"
	artifactReasonTooLarge         = "not attached because it exceeds the 10 MB limit"
	artifactReasonUnreadable       = "not attached because the file could not be read"
	artifactReasonOutsideWorkspace = "not attached because it is outside the session workspace"
	// artifactReasonCredentialMissing is the post-restart upload outcome: the
	// task credential is never persisted, so no upload can be authenticated.
	artifactReasonCredentialMissing = "not attached because the task credential is unavailable after a restart"
)

type artifactNotice struct {
	name   string
	reason string
}

// DeliverArtifacts pulls the turn's delivered files through the provider
// session and uploads them to Multica with the task credential, attaching them
// to the reply. A file that cannot be attached is skipped with a notice; only
// parent-context cancellation is an error.
func (o *Orchestrator) DeliverArtifacts(ctx context.Context, r *journal.Run, task multicaclient.Task, sess provider.Session, reply string, files []provider.FileRef) (string, error) {
	unique := uniqueArtifacts(files)
	var notices []artifactNotice

	for i, file := range unique {
		if err := ctx.Err(); err != nil {
			return appendArtifactNotices(reply, notices),
				fmt.Errorf("orchestrator: deliver artifacts for run %q: %w", r.ID, err)
		}
		source := resolveArtifactSource(file)
		name := artifactName(file, source)
		if i >= maxArtifactsPerTurn {
			notices = append(notices, artifactNotice{
				name:   name,
				reason: fmt.Sprintf("not attached because only %d files can be delivered per turn", maxArtifactsPerTurn),
			})
			continue
		}
		if source.reason != "" {
			notices = append(notices, artifactNotice{name: name, reason: source.reason})
			continue
		}
		if reason := o.deliverArtifact(ctx, task, sess, source, name); reason != "" {
			notices = append(notices, artifactNotice{name: name, reason: reason})
		}
	}

	if err := ctx.Err(); err != nil {
		return appendArtifactNotices(reply, notices),
			fmt.Errorf("orchestrator: deliver artifacts for run %q: %w", r.ID, err)
	}
	return appendArtifactNotices(reply, notices), nil
}

// deliverArtifact transfers one file and returns a notice reason, or "" on
// success. Reads are retried only for clearly transient failures; uploads are
// attempted exactly once. source must already be resolved (and its reason
// empty) by the caller; name is the artifact's display name.
func (o *Orchestrator) deliverArtifact(ctx context.Context, task multicaclient.Task, sess provider.Session, source artifactSource, name string) string {
	fctx, cancel := context.WithTimeout(ctx, artifactReadTimeout)
	defer cancel()

	var data []byte
	if source.inline {
		data = source.data
	} else {
		var readErr error
		exhausted := false
		for attempt := range artifactReadAttempts {
			data, readErr = sess.FileContent(fctx, source.path)
			if readErr == nil {
				break
			}
			// A partial response is terminal: retrying could duplicate work the
			// actor already did, and a timeout may hide a slow success.
			if len(data) > 0 || !transientArtifactReadError(fctx, ctx, readErr) {
				exhausted = attempt == artifactReadAttempts-1
				break
			}
			if attempt == artifactReadAttempts-1 {
				exhausted = true
			}
		}
		if readErr != nil {
			if errors.Is(readErr, provider.ErrFileUnavailable) {
				return artifactReasonNotOffered
			}
			if exhausted {
				return fmt.Sprintf("not attached because the file could not be read after %d attempts", artifactReadAttempts)
			}
			return artifactReasonUnreadable
		}
	}
	if len(data) > maxArtifactBytes {
		return artifactReasonTooLarge
	}
	if err := ctx.Err(); err != nil {
		return ""
	}

	id, err := o.Multica.UploadAttachment(fctx, task, name, data)
	switch {
	case err != nil && errors.Is(err, multicaclient.ErrTaskCredentialRequired):
		// A restarted bridge has no task token; the upload was never sent, so
		// this is a definite skip rather than an ambiguous outcome.
		return artifactReasonCredentialMissing
	case err != nil && definitivelyRefusedUpload(err):
		return artifactReasonRefused
	case err != nil:
		// Timeout, 5xx, transport or an unreadable response: the upload may
		// have succeeded, so never retry it.
		return artifactReasonUnconfirmed
	case strings.TrimSpace(id) == "":
		return artifactReasonNotSaved
	}
	return ""
}

// transientArtifactReadError reports whether a read failure is worth another
// attempt. Timeouts, cancellation, a closed session and a refused file are
// terminal.
func transientArtifactReadError(fctx, ctx context.Context, err error) bool {
	if err == nil {
		return false
	}
	if ctx.Err() != nil || fctx.Err() != nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return false
	}
	if errors.Is(err, provider.ErrSessionClosed) || errors.Is(err, provider.ErrFileUnavailable) {
		return false
	}
	return true
}

// definitivelyRefusedUpload reports whether Multica refused the upload, as
// opposed to an ambiguous outcome that must not be replayed. Every 4xx is a
// definitive rejection except request timeout and rate limiting, which may be
// transient.
func definitivelyRefusedUpload(err error) bool {
	var apiErr *multicaclient.APIError
	if !errors.As(err, &apiErr) {
		return false
	}
	return apiErr.Status >= 400 && apiErr.Status < 500 &&
		apiErr.Status != http.StatusRequestTimeout &&
		apiErr.Status != http.StatusTooManyRequests
}

func uniqueArtifacts(files []provider.FileRef) []provider.FileRef {
	seen := make(map[string]bool, len(files))
	unique := make([]provider.FileRef, 0, len(files))
	for _, file := range files {
		uri := strings.TrimSpace(file.URI)
		if uri == "" || seen[uri] {
			continue
		}
		seen[uri] = true
		unique = append(unique, file)
	}
	return unique
}

// artifactSource is the resolved input for one delivered file: either inline
// data (a data: URI) or a workspace path for Session.FileContent.
type artifactSource struct {
	path   string
	data   []byte
	inline bool
	reason string
}

// resolveArtifactSource maps a provider file reference to what can actually be
// transferred. OpenCode reports data: URIs, file:// URIs, and plain workspace
// paths; only paths inside /workspace can be read through the provider session.
func resolveArtifactSource(file provider.FileRef) artifactSource {
	uri := strings.TrimSpace(file.URI)
	if meta, rest, found := strings.Cut(uri, ":"); found && meta == "data" {
		meta, payload, found := strings.Cut(rest, ",")
		if !found || !strings.HasSuffix(meta, ";base64") {
			return artifactSource{reason: artifactReasonUnreadable}
		}
		decoded, err := base64.StdEncoding.DecodeString(payload)
		if err != nil {
			return artifactSource{reason: artifactReasonUnreadable}
		}
		return artifactSource{
			data:   decoded,
			inline: true,
		}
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
	case p == "/workspace":
		p = "."
	case strings.HasPrefix(p, "/workspace/"):
		p = strings.TrimPrefix(p, "/workspace/")
	case strings.HasPrefix(p, "/"):
		return artifactSource{reason: artifactReasonOutsideWorkspace}
	}
	if p == "" {
		return artifactSource{reason: artifactReasonUnreadable}
	}
	// A reference like /workspace/../etc/passwd cleans outside the workspace
	// root; reject it instead of reading through the session.
	if cleaned := path.Clean(p); cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return artifactSource{reason: artifactReasonOutsideWorkspace}
	}
	return artifactSource{path: path.Clean(p)}
}

// artifactName renders the upload/notice name for one artifact. source must
// already be resolved so a data: URI's payload is never re-decoded just to
// learn that it has no workspace path.
func artifactName(file provider.FileRef, source artifactSource) string {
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

// artifactNoticeName renders a notice name as safe Markdown data. strconv.Quote
// handles control characters and newlines; the replacements stop the quoted
// value from forming a code span or a link.
func artifactNoticeName(name string) string {
	quoted := strconv.Quote(name)
	quoted = strings.ReplaceAll(quoted, "`", "\\`")
	quoted = strings.ReplaceAll(quoted, "[", "\\[")
	quoted = strings.ReplaceAll(quoted, "]", "\\]")
	return quoted
}

// appendArtifactNotices appends the skipped-file section to the reply.
func appendArtifactNotices(reply string, notices []artifactNotice) string {
	if len(notices) == 0 {
		return reply
	}
	var b strings.Builder
	b.WriteString(reply)
	if strings.TrimSpace(reply) != "" {
		b.WriteString("\n\n")
	}
	b.WriteString("Files not attached:\n")
	for _, notice := range notices {
		fmt.Fprintf(&b, "- %s: %s\n", artifactNoticeName(notice.name), notice.reason)
	}
	return strings.TrimSuffix(b.String(), "\n")
}

package orchestrator

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
	"github.com/fayusohenson/multica-ax/internal/provider"
)

func deliveryRun() *journal.Run {
	return &journal.Run{ID: "run-chat", TaskID: "task-chat", Kind: "chat"}
}

func deliveredFiles(names ...string) []provider.FileRef {
	files := make([]provider.FileRef, 0, len(names))
	for _, name := range names {
		files = append(files, provider.FileRef{URI: name, MIME: "text/plain", Name: name})
	}
	return files
}

// Each undeliverable file becomes a notice on the reply. Reads are retried
// only for transient errors, and uploads are never retried.
func TestDeliverArtifacts_Notices(t *testing.T) {
	csv := map[string][]byte{"report.csv": []byte("a,b")}
	apiErr := func(status int) error {
		return &multicaclient.APIError{Status: status, Method: http.MethodPost, Path: "/api/upload-file"}
	}
	reset := errors.New("connection reset")

	cases := []struct {
		name        string
		file        provider.FileRef
		content     map[string][]byte
		fileErrs    map[string][]error
		uploadErr   error
		setup       func(h *harness, task *multicaclient.Task)
		wantReads   int
		wantUploads int
		want        string
	}{
		{
			name:      "transient read errors exhaust the retries",
			file:      deliveredFiles("flaky.txt")[0],
			fileErrs:  map[string][]error{"flaky.txt": {reset, reset, reset}},
			wantReads: artifactReadAttempts,
			want:      "not attached because the file could not be read after 3 attempts",
		},
		{
			name:      "a refused read is not retried",
			file:      deliveredFiles("private.txt")[0],
			fileErrs:  map[string][]error{"private.txt": {provider.ErrFileUnavailable}},
			wantReads: 1,
			want:      artifactReasonNotOffered,
		},
		{
			name:        "an ambiguous upload is never replayed",
			file:        deliveredFiles("report.csv")[0],
			content:     csv,
			uploadErr:   errors.New("i/o timeout"),
			wantReads:   1,
			wantUploads: 1,
			want:        artifactReasonUnconfirmed,
		},
		{
			name:        "a missing task credential is a definite skip",
			file:        deliveredFiles("report.csv")[0],
			content:     csv,
			setup:       func(_ *harness, task *multicaclient.Task) { task.AuthToken = "" },
			wantReads:   1,
			wantUploads: 1,
			want:        artifactReasonCredentialMissing,
		},
		{
			name:        "forbidden is a refusal",
			file:        deliveredFiles("report.csv")[0],
			content:     csv,
			uploadErr:   apiErr(http.StatusForbidden),
			wantReads:   1,
			wantUploads: 1,
			want:        artifactReasonRefused,
		},
		{
			name:        "bad request is a refusal",
			file:        deliveredFiles("report.csv")[0],
			content:     csv,
			uploadErr:   apiErr(http.StatusBadRequest),
			wantReads:   1,
			wantUploads: 1,
			want:        artifactReasonRefused,
		},
		{
			name:        "an empty attachment id is not saved",
			file:        deliveredFiles("report.csv")[0],
			content:     csv,
			setup:       func(h *harness, _ *multicaclient.Task) { h.mc.uploadID = "" },
			wantReads:   1,
			wantUploads: 1,
			want:        artifactReasonNotSaved,
		},
		{
			name:      "an oversized file is not uploaded",
			file:      deliveredFiles("huge.bin")[0],
			content:   map[string][]byte{"huge.bin": make([]byte, maxArtifactBytes+1)},
			wantReads: 1,
			want:      artifactReasonTooLarge,
		},
		{
			name: "a path outside the workspace is not read",
			file: provider.FileRef{URI: "file:///etc/passwd"},
			want: artifactReasonOutsideWorkspace,
		},
		{
			name: "dot-dot cannot escape the workspace",
			file: provider.FileRef{URI: "file:///workspace/../etc/passwd"},
			want: artifactReasonOutsideWorkspace,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, testConfig())
			orch := h.orchestrator(newRecAX())
			sess := h.prov.sess
			sess.fileContent = tc.content
			sess.fileErrors = tc.fileErrs
			if tc.uploadErr != nil {
				h.mc.uploadErrs = []error{tc.uploadErr}
			}
			task := chatTask()
			if tc.setup != nil {
				tc.setup(h, &task)
			}

			out, err := orch.deliverArtifacts(context.Background(), deliveryRun(), task, sess, "reply", []provider.FileRef{tc.file})
			require.NoError(t, err)
			require.Contains(t, out, "Files not attached:")
			require.Contains(t, out, tc.want)
			require.Equal(t, tc.wantReads, sess.totalFileCalls())
			require.Equal(t, tc.wantUploads, h.mc.uploadAttempts())
		})
	}
}

func TestDeliverArtifacts_ReadTimeoutIsTerminal(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	sess := h.prov.sess
	sess.fileErrors = map[string][]error{"a.txt": {context.DeadlineExceeded}}
	sess.fileContent = map[string][]byte{"b.txt": []byte("B")}

	out, err := orch.deliverArtifacts(context.Background(), deliveryRun(), chatTask(), sess, "done", deliveredFiles("a.txt", "b.txt"))
	require.NoError(t, err)

	require.Equal(t, 1, sess.fileCallsFor("a.txt"), "a timeout is never retried")
	require.Equal(t, 1, sess.fileCallsFor("b.txt"))
	require.Len(t, h.mc.uploadSnapshot(), 1)
	require.Equal(t, "b.txt", h.mc.uploadSnapshot()[0].name)
	require.Contains(t, out, "done")
	require.Contains(t, out, "Files not attached:")
	require.Contains(t, out, "\"a.txt\":")
	require.NotContains(t, out, "`b.txt`")
}

func TestDeliverArtifacts_FileURIUnderWorkspace(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	sess := h.prov.sess
	sess.fileContent = map[string][]byte{"out/a.txt": []byte("workspace body")}

	out, err := orch.deliverArtifacts(context.Background(), deliveryRun(), chatTask(), sess, "reply",
		[]provider.FileRef{{URI: "file:///workspace/out/a.txt"}})
	require.NoError(t, err)

	require.Equal(t, 1, sess.fileCallsFor("out/a.txt"))
	require.Zero(t, sess.fileCallsFor("/workspace/out/a.txt"))
	require.Len(t, h.mc.uploadSnapshot(), 1)
	require.Equal(t, []byte("workspace body"), h.mc.uploadSnapshot()[0].data)
	require.NotContains(t, out, "Files not attached:")
}

func TestDeliverArtifacts_DataURISkipsFileContent(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	sess := h.prov.sess

	payload := base64.StdEncoding.EncodeToString([]byte("inline body"))
	out, err := orch.deliverArtifacts(context.Background(), deliveryRun(), chatTask(), sess, "reply",
		[]provider.FileRef{{URI: "data:text/plain;base64," + payload, Name: "inline.txt"}})
	require.NoError(t, err)

	require.Zero(t, sess.totalFileCalls(), "a data: URI is decoded, not read")
	uploads := h.mc.uploadSnapshot()
	require.Len(t, uploads, 1)
	require.Equal(t, "inline.txt", uploads[0].name)
	require.Equal(t, []byte("inline body"), uploads[0].data)
	require.NotContains(t, out, "Files not attached:")
}

func TestDeliverArtifacts_CapsFileCount(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	sess := h.prov.sess
	sess.fileContent = map[string][]byte{}

	names := make([]string, 0, maxArtifactsPerTurn+2)
	for i := range maxArtifactsPerTurn + 2 {
		name := fmt.Sprintf("file-%d.txt", i)
		names = append(names, name)
		sess.fileContent[name] = []byte("x")
	}

	out, err := orch.deliverArtifacts(context.Background(), deliveryRun(), chatTask(), sess, "reply", deliveredFiles(names...))
	require.NoError(t, err)

	require.Len(t, h.mc.uploadSnapshot(), maxArtifactsPerTurn)
	require.Zero(t, sess.fileCallsFor(names[maxArtifactsPerTurn]), "extra files are not read")
	require.Zero(t, sess.fileCallsFor(names[maxArtifactsPerTurn+1]))
	require.Contains(t, out, "only 10 files can be delivered per turn")
}

func TestDeliverArtifacts_EscapesNoticeNames(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	h.mc.uploadErrs = []error{errors.New("i/o timeout")}
	sess := h.prov.sess
	sess.fileContent = map[string][]byte{"raw.txt": []byte("x")}
	name := "evil`name\n[link](https://evil.example).txt"

	out, err := orch.deliverArtifacts(context.Background(), deliveryRun(), chatTask(), sess, "reply",
		[]provider.FileRef{{URI: "raw.txt", Name: name}})
	require.NoError(t, err)

	require.Contains(t, out, "\"evil\\`name\\n\\[link\\](https://evil.example).txt\"")
	require.NotContains(t, out, "[link](https://evil.example)")
	require.NotContains(t, out, "``")
	require.Len(t, strings.Split(out, "\n"), 4, "the notice stays on one line")
}

func TestDeliverArtifacts_NoNoticesLeavesReplyUnchanged(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	sess := h.prov.sess
	sess.fileContent = map[string][]byte{"ok.txt": []byte("ok")}

	out, err := orch.deliverArtifacts(context.Background(), deliveryRun(), chatTask(), sess, "the reply", deliveredFiles("ok.txt"))
	require.NoError(t, err)
	require.Equal(t, "the reply", out)
	require.Len(t, h.mc.uploadSnapshot(), 1)
	require.Equal(t, []byte("ok"), h.mc.uploadSnapshot()[0].data)
}

func TestDeliverArtifacts_CancelledContext(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	sess := h.prov.sess

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := orch.deliverArtifacts(ctx, deliveryRun(), chatTask(), sess, "reply", deliveredFiles("a.txt"))
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, sess.fileCallsFor("a.txt"))
}

func TestStreamLoop_CollectsArtifactFiles(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := issueTask()
	r := streamingRun(t, h, task, "")

	h.prov.sess.events = []provider.Event{
		{
			ID: "1", Kind: provider.EventToolResult, Text: "ok",
			Files: []provider.FileRef{{URI: "a.txt"}, {URI: "b.txt"}},
		},
		{
			ID: "2", Kind: provider.EventToolResult, Text: "ok",
			Files: []provider.FileRef{{URI: "a.txt"}, {URI: "c.txt"}},
		},
		turnEnd("3"),
	}
	turn := &turnState{Cursor: r.EventCursor}

	require.NoError(t, orch.streamLoop(context.Background(), &r, h.prov.sess, turn))
	require.Equal(t, []provider.FileRef{{URI: "a.txt"}, {URI: "b.txt"}, {URI: "c.txt"}}, turn.Files)
}

func TestHandleTask_ChatDeliversArtifacts(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := chatTask()

	h.prov.sess.events = []provider.Event{
		msg("1", "the report is ready"),
		{ID: "2", Kind: provider.EventToolResult, Text: "ok",
			Files: []provider.FileRef{{URI: "out.txt", MIME: "text/plain", Name: "out.txt"}}},
		turnEndText("3", "the report is ready"),
	}
	h.prov.sess.fileContent = map[string][]byte{"out.txt": []byte("artifact body")}
	h.mc.uploadID = "att-9"

	require.NoError(t, orch.HandleTask(context.Background(), task))

	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1)
	require.Equal(t, "the report is ready", completions[0].output)

	uploads := h.mc.uploadSnapshot()
	require.Len(t, uploads, 1)
	require.Equal(t, "out.txt", uploads[0].name)
	require.Equal(t, "task-chat", uploads[0].task.TaskID)
	require.Equal(t, task.AuthToken, uploads[0].task.AuthToken)
	require.Equal(t, []byte("artifact body"), uploads[0].data)

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusDone, r.Status)
}

func TestHandleTask_IssueDoesNotDeliverArtifacts(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := issueTask()
	task.Repos = nil

	h.prov.sess.events = []provider.Event{
		msg("1", "issue done"),
		{ID: "2", Kind: provider.EventToolResult, Text: "ok",
			Files: []provider.FileRef{{URI: "out.txt", MIME: "text/plain", Name: "out.txt"}}},
		turnEndText("3", "issue done"),
	}
	h.prov.sess.fileContent = map[string][]byte{"out.txt": []byte("artifact body")}

	require.NoError(t, orch.HandleTask(context.Background(), task))

	require.Empty(t, h.mc.uploadSnapshot(), "artifacts are chat-only")
	require.Zero(t, h.prov.sess.fileCallsFor("out.txt"))
	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1)
	require.Equal(t, "issue done", completions[0].output)
}

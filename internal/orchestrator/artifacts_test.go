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

	"github.com/fayusohenson/multica-substrate/internal/journal"
	"github.com/fayusohenson/multica-substrate/internal/multicaclient"
	"github.com/fayusohenson/multica-substrate/internal/provider"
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

func TestDeliverArtifacts_ReadTimeoutIsTerminal(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	sess := h.prov.sess
	sess.fileErrors = map[string][]error{"a.txt": {context.DeadlineExceeded}}
	sess.fileContent = map[string][]byte{"b.txt": []byte("B")}

	out, err := orch.DeliverArtifacts(context.Background(), deliveryRun(), chatTask(), sess, "done", deliveredFiles("a.txt", "b.txt"))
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

func TestDeliverArtifacts_TransientReadRetriedThenNotice(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	sess := h.prov.sess
	sess.fileErrors = map[string][]error{
		"flaky.txt": {errors.New("connection reset"), errors.New("connection reset"), errors.New("connection reset")},
	}

	out, err := orch.DeliverArtifacts(context.Background(), deliveryRun(), chatTask(), sess, "reply", deliveredFiles("flaky.txt"))
	require.NoError(t, err)

	require.Equal(t, artifactReadAttempts, sess.fileCallsFor("flaky.txt"))
	require.Empty(t, h.mc.uploadSnapshot())
	require.Contains(t, out, "not attached because the file could not be read after 3 attempts")
}

func TestDeliverArtifacts_ReadRefusal(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	sess := h.prov.sess
	sess.fileErrors = map[string][]error{"private.txt": {provider.ErrFileUnavailable}}

	out, err := orch.DeliverArtifacts(context.Background(), deliveryRun(), chatTask(), sess, "reply", deliveredFiles("private.txt"))
	require.NoError(t, err)

	require.Equal(t, 1, sess.fileCallsFor("private.txt"))
	require.Contains(t, out, "did not offer the file for download")
	require.Empty(t, h.mc.uploadSnapshot())
}

func TestDeliverArtifacts_AmbiguousUploadNotRetried(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	h.mc.uploadErrs = []error{errors.New("i/o timeout")}
	sess := h.prov.sess
	sess.fileContent = map[string][]byte{"report.csv": []byte("a,b")}

	out, err := orch.DeliverArtifacts(context.Background(), deliveryRun(), chatTask(), sess, "reply", deliveredFiles("report.csv"))
	require.NoError(t, err)

	require.Equal(t, 1, h.mc.uploadAttempts(), "an ambiguous upload is never replayed")
	require.Contains(t, out, "delivery could not be confirmed; check the attachments before retrying")
}

// TestDeliverArtifacts_MissingCredentialAfterRestart: a restarted bridge cannot
// authenticate an upload (the task token is never persisted), so the file is
// skipped with a definite notice instead of being reported as ambiguous.
func TestDeliverArtifacts_MissingCredentialAfterRestart(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	sess := h.prov.sess
	sess.fileContent = map[string][]byte{"report.csv": []byte("a,b")}

	task := chatTask()
	task.AuthToken = ""
	out, err := orch.DeliverArtifacts(context.Background(), deliveryRun(), task, sess, "reply", deliveredFiles("report.csv"))
	require.NoError(t, err)

	require.Equal(t, 1, h.mc.uploadAttempts())
	require.Contains(t, out, artifactReasonCredentialMissing)
	require.NotContains(t, out, "delivery could not be confirmed")
}

func TestDeliverArtifacts_RefusedUpload(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	h.mc.uploadErrs = []error{&multicaclient.APIError{
		Status: http.StatusForbidden, Method: http.MethodPost, Path: "/api/upload-file",
	}}
	sess := h.prov.sess
	sess.fileContent = map[string][]byte{"report.csv": []byte("a,b")}

	out, err := orch.DeliverArtifacts(context.Background(), deliveryRun(), chatTask(), sess, "reply", deliveredFiles("report.csv"))
	require.NoError(t, err)
	require.Equal(t, 1, h.mc.uploadAttempts())
	require.Contains(t, out, "not attached because Multica refused the upload")
}

func TestDeliverArtifacts_BadRequestIsDefinitiveRefusal(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	h.mc.uploadErrs = []error{&multicaclient.APIError{
		Status: http.StatusBadRequest, Method: http.MethodPost, Path: "/api/upload-file",
	}}
	sess := h.prov.sess
	sess.fileContent = map[string][]byte{"report.csv": []byte("a,b")}

	out, err := orch.DeliverArtifacts(context.Background(), deliveryRun(), chatTask(), sess, "reply", deliveredFiles("report.csv"))
	require.NoError(t, err)
	require.Equal(t, 1, h.mc.uploadAttempts())
	require.Contains(t, out, "not attached because Multica refused the upload")
	require.NotContains(t, out, "delivery could not be confirmed")
}

func TestDeliverArtifacts_FileURIUnderWorkspace(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	sess := h.prov.sess
	sess.fileContent = map[string][]byte{"out/a.txt": []byte("workspace body")}

	out, err := orch.DeliverArtifacts(context.Background(), deliveryRun(), chatTask(), sess, "reply",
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
	orch := h.orchestrator(newRecSubstrate())
	sess := h.prov.sess

	payload := base64.StdEncoding.EncodeToString([]byte("inline body"))
	out, err := orch.DeliverArtifacts(context.Background(), deliveryRun(), chatTask(), sess, "reply",
		[]provider.FileRef{{URI: "data:text/plain;base64," + payload, Name: "inline.txt"}})
	require.NoError(t, err)

	require.Zero(t, sess.totalFileCalls(), "a data: URI is decoded, not read")
	uploads := h.mc.uploadSnapshot()
	require.Len(t, uploads, 1)
	require.Equal(t, "inline.txt", uploads[0].name)
	require.Equal(t, []byte("inline body"), uploads[0].data)
	require.NotContains(t, out, "Files not attached:")
}

func TestDeliverArtifacts_OutsideWorkspace(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	sess := h.prov.sess

	out, err := orch.DeliverArtifacts(context.Background(), deliveryRun(), chatTask(), sess, "reply",
		[]provider.FileRef{{URI: "file:///etc/passwd"}})
	require.NoError(t, err)

	require.Zero(t, sess.totalFileCalls())
	require.Empty(t, h.mc.uploadSnapshot())
	require.Contains(t, out, "not attached because it is outside the session workspace")
}

// A workspace reference containing .. segments must not escape the workspace
// root after trimming the /workspace prefix.
func TestDeliverArtifacts_WorkspaceDotDotEscape(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	sess := h.prov.sess

	out, err := orch.DeliverArtifacts(context.Background(), deliveryRun(), chatTask(), sess, "reply",
		[]provider.FileRef{{URI: "file:///workspace/../etc/passwd"}})
	require.NoError(t, err)

	require.Zero(t, sess.totalFileCalls())
	require.Empty(t, h.mc.uploadSnapshot())
	require.Contains(t, out, "not attached because it is outside the session workspace")
}

func TestDeliverArtifacts_EmptyAttachmentID(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	h.mc.uploadID = ""
	sess := h.prov.sess
	sess.fileContent = map[string][]byte{"report.csv": []byte("a,b")}

	out, err := orch.DeliverArtifacts(context.Background(), deliveryRun(), chatTask(), sess, "reply", deliveredFiles("report.csv"))
	require.NoError(t, err)
	require.Contains(t, out, "not attached because Multica could not save the attachment")
}

func TestDeliverArtifacts_OversizedFile(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	sess := h.prov.sess
	sess.fileContent = map[string][]byte{"huge.bin": make([]byte, maxArtifactBytes+1)}

	out, err := orch.DeliverArtifacts(context.Background(), deliveryRun(), chatTask(), sess, "reply", deliveredFiles("huge.bin"))
	require.NoError(t, err)
	require.Contains(t, out, "not attached because it exceeds the 10 MB limit")
	require.Empty(t, h.mc.uploadSnapshot())
}

func TestDeliverArtifacts_CapsFileCount(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	sess := h.prov.sess
	sess.fileContent = map[string][]byte{}

	names := make([]string, 0, maxArtifactsPerTurn+2)
	for i := range maxArtifactsPerTurn + 2 {
		name := fmt.Sprintf("file-%d.txt", i)
		names = append(names, name)
		sess.fileContent[name] = []byte("x")
	}

	out, err := orch.DeliverArtifacts(context.Background(), deliveryRun(), chatTask(), sess, "reply", deliveredFiles(names...))
	require.NoError(t, err)

	require.Len(t, h.mc.uploadSnapshot(), maxArtifactsPerTurn)
	require.Zero(t, sess.fileCallsFor(names[maxArtifactsPerTurn]), "extra files are not read")
	require.Zero(t, sess.fileCallsFor(names[maxArtifactsPerTurn+1]))
	require.Contains(t, out, "only 10 files can be delivered per turn")
}

func TestDeliverArtifacts_EscapesNoticeNames(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	h.mc.uploadErrs = []error{errors.New("i/o timeout")}
	sess := h.prov.sess
	sess.fileContent = map[string][]byte{"raw.txt": []byte("x")}
	name := "evil`name\n[link](https://evil.example).txt"

	out, err := orch.DeliverArtifacts(context.Background(), deliveryRun(), chatTask(), sess, "reply",
		[]provider.FileRef{{URI: "raw.txt", Name: name}})
	require.NoError(t, err)

	safe := "\"evil\\`name\\n\\[link\\](https://evil.example).txt\""
	require.Contains(t, out, safe)
	require.NotContains(t, out, "evil`name\n[link](https://evil.example).txt")
	require.NotContains(t, out, "[link](https://evil.example)")
	require.NotContains(t, out, "```")
	require.NotContains(t, out, "``")
	require.Len(t, strings.Split(out, "\n"), 4, "the notice stays on one line")
}

func TestDeliverArtifacts_NoNoticesLeavesReplyUnchanged(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	sess := h.prov.sess
	sess.fileContent = map[string][]byte{"ok.txt": []byte("ok")}

	out, err := orch.DeliverArtifacts(context.Background(), deliveryRun(), chatTask(), sess, "the reply", deliveredFiles("ok.txt"))
	require.NoError(t, err)
	require.Equal(t, "the reply", out)
	require.Len(t, h.mc.uploadSnapshot(), 1)
	require.Equal(t, []byte("ok"), h.mc.uploadSnapshot()[0].data)
}

func TestStreamLoop_CollectsArtifactFiles(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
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
	orch := h.orchestrator(newRecSubstrate())
	task := chatTask()

	h.prov.sess.events = []provider.Event{
		msg("1", "the report is ready"),
		{ID: "2", Kind: provider.EventToolResult, Text: "ok",
			Files: []provider.FileRef{{URI: "out.txt", MIME: "text/plain", Name: "out.txt"}}},
		turnEnd("3"),
	}
	h.prov.sess.fileContent = map[string][]byte{"out.txt": []byte("artifact body")}
	h.mc.uploadID = "att-9"

	require.NoError(t, orch.HandleTask(context.Background(), task))

	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1)
	require.Equal(t, "the report is ready", completions[0].output,
		"a notice-free delivery leaves the reply unchanged")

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
	orch := h.orchestrator(newRecSubstrate())
	task := issueTask()
	task.RepoURL = ""
	task.Branch = ""

	h.prov.sess.events = []provider.Event{
		msg("1", "issue done"),
		{ID: "2", Kind: provider.EventToolResult, Text: "ok",
			Files: []provider.FileRef{{URI: "out.txt", MIME: "text/plain", Name: "out.txt"}}},
		turnEnd("3"),
	}
	h.prov.sess.fileContent = map[string][]byte{"out.txt": []byte("artifact body")}

	require.NoError(t, orch.HandleTask(context.Background(), task))

	require.Empty(t, h.mc.uploadSnapshot(), "artifacts are chat-only")
	require.Zero(t, h.prov.sess.fileCallsFor("out.txt"))
	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1)
	require.Equal(t, "issue done", completions[0].output)
}

func TestDeliverArtifacts_CancelledContext(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	sess := h.prov.sess

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := orch.DeliverArtifacts(ctx, deliveryRun(), chatTask(), sess, "reply", deliveredFiles("a.txt"))
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, sess.fileCallsFor("a.txt"))
}

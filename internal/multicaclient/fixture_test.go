package multicaclient

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fayusohenson/multica-ax/internal/testutil/pipenet"
)

// fixtureURL is the loopback base URL clients address the fixture by; the
// in-memory listener ignores the address.
const fixtureURL = "http://127.0.0.1:1"

// fixture is a fake Multica server with scriptable failures, served on an
// in-memory listener. Fields are guarded by mu once the server is serving.
type fixture struct {
	ln  *pipenet.Listener
	srv *http.Server
	mu  sync.Mutex

	registerBody         map[string]any
	registerExtraRuntime bool

	claimQueue    []map[string]any
	claimRequests int
	claimTimes    []time.Time
	// claimStatus forces the status of every claim; failClaimAt fails the
	// Nth (1-based) claim once with 500.
	claimStatus int
	failClaimAt map[int]bool

	started           []string
	startStatusByTask map[string]int
	failed            map[string]map[string]any
	// taskBodies records complete and session bodies by "<task>/<op>".
	taskBodies     map[string]map[string]any
	statusByTask   map[string]string
	statusRequests []string
	transcripts    map[string][]map[string]any

	comments       []map[string]any
	issueStatusSet []map[string]any
	issues         map[string]map[string]any

	attachmentMeta map[string]map[string]any
	attachmentData map[string][]byte
	attachmentAuth []string
	downloadAuth   []string

	uploads       []uploadRecord
	uploadStatus  int
	uploadEmptyID bool

	heartbeats         []string
	pendingModelListID string
	runtimeGone        bool
	modelReports       []map[string]any
	skillResolveIDs    []string
	skillResolvePaths  []string
	skillBundles       map[string]map[string]any

	workingAgentsStatus int
	workingAgentsBody   string
	workingAgentsAuth   string
	workingAgentsWS     string
}

type uploadRecord struct {
	filename, name, taskID, auth, workspaceID string
	data                                      []byte
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{
		failClaimAt:       map[int]bool{},
		startStatusByTask: map[string]int{},
		failed:            map[string]map[string]any{},
		taskBodies:        map[string]map[string]any{},
		statusByTask:      map[string]string{},
		transcripts:       map[string][]map[string]any{},
		issues:            map[string]map[string]any{},
		attachmentMeta:    map[string]map[string]any{},
		attachmentData:    map[string][]byte{},
		skillBundles:      map[string]map[string]any{},
	}
	f.ln = pipenet.Listen()
	f.srv = &http.Server{Handler: http.HandlerFunc(f.handle)}
	go func() { _ = f.srv.Serve(f.ln) }()
	t.Cleanup(f.close)
	return f
}

func (f *fixture) url() string { return fixtureURL }

// httpClient returns a client that reaches the fixture.
func (f *fixture) httpClient() *http.Client {
	return &http.Client{Transport: &http.Transport{DialContext: f.ln.DialContext}}
}

// close stops the server; later dials fail as transport errors.
func (f *fixture) close() {
	_ = f.srv.Close()
	_ = f.ln.Close()
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func decode[T any](r *http.Request) T {
	var v T
	_ = json.NewDecoder(r.Body).Decode(&v)
	return v
}

var notFound = map[string]any{"error": "not found"}

func (f *fixture) handle(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()

	path := r.URL.Path
	switch {
	case path == "/api/daemon/register":
		f.registerBody = decode[map[string]any](r)
		provider, _ := f.registerBody["runtimes"].([]any)[0].(map[string]any)["type"].(string)
		runtimes := []map[string]any{{"id": "rt-123", "provider": provider}}
		if f.registerExtraRuntime {
			runtimes = append(runtimes, map[string]any{"id": "rt-456", "provider": provider})
		}
		writeJSON(w, http.StatusOK, map[string]any{"runtimes": runtimes})
	case path == "/api/working-agents":
		f.workingAgentsAuth = r.Header.Get("Authorization")
		f.workingAgentsWS = r.Header.Get("X-Workspace-ID")
		w.WriteHeader(max(f.workingAgentsStatus, http.StatusOK))
		_, _ = io.WriteString(w, f.workingAgentsBody)
	case path == "/api/daemon/heartbeat":
		f.heartbeats = append(f.heartbeats, decode[map[string]string](r)["runtime_id"])
		ack := map[string]any{"status": "ok"}
		if f.pendingModelListID != "" {
			ack["pending_model_list"] = map[string]any{"id": f.pendingModelListID}
		}
		if f.runtimeGone {
			ack["runtime_gone"] = true
		}
		writeJSON(w, http.StatusOK, ack)
	case strings.HasPrefix(path, "/api/daemon/runtimes/") && strings.HasSuffix(path, "/result"):
		f.modelReports = append(f.modelReports, decode[map[string]any](r))
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	case strings.HasSuffix(path, "/skill-bundles/resolve"):
		body := decode[struct {
			Skills []struct {
				ID string `json:"id"`
			} `json:"skills"`
		}](r)
		f.skillResolvePaths = append(f.skillResolvePaths, path)
		if len(body.Skills) == 1 {
			f.skillResolveIDs = append(f.skillResolveIDs, body.Skills[0].ID)
			if bundle, ok := f.skillBundles[body.Skills[0].ID]; ok {
				writeJSON(w, http.StatusOK, map[string]any{"skills": []any{bundle}})
				return
			}
		}
		writeJSON(w, http.StatusNotFound, notFound)
	case strings.HasSuffix(path, "/tasks/claim"):
		f.claimRequests++
		f.claimTimes = append(f.claimTimes, time.Now())
		switch {
		case f.failClaimAt[f.claimRequests]:
			delete(f.failClaimAt, f.claimRequests)
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "boom secret"})
		case f.claimStatus != 0:
			writeJSON(w, f.claimStatus, map[string]any{"error": "boom secret"})
		case len(f.claimQueue) > 0:
			writeJSON(w, http.StatusOK, map[string]any{"task": f.claimQueue[0]})
			f.claimQueue = f.claimQueue[1:]
		default:
			writeJSON(w, http.StatusOK, map[string]any{"task": nil})
		}
	case strings.HasPrefix(path, "/api/daemon/tasks/"):
		f.handleDaemonTask(w, r, strings.TrimPrefix(path, "/api/daemon/tasks/"))
	case path == "/api/upload-file":
		f.handleUpload(w, r)
	case strings.HasPrefix(path, "/api/issues/"):
		f.handleIssue(w, r, strings.TrimPrefix(path, "/api/issues/"))
	case strings.HasPrefix(path, "/api/attachments/"):
		f.handleAttachment(w, r, strings.TrimPrefix(path, "/api/attachments/"))
	default:
		writeJSON(w, http.StatusNotFound, notFound)
	}
}

func (f *fixture) handleDaemonTask(w http.ResponseWriter, r *http.Request, rest string) {
	taskID, op, _ := strings.Cut(rest, "/")
	switch op {
	case "start":
		f.started = append(f.started, taskID)
		if status, ok := f.startStatusByTask[taskID]; ok {
			writeJSON(w, status, map[string]any{"error": "boom"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	case "status":
		f.statusRequests = append(f.statusRequests, r.URL.EscapedPath())
		st, ok := f.statusByTask[taskID]
		if !ok {
			writeJSON(w, http.StatusNotFound, notFound)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": st})
	case "messages":
		batch := decode[struct {
			Messages []map[string]any `json:"messages"`
		}](r)
		f.transcripts[taskID] = append(f.transcripts[taskID], batch.Messages...)
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	case "fail":
		f.failed[taskID] = decode[map[string]any](r)
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	case "complete":
		f.taskBodies[rest] = decode[map[string]any](r)
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	case "session":
		// Like the server, the pin answers 204 with no body.
		f.taskBodies[rest] = decode[map[string]any](r)
		w.WriteHeader(http.StatusNoContent)
	default:
		writeJSON(w, http.StatusNotFound, notFound)
	}
}

func (f *fixture) handleUpload(w http.ResponseWriter, r *http.Request) {
	if f.uploadStatus != 0 {
		writeJSON(w, f.uploadStatus, map[string]any{"error": "boom secret"})
		return
	}
	file, header, err := r.FormFile("file")
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "missing file field"})
		return
	}
	defer func() { _ = file.Close() }()
	data, _ := io.ReadAll(file)
	f.uploads = append(f.uploads, uploadRecord{
		filename:    header.Filename,
		name:        r.FormValue("name"),
		taskID:      r.FormValue("task_id"),
		auth:        r.Header.Get("Authorization"),
		workspaceID: r.Header.Get("X-Workspace-ID"),
		data:        data,
	})
	id := "att-new"
	if f.uploadEmptyID {
		id = ""
	}
	writeJSON(w, http.StatusOK, map[string]any{"id": id})
}

func (f *fixture) handleIssue(w http.ResponseWriter, r *http.Request, rest string) {
	issueID, op, _ := strings.Cut(rest, "/")
	switch {
	case op == "" && r.Method == http.MethodPut:
		f.issueStatusSet = append(f.issueStatusSet, decode[map[string]any](r))
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	case op == "":
		iss, ok := f.issues[issueID]
		if !ok {
			writeJSON(w, http.StatusNotFound, notFound)
			return
		}
		writeJSON(w, http.StatusOK, iss)
	case op == "comments":
		f.comments = append(f.comments, decode[map[string]any](r))
		writeJSON(w, http.StatusOK, map[string]any{
			"trigger_outcomes": []map[string]any{
				{"target_type": "agent", "target_id": "a1", "status": "ok", "reason_code": ""},
			},
		})
	case op == "squad-evaluated":
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	default:
		writeJSON(w, http.StatusNotFound, notFound)
	}
}

func (f *fixture) handleAttachment(w http.ResponseWriter, r *http.Request, rest string) {
	if id, ok := strings.CutSuffix(rest, "/download"); ok {
		f.downloadAuth = append(f.downloadAuth, r.Header.Get("Authorization"))
		data, ok := f.attachmentData[id]
		if !ok {
			writeJSON(w, http.StatusNotFound, notFound)
			return
		}
		_, _ = w.Write(data)
		return
	}
	f.attachmentAuth = append(f.attachmentAuth, r.Header.Get("Authorization"))
	meta, ok := f.attachmentMeta[rest]
	if !ok {
		writeJSON(w, http.StatusNotFound, notFound)
		return
	}
	writeJSON(w, http.StatusOK, meta)
}

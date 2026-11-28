package multicaclient

import (
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"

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

	registerBodies []map[string]any
	// registerIDs maps "daemonID/provider" to the runtime ID it registers;
	// others get "rt-<provider>". The response lists runtimes in reverse
	// request order and omits registerDrop's provider.
	registerIDs  map[string]string
	registerDrop string

	claimQueue    []map[string]any
	claimRequests int
	claimTimes    []time.Time
	claimPaths    []string
	// claimStatus forces the status of every claim; failClaimAt fails the
	// Nth (1-based) claim once with 500.
	claimStatus int
	failClaimAt map[int]bool

	started           []string
	startBodies       map[string]map[string]any
	startStatusByTask map[string]int
	// onStart runs inside every /start request.
	onStart func()
	failed  map[string]map[string]any
	// taskBodies records complete, session and usage bodies by "<task>/<op>".
	taskBodies     map[string]map[string]any
	statusByTask   map[string]string
	statusRequests []string
	transcripts    map[string][]map[string]any

	// startSupplement makes the start response commit an offered supplement
	// capability.
	startSupplement bool
	// supplementQueue scripts claims; supplementStatus fails every one.
	supplementQueue  []map[string]any
	supplementStatus int
	supplementClaims []map[string]any
	// supplementAcks records ack bodies by comment ID.
	supplementAcks map[string]map[string]any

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

	// capabilities records each request's X-Client-Capabilities header.
	capabilities []string

	heartbeats         []string
	pendingModelListID string
	runtimeGone        bool
	// goneRuntimes answers 404 to these runtimes' heartbeats and claims.
	goneRuntimes map[string]bool
	// stalledRuntimes' heartbeats hang until the request is cancelled.
	stalledRuntimes   map[string]bool
	deregistered      []any
	modelReports      []map[string]any
	skillResolveIDs   []string
	skillResolvePaths []string
	leaseExtensions   []string
	skillBundles      map[string]map[string]any

	workingAgentsStatus int
	workingAgentsBody   string
	workingAgentsAuth   string
	workingAgentsWS     string

	// wakeConns receives each accepted wake socket; wakeHeaders records each
	// handshake's headers and query.
	wakeConns   chan *websocket.Conn
	wakeHeaders []http.Header
	wakeQueries []string
	// wakeStatus, when set, rejects every handshake with that status.
	wakeStatus int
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
		startBodies:       map[string]map[string]any{},
		failed:            map[string]map[string]any{},
		taskBodies:        map[string]map[string]any{},
		statusByTask:      map[string]string{},
		transcripts:       map[string][]map[string]any{},
		issues:            map[string]map[string]any{},
		attachmentMeta:    map[string]map[string]any{},
		attachmentData:    map[string][]byte{},
		skillBundles:      map[string]map[string]any{},
		supplementAcks:    map[string]map[string]any{},
		wakeConns:         make(chan *websocket.Conn, 4),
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
	if r.URL.Path == "/api/daemon/ws" {
		f.handleWake(w, r)
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	f.capabilities = append(f.capabilities, r.Header.Get("X-Client-Capabilities"))
	path := r.URL.Path
	switch {
	case path == "/api/daemon/register":
		body := decode[map[string]any](r)
		f.registerBodies = append(f.registerBodies, body)
		var runtimes []map[string]any
		for _, rt := range body["runtimes"].([]any) {
			provider, _ := rt.(map[string]any)["type"].(string)
			if provider == f.registerDrop {
				continue
			}
			id, ok := f.registerIDs[body["daemon_id"].(string)+"/"+provider]
			if !ok {
				id = "rt-" + provider
			}
			runtimes = append([]map[string]any{{"id": id, "provider": provider}}, runtimes...)
		}
		writeJSON(w, http.StatusOK, map[string]any{"runtimes": runtimes})
	case path == "/api/working-agents":
		f.workingAgentsAuth = r.Header.Get("Authorization")
		f.workingAgentsWS = r.Header.Get("X-Workspace-ID")
		w.WriteHeader(max(f.workingAgentsStatus, http.StatusOK))
		_, _ = io.WriteString(w, f.workingAgentsBody)
	case path == "/api/daemon/heartbeat":
		id := decode[map[string]string](r)["runtime_id"]
		f.heartbeats = append(f.heartbeats, id)
		if f.stalledRuntimes[id] {
			f.mu.Unlock()
			<-r.Context().Done()
			f.mu.Lock()
			return
		}
		if f.runtimeGone || f.goneRuntimes[id] {
			writeJSON(w, http.StatusNotFound, notFound)
			return
		}
		ack := map[string]any{"status": "ok"}
		if f.pendingModelListID != "" {
			ack["pending_model_list"] = map[string]any{"id": f.pendingModelListID}
		}
		writeJSON(w, http.StatusOK, ack)
	case path == "/api/daemon/deregister":
		ids, _ := decode[map[string]any](r)["runtime_ids"].([]any)
		f.deregistered = append(f.deregistered, ids...)
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	case strings.HasPrefix(path, "/api/daemon/runtimes/") && strings.HasSuffix(path, "/result"):
		f.modelReports = append(f.modelReports, decode[map[string]any](r))
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	case strings.HasSuffix(path, "/prepare-lease"):
		f.leaseExtensions = append(f.leaseExtensions, path)
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	case strings.HasSuffix(path, "/skill-bundles/resolve"):
		body := decode[struct {
			Skills []struct {
				ID string `json:"id"`
			} `json:"skills"`
		}](r)
		f.skillResolvePaths = append(f.skillResolvePaths, path)
		if slices.Contains(f.started, taskIDFromTaskPath(path)) {
			writeJSON(w, http.StatusConflict, map[string]any{"error": "task is not preparing"})
			return
		}
		if len(body.Skills) == 1 {
			f.skillResolveIDs = append(f.skillResolveIDs, body.Skills[0].ID)
			if bundle, ok := f.skillBundles[body.Skills[0].ID]; ok {
				writeJSON(w, http.StatusOK, map[string]any{"bundles": []any{bundle}})
				return
			}
		}
		writeJSON(w, http.StatusNotFound, notFound)
	case strings.HasSuffix(path, "/tasks/claim"):
		f.claimRequests++
		f.claimTimes = append(f.claimTimes, time.Now())
		f.claimPaths = append(f.claimPaths, path)
		switch {
		case f.goneRuntimes[strings.TrimSuffix(strings.TrimPrefix(path, "/api/daemon/runtimes/"), "/tasks/claim")]:
			writeJSON(w, http.StatusNotFound, notFound)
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
		f.startBodies[taskID] = decode[map[string]any](r)
		if f.onStart != nil {
			f.onStart()
		}
		if status, ok := f.startStatusByTask[taskID]; ok {
			writeJSON(w, status, map[string]any{"error": "boom"})
			return
		}
		resp := map[string]any{"id": taskID, "status": "running"}
		if _, offered := f.startBodies[taskID]["capabilities"]; offered && f.startSupplement {
			resp["supplement_capability"] = "task-supplement-v1"
		}
		writeJSON(w, http.StatusOK, resp)
	case "supplements/claim":
		f.supplementClaims = append(f.supplementClaims, decode[map[string]any](r))
		switch {
		case f.supplementStatus != 0:
			writeJSON(w, f.supplementStatus, map[string]any{"error": "boom secret"})
		case len(f.supplementQueue) > 0:
			writeJSON(w, http.StatusOK, f.supplementQueue[0])
			f.supplementQueue = f.supplementQueue[1:]
		default:
			writeJSON(w, http.StatusOK, map[string]any{})
		}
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
	case "complete", "usage":
		f.taskBodies[rest] = decode[map[string]any](r)
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	case "session":
		// Like the server, the pin answers 204 with no body.
		f.taskBodies[rest] = decode[map[string]any](r)
		w.WriteHeader(http.StatusNoContent)
	default:
		if commentID, ok := strings.CutSuffix(strings.TrimPrefix(op, "supplements/"), "/ack"); ok && strings.HasPrefix(op, "supplements/") {
			f.supplementAcks[commentID] = decode[map[string]any](r)
			writeJSON(w, http.StatusOK, map[string]any{})
			return
		}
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

// taskIDFromTaskPath extracts {task} from /api/daemon/runtimes/{rt}/tasks/{task}/....
func taskIDFromTaskPath(path string) string {
	_, rest, _ := strings.Cut(path, "/tasks/")
	id, _, _ := strings.Cut(rest, "/")
	return id
}

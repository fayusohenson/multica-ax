package multicaclient

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// Fake Multica daemon: REST surface with injectable failures.
type fixture struct {
	s *httptest.Server

	mu sync.Mutex

	runtimeID string

	// register
	registerBody         map[string]any
	registerExtraRuntime bool

	// claim queue: tasks returned on successive long-polls.
	claimQueue          []map[string]any
	claimN              int
	claimRequests       int
	failNextClaim       bool
	accessLost          bool
	failNextClaimStatus int
	// Fails the Nth (1-based) claim once; for scripted backoff sequences.
	failClaimAt map[int]bool
	claimTimes  []time.Time

	// task lifecycle recording.
	started []string // taskIDs whose /start was hit
	// Per-task /start status (default 200).
	startStatusByTask map[string]int
	failed            map[string]map[string]any
	statusByTask      map[string]string
	// statusRequests records the escaped wire path of each /status request.
	statusRequests []string
	// failNextStatus makes the next /status respond 404 once.
	failNextStatus bool

	// transcripts: recorded (seq, idempotency_key, type) per task.
	transcripts        map[string][]map[string]any
	dedupe             map[string]bool // idempotency_key -> already seen (returns duplicate)
	dedupeOn           bool
	failNextTranscript bool

	// comments & evaluation.
	comments []commentRecord

	// issue status transitions.
	issueStatusSet []map[string]any

	// issues map (issueID -> issue).
	issues map[string]map[string]any

	// attachments: id -> metadata; attachmentData: id -> raw bytes.
	attachmentMeta map[string]map[string]any
	attachmentData map[string][]byte
	attachmentAuth []string
	downloadAuth   []string

	// artifact uploads to /api/upload-file.
	uploads       []uploadRecord
	uploadStatus  int
	uploadEmptyID bool

	heartbeats []string

	// heartbeat ack scripting and the model-catalog/skill-bundle surfaces.
	pendingModelListID   string
	runtimeGone          bool
	modelReports         []map[string]any
	skillResolveRequests []map[string]any
	skillBundles         map[string]map[string]any

	// workspace readability check (GET /api/working-agents).
	workingAgentsStatus    int
	workingAgentsBody      string
	workingAgentsCalls     int
	workingAgentsAuth      string
	workingAgentsWorkspace string
}

type uploadRecord struct {
	filename    string
	name        string
	taskID      string
	auth        string
	workspaceID string
	data        []byte
}

type commentRecord struct {
	body map[string]any
}

func newFixture(t *testing.T) *fixture {
	f := &fixture{
		runtimeID:         "rt-123",
		startStatusByTask: map[string]int{},
		failed:            map[string]map[string]any{},
		transcripts:       map[string][]map[string]any{},
		dedupe:            map[string]bool{},
		issues:            map[string]map[string]any{},
		statusByTask:      map[string]string{},
		attachmentMeta:    map[string]map[string]any{},
		attachmentData:    map[string][]byte{},
	}
	f.s = httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.s.Close)
	return f
}

func (f *fixture) url() string { return f.s.URL }

func (f *fixture) writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func (f *fixture) handle(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()

	path := r.URL.Path
	switch {
	case path == "/api/daemon/register":
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.registerBody = body
		// Echo the requested provider back, like the server (normalized).
		requested := "multica_substrate"
		if runtimes, ok := body["runtimes"].([]any); ok && len(runtimes) > 0 {
			if rt, ok := runtimes[0].(map[string]any); ok {
				if t, ok := rt["type"].(string); ok && t != "" {
					requested = t
				}
			}
		}
		runtimes := []map[string]any{{"id": f.runtimeID, "provider": requested}}
		if f.registerExtraRuntime {
			runtimes = append(runtimes, map[string]any{"id": "rt-456", "provider": requested})
		}
		f.writeJSON(w, 200, map[string]any{"runtimes": runtimes})
	case path == "/api/working-agents":
		f.workingAgentsCalls++
		f.workingAgentsAuth = r.Header.Get("Authorization")
		f.workingAgentsWorkspace = r.Header.Get("X-Workspace-ID")
		status := f.workingAgentsStatus
		if status == 0 {
			status = 200
		}
		body := f.workingAgentsBody
		if body == "" {
			body = `{"agents":[]}`
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	case path == "/api/daemon/heartbeat":
		var body map[string]string
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.heartbeats = append(f.heartbeats, body["runtime_id"])
		ack := map[string]any{"status": "ok"}
		if f.pendingModelListID != "" {
			ack["pending_model_list"] = map[string]any{"id": f.pendingModelListID}
		}
		if f.runtimeGone {
			ack["runtime_gone"] = true
			ack["status"] = "runtime_gone"
		}
		f.writeJSON(w, 200, ack)
	case strings.HasPrefix(path, "/api/daemon/runtimes/") && strings.Contains(path, "/models/") && strings.HasSuffix(path, "/result"):
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.modelReports = append(f.modelReports, body)
		f.writeJSON(w, 200, map[string]any{"status": "ok"})
	case strings.HasSuffix(path, "/skill-bundles/resolve"):
		var body struct {
			Skills []map[string]any `json:"skills"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.skillResolveRequests = append(f.skillResolveRequests, map[string]any{"skills": body.Skills})
		if len(body.Skills) > 0 {
			if ref := body.Skills[0]; f.skillBundles != nil {
				if bundle, ok := f.skillBundles[ref["id"].(string)]; ok {
					f.writeJSON(w, 200, map[string]any{"skills": []any{bundle}})
					return
				}
			}
		}
		f.writeJSON(w, 404, map[string]any{"error": "no bundle"})
	case strings.HasSuffix(path, "/tasks/claim"):
		f.claimRequests++
		f.claimTimes = append(f.claimTimes, time.Now())
		if f.failClaimAt[f.claimRequests] {
			delete(f.failClaimAt, f.claimRequests)
			f.writeJSON(w, 500, map[string]any{"error": "boom"})
			return
		}
		if f.accessLost {
			f.writeJSON(w, 401, map[string]any{"error": "access lost"})
			return
		}
		if f.failNextClaim {
			f.failNextClaim = false
			status := f.failNextClaimStatus
			if status == 0 {
				status = 500
			}
			f.writeJSON(w, status, map[string]any{"error": "boom"})
			return
		}
		if f.claimN < len(f.claimQueue) {
			task := f.claimQueue[f.claimN]
			f.claimN++
			f.writeJSON(w, 200, map[string]any{"task": task})
			return
		}
		f.writeJSON(w, 200, map[string]any{"task": nil})
	default:
		f.handleTask(w, r, path)
	}
}

func (f *fixture) handleTask(w http.ResponseWriter, r *http.Request, path string) {
	if strings.HasPrefix(path, "/api/daemon/tasks/") {
		f.handleDaemonTask(w, r, path)
		return
	}
	f.handleOther(w, r, path)
}

func (f *fixture) handleDaemonTask(w http.ResponseWriter, r *http.Request, path string) {
	rest := strings.TrimPrefix(path, "/api/daemon/tasks/")
	parts := strings.Split(rest, "/")
	if len(parts) < 2 {
		f.writeJSON(w, 404, map[string]any{"error": "not found"})
		return
	}
	taskID := parts[0]
	suffix := "/" + parts[1]
	switch suffix {
	case "/start":
		f.started = append(f.started, taskID)
		if status, ok := f.startStatusByTask[taskID]; ok {
			f.writeJSON(w, status, map[string]any{"error": "boom"})
			return
		}
		f.writeJSON(w, 200, map[string]any{"status": "ok"})
	case "/status":
		f.statusRequests = append(f.statusRequests, r.URL.EscapedPath())
		if f.failNextStatus {
			f.failNextStatus = false
			f.writeJSON(w, 404, map[string]any{"error": "not found"})
			return
		}
		if st, ok := f.statusByTask[taskID]; ok {
			f.writeJSON(w, 200, map[string]any{"status": st})
			return
		}
		f.writeJSON(w, 200, map[string]any{"status": "dispatched"})
	case "/messages":
		var batch struct {
			Messages []map[string]any `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&batch)
		if f.failNextTranscript {
			f.failNextTranscript = false
			f.writeJSON(w, 500, map[string]any{"error": "boom"})
			return
		}
		for _, m := range batch.Messages {
			key, _ := m["idempotency_key"].(string)
			if f.dedupeOn {
				if f.dedupe[key] {
					m["_duplicate"] = true
				} else {
					f.dedupe[key] = true
				}
			}
			f.transcripts[taskID] = append(f.transcripts[taskID], m)
		}
		f.writeJSON(w, 200, map[string]any{"status": "ok"})
	case "/complete":
		f.writeJSON(w, 200, map[string]any{"status": "ok"})
	case "/fail":
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.failed[taskID] = body
		f.writeJSON(w, 200, map[string]any{"status": "ok"})
	default:
		f.writeJSON(w, 404, map[string]any{"error": "not found"})
	}
}

func (f *fixture) handleOther(w http.ResponseWriter, r *http.Request, path string) {
	switch {
	case path == "/api/upload-file":
		if f.uploadStatus != 0 {
			f.writeJSON(w, f.uploadStatus, map[string]any{"error": "boom secret"})
			return
		}
		if err := r.ParseMultipartForm(20 << 20); err != nil {
			f.writeJSON(w, 400, map[string]any{"error": "invalid multipart form"})
			return
		}
		file, header, err := r.FormFile("file")
		if err != nil {
			f.writeJSON(w, 400, map[string]any{"error": "missing file field"})
			return
		}
		defer func() { _ = file.Close() }()
		data, err := io.ReadAll(file)
		if err != nil {
			f.writeJSON(w, 400, map[string]any{"error": "failed to read file"})
			return
		}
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
		f.writeJSON(w, 200, map[string]any{"id": id, "filename": header.Filename})
	case strings.HasPrefix(path, "/api/issues/"):
		rest := strings.TrimPrefix(path, "/api/issues/")
		parts := strings.Split(rest, "/")
		issueID := parts[0]
		if len(parts) == 1 {
			if r.Method == http.MethodPut {
				var body map[string]any
				_ = json.NewDecoder(r.Body).Decode(&body)
				f.issueStatusSet = append(f.issueStatusSet, body)
				f.writeJSON(w, 200, map[string]any{"status": "ok"})
				return
			}
			// GET /api/issues/{id}
			if iss, ok := f.issues[issueID]; ok {
				f.writeJSON(w, 200, iss)
				return
			}
			f.writeJSON(w, 404, map[string]any{"error": "not found"})
			return
		}
		op := parts[1]
		switch op {
		case "comments":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			f.comments = append(f.comments, commentRecord{body: body})
			f.writeJSON(w, 200, map[string]any{
				"trigger_outcomes": []map[string]any{
					{"target_type": "agent", "target_id": "a1", "status": "ok", "reason_code": ""},
				},
			})
		case "squad-evaluated":
			f.writeJSON(w, 200, map[string]any{"status": "ok"})
		default:
			f.writeJSON(w, 404, map[string]any{"error": "not found"})
		}
	case strings.HasPrefix(path, "/api/attachments/"):
		id := strings.TrimPrefix(path, "/api/attachments/")
		// Metadata endpoint.
		if rest, cut := strings.CutSuffix(id, "/download"); cut {
			id = rest
			f.downloadAuth = append(f.downloadAuth, r.Header.Get("Authorization"))
			data, ok := f.attachmentData[id]
			if !ok {
				f.writeJSON(w, 404, map[string]any{"error": "not found"})
				return
			}
			w.Header().Set("Content-Type", "application/octet-stream")
			w.WriteHeader(200)
			_, _ = w.Write(data)
			return
		}
		f.attachmentAuth = append(f.attachmentAuth, r.Header.Get("Authorization"))
		meta, ok := f.attachmentMeta[id]
		if !ok {
			f.writeJSON(w, 404, map[string]any{"error": "not found"})
			return
		}
		f.writeJSON(w, 200, meta)
	default:
		f.writeJSON(w, 404, map[string]any{"error": "not found"})
	}
}

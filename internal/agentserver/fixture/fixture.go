// Package fixture is a scripted agentserver.Harness for the kind integration
// suite; it never calls a model. Every turn answers with Reply, except an
// EgressPrefix prompt, which makes one outbound request from inside the
// sandbox so the suite can exercise the egress gateway, a prompt holding
// ExitMarker, which exits the agent server mid-turn, and a prompt holding
// SlowMarker, which streams progress for SlowTurn before answering. An
// answered turn ends with a turn_end carrying Usage. Every turn records its
// RunConfig and skill dirs at ConfigFile so the suite can assert them.
package fixture

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/agentserver"
)

const (
	// Reply is the assistant text of every ordinary turn.
	Reply = "fixture agent completed the task"
	// ConfigFile is where a turn records its Record, relative to the session
	// workdir.
	ConfigFile = ".multica-fixture/config.json"
	// EgressPrefix starts a prompt whose remainder is an EgressRequest. The
	// turn's reply is the JSON-encoded EgressResult.
	EgressPrefix = "fixture:egress "
	// ExitMarker anywhere in a prompt makes the agent server exit with
	// status 1 before the turn answers.
	ExitMarker = "fixture:exit"
	// SlowMarker anywhere in a prompt makes the turn emit a progress part
	// every slowTick for SlowTurn before the reply.
	SlowMarker = "fixture:slow"
	// SlowTurn is how long a SlowMarker turn streams before it answers.
	SlowTurn = 60 * time.Second
	slowTick = 5 * time.Second

	defaultEgressHeader = "X-Egress-Test"
	// egressPlaceholder is the header value the gateway must replace.
	egressPlaceholder = "fixture-placeholder"
	egressTimeout     = 20 * time.Second
	maxBodyBytes      = 1 << 20
)

// Usage is what every answered turn reports on its turn_end.
var Usage = agentapi.Usage{
	Model:            "fixture-model",
	InputTokens:      1200,
	OutputTokens:     80,
	CacheReadTokens:  3400,
	CacheWriteTokens: 560,
}

// EgressRequest asks for one GET to URL with Header set to a placeholder.
type EgressRequest struct {
	URL    string `json:"url"`
	Header string `json:"header,omitempty"`
	// Needle, when set, is searched for in the environment and the workdir;
	// EgressResult.Leaked reports whether it was found.
	Needle string `json:"needle,omitempty"`
}

// EgressResult is the outcome of an EgressRequest. Error is set instead of
// the other fields when the request could not be made.
type EgressResult struct {
	Status  int                 `json:"status,omitempty"`
	Body    string              `json:"body,omitempty"`
	Headers map[string][]string `json:"headers,omitempty"`
	Leaked  bool                `json:"leaked,omitempty"`
	Error   string              `json:"error,omitempty"`
}

// Harness is the fixture harness.
type Harness struct {
	// StateDir is the agent server's state directory. The leak scan skips it:
	// it holds the persisted prompts, and an egress prompt carries the needle.
	StateDir string
	// HTTPClient makes egress requests; nil trusts the system roots plus the
	// egress gateway's CA.
	HTTPClient *http.Client
}

var _ agentserver.Harness = Harness{}

// Check implements agentserver.Harness.
func (Harness) Check(agentapi.RunConfig) error { return nil }

// Record is what a turn records at ConfigFile.
type Record struct {
	agentapi.RunConfig
	SkillDirs []string `json:"skill_dirs"`
}

func record(t agentserver.Turn) error {
	data, err := json.Marshal(Record{RunConfig: t.Config, SkillDirs: t.SkillDirs})
	if err != nil {
		return err
	}
	path := filepath.Join(t.Workdir, ConfigFile)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("fixture: %w", err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		return fmt.Errorf("fixture: %w", err)
	}
	return nil
}

// Run implements agentserver.Harness.
func (h Harness) Run(ctx context.Context, t agentserver.Turn, emit func(agentapi.Event)) (string, error) {
	if err := record(t); err != nil {
		return "", err
	}
	if strings.Contains(t.Prompt, ExitMarker) {
		os.Exit(1)
	}
	if strings.Contains(t.Prompt, SlowMarker) {
		for i := range int(SlowTurn / slowTick) {
			emit(agentapi.Event{Kind: agentapi.EventMessagePart, Text: fmt.Sprintf("fixture progress %d", i+1)})
			select {
			case <-ctx.Done():
				return "", ctx.Err()
			case <-time.After(slowTick):
			}
		}
	}
	text := Reply
	if raw, ok := strings.CutPrefix(t.Prompt, EgressPrefix); ok {
		var req EgressRequest
		if err := json.Unmarshal([]byte(raw), &req); err != nil {
			return "", fmt.Errorf("fixture: decode egress request: %w", err)
		}
		encoded, err := json.Marshal(h.egress(ctx, t.Workdir, req))
		if err != nil {
			return "", err
		}
		text = string(encoded)
	}
	emit(agentapi.Event{Kind: agentapi.EventMessagePart, Text: text})
	emit(agentapi.Event{Kind: agentapi.EventTurnEnd, Usage: []agentapi.Usage{Usage}})
	return "", nil
}

func (h Harness) egress(ctx context.Context, workdir string, in EgressRequest) EgressResult {
	if in.URL == "" {
		return EgressResult{Error: "url is required"}
	}
	hc := h.HTTPClient
	if hc == nil {
		var err error
		if hc, err = egressClient(); err != nil {
			return EgressResult{Error: err.Error()}
		}
	}
	ctx, cancel := context.WithTimeout(ctx, egressTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, in.URL, nil)
	if err != nil {
		return EgressResult{Error: "invalid url"}
	}
	header := in.Header
	if header == "" {
		header = defaultEgressHeader
	}
	req.Header.Set(header, egressPlaceholder)
	resp, err := hc.Do(req)
	if err != nil {
		return EgressResult{Error: err.Error()}
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes))
	return EgressResult{
		Status:  resp.StatusCode,
		Body:    string(body),
		Headers: resp.Header,
		Leaked:  in.Needle != "" && h.seenByActor(workdir, in.Needle),
	}
}

// egressClient trusts the system roots plus the mounted egress gateway CA.
func egressClient() (*http.Client, error) {
	roots, err := x509.SystemCertPool()
	if err != nil {
		roots = x509.NewCertPool()
	}
	if pemBytes, err := os.ReadFile(agentapi.EgressTrustBundle); err == nil && !roots.AppendCertsFromPEM(pemBytes) {
		return nil, fmt.Errorf("trust bundle %s contains no certificates", agentapi.EgressTrustBundle)
	}
	return &http.Client{
		Timeout: egressTimeout,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots},
		},
	}, nil
}

// seenByActor reports whether needle appears in the environment or in a
// regular file under workdir outside StateDir.
func (h Harness) seenByActor(workdir, needle string) bool {
	for _, kv := range os.Environ() {
		if strings.Contains(kv, needle) {
			return true
		}
	}
	skip := ""
	if h.StateDir != "" {
		skip = filepath.Clean(h.StateDir)
	}
	errFound := errors.New("found")
	err := filepath.WalkDir(workdir, func(path string, d fs.DirEntry, err error) error {
		switch {
		case err != nil:
			return nil
		case d.IsDir() && filepath.Clean(path) == skip:
			return filepath.SkipDir
		case !d.Type().IsRegular():
			return nil
		}
		if info, err := d.Info(); err != nil || info.Size() > maxBodyBytes {
			return nil
		}
		if content, err := os.ReadFile(path); err == nil && strings.Contains(string(content), needle) {
			return errFound
		}
		return nil
	})
	return errors.Is(err, errFound)
}

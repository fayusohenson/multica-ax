package fixture

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/agentclient"
	"github.com/fayusohenson/multica-ax/internal/agentserver"
	"github.com/fayusohenson/multica-ax/internal/testutil/pipenet"
)

// start serves h with its state under workdir, as the fixture image does,
// and opens a session there through the bridge's client.
func start(t *testing.T, h Harness, workdir string) *agentclient.Session {
	t.Helper()
	srv, err := agentserver.New(h, agentserver.Config{Root: filepath.Join(h.StateDir, "sessions"), Workdir: workdir, ImageSkills: "/opt/multica/skills", Password: "secret"}, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	t.Cleanup(srv.Shutdown)
	hc := pipenet.Serve(t.Cleanup, srv.Handler(), func(r *http.Request) { r.SetBasicAuth("multica", "secret") })
	sess, err := agentclient.New(hc).Start(t.Context(), agentapi.CreateSessionRequest{})
	require.NoError(t, err)
	require.NoError(t, sess.Configure(t.Context(), agentapi.RunConfig{Endpoint: testEndpoint}))
	return sess
}

var testEndpoint = &agentapi.Endpoint{Name: "gw", Type: agentapi.EndpointAnthropic, BaseURL: "https://gw.example", AuthHeader: "x-api-key", Model: "m"}

// turn runs one prompt and returns its events.
func turn(t *testing.T, sess *agentclient.Session, prompt string) []agentapi.Event {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	since, err := sess.LatestEventID(ctx)
	require.NoError(t, err)
	require.NoError(t, sess.SendPrompt(ctx, rand.Text(), prompt))
	events, err := sess.Events(ctx, since)
	require.NoError(t, err)
	var got []agentapi.Event
	for e := range events {
		got = append(got, e)
		if e.Kind == agentapi.EventTurnEnd || e.Kind == agentapi.EventError {
			return got
		}
	}
	t.Fatal("event stream ended before the turn did")
	return nil
}

func TestReplyAndRecordedConfig(t *testing.T) {
	workdir := t.TempDir()
	sess := start(t, Harness{StateDir: filepath.Join(workdir, ".state")}, workdir)

	cfg := agentapi.RunConfig{
		MCPServers:    map[string]agentapi.MCPServer{"docs": {Type: agentapi.MCPRemote, URL: "https://mcp.example/mcp"}},
		Settings:      json.RawMessage(`{"k":"v"}`),
		ThinkingLevel: "high",
		ServiceTier:   "priority",
		Endpoint:      testEndpoint,
	}
	require.NoError(t, sess.Configure(t.Context(), cfg))

	// The crash-recovery test relies on the reply being event 1 and the
	// terminal event 2.
	events := turn(t, sess, "do the issue")
	raw, err := sess.FileContent(t.Context(), ConfigFile)
	require.NoError(t, err)
	var recorded Record
	require.NoError(t, json.Unmarshal(raw, &recorded))
	require.Equal(t, cfg, recorded.RunConfig)
	require.Equal(t, []string{filepath.Join(workdir, ".state", "sessions", sess.SessionID(), "skills"), "/opt/multica/skills"}, recorded.SkillDirs)
	require.Len(t, events, 2)
	require.Equal(t, "1", events[0].ID)
	require.Equal(t, agentapi.EventMessagePart, events[0].Kind)
	require.Equal(t, Reply, events[0].Text)
	require.Equal(t, agentapi.EventTurnEnd, events[1].Kind)
	require.Equal(t, []agentapi.Usage{Usage}, events[1].Usage)

	info, err := sess.Info(t.Context())
	require.NoError(t, err)
	require.Equal(t, events[1], *info.Turn.End)
	require.Equal(t, Reply, info.Turn.End.Text)
}

func TestEgress(t *testing.T) {
	var gotHeader string
	upstream := pipenet.Serve(t.Cleanup, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHeader = r.Header.Get("X-Test")
		w.Header().Set("X-Upstream", "yes")
		_, _ = w.Write([]byte("injected-secret"))
	}), nil)

	workdir := t.TempDir()
	sess := start(t, Harness{StateDir: filepath.Join(workdir, ".state"), HTTPClient: upstream}, workdir)
	egress := func(req EgressRequest) EgressResult {
		t.Helper()
		encoded, err := json.Marshal(req)
		require.NoError(t, err)
		events := turn(t, sess, EgressPrefix+string(encoded))
		require.Equal(t, agentapi.EventMessagePart, events[0].Kind)
		var res EgressResult
		require.NoError(t, json.Unmarshal([]byte(events[0].Text), &res))
		return res
	}

	// The persisted prompt under StateDir carries the needle; it must not
	// count as a leak.
	res := egress(EgressRequest{URL: "http://upstream/anything", Header: "X-Test", Needle: "injected-secret"})
	require.Empty(t, res.Error)
	require.Equal(t, http.StatusOK, res.Status)
	require.Equal(t, "injected-secret", res.Body)
	require.Equal(t, []string{"yes"}, res.Headers["X-Upstream"])
	require.Equal(t, egressPlaceholder, gotHeader)
	require.False(t, res.Leaked)

	require.NoError(t, os.WriteFile(filepath.Join(workdir, "leak.txt"), []byte("x injected-secret x"), 0o600))
	require.True(t, egress(EgressRequest{URL: "http://upstream/", Needle: "injected-secret"}).Leaked)

	require.Equal(t, "url is required", egress(EgressRequest{}).Error)
}

func TestMalformedEgressFailsTheTurn(t *testing.T) {
	workdir := t.TempDir()
	sess := start(t, Harness{StateDir: filepath.Join(workdir, ".state")}, workdir)
	events := turn(t, sess, EgressPrefix+"{not json")
	require.Equal(t, agentapi.EventError, events[len(events)-1].Kind)
}

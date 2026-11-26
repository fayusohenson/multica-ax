package fixture

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/agentserver"
	"github.com/fayusohenson/multica-ax/internal/provider"
	"github.com/fayusohenson/multica-ax/internal/provider/agentclient"
	"github.com/fayusohenson/multica-ax/internal/testutil/pipenet"
)

// start serves h with its state under workdir, as the fixture image does,
// and opens a session there through the bridge's client.
func start(t *testing.T, h Harness, workdir string) provider.Session {
	t.Helper()
	srv, err := agentserver.New(h, filepath.Join(h.StateDir, "sessions"), "secret", slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	t.Cleanup(srv.Shutdown)
	hc := pipenet.Serve(t.Cleanup, srv.Handler(), func(r *http.Request) { r.SetBasicAuth("multica", "secret") })
	sess, err := agentclient.New("fixture", hc).Start(t.Context(), provider.SessionOpts{Workdir: workdir})
	require.NoError(t, err)
	return sess
}

// turn runs one prompt and returns its events.
func turn(t *testing.T, sess provider.Session, prompt string) []provider.Event {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	since, err := sess.LatestEventID(ctx)
	require.NoError(t, err)
	_, err = sess.SendPrompt(ctx, prompt)
	require.NoError(t, err)
	events, err := sess.Events(ctx, since)
	require.NoError(t, err)
	var got []provider.Event
	for e := range events {
		got = append(got, e)
		if e.Kind == provider.EventTurnEnd || e.Kind == provider.EventError {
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
		MCPServers:    map[string]agentapi.MCPServer{"docs": {Type: "remote", URL: "https://mcp.example/mcp"}},
		SkillDirs:     []string{"/workspace/.multica-skills-1", "/opt/multica/skills"},
		Settings:      json.RawMessage(`{"k":"v"}`),
		ThinkingLevel: "high",
		ServiceTier:   "priority",
	}
	require.NoError(t, sess.Configure(t.Context(), cfg))
	raw, err := sess.FileContent(t.Context(), ConfigFile)
	require.NoError(t, err)
	var recorded agentapi.RunConfig
	require.NoError(t, json.Unmarshal(raw, &recorded))
	require.Equal(t, cfg, recorded)

	// The crash-recovery test relies on the reply being event 1 and the
	// terminal event 2.
	events := turn(t, sess, "do the issue")
	require.Len(t, events, 2)
	require.Equal(t, "1", events[0].ID)
	require.Equal(t, provider.EventMessagePart, events[0].Kind)
	require.Equal(t, Reply, events[0].Text)
	require.Equal(t, provider.EventTurnEnd, events[1].Kind)
	require.Equal(t, []provider.Usage{Usage}, events[1].Usage)

	history, err := sess.History(t.Context())
	require.NoError(t, err)
	require.Len(t, history, 2)
	require.Equal(t, "assistant", history[1].Role)
	require.Equal(t, Reply, history[1].Text)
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
		require.Equal(t, provider.EventMessagePart, events[0].Kind)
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
	require.Equal(t, provider.EventError, events[len(events)-1].Kind)
}

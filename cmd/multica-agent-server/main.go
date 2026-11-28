// Command multica-agent-server serves the agentapi protocol inside a task for
// one agent harness. Sessions persist under the state directory, which lives
// on the task's disk and therefore survives suspend and resume.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/agentserver"
	"github.com/fayusohenson/multica-ax/internal/agentserver/claudecode"
	"github.com/fayusohenson/multica-ax/internal/agentserver/codex"
	"github.com/fayusohenson/multica-ax/internal/agentserver/opencode"
)

// Task image layout, pinned by TestTaskImageLayout.
const (
	workspaceDir = "/workspace"
	skillsDir    = "/opt/multica/skills"
)

// harnesses builds each supported harness from the state directory.
var harnesses = map[string]func(stateDir, home string) agentserver.Harness{
	agentapi.HarnessClaudeCode: func(stateDir, home string) agentserver.Harness {
		return claudecode.Harness{
			StateDir:  filepath.Join(stateDir, "claude-code"),
			SkillsDir: filepath.Join(home, ".claude", "skills"),
		}
	},
	agentapi.HarnessCodex: func(stateDir, _ string) agentserver.Harness {
		return codex.Harness{StateDir: filepath.Join(stateDir, "codex")}
	},
	agentapi.HarnessOpenCode: func(string, string) agentserver.Harness { return &opencode.Harness{} },
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	slog.SetDefault(logger)
	if err := run(logger); err != nil {
		logger.Error("multica-agent-server failed", "error", err)
		os.Exit(1)
	}
}

// takePassword reads the agent server password and removes it from the
// environment, so the harness CLIs and their shell commands never inherit it.
func takePassword() string {
	password := os.Getenv(agentapi.PasswordEnv)
	_ = os.Unsetenv(agentapi.PasswordEnv)
	return password
}

func run(logger *slog.Logger) error {
	password := takePassword()
	home, _ := os.UserHomeDir()
	names := slices.Sorted(maps.Keys(harnesses))
	harnessName := flag.String("harness", os.Getenv(agentapi.HarnessEnv), "agent harness: "+strings.Join(names, ", "))
	addr := flag.String("listen", ":"+strconv.Itoa(agentapi.Port), "listen address")
	stateDir := flag.String("state-dir", filepath.Join(home, ".multica-agent-server"), "session state directory")
	flag.Parse()

	build, ok := harnesses[*harnessName]
	if !ok {
		return fmt.Errorf("unknown harness %q (want one of %s)", *harnessName, strings.Join(names, ", "))
	}
	srv, err := agentserver.New(build(*stateDir, home), agentserver.Config{
		Root:        filepath.Join(*stateDir, "sessions"),
		Workdir:     workspaceDir,
		ImageSkills: skillsDir,
		Password:    password,
	}, logger)
	if err != nil {
		return err
	}
	httpServer := &http.Server{Handler: srv.Handler(), ReadHeaderTimeout: 10 * time.Second}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	listener, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		<-ctx.Done()
		srv.Shutdown()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(shutdownCtx)
	}()
	logger.Info("serving", "harness", *harnessName, "addr", listener.Addr().String())
	if err := httpServer.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	// Serve returns as soon as Shutdown starts; the drain must finish first.
	<-drained
	return nil
}

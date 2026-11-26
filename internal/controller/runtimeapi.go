package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// RegisteredRuntime is a runtime as the Multica REST API reports it.
type RegisteredRuntime struct {
	ID         string `json:"id"`
	DaemonID   string `json:"daemon_id"`
	Provider   string `json:"provider"`
	Visibility string `json:"visibility"`
}

// RuntimeAPI is the part of the Multica REST API the controller uses to find
// and configure the runtimes its worker registered.
type RuntimeAPI interface {
	// OwnRuntimes lists the token owner's runtimes in a workspace.
	OwnRuntimes(ctx context.Context, workspaceID string) ([]RegisteredRuntime, error)
	// SetVisibility sets a runtime's visibility ("private" or "public").
	SetVisibility(ctx context.Context, workspaceID, runtimeID, visibility string) error
}

// NewRuntimeAPI returns a RuntimeAPI authenticated with a Multica user token.
func NewRuntimeAPI(serverURL, token string) RuntimeAPI {
	return &httpRuntimeAPI{
		base:  strings.TrimRight(serverURL, "/"),
		token: token,
		hc:    &http.Client{Timeout: 30 * time.Second},
	}
}

type httpRuntimeAPI struct {
	base, token string
	hc          *http.Client
}

func (a *httpRuntimeAPI) OwnRuntimes(ctx context.Context, workspaceID string) ([]RegisteredRuntime, error) {
	var out []RegisteredRuntime
	return out, a.do(ctx, http.MethodGet, "/api/runtimes?owner=me", workspaceID, nil, &out)
}

func (a *httpRuntimeAPI) SetVisibility(ctx context.Context, workspaceID, runtimeID, visibility string) error {
	return a.do(ctx, http.MethodPatch, "/api/runtimes/"+url.PathEscape(runtimeID), workspaceID,
		map[string]string{"visibility": visibility}, nil)
}

// do sends one request. Errors never include response bodies, which may
// carry credentials.
func (a *httpRuntimeAPI) do(ctx context.Context, method, path, workspaceID string, body, out any) error {
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, a.base+path, r)
	if err != nil {
		return fmt.Errorf("multica %s %s: invalid request", method, path)
	}
	req.Header.Set("Authorization", "Bearer "+a.token)
	req.Header.Set("X-Workspace-ID", workspaceID)
	req.Header.Set("Content-Type", "application/json")
	resp, err := a.hc.Do(req)
	if err != nil {
		return fmt.Errorf("multica %s %s: %w", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("multica %s %s: HTTP %d", method, path, resp.StatusCode)
	}
	if out == nil {
		return nil
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 8<<20)).Decode(out); err != nil {
		return fmt.Errorf("multica %s %s: invalid response", method, path)
	}
	return nil
}

// Command mock-model serves a minimal OpenAI-compatible chat-completions
// endpoint on localhost inside the real-OpenCode integration actor. The mock
// is test-only scaffolding: the model is not what the suite exercises — the
// real OpenCode binary, server API, and event stream are.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"
)

const reply = "real OpenCode completed the turn via the mock model"

func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "listen address")
	flag.Parse()
	mux := http.NewServeMux()
	// The entrypoint health probe uses /healthz; keeping it on its own route
	// also keeps the probe out of the request log.
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ok\n")
	})
	mux.HandleFunc("/", handle)
	srv := &http.Server{
		Addr:              *addr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	log.Printf("mock model listening on %s", *addr)
	log.Fatal(srv.ListenAndServe())
}

func handle(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Stream bool   `json:"stream"`
		Model  string `json:"model"`
	}
	body, _ := io.ReadAll(io.LimitReader(r.Body, 4<<20))
	_ = json.Unmarshal(body, &req)
	log.Printf("mock model request: %s %s stream=%v model=%q body=%dB", r.Method, r.URL.Path, req.Stream, req.Model, len(body))
	if !req.Stream {
		writeJSON(w, map[string]any{
			"id":      "chatcmpl-mock",
			"object":  "chat.completion",
			"created": time.Now().Unix(),
			"model":   "mock-model",
			"choices": []any{map[string]any{
				"index":         0,
				"message":       map[string]any{"role": "assistant", "content": reply},
				"finish_reason": "stop",
			}},
		})
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "no flusher", http.StatusInternalServerError)
		return
	}
	chunk := func(delta map[string]any, finish string) {
		choice := map[string]any{"index": 0, "delta": delta, "finish_reason": finish}
		if finish == "" {
			choice["finish_reason"] = nil
		}
		body, _ := json.Marshal(map[string]any{
			"id": "chatcmpl-mock", "object": "chat.completion.chunk",
			"created": time.Now().Unix(), "model": "mock-model", "choices": []any{choice},
		})
		fmt.Fprintf(w, "data: %s\n\n", body)
		flusher.Flush()
	}
	chunk(map[string]any{"role": "assistant", "content": ""}, "")
	chunk(map[string]any{"content": reply}, "")
	chunk(map[string]any{}, "stop")
	fmt.Fprint(w, "data: [DONE]\n\n")
	flusher.Flush()
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

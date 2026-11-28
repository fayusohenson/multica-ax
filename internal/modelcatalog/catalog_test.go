package modelcatalog

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/config"
)

const testKey = "sk-test-SECRET-value"

type fakeSecrets struct {
	mu          sync.Mutex
	calls       int
	refs        []string
	value       string
	annotations map[string]string
	err         error
}

func (f *fakeSecrets) GetSecretWithAnnotations(_ context.Context, ns, name, key string) (string, map[string]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.refs = append(f.refs, ns+"/"+name+"/"+key)
	if f.err != nil {
		return "", nil, f.err
	}
	if f.value != "" {
		return f.value, f.annotations, nil
	}
	return testKey + "\n", f.annotations, nil
}

func (f *fakeSecrets) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func testTransport(srv *httptest.Server) http.RoundTripper {
	base := srv.Client().Transport.(*http.Transport).Clone()
	addr := srv.Listener.Addr().String()
	base.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, addr)
	}
	return base
}

type harness struct {
	cat     *Catalog
	secrets *fakeSecrets
	clock   *clock
	logs    *bytes.Buffer
	logMu   *sync.Mutex
}

type lockedWriter struct {
	mu  *sync.Mutex
	buf *bytes.Buffer
}

func (w lockedWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

func (h *harness) logged() string {
	h.logMu.Lock()
	defer h.logMu.Unlock()
	return h.logs.String()
}

func newHarness(t *testing.T, handler http.Handler, eps map[string]config.ModelEndpoint, opts ...func(*Catalog)) *harness {
	t.Helper()
	srv := httptest.NewTLSServer(handler)
	t.Cleanup(srv.Close)
	h := &harness{secrets: &fakeSecrets{}, clock: &clock{t: time.Unix(1_700_000_000, 0)}, logs: &bytes.Buffer{}, logMu: &sync.Mutex{}}
	h.cat = New(h.secrets, "creds", "", nil, slog.New(slog.NewTextHandler(lockedWriter{h.logMu, h.logs}, nil)))
	h.cat.now = h.clock.now
	h.cat.timeout = 2 * time.Second
	h.cat.client = newClient(testTransport(srv), h.cat.timeout)
	for _, o := range opts {
		o(h.cat)
	}
	h.cat.SetEndpoints(eps)
	return h
}

func withTTL(d time.Duration) func(*Catalog) { return func(c *Catalog) { c.ttl = d } }

func ids(models []config.EndpointModel) string {
	var s []string
	for _, m := range models {
		if m.Label != "" {
			s = append(s, m.ID+"="+m.Label)
		} else {
			s = append(s, m.ID)
		}
	}
	return strings.Join(s, ",")
}

func warmModels(t *testing.T, h *harness, name string) []config.EndpointModel {
	t.Helper()
	h.cat.Warm(context.Background())
	models, known := h.cat.Models(name)
	if !known {
		t.Fatalf("Models(%q) unknown after Warm; logs: %s", name, h.logged())
	}
	return models
}

func TestOpenAI(t *testing.T) {
	for _, typ := range []string{agentapi.EndpointOpenAIResponses, agentapi.EndpointOpenAIChat} {
		t.Run(typ, func(t *testing.T) {
			h := newHarness(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/v1/models" || r.Header.Get("Authorization") != "Bearer "+testKey {
					http.Error(w, "bad", http.StatusUnauthorized)
					return
				}
				_, _ = fmt.Fprint(w, `{"data":[{"id":"gpt-b"},{"id":"gpt-a"},{"id":"gpt-b"},{"id":""}]}`)
			}), map[string]config.ModelEndpoint{"oai": {Type: typ, BaseURL: "https://example.com/v1/"}})
			if got := ids(warmModels(t, h, "oai")); got != "gpt-b,gpt-a" {
				t.Fatalf("models = %q", got)
			}
			if got := h.secrets.refs; len(got) != 1 || got[0] != "creds/multica-endpoint-oai/api-key" {
				t.Fatalf("secret refs = %v", got)
			}
		})
	}
}

func TestAnthropicPagination(t *testing.T) {
	var pages atomic.Int32
	h := newHarness(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/models" || r.Header.Get("x-api-key") != testKey ||
			r.Header.Get("anthropic-version") != "2023-06-01" || r.URL.Query().Get("limit") != "1000" {
			http.Error(w, "bad", http.StatusBadRequest)
			return
		}
		pages.Add(1)
		switch r.URL.Query().Get("after_id") {
		case "":
			_, _ = fmt.Fprint(w, `{"data":[{"id":"claude-z","display_name":"Z"}],"has_more":true,"last_id":"claude-z"}`)
		case "claude-z":
			_, _ = fmt.Fprint(w, `{"data":[{"id":"claude-a","display_name":"A"}],"has_more":false,"last_id":"claude-a"}`)
		default:
			http.Error(w, "bad page", http.StatusBadRequest)
		}
	}), map[string]config.ModelEndpoint{"ant": {Type: agentapi.EndpointAnthropic, BaseURL: "https://example.com",
		Auth: config.EndpointAuth{SecretName: "custom", SecretKey: "k"}}})
	if got := ids(warmModels(t, h, "ant")); got != "claude-z=Z,claude-a=A" {
		t.Fatalf("models = %q", got)
	}
	if pages.Load() != 2 {
		t.Fatalf("pages = %d", pages.Load())
	}
	if got := h.secrets.refs[0]; got != "creds/custom/k" {
		t.Fatalf("secret ref = %q", got)
	}
}

func TestAnthropicPageCap(t *testing.T) {
	var pages atomic.Int32
	h := newHarness(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := pages.Add(1)
		_, _ = fmt.Fprintf(w, `{"data":[{"id":"m%d"}],"has_more":true,"last_id":"m%d"}`, n, n)
	}), map[string]config.ModelEndpoint{"ant": {Type: agentapi.EndpointAnthropic, BaseURL: "https://example.com"}})
	warmModels(t, h, "ant")
	if pages.Load() != maxPages {
		t.Fatalf("pages = %d, want %d", pages.Load(), maxPages)
	}
}

func TestGooglePaginationAndFilter(t *testing.T) {
	h := newHarness(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1beta/models" || r.Header.Get("x-goog-api-key") != testKey || r.URL.Query().Get("pageSize") != "1000" {
			http.Error(w, "bad", http.StatusBadRequest)
			return
		}
		switch r.URL.Query().Get("pageToken") {
		case "":
			_, _ = fmt.Fprint(w, `{"models":[
				{"name":"models/gemini-pro","displayName":"Gemini Pro","supportedGenerationMethods":["generateContent","countTokens"]},
				{"name":"models/embedding-001","supportedGenerationMethods":["embedContent"]}
			],"nextPageToken":"p2"}`)
		case "p2":
			_, _ = fmt.Fprint(w, `{"models":[{"name":"models/gemini-flash","displayName":"Flash","supportedGenerationMethods":["generateContent"]}]}`)
		default:
			http.Error(w, "bad page", http.StatusBadRequest)
		}
	}), map[string]config.ModelEndpoint{"goo": {Type: agentapi.EndpointGoogle, BaseURL: "https://example.com/v1beta"}})
	if got := ids(warmModels(t, h, "goo")); got != "gemini-pro=Gemini Pro,gemini-flash=Flash" {
		t.Fatalf("models = %q", got)
	}
}

func TestIncludeGlobs(t *testing.T) {
	h := newHarness(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprint(w, `{"data":[{"id":"gpt-5"},{"id":"gpt-5-mini"},{"id":"o3"},{"id":"whisper-1"}]}`)
	}), map[string]config.ModelEndpoint{"oai": {Type: agentapi.EndpointOpenAIChat, BaseURL: "https://example.com/v1", Include: []string{"gpt-*", "o?"}}})
	if got := ids(warmModels(t, h, "oai")); got != "gpt-5,gpt-5-mini,o3" {
		t.Fatalf("models = %q", got)
	}
}

func TestDropsDashLedIDs(t *testing.T) {
	h := newHarness(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprint(w, `{"data":[{"id":"--help"},{"id":"gpt-5"},{"id":"-m"}]}`)
	}), map[string]config.ModelEndpoint{"oai": {Type: agentapi.EndpointOpenAIChat, BaseURL: "https://example.com/v1"}})
	if got := ids(warmModels(t, h, "oai")); got != "gpt-5" {
		t.Fatalf("models = %q", got)
	}
}

func TestModelCap(t *testing.T) {
	h := newHarness(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		var b strings.Builder
		b.WriteString(`{"data":[`)
		for i := range maxModels + 50 {
			if i > 0 {
				b.WriteString(",")
			}
			fmt.Fprintf(&b, `{"id":"m%05d"}`, i)
		}
		b.WriteString(`]}`)
		_, _ = w.Write([]byte(b.String()))
	}), map[string]config.ModelEndpoint{"oai": {Type: agentapi.EndpointOpenAIChat, BaseURL: "https://example.com/v1"}})
	if got := len(warmModels(t, h, "oai")); got != maxModels {
		t.Fatalf("len = %d", got)
	}
}

func TestStaticNeverDiscovers(t *testing.T) {
	var hits atomic.Int32
	static := []config.EndpointModel{{ID: "b"}, {ID: "a", Label: "A"}}
	h := newHarness(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }),
		map[string]config.ModelEndpoint{"s": {Type: agentapi.EndpointOpenAIChat, Models: static}})
	h.cat.Warm(context.Background())
	models, known := h.cat.Models("s")
	if !known || ids(models) != "b,a=A" {
		t.Fatalf("Models = %v %v", models, known)
	}
	models[0].ID = "mutated"
	h.cat.Warm(context.Background())
	if again, _ := h.cat.Models("s"); again[0].ID != "b" {
		t.Fatal("Models returned an aliased slice")
	}
	if hits.Load() != 0 || h.secrets.count() != 0 {
		t.Fatalf("static endpoint contacted: hits=%d secret reads=%d", hits.Load(), h.secrets.count())
	}
	if _, known := h.cat.Models("missing"); known {
		t.Fatal("unknown endpoint reported known")
	}
}

func TestColdCacheNonBlockingAndSingleFlight(t *testing.T) {
	var hits atomic.Int32
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	h := newHarness(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		entered <- struct{}{}
		<-release
		_, _ = fmt.Fprint(w, `{"data":[{"id":"m1"}]}`)
	}), map[string]config.ModelEndpoint{"oai": {Type: agentapi.EndpointOpenAIChat, BaseURL: "https://example.com/v1"}})

	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			start := time.Now()
			if _, known := h.cat.Models("oai"); known {
				t.Error("cold cache reported known")
			}
			if time.Since(start) > 500*time.Millisecond {
				t.Error("Models blocked")
			}
		})
	}
	wg.Wait()
	<-entered
	close(release)
	h.cat.Warm(context.Background())
	if models, known := h.cat.Models("oai"); !known || ids(models) != "m1" {
		t.Fatalf("Models = %v %v", models, known)
	}
	if hits.Load() != 1 {
		t.Fatalf("hits = %d, want 1", hits.Load())
	}
}

func TestTTLRefresh(t *testing.T) {
	var gen atomic.Int32
	h := newHarness(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprintf(w, `{"data":[{"id":"gen%d"}]}`, gen.Add(1))
	}), map[string]config.ModelEndpoint{"oai": {Type: agentapi.EndpointOpenAIChat, BaseURL: "https://example.com/v1"}}, withTTL(time.Minute))
	if got := ids(warmModels(t, h, "oai")); got != "gen1" {
		t.Fatalf("models = %q", got)
	}
	h.clock.advance(30 * time.Second)
	h.cat.Models("oai")
	h.cat.Warm(context.Background()) // explicit refresh
	if got := ids(warmModels(t, h, "oai")); got != "gen3" {
		t.Fatalf("after Warm models = %q", got)
	}
	n := gen.Load()
	h.clock.advance(30 * time.Second)
	if m, _ := h.cat.Models("oai"); ids(m) != "gen3" {
		t.Fatalf("fresh Models = %q", ids(m))
	}
	waitIdle(h.cat)
	if gen.Load() != n {
		t.Fatal("fresh cache refreshed")
	}
	h.clock.advance(time.Minute)
	if m, known := h.cat.Models("oai"); !known || ids(m) != "gen3" {
		t.Fatalf("stale Models = %q %v, want the cached list", ids(m), known)
	}
	waitIdle(h.cat)
	if m, _ := h.cat.Models("oai"); ids(m) != fmt.Sprintf("gen%d", n+1) {
		t.Fatalf("after TTL models = %q", ids(m))
	}
}

func waitIdle(c *Catalog) {
	for {
		c.mu.Lock()
		var done chan struct{}
		for _, e := range c.entries {
			if e.inflight != nil {
				done = e.inflight
				break
			}
		}
		c.mu.Unlock()
		if done == nil {
			return
		}
		<-done
	}
}

func TestLastGoodOnFailure(t *testing.T) {
	var fail atomic.Bool
	h := newHarness(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if fail.Load() {
			http.Error(w, "boom "+r.Header.Get("Authorization"), http.StatusInternalServerError)
			return
		}
		_, _ = fmt.Fprint(w, `{"data":[{"id":"m1"}]}`)
	}), map[string]config.ModelEndpoint{"oai": {Type: agentapi.EndpointOpenAIChat, BaseURL: "https://example.com/v1"}}, withTTL(time.Minute))
	warmModels(t, h, "oai")
	fail.Store(true)
	for range 3 {
		h.clock.advance(2 * time.Minute)
		h.cat.Warm(context.Background())
		if m, known := h.cat.Models("oai"); !known || ids(m) != "m1" {
			t.Fatalf("Models = %q %v, want last good", ids(m), known)
		}
		waitIdle(h.cat)
	}
	logs := h.logged()
	if n := strings.Count(logs, "model discovery failed"); n == 0 || n > 6 {
		t.Fatalf("warn count = %d: %s", n, logs)
	}
	if !strings.Contains(logs, "status 500") || !strings.Contains(logs, "example.com/v1/models") {
		t.Fatalf("log lacks host/path/status: %s", logs)
	}
	if strings.Contains(logs, "SECRET") || strings.Contains(logs, "boom") {
		t.Fatalf("log leaks secret or body: %s", logs)
	}
}

func TestWarnRateLimited(t *testing.T) {
	h := newHarness(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}), map[string]config.ModelEndpoint{"oai": {Type: agentapi.EndpointOpenAIChat, BaseURL: "https://example.com/v1"}}, withTTL(time.Hour))
	for range 5 {
		h.cat.Warm(context.Background())
		h.clock.advance(time.Minute)
	}
	if n := strings.Count(h.logged(), "model discovery failed"); n != 1 {
		t.Fatalf("warn count = %d", n)
	}
	h.clock.advance(time.Hour)
	h.cat.Warm(context.Background())
	if n := strings.Count(h.logged(), "model discovery failed"); n != 2 {
		t.Fatalf("warn count after TTL = %d", n)
	}
}

func TestSetEndpoints(t *testing.T) {
	var hits atomic.Int32
	h := newHarness(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		_, _ = fmt.Fprint(w, `{"data":[{"id":"a1"},{"id":"b1"}]}`)
	}), map[string]config.ModelEndpoint{
		"a": {Type: agentapi.EndpointOpenAIChat, BaseURL: "https://example.com/v1"},
		"b": {Type: agentapi.EndpointOpenAIChat, BaseURL: "https://example.com/v1"},
	})
	h.cat.Warm(context.Background())
	if hits.Load() != 2 {
		t.Fatalf("hits = %d", hits.Load())
	}
	h.cat.SetEndpoints(map[string]config.ModelEndpoint{
		"a": {Type: agentapi.EndpointOpenAIChat, BaseURL: "https://example.com/v1"},
		"b": {Type: agentapi.EndpointOpenAIChat, BaseURL: "https://example.com/v1", Include: []string{"b*"}},
	})
	if m, known := h.cat.Models("a"); !known || ids(m) != "a1,b1" {
		t.Fatalf("unchanged endpoint lost its cache: %q %v", ids(m), known)
	}
	if _, known := h.cat.Models("b"); known {
		t.Fatal("changed endpoint kept its cache")
	}
	waitIdle(h.cat)
	if m, _ := h.cat.Models("b"); ids(m) != "b1" {
		t.Fatalf("changed endpoint models = %q", ids(m))
	}
	h.cat.SetEndpoints(map[string]config.ModelEndpoint{"b": {Type: agentapi.EndpointOpenAIChat, BaseURL: "https://example.com/v1", Include: []string{"b*"}}})
	if _, known := h.cat.Models("a"); known {
		t.Fatal("removed endpoint still known")
	}
}

func TestSetEndpointsDiscardsInflight(t *testing.T) {
	release := make(chan struct{})
	h := newHarness(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		<-release
		_, _ = fmt.Fprint(w, `{"data":[{"id":"old"}]}`)
	}), map[string]config.ModelEndpoint{"a": {Type: agentapi.EndpointOpenAIChat, BaseURL: "https://example.com/v1"}})
	h.cat.Models("a")
	h.cat.SetEndpoints(map[string]config.ModelEndpoint{"a": {Type: agentapi.EndpointOpenAIChat, BaseURL: "https://example.com/v1", Include: []string{"x*"}}})
	close(release)
	h.cat.Warm(context.Background())
	if m, known := h.cat.Models("a"); !known || len(m) != 0 {
		t.Fatalf("Models = %q %v, want the new entry's empty list", ids(m), known)
	}
}

func discoverErr(t *testing.T, handler http.HandlerFunc) string {
	t.Helper()
	h := newHarness(t, handler, nil)
	_, err := h.cat.discover(context.Background(), "oai", config.ModelEndpoint{Type: agentapi.EndpointOpenAIChat, BaseURL: "https://example.com/v1"})
	if err == nil {
		t.Fatal("discover succeeded")
	}
	if strings.Contains(err.Error(), "SECRET") || strings.Contains(err.Error(), "leak") {
		t.Fatalf("error leaks: %v", err)
	}
	return err.Error()
}

func TestOversizeBody(t *testing.T) {
	msg := discoverErr(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"data":[{"id":"`))
		_, _ = w.Write(bytes.Repeat([]byte("a"), maxBody))
		_, _ = w.Write([]byte(`"}]}`))
	})
	if !strings.Contains(msg, "exceeds") {
		t.Fatalf("err = %s", msg)
	}
}

func TestRedirectRefused(t *testing.T) {
	msg := discoverErr(t, func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "https://example.com/other?leak=1", http.StatusFound)
	})
	if !strings.Contains(msg, errRedirect.Error()) || strings.Contains(msg, "other") {
		t.Fatalf("err = %s", msg)
	}
}

func TestErrorsNeverCarrySecret(t *testing.T) {
	for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound} {
		msg := discoverErr(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-Echo", r.Header.Get("Authorization"))
			w.WriteHeader(status)
			_, _ = fmt.Fprintf(w, "leak %s", r.Header.Get("Authorization"))
		})
		if want := fmt.Sprintf(`endpoint "oai": GET https://example.com/v1/models: status %d`, status); msg != want {
			t.Fatalf("err = %q, want %q", msg, want)
		}
	}
	discoverErr(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = fmt.Fprint(w, "not json "+testKey) })
}

func TestSecretErrors(t *testing.T) {
	h := newHarness(t, http.NotFoundHandler(), nil)
	h.secrets.err = errors.New("kube: not found")
	ep := config.ModelEndpoint{Type: agentapi.EndpointOpenAIChat, BaseURL: "https://example.com/v1"}
	if _, err := h.cat.discover(context.Background(), "oai", ep); err == nil || !strings.Contains(err.Error(), "read API key") {
		t.Fatalf("err = %v", err)
	}
	h.secrets.err = nil
	h.secrets.value = "sk-SECRET\r\nX-Injected: 1"
	_, err := h.cat.discover(context.Background(), "oai", ep)
	if err == nil || strings.Contains(err.Error(), "SECRET") {
		t.Fatalf("err = %v", err)
	}
}

// Discovery checks the base URL as config load does, before reading the key.
func TestDiscoverChecksBaseURL(t *testing.T) {
	h := newHarness(t, http.NotFoundHandler(), nil)
	for _, base := range []string{"http://example.com/v1", "https://models.svc.cluster.local/v1", "https://example.com/v1#x"} {
		_, err := h.cat.discover(context.Background(), "x", config.ModelEndpoint{Type: agentapi.EndpointOpenAIChat, BaseURL: base})
		if err == nil || h.secrets.count() != 0 {
			t.Fatalf("base URL %q: err=%v secret reads=%d", base, err, h.secrets.count())
		}
	}
}

func TestPublicAddr(t *testing.T) {
	denied := []string{
		"127.0.0.1", "::1", "10.1.2.3", "172.16.0.1", "192.168.1.1", "100.64.0.1", "100.127.255.255",
		"169.254.169.254", "fe80::1", "fc00::1", "fd12::1", "224.0.0.1", "ff02::1", "0.0.0.0", "::",
		"::ffff:127.0.0.1", "::ffff:10.0.0.1", "::ffff:169.254.169.254", "255.255.255.255", "240.0.0.1",
		"64:ff9b::a00:1", "2002:a00:1::1", "198.18.0.1",
	}
	for _, s := range denied {
		if publicAddr(netip.MustParseAddr(s)) {
			t.Errorf("%s allowed", s)
		}
	}
	for _, s := range []string{"8.8.8.8", "1.1.1.1", "2606:4700::1111", "::ffff:8.8.8.8"} {
		if !publicAddr(netip.MustParseAddr(s)) {
			t.Errorf("%s denied", s)
		}
	}
}

func TestGuardedTransportRefusesLoopback(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
	defer srv.Close()
	client := &http.Client{Transport: guardedTransport(), Timeout: 2 * time.Second}
	for _, u := range []string{srv.URL, strings.Replace(srv.URL, "127.0.0.1", "localhost", 1)} {
		resp, err := client.Get(u)
		if err == nil {
			_ = resp.Body.Close()
			t.Fatalf("GET %s succeeded", u)
		}
		if !strings.Contains(err.Error(), "not public") {
			t.Fatalf("GET %s: %v", u, err)
		}
	}
	if hits.Load() != 0 {
		t.Fatal("loopback server was reached")
	}
	if guardedTransport().Proxy != nil {
		t.Fatal("transport uses a proxy")
	}
}

func TestDefaultCatalogUsesGuard(t *testing.T) {
	srv := httptest.NewTLSServer(http.NotFoundHandler())
	defer srv.Close()
	c := New(&fakeSecrets{}, "creds", "", nil, slog.Default())
	resp, err := c.client.Get(srv.URL)
	if err == nil {
		_ = resp.Body.Close()
		t.Fatal("default client reached a loopback server")
	}
	if !strings.Contains(err.Error(), "not public") {
		t.Fatalf("err = %v", err)
	}
}

// Wait blocks on a cold endpoint's discovery; a failure becomes its sanitized Err.
func TestWaitAndErr(t *testing.T) {
	var fail atomic.Bool
	release := make(chan struct{})
	h := newHarness(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		<-release
		if fail.Load() {
			http.Error(w, "boom", http.StatusUnauthorized)
			return
		}
		_, _ = fmt.Fprint(w, `{"data":[{"id":"m1"}]}`)
	}), map[string]config.ModelEndpoint{"oai": {Type: agentapi.EndpointOpenAIChat, BaseURL: "https://example.com/v1"}})

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, known := h.cat.Wait(ctx, "oai"); known {
		t.Fatal("known before discovery ended")
	}
	close(release)
	if models, known := h.cat.Wait(context.Background(), "oai"); !known || ids(models) != "m1" {
		t.Fatalf("Wait = %q %v", ids(models), known)
	}
	if e := h.cat.Err("oai"); e != "" {
		t.Fatalf("Err = %q after a success", e)
	}

	fail.Store(true)
	h.cat.SetEndpoints(map[string]config.ModelEndpoint{"oai": {Type: agentapi.EndpointOpenAIChat, BaseURL: "https://example.com/v1/"}})
	if _, known := h.cat.Wait(context.Background(), "oai"); known {
		t.Fatal("a failed discovery reported known")
	}
	if e := h.cat.Err("oai"); !strings.Contains(e, "status 401") || strings.Contains(e, "SECRET") {
		t.Fatalf("Err = %q", e)
	}
	start := time.Now()
	h.cat.Wait(context.Background(), "oai")
	if time.Since(start) > time.Second {
		t.Fatal("Wait waited out the retry delay")
	}
}

// With a bridge namespace, a key needs its Secret to opt in to it and the host.
func TestBridgeNamespaceGate(t *testing.T) {
	var hits atomic.Int32
	h := newHarness(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		_, _ = fmt.Fprint(w, `{"data":[{"id":"m1"}]}`)
	}), nil, func(c *Catalog) { c.bridgeNS = "team-a" })
	ep := config.ModelEndpoint{Type: agentapi.EndpointOpenAIChat, BaseURL: "https://example.com/v1"}
	for _, ann := range []map[string]string{
		nil,
		{"multica-ax.dev/allowed-namespaces": "team-a"},
		{"multica-ax.dev/allowed-namespaces": "team-b", "multica-ax.dev/allowed-hosts": "*"},
		{"multica-ax.dev/allowed-namespaces": "*", "multica-ax.dev/allowed-hosts": "other.example.com"},
	} {
		h.secrets.annotations = ann
		if _, err := h.cat.discover(context.Background(), "oai", ep); err == nil || !strings.Contains(err.Error(), "does not allow namespace") {
			t.Fatalf("annotations %v: err = %v", ann, err)
		}
	}
	if hits.Load() != 0 {
		t.Fatal("a refused key reached the provider")
	}
	h.secrets.annotations = map[string]string{"multica-ax.dev/allowed-namespaces": "team-a", "multica-ax.dev/allowed-hosts": "Example.com"}
	if _, err := h.cat.discover(context.Background(), "oai", ep); err != nil {
		t.Fatal(err)
	}
}

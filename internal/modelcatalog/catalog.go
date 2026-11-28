// Package modelcatalog serves each model endpoint's static models list, or
// the models discovered from the provider's list API, cached with a TTL.
package modelcatalog

import (
	"context"
	"log/slog"
	"maps"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/fayusohenson/multica-ax/internal/config"
)

// SecretReader reads one key of a Kubernetes Secret and its annotations.
type SecretReader interface {
	GetSecretWithAnnotations(ctx context.Context, ns, name, key string) (string, map[string]string, error)
}

const (
	defaultTTL     = 10 * time.Minute
	defaultTimeout = 4 * time.Second
	maxRetryDelay  = 30 * time.Second
)

// Catalog caches each endpoint's model list. It is safe for concurrent use.
type Catalog struct {
	secrets   SecretReader
	namespace string
	// bridgeNS, set for a shared credential namespace, gates endpoint keys
	// by kube.SecretAllows.
	bridgeNS string
	ttl      time.Duration
	timeout  time.Duration
	now      func() time.Time
	logger   *slog.Logger
	client   *http.Client

	mu      sync.Mutex
	entries map[string]*entry
}

type entry struct {
	ep       config.ModelEndpoint
	models   []config.EndpointModel
	have     bool
	err      string        // last discovery failure, sanitized; "" after a success
	next     time.Time     // earliest next refresh
	inflight chan struct{} // closed when the running refresh ends
	warned   time.Time
}

// New returns a Catalog of eps reading endpoint keys from namespace, through
// the SSRF-guarded transport.
func New(secrets SecretReader, namespace, bridgeNS string, eps map[string]config.ModelEndpoint, logger *slog.Logger) *Catalog {
	c := &Catalog{
		secrets:   secrets,
		namespace: namespace,
		bridgeNS:  bridgeNS,
		ttl:       defaultTTL,
		timeout:   defaultTimeout,
		now:       time.Now,
		logger:    logger,
		client:    newClient(guardedTransport(), defaultTimeout),
		entries:   map[string]*entry{},
	}
	c.SetEndpoints(eps)
	return c
}

func newClient(transport http.RoundTripper, timeout time.Duration) *http.Client {
	return &http.Client{
		Transport:     transport,
		Timeout:       timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return errRedirect },
	}
}

// SetEndpoints replaces the endpoint set, keeping caches of unchanged endpoints.
func (c *Catalog) SetEndpoints(eps map[string]config.ModelEndpoint) {
	c.mu.Lock()
	defer c.mu.Unlock()
	next := make(map[string]*entry, len(eps))
	for name, ep := range eps {
		if old, ok := c.entries[name]; ok && reflect.DeepEqual(old.ep, ep) {
			next[name] = old
			continue
		}
		next[name] = &entry{ep: ep}
	}
	c.entries = next
}

// Models returns the static or last discovered list without blocking; a
// missing or stale list starts a background refresh.
func (c *Catalog) Models(endpoint string) (models []config.EndpointModel, known bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[endpoint]
	if !ok {
		return nil, false
	}
	if len(e.ep.Models) > 0 {
		return slices.Clone(e.ep.Models), true
	}
	c.startDue(endpoint, e)
	return slices.Clone(e.models), e.have
}

// Wait is Models, but waits until ctx ends for a list-less endpoint's refresh.
// It does not wait out a retry delay.
func (c *Catalog) Wait(ctx context.Context, endpoint string) (models []config.EndpointModel, known bool) {
	c.mu.Lock()
	e, ok := c.entries[endpoint]
	if !ok {
		c.mu.Unlock()
		return nil, false
	}
	if len(e.ep.Models) > 0 {
		c.mu.Unlock()
		return slices.Clone(e.ep.Models), true
	}
	c.startDue(endpoint, e)
	done := e.inflight
	if e.have || done == nil {
		defer c.mu.Unlock()
		return slices.Clone(e.models), e.have
	}
	c.mu.Unlock()
	select {
	case <-done:
	case <-ctx.Done():
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(e.models), e.have
}

// Err is the endpoint's last discovery failure, sanitized; "" if none.
func (c *Catalog) Err(endpoint string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries[endpoint]; ok {
		return e.err
	}
	return ""
}

// startDue refreshes a missing or stale list in the background; c.mu must be held.
func (c *Catalog) startDue(name string, e *entry) {
	if len(e.ep.Models) > 0 || e.inflight != nil || c.now().Before(e.next) {
		return
	}
	done := c.start(e)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
		defer cancel()
		c.refresh(ctx, name, e, done)
	}()
}

// Warm refreshes every discovered endpoint and waits for all refreshes to end.
func (c *Catalog) Warm(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	var wg sync.WaitGroup
	c.mu.Lock()
	for _, name := range slices.Sorted(maps.Keys(c.entries)) {
		e := c.entries[name]
		if len(e.ep.Models) > 0 {
			continue
		}
		if done := e.inflight; done != nil {
			wg.Go(func() {
				select {
				case <-done:
				case <-ctx.Done():
				}
			})
			continue
		}
		done := c.start(e)
		wg.Go(func() { c.refresh(ctx, name, e, done) })
	}
	c.mu.Unlock()
	wg.Wait()
}

// start marks e refreshing; c.mu must be held.
func (c *Catalog) start(e *entry) chan struct{} {
	e.inflight = make(chan struct{})
	return e.inflight
}

func (c *Catalog) refresh(ctx context.Context, name string, e *entry, done chan struct{}) {
	models, err := c.discover(ctx, name, e.ep)
	c.mu.Lock()
	defer c.mu.Unlock()
	defer close(done)
	e.inflight = nil
	if c.entries[name] != e {
		return
	}
	now := c.now()
	if err != nil {
		e.err = sanitizeErr(err)
		e.next = now.Add(min(c.ttl, maxRetryDelay))
		if e.warned.IsZero() || now.Sub(e.warned) >= c.ttl {
			e.warned = now
			c.logger.Warn("model discovery failed; keeping the last model list",
				"endpoint", name, "cached", len(e.models), "error", err.Error())
		}
		return
	}
	e.models, e.have, e.err = models, true, ""
	e.next = now.Add(c.ttl)
}

const maxErrLen = 300

// sanitizeErr flattens err to one printable, capped line.
func sanitizeErr(err error) string {
	msg := strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, err.Error())
	if len(msg) > maxErrLen {
		msg = strings.ToValidUTF8(msg[:maxErrLen], "") + "…"
	}
	return msg
}

// Package substratetest provides the in-memory substrate.Client test double
// used by the orchestrator's and this package's tests. It lives in its own
// package so it never compiles into the shipped binary.
package substratetest

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/fayusohenson/multica-substrate/internal/substrate"
)

// Missing-actor semantics mirror substrate: mutating methods return
// substrate.ErrNotFound (except the idempotent DeleteActor); reads report
// State == substrate.StateNotFound.

// FakeClient is an in-memory Client for orchestration tests. It is safe for
// concurrent use: an internal mutex serializes every operation. Construct it
// with New().
type FakeClient struct {
	mu sync.Mutex

	// State maps actor name to its current lifecycle state, defaulting to
	// substrate.StateNotFound when absent.
	State map[string]string

	// Worker maps actor name to an assigned worker IP (optional fake detail).
	Worker map[string]string

	// Templates records the TemplateSpecs this fake has ensured, keyed by name.
	Templates map[string]substrate.TemplateSpec

	// Policies records the egress rules this fake has ensured, keyed by actor.
	Policies map[string][]substrate.EgressRule

	// Atespaces records the Atespaces this fake has ensured.
	Atespaces map[string]bool

	// Errors, when set for a method name, is returned verbatim from that method
	// without changing state. Keys are e.g. "ResumeActor", "SuspendActor", etc.
	Errors map[string]error

	// Calls counts the invocations of each method name, for memoization
	// assertions.
	Calls map[string]int

	// ResumeLatency, when non-zero, is honored by ResumeActor before it returns.
	// The mutex is released while sleeping so other actors can proceed.
	ResumeLatency time.Duration
}

// New returns a new empty in-memory Client.
func New() *FakeClient {
	return &FakeClient{
		State:     map[string]string{},
		Worker:    map[string]string{},
		Templates: map[string]substrate.TemplateSpec{},
		Policies:  map[string][]substrate.EgressRule{},
		Atespaces: map[string]bool{},
		Errors:    map[string]error{},
		Calls:     map[string]int{},
	}
}

// CallsOf reports how often the named method was invoked.
func (f *FakeClient) CallsOf(name string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.Calls[name]
}

func (f *FakeClient) method(name string) error {
	f.Calls[name]++
	if err, ok := f.Errors[name]; ok {
		return err
	}
	return nil
}

// EnsureAtespace records the atespace as present; a blank name is an error.
func (f *FakeClient) EnsureAtespace(_ context.Context, atespace string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.method("EnsureAtespace"); err != nil {
		return err
	}
	if strings.TrimSpace(atespace) == "" {
		return errors.New("substrate: EnsureAtespace: empty atespace name")
	}
	f.Atespaces[atespace] = true
	return nil
}

// EnsureTemplate validates the digest (ErrTemplateDrift on a malformed image
// reference) and stores/overwrites the spec; it does not report drift against
// a previously stored spec.
func (f *FakeClient) EnsureTemplate(_ context.Context, spec substrate.TemplateSpec) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.method("EnsureTemplate"); err != nil {
		return err
	}
	if !substrate.ValidDigest(spec.Image) {
		return &substrate.ErrTemplateDrift{Name: spec.Name, Fields: []string{"image digest"}}
	}
	f.Templates[spec.Name] = spec
	return nil
}

// WaitForTemplateReady reports ready for any template the fake holds and
// ErrNotFound for an absent one; fake templates never need a compile wait.
// Errors["WaitForTemplateReady"] is honored like every other method.
func (f *FakeClient) WaitForTemplateReady(_ context.Context, name string, _ time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.Calls["WaitForTemplateReady"]++
	if err, ok := f.Errors["WaitForTemplateReady"]; ok {
		return err
	}
	if _, ok := f.Templates[name]; !ok {
		return fmt.Errorf("substrate: template %q not found: %w", name, substrate.ErrNotFound)
	}
	return nil
}

// CheckTemplate reports drift or absence without writing; it mirrors the
// adapter's semantics, including wrapped substrate.ErrNotFound when absent.
func (f *FakeClient) CheckTemplate(_ context.Context, spec substrate.TemplateSpec) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.method("CheckTemplate"); err != nil {
		return err
	}
	existing, ok := f.Templates[spec.Name]
	if !ok {
		return fmt.Errorf("substrate: CheckTemplate %q: %w", spec.Name, substrate.ErrNotFound)
	}
	if !reflect.DeepEqual(existing, spec) {
		return &substrate.ErrTemplateDrift{Name: spec.Name, Fields: []string{"spec"}}
	}
	return nil
}

// EnsureEgressPolicy stores the rules; an empty slice is an error, matching
// the adapter (deny-all is the absence of a policy).
func (f *FakeClient) EnsureEgressPolicy(_ context.Context, actorName string, rules []substrate.EgressRule) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.method("EnsureEgressPolicy"); err != nil {
		return err
	}
	if len(rules) == 0 {
		return errors.New("substrate: EnsureEgressPolicy: empty rules (deny-all is the absence of policy)")
	}
	f.Policies[actorName] = append([]substrate.EgressRule(nil), rules...)
	return nil
}

// HasEgressPolicy reports whether a policy has been ensured for the actor.
func (f *FakeClient) HasEgressPolicy(_ context.Context, actorName string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.method("HasEgressPolicy"); err != nil {
		return false, err
	}
	_, ok := f.Policies[actorName]
	return ok, nil
}

// CreateActor marks the actor SUSPENDED, as a fresh actor is before resume.
func (f *FakeClient) CreateActor(_ context.Context, actorName, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.method("CreateActor"); err != nil {
		return err
	}
	f.State[actorName] = "SUSPENDED"
	return nil
}

// ResumeActor marks the actor RUNNING with a worker IP; a missing actor
// reports StateNotFound with a nil error. ResumeLatency is honored under ctx.
func (f *FakeClient) ResumeActor(ctx context.Context, actorName string) (substrate.ActorState, error) {
	f.mu.Lock()
	if err := f.method("ResumeActor"); err != nil {
		f.mu.Unlock()
		return substrate.ActorState{}, err
	}
	if f.State[actorName] == "" {
		f.mu.Unlock()
		return substrate.ActorState{State: substrate.StateNotFound}, nil
	}
	latency := f.ResumeLatency
	f.mu.Unlock()

	if latency > 0 {
		select {
		case <-ctx.Done():
			return substrate.ActorState{}, ctx.Err()
		case <-time.After(latency):
		}
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	f.Worker[actorName] = "10.0.0.1"
	f.State[actorName] = "RUNNING"
	return substrate.ActorState{State: "RUNNING", Worker: "10.0.0.1"}, nil
}

// ActorState returns the recorded state; absent actors report StateNotFound
// with a nil error.
func (f *FakeClient) ActorState(_ context.Context, actorName string) (substrate.ActorState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.method("ActorState"); err != nil {
		return substrate.ActorState{}, err
	}
	if f.State[actorName] == "" {
		return substrate.ActorState{State: substrate.StateNotFound}, nil
	}
	return substrate.ActorState{State: f.State[actorName], Worker: f.Worker[actorName]}, nil
}

// SuspendActor marks the actor SUSPENDED; a missing actor is ErrNotFound.
func (f *FakeClient) SuspendActor(_ context.Context, actorName string, _ bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.method("SuspendActor"); err != nil {
		return err
	}
	if f.State[actorName] == "" {
		return substrate.ErrNotFound
	}
	f.State[actorName] = "SUSPENDED"
	return nil
}

// RevertActor is a no-op state change for a recorded actor; missing actors
// are ErrNotFound.
func (f *FakeClient) RevertActor(_ context.Context, actorName string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.method("RevertActor"); err != nil {
		return err
	}
	if f.State[actorName] == "" {
		return substrate.ErrNotFound
	}
	f.State[actorName] = "SUSPENDED"
	return nil
}

// DeleteActor drops the actor's state and worker assignment; a missing actor
// is idempotent success (nil), and egress policies are left untouched.
func (f *FakeClient) DeleteActor(_ context.Context, actorName string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.method("DeleteActor"); err != nil {
		return err
	}
	delete(f.State, actorName)
	delete(f.Worker, actorName)
	return nil
}

// ensure FakeClient satisfies Client.
var _ substrate.Client = (*FakeClient)(nil)

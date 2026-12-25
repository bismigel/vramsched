// Package driver defines the lifecycle driver contract for inference engines
// and provides the mock driver used in tests and local development.
package driver

import (
	"context"
	"errors"
	"fmt"
)

// State is the lifecycle state of a model's backing engine.
type State string

const (
	// StateUnloaded means no engine process or weights are resident.
	StateUnloaded State = "Unloaded"
	// StateStarting means the engine is waking, loading, or spawning.
	StateStarting State = "Starting"
	// StateActive means the engine is ready to serve requests.
	StateActive State = "Active"
	// StateSleepingL1 means the engine is asleep with weights offloaded to host RAM.
	StateSleepingL1 State = "SleepingL1"
	// StateSleepingL2 means the engine is asleep with weights discarded from GPU and host RAM.
	StateSleepingL2 State = "SleepingL2"
	// StateStopping means the engine is shutting down.
	StateStopping State = "Stopping"
)

// Valid reports whether s is one of the defined lifecycle states.
func (s State) Valid() bool {
	switch s {
	case StateUnloaded, StateStarting, StateActive, StateSleepingL1, StateSleepingL2, StateStopping:
		return true
	default:
		return false
	}
}

// String returns the state name.
func (s State) String() string { return string(s) }

// ErrInvalidTransition is returned when an operation is not allowed from the
// driver's current state.
var ErrInvalidTransition = errors.New("driver: invalid state transition")

// ErrUnsupportedTarget is returned when Release is asked to transition to a
// state that is not a valid resting/sleep target.
var ErrUnsupportedTarget = errors.New("driver: unsupported release target")

// EngineDriver is the lifecycle contract implemented by every inference engine
// adapter. Implementations must make State safe to call concurrently with
// Acquire/Release; callers are responsible for serializing lifecycle
// operations per model and for reference counting in-flight requests.
type EngineDriver interface {
	// ID returns the stable model identifier served by this driver.
	ID() string

	// State reports the engine's current lifecycle state. It must not block on
	// an in-progress wake/sleep delay.
	State(ctx context.Context) (State, error)

	// Acquire brings the engine to Active, respecting ctx while waiting for
	// startup/wakeup, and returns the HTTP base URL to forward requests to.
	// Calling Acquire on an Active engine is a no-op that returns its endpoint.
	Acquire(ctx context.Context) (endpoint string, err error)

	// Release moves the engine from Active (or a deeper sleep level) to a
	// resting target: SleepingL1, SleepingL2, or Unloaded. Calling Release with
	// the engine's current target is a no-op.
	Release(ctx context.Context, target State) error

	// VRAMRequiredMB is the GPU memory the engine needs while Active.
	VRAMRequiredMB() int64

	// HostRAMRequiredMB is the host RAM retained while SleepingL1.
	HostRAMRequiredMB() int64

	// IsPinned reports whether the engine is permanently resident and must never
	// be slept, stopped, or evicted.
	IsPinned() bool
}

// IsRestingState reports whether s is a valid target for Release.
func IsRestingState(s State) bool {
	return s == StateSleepingL1 || s == StateSleepingL2 || s == StateUnloaded
}

// SupportsState reports whether d can release to target. Drivers may implement
// SupportsState(State) bool to restrict targets (for example, process drivers
// only support Unloaded). If unimplemented, SleepingL1, SleepingL2, and
// Unloaded are assumed to be supported.
func SupportsState(d EngineDriver, target State) bool {
	type stateSupporter interface {
		SupportsState(State) bool
	}
	if s, ok := d.(stateSupporter); ok {
		return s.SupportsState(target)
	}
	return IsRestingState(target)
}

func invalidTransition(op string, from, to State) error {
	return fmt.Errorf("%w: %s from %s to %s", ErrInvalidTransition, op, from, to)
}

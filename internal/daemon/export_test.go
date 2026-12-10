package daemon

import (
	"time"

	"github.com/bmcreations/gh-run-tap/internal/sysexec"
)

// Hooks replace the clock-driven and OS-facing parts of a daemon in tests.
type Hooks struct {
	// UID is the owner a state file must have.
	UID *int
	// Write replaces the state file write.
	Write func(path string, b []byte) error
	// Tick drives the flush loop in place of a FlushEvery ticker.
	Tick <-chan time.Time
	// AfterTick runs after the flush loop handled a tick.
	AfterTick func()
	// Step replaces StepTimeout.
	Step time.Duration
	// Runner replaces sysexec.Exec for gh calls.
	Runner sysexec.Runner
	// PollTick drives the reconciler in place of its Interval ticker.
	PollTick <-chan time.Time
	// AfterPoll runs after each reconcile cycle.
	AfterPoll func()
}

// WithHooks returns cfg with h applied.
func WithHooks(cfg Config, h Hooks) Config {
	cfg.hooks = hooks{uid: h.UID, write: h.Write, tick: h.Tick, afterTick: h.AfterTick, step: h.Step,
		runner: h.Runner, pollTick: h.PollTick, afterPoll: h.AfterPoll}
	return cfg
}

// WriteState is the production state file write.
var WriteState = writeState

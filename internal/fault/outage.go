package fault

import (
	"context"
	"fmt"
	"time"
)

// sinkOutage takes the store offline for a fixed period while the emitter
// keeps writing.
//
// What it provokes: the collector's buffer fills, and what happens next is the
// whole question. A collector configured to block applies backpressure and
// loses nothing. One configured to drop on overflow loses silently and, in the
// cases this project exists to find, does not count what it dropped.
//
// What it must not be read as: proof that the collector is at fault. An outage
// long enough to overflow any buffer will lose data from any collector, which
// is why Result records the duration and the report quotes it beside the loss.
type sinkOutage struct{ base }

func (s *sinkOutage) Fire(ctx context.Context, target Target) (Result, error) {
	if target == nil {
		return Result{}, ErrNotArmed
	}
	ctrl, ok := target.(SinkController)
	if !ok {
		return Result{}, fmt.Errorf("%w: sinkoutage needs a target implementing SinkController, "+
			"and this one only knows how to rotate; arming it against the emitter alone would "+
			"produce a clean run that looks like a survived outage", ErrControlUnavailable)
	}
	if !s.claim() {
		return Result{}, ErrAlreadyRun
	}

	res := Result{Kind: SinkOutage, FiredAt: s.firesAt, StartedAt: time.Now()}
	if err := ctrl.PauseSink(ctx, s.params.Duration); err != nil {
		res.FinishedAt = time.Now()
		return res, fmt.Errorf("fault: pausing the sink for %s: %w", s.params.Duration, err)
	}
	res.FinishedAt = time.Now()
	res.Detail = fmt.Sprintf("store unreachable for %s while the emitter kept writing",
		s.params.Duration)
	return res, nil
}

// sigkill kills the collector mid-stream and starts it again.
//
// What it provokes: a restart from whatever checkpoint was last persisted.
// Re-reading from there produces duplicates, which is correct at-least-once
// behaviour and must be classified DUP_REPLAY rather than DUP_BUG. Skipping
// past it loses the lines in between, which is MISSING.
//
// Both outcomes are findings and they are opposite, so the injector records
// when it fired and the verifier decides which one happened. The injector does
// not get an opinion.
type sigkill struct{ base }

func (s *sigkill) Fire(ctx context.Context, target Target) (Result, error) {
	if target == nil {
		return Result{}, ErrNotArmed
	}
	ctrl, ok := target.(CollectorController)
	if !ok {
		return Result{}, fmt.Errorf("%w: sigkill needs a target implementing CollectorController, "+
			"and this one only knows how to rotate; arming it against the emitter alone would "+
			"produce a clean run that looks like a survived restart", ErrControlUnavailable)
	}
	if !s.claim() {
		return Result{}, ErrAlreadyRun
	}

	res := Result{Kind: Sigkill, FiredAt: s.firesAt, StartedAt: time.Now()}

	if err := ctrl.KillCollector(ctx); err != nil {
		res.FinishedAt = time.Now()
		return res, fmt.Errorf("fault: killing the collector: %w", err)
	}

	// Down time matters: a restart fast enough that no file rotated tests only
	// the checkpoint, while a slower one also tests discovery. Default to a
	// short pause so the checkpoint is what is being exercised.
	down := s.params.Duration
	if down <= 0 {
		down = 2 * time.Second
	}
	select {
	case <-ctx.Done():
		res.FinishedAt = time.Now()
		// Leave the collector down rather than pretending to restore it. The
		// runner's cleanup brings the stack back; silently starting it here
		// would hide a cancelled injection.
		return res, ctx.Err()
	case <-time.After(down):
	}

	if err := ctrl.StartCollector(ctx); err != nil {
		res.FinishedAt = time.Now()
		return res, fmt.Errorf("fault: restarting the collector after %s down: %w", down, err)
	}

	res.FinishedAt = time.Now()
	res.Detail = fmt.Sprintf("collector killed and restarted after %s down; "+
		"duplicates from the checkpoint are expected and classify as DUP_REPLAY", down)
	return res, nil
}

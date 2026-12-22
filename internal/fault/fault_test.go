package fault

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

// countingTarget records rotations and can be made to fail.
type countingTarget struct {
	mu        sync.Mutex
	rotations int
	failAfter int // 0 means never fail
}

func (c *countingTarget) Rotate() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.rotations++
	if c.failAfter > 0 && c.rotations > c.failAfter {
		return errors.New("disk full")
	}
	return nil
}

func (c *countingTarget) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.rotations
}

func TestRotateStormRotatesTheRequestedNumberOfTimes(t *testing.T) {
	inj, err := New(Config{Kind: RotateStorm, AtCount: 2000, Params: Params{Rotations: 12}})
	if err != nil {
		t.Fatal(err)
	}

	target := &countingTarget{}
	res, err := inj.Fire(context.Background(), target)
	if err != nil {
		t.Fatalf("Fire: %v", err)
	}
	if target.count() != 12 {
		t.Errorf("rotations performed = %d, want 12", target.count())
	}
	if res.Rotations != 12 {
		t.Errorf("Result.Rotations = %d, want 12", res.Rotations)
	}
	if res.FiredAt != 2000 {
		t.Errorf("FiredAt = %d, want 2000", res.FiredAt)
	}
	if res.FinishedAt.Before(res.StartedAt) {
		t.Error("Result finished before it started")
	}
}

// TestFiringPointIsSeeded is what makes a replay meaningful: the same scenario
// and seed must provoke the pipeline at the same point in the stream.
func TestFiringPointIsSeeded(t *testing.T) {
	cfg := Config{Kind: RotateStorm, AtCount: 5000, Jitter: 500, Seed: 7, Params: Params{Rotations: 1}}

	first, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	second, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if first.FiresAt() != second.FiresAt() {
		t.Errorf("same seed fired at %d and %d", first.FiresAt(), second.FiresAt())
	}

	cfg.Seed = 8
	third, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if third.FiresAt() == first.FiresAt() {
		t.Log("different seeds coincided, which is possible but should be rare")
	}

	// Jitter must stay inside its declared bound, or a scenario's described
	// firing point stops matching what the report says happened.
	for _, seed := range []int64{1, 2, 3, 99, 1234, 55555} {
		cfg.Seed = seed
		inj, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if got := inj.FiresAt(); got < 5000 || got > 5500 {
			t.Errorf("seed %d fired at %d, outside [5000, 5500]", seed, got)
		}
	}
}

func TestRotateStormFiresOnlyOnce(t *testing.T) {
	inj, _ := New(Config{Kind: RotateStorm, AtCount: 10, Params: Params{Rotations: 3}})
	target := &countingTarget{}

	if _, err := inj.Fire(context.Background(), target); err != nil {
		t.Fatal(err)
	}
	if !inj.Fired() {
		t.Error("Fired() is false after firing")
	}

	// A runner that polls an emission count could call Fire twice on adjacent
	// polls. Doubling the provocation would make the report wrong about what
	// the pipeline was subjected to.
	if _, err := inj.Fire(context.Background(), target); !errors.Is(err, ErrAlreadyRun) {
		t.Errorf("second Fire returned %v, want ErrAlreadyRun", err)
	}
	if target.count() != 3 {
		t.Errorf("rotations = %d after a double fire, want 3", target.count())
	}
}

func TestRotateStormReportsPartialWorkOnFailure(t *testing.T) {
	// If the storm dies halfway, the report has to say how many rotations
	// actually happened. Claiming the configured number would describe a
	// provocation the pipeline never received.
	inj, _ := New(Config{Kind: RotateStorm, AtCount: 1, Params: Params{Rotations: 10}})
	target := &countingTarget{failAfter: 4}

	res, err := inj.Fire(context.Background(), target)
	if err == nil {
		t.Fatal("Fire succeeded against a target that fails after four rotations")
	}
	if res.Rotations != 4 {
		t.Errorf("Result.Rotations = %d, want 4", res.Rotations)
	}
}

func TestRotateStormRespectsContext(t *testing.T) {
	inj, _ := New(Config{
		Kind: RotateStorm, AtCount: 1,
		Params: Params{Rotations: 1000, MinFileLifetime: 50 * time.Millisecond},
	})
	target := &countingTarget{}

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer cancel()

	start := time.Now()
	res, err := inj.Fire(ctx, target)
	if err == nil {
		t.Error("Fire ignored a cancelled context")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("Fire took %v to notice cancellation", elapsed)
	}
	if res.Rotations == 0 {
		t.Error("Result reports no rotations despite having run")
	}
	if res.Rotations >= 1000 {
		t.Error("Fire completed every rotation despite cancellation")
	}
}

func TestRotateStormHonoursFileLifetime(t *testing.T) {
	// The lifetime is the whole point: a file that lives longer than the
	// collector's discovery interval gets tailed, and nothing is lost.
	const lifetime = 30 * time.Millisecond
	inj, _ := New(Config{
		Kind: RotateStorm, AtCount: 1,
		Params: Params{Rotations: 4, MinFileLifetime: lifetime},
	})

	start := time.Now()
	if _, err := inj.Fire(context.Background(), &countingTarget{}); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed < 4*lifetime {
		t.Errorf("four rotations at %v lifetime took only %v", lifetime, elapsed)
	}
}

func TestNewRejectsBadConfigs(t *testing.T) {
	cases := []struct {
		name string
		cfg  Config
	}{
		{"unknown kind", Config{Kind: "nonsense", AtCount: 1}},
		{"rotatestorm with no rotations", Config{Kind: RotateStorm, AtCount: 1}},
		{"rotatestorm with negative rotations", Config{Kind: RotateStorm, AtCount: 1, Params: Params{Rotations: -1}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := New(tc.cfg); err == nil {
				t.Error("New accepted an invalid config")
			}
		})
	}
}

// TestUnimplementedInjectorsFailLoudly guards the worst failure mode here: an
// injector that silently does nothing produces a clean run, and a clean run
// reads as the pipeline passing.
// TestUnimplementedInjectorsFailLoudly covers only what is genuinely still
// unimplemented. SinkOutage and Sigkill used to be listed here; they are
// implemented now, and a test asserting otherwise would block the work rather
// than protect it.
//
// The invariant the original test was defending still holds and still matters:
// an injector that cannot do its job must refuse at construction or at Fire,
// never return a clean result. That is now covered per injector by
// TestSinkOutageRefusesWithoutTheControl and its sigkill counterpart.
func TestUnimplementedInjectorsFailLoudly(t *testing.T) {
	for _, k := range []Kind{DiskPressure} {
		if _, err := New(Config{Kind: k, AtCount: 1}); err == nil {
			t.Errorf("injector %q constructed successfully but is not implemented; "+
				"a scenario using it would report a clean run having provoked nothing", k)
		}
	}
}

func TestFireWithoutTarget(t *testing.T) {
	inj, _ := New(Config{Kind: RotateStorm, AtCount: 1, Params: Params{Rotations: 1}})
	if _, err := inj.Fire(context.Background(), nil); !errors.Is(err, ErrNotArmed) {
		t.Errorf("Fire with no target returned %v, want ErrNotArmed", err)
	}
}

// fakeTarget implements every control, recording what was asked of it.
type fakeTarget struct {
	mu sync.Mutex

	rotations  int
	paused     []time.Duration
	killed     int
	started    int
	pauseErr   error
	killErr    error
	startErr   error
	killedAt   time.Time
	startedAt  time.Time
	pauseSlept bool
}

func (f *fakeTarget) Rotate() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rotations++
	return nil
}

func (f *fakeTarget) PauseSink(ctx context.Context, d time.Duration) error {
	f.mu.Lock()
	f.paused = append(f.paused, d)
	err := f.pauseErr
	f.mu.Unlock()
	if err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		f.mu.Lock()
		f.pauseSlept = true
		f.mu.Unlock()
		return nil
	}
}

func (f *fakeTarget) KillCollector(ctx context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.killed++
	f.killedAt = time.Now()
	return f.killErr
}

func (f *fakeTarget) StartCollector(ctx context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.started++
	f.startedAt = time.Now()
	return f.startErr
}

// rotateOnly implements Target and nothing else, standing in for the emitter.
type rotateOnly struct{ rotations int }

func (r *rotateOnly) Rotate() error { r.rotations++; return nil }

// TestSinkOutageRefusesWithoutTheControl is the most important test in this
// file. An injector that cannot perform its injection must fail loudly: a
// silent no-op produces a clean run that reads as a pipeline surviving a fault
// it was never subjected to, which is a false negative dressed as a pass.
func TestSinkOutageRefusesWithoutTheControl(t *testing.T) {
	inj, err := New(Config{Kind: SinkOutage, AtCount: 10, Params: Params{Duration: time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = inj.Fire(context.Background(), &rotateOnly{})
	if err == nil {
		t.Fatal("sinkoutage fired against a target that cannot pause a sink")
	}
	if !errors.Is(err, ErrControlUnavailable) {
		t.Errorf("want ErrControlUnavailable, got %v", err)
	}
	if inj.Fired() {
		t.Error("a refused injection must not be marked as fired, or a retry would be impossible")
	}
}

func TestSigkillRefusesWithoutTheControl(t *testing.T) {
	inj, err := New(Config{Kind: Sigkill, AtCount: 10})
	if err != nil {
		t.Fatal(err)
	}
	_, err = inj.Fire(context.Background(), &rotateOnly{})
	if err == nil {
		t.Fatal("sigkill fired against a target that cannot kill a collector")
	}
	if !errors.Is(err, ErrControlUnavailable) {
		t.Errorf("want ErrControlUnavailable, got %v", err)
	}
}

// TestSinkOutageRejectsZeroDuration guards the config that would look like a
// fault in the report and behave like a clean run.
func TestSinkOutageRejectsZeroDuration(t *testing.T) {
	if _, err := New(Config{Kind: SinkOutage, AtCount: 1}); err == nil {
		t.Fatal("expected a refusal for a zero-length outage")
	}
}

func TestSinkOutagePausesForTheConfiguredDuration(t *testing.T) {
	inj, err := New(Config{Kind: SinkOutage, AtCount: 5, Params: Params{Duration: 40 * time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	target := &fakeTarget{}

	res, err := inj.Fire(context.Background(), target)
	if err != nil {
		t.Fatal(err)
	}
	if len(target.paused) != 1 || target.paused[0] != 40*time.Millisecond {
		t.Errorf("paused = %v, want one pause of 40ms", target.paused)
	}
	if !target.pauseSlept {
		t.Error("the outage returned without actually holding the sink down")
	}
	if res.Kind != SinkOutage || res.FiredAt != 5 {
		t.Errorf("result = %+v, want kind sinkoutage at emission 5", res)
	}
	if res.Detail == "" {
		t.Error("Detail is empty, so a report could not state the provocation beside the loss")
	}
	if !inj.Fired() {
		t.Error("Fired() is false after a successful injection")
	}

	// Once only. A second firing would double the provocation while the report
	// still described one.
	if _, err := inj.Fire(context.Background(), target); !errors.Is(err, ErrAlreadyRun) {
		t.Errorf("second Fire returned %v, want ErrAlreadyRun", err)
	}
}

func TestSigkillKillsThenRestarts(t *testing.T) {
	inj, err := New(Config{Kind: Sigkill, AtCount: 7, Params: Params{Duration: 30 * time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	target := &fakeTarget{}

	res, err := inj.Fire(context.Background(), target)
	if err != nil {
		t.Fatal(err)
	}
	if target.killed != 1 || target.started != 1 {
		t.Errorf("killed=%d started=%d, want 1 and 1", target.killed, target.started)
	}
	if down := target.startedAt.Sub(target.killedAt); down < 25*time.Millisecond {
		t.Errorf("collector was down for %v, want at least the configured 30ms: "+
			"a restart too fast to matter tests nothing", down)
	}
	if res.FiredAt != 7 {
		t.Errorf("FiredAt = %d, want 7", res.FiredAt)
	}
	if !strings.Contains(res.Detail, "DUP_REPLAY") {
		t.Errorf("Detail should say duplicates are expected, got %q", res.Detail)
	}
}

// TestSigkillLeavesTheCollectorDownOnCancel checks that a cancelled injection
// does not quietly restore the collector. Reporting a half-finished injection
// as finished would attribute whatever happened next to the wrong cause.
func TestSigkillLeavesTheCollectorDownOnCancel(t *testing.T) {
	inj, err := New(Config{Kind: Sigkill, AtCount: 1, Params: Params{Duration: time.Hour}})
	if err != nil {
		t.Fatal(err)
	}
	target := &fakeTarget{}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()

	if _, err := inj.Fire(ctx, target); err == nil {
		t.Fatal("expected a context error")
	}
	if target.killed != 1 {
		t.Errorf("killed = %d, want 1", target.killed)
	}
	if target.started != 0 {
		t.Errorf("started = %d, want 0: a cancelled injection must not look completed", target.started)
	}
}

// TestSinkOutageSurfacesControlErrors makes sure a failed pause is an error
// rather than a clean result. A report claiming an outage that never happened
// is worse than no report.
func TestSinkOutageSurfacesControlErrors(t *testing.T) {
	inj, err := New(Config{Kind: SinkOutage, AtCount: 1, Params: Params{Duration: time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	target := &fakeTarget{pauseErr: errors.New("daemon refused")}

	if _, err := inj.Fire(context.Background(), target); err == nil {
		t.Fatal("a failed pause was reported as a successful outage")
	}
}

// TestComposeSatisfiesTheControls is a compile-time guarantee made explicit.
// The injectors find their controls by type assertion, so a signature drift
// would otherwise surface as ErrControlUnavailable in the middle of a measured
// run rather than at build time.
func TestComposeSatisfiesTheControls(t *testing.T) {
	var c any = &Compose{File: "x", Sink: "s", Collector: "v"}
	if _, ok := c.(SinkController); !ok {
		t.Error("Compose no longer satisfies SinkController")
	}
	if _, ok := c.(CollectorController); !ok {
		t.Error("Compose no longer satisfies CollectorController")
	}
	if _, ok := c.(Target); !ok {
		t.Error("Compose no longer satisfies Target")
	}
}

func TestComposeRejectsEmptyServiceNames(t *testing.T) {
	c := &Compose{File: "x"}
	if err := c.PauseSink(context.Background(), time.Millisecond); err == nil {
		t.Error("PauseSink accepted an empty sink service name")
	}
	if err := c.KillCollector(context.Background()); err == nil {
		t.Error("KillCollector accepted an empty collector service name")
	}
	if err := c.StartCollector(context.Background()); err == nil {
		t.Error("StartCollector accepted an empty collector service name")
	}
}

func TestDiskPressureStillRefuses(t *testing.T) {
	if _, err := New(Config{Kind: DiskPressure, AtCount: 1}); err == nil {
		t.Fatal("diskpressure should refuse until it is implemented, not pretend to arm")
	}
}

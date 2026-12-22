package fault

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// Compose drives a compose project's containers, so SinkOutage and Sigkill can
// act on a real testbed rather than on a mock.
//
// It shells out to the docker CLI rather than speaking the Engine API, for the
// same reason the adapters speak HTTP rather than bundling clients: the
// project ships three dependencies and a container library would be a fourth
// for what amounts to four verbs.
type Compose struct {
	// File is the compose file, for example testbed/vector-loki.compose.yaml.
	File string
	// Sink is the service name of the store, for example "loki".
	Sink string
	// Collector is the service name of the collector, usually "vector".
	Collector string
	// CanaryDir is the directory the emitter writes into. The compose files
	// require it and refuse to parse without it, including for pause and kill.
	CanaryDir string

	// LockFile holds the pinned image versions. Empty means versions.lock
	// beside the compose file, which is where it always is.
	//
	// Loading it here rather than asking the caller to export it first is a
	// response to a real failure: every compose file requires its image
	// variables, so a `docker compose pause` from a Go process that had not
	// sourced the lock file failed with "required variable LOKI_IMAGE is
	// missing a value" at the injection point, mid-run, after the emitter had
	// already written. The control now carries what it needs.
	LockFile string

	// Env is extra environment for the docker CLI, merged after the lock file.
	Env []string
}

// Verify Compose satisfies the controls the injectors look for. If a method
// signature drifts, this fails at compile time rather than at Fire time in the
// middle of a measured run.
var (
	_ SinkController      = (*Compose)(nil)
	_ CollectorController = (*Compose)(nil)
)

// Rotate is here so Compose satisfies Target. It is not supported: the emitter
// owns rotation, and a compose project has no way to rotate a file inside a
// read-only bind mount.
func (c *Compose) Rotate() error {
	return fmt.Errorf("%w: compose cannot rotate the emitter's file, arm rotatestorm against the emitter",
		ErrControlUnavailable)
}

// env assembles what the docker CLI needs to interpolate the compose file.
func (c *Compose) env() ([]string, error) {
	lock := c.LockFile
	if lock == "" {
		lock = filepath.Join(filepath.Dir(c.File), "versions.lock")
	}
	raw, err := os.ReadFile(lock)
	if err != nil {
		return nil, fmt.Errorf("fault: reading pinned versions from %s: %w", lock, err)
	}

	var out []string
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if _, _, ok := strings.Cut(line, "="); !ok {
			continue
		}
		out = append(out, line)
	}
	if c.CanaryDir != "" {
		out = append(out, "CANARY_DIR="+c.CanaryDir)
	}
	return append(out, c.Env...), nil
}

func (c *Compose) run(ctx context.Context, args ...string) error {
	if c.File == "" {
		return fmt.Errorf("fault: Compose.File is empty")
	}
	envv, err := c.env()
	if err != nil {
		return err
	}
	full := append([]string{"compose", "-f", c.File}, args...)
	cmd := exec.CommandContext(ctx, "docker", full...)
	cmd.Env = append(cmd.Environ(), envv...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		msg := strings.TrimSpace(string(out))
		if len(msg) > 400 {
			msg = msg[:400]
		}
		return fmt.Errorf("docker compose %s: %w: %s", strings.Join(args, " "), err, msg)
	}
	return nil
}

// PauseSink freezes the store's processes for d, then thaws them.
//
// SIGSTOP, not a stop: the container keeps its port bound and its connections
// open, so the collector sees a store that accepts TCP and then never answers.
// That is what an overloaded store looks like from outside. Stopping the
// container instead would refuse connections immediately, which many
// collectors treat as a different and far more visible failure.
func (c *Compose) PauseSink(ctx context.Context, d time.Duration) error {
	if c.Sink == "" {
		return fmt.Errorf("fault: Compose.Sink is empty, so there is no service to pause")
	}
	if err := c.run(ctx, "pause", c.Sink); err != nil {
		return err
	}

	// Unpause even if the context is cancelled. A paused container left behind
	// poisons every later run in a way that looks like the store is broken, so
	// the thaw uses its own context rather than the cancelled one.
	defer func() {
		thaw, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		_ = c.run(thaw, "unpause", c.Sink)
	}()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

// KillCollector sends SIGKILL, leaving the checkpoint at whatever was last
// persisted. A graceful stop would let the collector flush and checkpoint
// cleanly, which is the case that loses nothing and proves nothing.
func (c *Compose) KillCollector(ctx context.Context) error {
	if c.Collector == "" {
		return fmt.Errorf("fault: Compose.Collector is empty, so there is no service to kill")
	}
	return c.run(ctx, "kill", "-s", "SIGKILL", c.Collector)
}

// StartCollector brings the collector back so it can replay from its
// checkpoint.
func (c *Compose) StartCollector(ctx context.Context) error {
	if c.Collector == "" {
		return fmt.Errorf("fault: Compose.Collector is empty, so there is no service to start")
	}
	return c.run(ctx, "start", c.Collector)
}

// Available reports whether the docker CLI is usable, so a scenario can refuse
// before it emits rather than failing at the injection point with half a run
// already written.
func (c *Compose) Available(ctx context.Context) error {
	cmd := exec.CommandContext(ctx, "docker", "info")
	if len(c.Env) > 0 {
		cmd.Env = append(cmd.Environ(), c.Env...)
	}
	if out, err := cmd.CombinedOutput(); err != nil {
		msg := strings.TrimSpace(string(out))
		if len(msg) > 200 {
			msg = msg[:200]
		}
		return fmt.Errorf("fault: docker is not usable, so container injectors cannot fire: %w: %s", err, msg)
	}
	return nil
}

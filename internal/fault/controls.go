package fault

import (
	"context"
	"time"
)

// The controls below are optional capabilities a Target may also implement.
//
// They are separate interfaces rather than methods on Target because the
// emitter can rotate its own file but cannot pause a container, while the
// testbed can do both. Widening Target would force every target to stub
// controls it has no way to provide, and a stub that silently does nothing is
// the worst outcome here: the run comes back clean and reads as a pipeline
// that survived a fault which never happened.
//
// An injector that needs a control its target does not implement returns
// ErrControlUnavailable from Fire, naming what was missing.

// SinkController can take the store offline and bring it back.
//
// Pausing beats stopping: a paused container keeps its connections open and
// its port bound, so the collector sees a store that accepts TCP and then
// never answers. That is what a real overloaded store looks like. A stopped
// container refuses the connection immediately, which many collectors treat as
// a different and much more visible failure.
type SinkController interface {
	PauseSink(ctx context.Context, d time.Duration) error
}

// CollectorController can kill the collector and start it again.
//
// Kill, not stop. A graceful stop lets the collector flush its buffer and
// write its checkpoint, which is the case that loses nothing and proves
// nothing. SIGKILL leaves the checkpoint behind whatever was last persisted,
// and the replay on restart is the behaviour under test.
type CollectorController interface {
	KillCollector(ctx context.Context) error
	StartCollector(ctx context.Context) error
}

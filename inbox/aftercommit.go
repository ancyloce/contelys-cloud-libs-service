package inbox

import (
	"context"
	"fmt"
	"runtime/debug"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// afterCommitTimeout is the time that a function registered with AfterCommit gets before its
// context ends. A log line or a count takes far less, and 5 s leaves half of a container's default
// stop grace of 10 s to the rest of a stop.
var afterCommitTimeout = 5 * time.Second

// afterCommits holds the functions that a handler and its effect register with AfterCommit while
// one record is handed over.
type afterCommits struct {
	mu  sync.Mutex
	fns []func(context.Context)
}

// afterCommitsKey is the key of the afterCommits in the context of a handler and its effect.
type afterCommitsKey struct{}

// AfterCommit registers fn to run once the transaction that commits the event's inbox marker and
// effect has committed, so that what fn logs or counts about the event is true. A handler, or its
// effect, calls it with the context that the inbox gives it; with any other context it panics.
//
// fn runs at most once, in a goroutine of its own, with a context that keeps the values of the
// handler's, among them its trace, but not its cancellation, and that ends after 5 s. It does not
// run when the handler fails or skips the event, when the record goes to the dead letters, when
// the effect or the commit fails, or when another consumer committed the event's marker first. A
// record that is handed over again registers its functions anew. A function registered after the
// handler and its effect have returned never runs. A commit whose outcome is unknown, such as one
// whose connection broke, counts as failed, so the function may not run although the effect
// committed.
//
// A function that panics, or that has not returned when its context ends, is logged with the
// record's partition and offset, and its panic's value as it is. Go cannot stop a function, so one
// that ignores its context keeps its goroutine. Neither holds the consumer or its offsets back.
func AfterCommit(ctx context.Context, fn func(context.Context)) {
	after, _ := ctx.Value(afterCommitsKey{}).(*afterCommits)
	if after == nil {
		panic("inbox: AfterCommit needs the context that the inbox gives a handler or an effect")
	}
	after.mu.Lock()
	defer after.mu.Unlock()
	after.fns = append(after.fns, fn)
}

// take returns the functions registered so far, and keeps none of them.
func (a *afterCommits) take() []func(context.Context) {
	a.mu.Lock()
	defer a.mu.Unlock()
	fns := a.fns
	a.fns = nil
	return fns
}

// startAfterCommits starts fns, the functions registered while record was handed over, once its
// transaction has committed. Each runs in a goroutine of its own, so that none holds the consumer
// or its offsets back, with a context that keeps the values of ctx but not its cancellation, and
// holds no afterCommits, so that a function that calls AfterCommit panics and is logged. Run waits
// for each until it returns or its time ends.
func (c *Consumer) startAfterCommits(ctx context.Context, record *kgo.Record, fns []func(context.Context)) {
	ctx = context.WithValue(context.WithoutCancel(ctx), afterCommitsKey{}, (*afterCommits)(nil))
	timeout := afterCommitTimeout
	for _, fn := range fns {
		c.running.Go(func() {
			ctx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			returned := make(chan struct{})
			go func() {
				defer close(returned)
				defer func() {
					if r := recover(); r != nil {
						c.logger.Error("a function called after a commit panicked", "partition", record.Partition,
							"offset", record.Offset, "panic", fmt.Sprint(r), "stack", string(debug.Stack()))
					}
				}()
				fn(ctx)
			}()
			select {
			case <-returned:
			case <-ctx.Done():
				select {
				case <-returned:
				default:
					c.logger.Warn("a function called after a commit did not return in its time", "partition",
						record.Partition, "offset", record.Offset, "timeout", timeout.String())
				}
			}
		})
	}
}

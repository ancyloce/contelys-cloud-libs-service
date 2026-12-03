package inbox_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/ancyloce/contelys-cloud-libs-service/inbox"
	"github.com/ancyloce/contelys-cloud-libs-service/internal/waittest"
)

// call is what a function registered with AfterCommit saw when it ran.
type call struct {
	// id is the event's identifier, and attempt the handing over that registered the function.
	id      string
	attempt int32
	// committed tells whether the event's effect was in the database, and err why that could not
	// be read.
	committed bool
	err       error
	// trace is the span context of the function's context; hasDeadline tells whether that context
	// ends, and left the time until it does.
	trace       trace.SpanContext
	hasDeadline bool
	left        time.Duration
}

// calls records the functions that ran after a commit.
type calls struct {
	mu  sync.Mutex
	all []call
}

// recorder returns a function for AfterCommit that records in c what it sees of the event e, which
// the handler was handed for the attempt-th time.
func (c *calls) recorder(pool *pgxpool.Pool, e inbox.Event, attempt int32) func(context.Context) {
	return func(ctx context.Context) {
		got := call{id: e.ID, attempt: attempt, trace: trace.SpanContextFromContext(ctx)}
		if deadline, ok := ctx.Deadline(); ok {
			got.hasDeadline, got.left = true, time.Until(deadline)
		}
		var effects int
		got.err = pool.QueryRow(ctx, "SELECT count(*) FROM effects WHERE event_id = $1", e.ID).Scan(&effects)
		got.committed = effects == 1
		c.mu.Lock()
		defer c.mu.Unlock()
		c.all = append(c.all, got)
	}
}

func (c *calls) list() []call {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.all)
}

// ids returns the event identifiers of the calls, each with the attempt that registered it, sorted,
// because each function runs in a goroutine of its own.
func (c *calls) ids() []string {
	var ids []string
	for _, got := range c.list() {
		ids = append(ids, fmt.Sprintf("%s#%d", got.id, got.attempt))
	}
	slices.Sort(ids)
	return ids
}

// attempts counts how often a handler was handed each event.
type attempts struct {
	mu sync.Mutex
	of map[string]int32
}

func (a *attempts) next(id string) int32 {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.of == nil {
		a.of = map[string]int32{}
	}
	a.of[id]++
	return a.of[id]
}

// group is the consumer group of the tests' subscription.
const group = "notifications.invitations"

// committedOffset asks Kafka through client for the offset that the group committed for
// partition 0 of the topic, the next record that it reads there, or -1 while it has committed
// none. Kafka 4 names a topic of an offset request by its ID, so the request carries both.
func committedOffset(t *testing.T, client *kgo.Client) int64 {
	t.Helper()
	name := topic
	metadata := kmsg.NewPtrMetadataRequest()
	wanted := kmsg.NewMetadataRequestTopic()
	wanted.Topic = &name
	metadata.Topics = append(metadata.Topics, wanted)
	topics, err := metadata.RequestWith(context.Background(), client)
	if err != nil || len(topics.Topics) != 1 || topics.Topics[0].ErrorCode != 0 {
		t.Fatalf("the ID of topic %s: %v %+v", topic, err, topics)
	}
	request := kmsg.NewPtrOffsetFetchRequest()
	fetched := kmsg.NewOffsetFetchRequestGroup()
	fetched.Group = group
	partitions := kmsg.NewOffsetFetchRequestGroupTopic()
	partitions.Topic, partitions.TopicID, partitions.Partitions = topic, topics.Topics[0].TopicID, []int32{0}
	fetched.Topics = append(fetched.Topics, partitions)
	request.Groups = append(request.Groups, fetched)
	response, err := request.RequestWith(context.Background(), client)
	if err != nil {
		t.Fatalf("the offsets of %s: %v", group, err)
	}
	for _, g := range response.Groups {
		for _, tp := range g.Topics {
			for _, p := range tp.Partitions {
				if p.Partition == 0 && p.ErrorCode == 0 {
					return p.Offset
				}
			}
		}
	}
	return -1
}

func TestAFunctionThatAHandlerRegistersRunsOnceAfterItsRecordCommitsWithTheHandlersTrace(t *testing.T) {
	traced(t)
	pool := newDatabase(t)
	k := newKafka(t, 3)
	issued := newEvent(invitation, "issued")
	var called calls
	handlers := make(chan trace.SpanContext, 10)
	stop := run(t, pool, k.options(), func(ctx context.Context, e inbox.Event) (inbox.Effect, error) {
		handlers <- trace.SpanContextFromContext(ctx)
		inbox.AfterCommit(ctx, called.recorder(pool, e, 1))
		return func(ctx context.Context, tx pgx.Tx) error {
			// The effect gets the handler's context, so it can register a function too.
			inbox.AfterCommit(ctx, called.recorder(pool, e, 2))
			return record(e)(ctx, tx)
		}, nil
	})

	k.publish(t, issued.record())

	waittest.Eventually(t, 10*time.Second, func() bool { return len(called.list()) == 2 }, "the functions never ran")
	stop()
	if ids := called.ids(); !slices.Equal(ids, []string{issued.id + "#1", issued.id + "#2"}) {
		t.Fatalf("functions run = %v, want the handler's and the effect's, once each", ids)
	}
	handler := <-handlers
	// A function gets 5 s from its start; a second of it is slack for the start.
	const timeout, slack = 5 * time.Second, time.Second
	for _, got := range called.list() {
		if got.err != nil || !got.committed {
			t.Errorf("the function of attempt %d ran before the event's effect committed (%v)", got.attempt, got.err)
		}
		if !handler.IsValid() || !got.trace.Equal(handler) {
			t.Errorf("the function's span context = %v, want the handler's %v", got.trace, handler)
		}
		if !got.hasDeadline || got.left <= timeout-slack || got.left > timeout {
			t.Errorf("the function's context ends in %v (deadline %t), want a context of its own that ends after %v",
				got.left, got.hasDeadline, timeout)
		}
	}
}

func TestAFunctionRunsOnlyForTheHandingOverWhoseTransactionCommits(t *testing.T) {
	pool := newDatabase(t)
	// A constraint checked at the commit makes the commit fail after the effect succeeded.
	if _, err := pool.Exec(context.Background(),
		"CREATE TABLE once (id text, CONSTRAINT once_id UNIQUE (id) DEFERRABLE INITIALLY DEFERRED)"); err != nil {
		t.Fatal(err)
	}
	k := newKafka(t, 1)
	failingEffect, failingCommit, failingHandler := newEvent(invitation, "effect"), newEvent(invitation, "commit"), newEvent(invitation, "handler")
	var called calls
	var handed attempts
	stop := run(t, pool, k.options(), func(ctx context.Context, e inbox.Event) (inbox.Effect, error) {
		attempt := handed.next(e.ID)
		inbox.AfterCommit(ctx, called.recorder(pool, e, attempt))
		if attempt > 1 {
			return record(e), nil
		}
		switch e.ID {
		case failingHandler.id:
			return nil, errors.New("the neighbour cannot be reached")
		case failingEffect.id:
			return func(context.Context, pgx.Tx) error { return errors.New("the effect failed") }, nil
		case failingCommit.id:
			return func(ctx context.Context, tx pgx.Tx) error {
				if err := record(e)(ctx, tx); err != nil {
					return err
				}
				_, err := tx.Exec(ctx, "INSERT INTO once (id) VALUES ($1), ($1)", e.ID)
				return err
			}, nil
		}
		return record(e), nil
	})

	k.publish(t, failingEffect.record(), failingCommit.record(), failingHandler.record())

	waittest.Eventually(t, 10*time.Second, func() bool { return len(effects(t, pool)) == 3 }, "the effects never committed")
	stop()
	want := []string{failingEffect.id + "#2", failingCommit.id + "#2", failingHandler.id + "#2"}
	slices.Sort(want)
	if ids := called.ids(); !slices.Equal(ids, want) {
		t.Errorf("functions run = %v, want one for each event, from the handing over that committed: %v", ids, want)
	}
}

func TestAFunctionDoesNotRunForASkippedOrDeadLetteredRecord(t *testing.T) {
	pool := newDatabase(t)
	k := newKafka(t, 1)
	skipped, undecodable, later := newEvent(invitation, "skipped"), newEvent(invitation, "undecodable"), newEvent(invitation, "later")
	var called calls
	stop := run(t, pool, k.options(), func(ctx context.Context, e inbox.Event) (inbox.Effect, error) {
		inbox.AfterCommit(ctx, called.recorder(pool, e, 1))
		switch e.ID {
		case skipped.id:
			return nil, nil
		case undecodable.id:
			return nil, fmt.Errorf("decode the invitation: %w", inbox.ErrUndecodable)
		}
		return record(e), nil
	})

	k.publish(t, skipped.record(), undecodable.record(), later.record())

	waittest.Eventually(t, 10*time.Second, func() bool { return len(effects(t, pool)) == 1 }, "the later effect never committed")
	stop()
	if ids := called.ids(); !slices.Equal(ids, []string{later.id + "#1"}) {
		t.Errorf("functions run = %v, want only the committed event's", ids)
	}
}

func TestAFunctionDoesNotRunForTheConsumerThatLostTheRaceForTheMarker(t *testing.T) {
	spans := traced(t)
	pool := newDatabase(t)
	k := newKafka(t, 1)
	issued := newEvent(invitation, "issued")
	var called calls
	// Each consumer waits until both hold the event, so that both pass the check for a repeat and
	// race for the marker, as two instances of a subscriber can across a rebalance.
	var arrived atomic.Int32
	both := make(chan struct{})
	handle := func(ctx context.Context, e inbox.Event) (inbox.Effect, error) {
		if arrived.Add(1) == 2 {
			close(both)
		}
		select {
		case <-both:
		case <-time.After(10 * time.Second):
			return nil, errors.New("the other consumer was never handed the event")
		}
		inbox.AfterCommit(ctx, called.recorder(pool, e, 1))
		return record(e), nil
	}
	// Two subscribers' groups hand the event to both consumers, and their one subscription makes
	// them share its markers.
	first, second := k.options(), k.options()
	second.Subscriber = "notifications-other"
	stopFirst := run(t, pool, first, handle)
	stopSecond := run(t, pool, second, handle)

	k.publish(t, issued.record())

	waittest.Eventually(t, 15*time.Second, func() bool { return len(spansOf(spans, issued.id)) == 2 },
		"the two consumers never both finished with the event")
	stopFirst()
	stopSecond()
	for _, span := range spansOf(spans, issued.id) {
		if span.Status.Code == codes.Error {
			t.Fatalf("a consumer failed the event (%v), want one commit and one lost race", span.Attributes)
		}
	}
	if ids := effects(t, pool); !slices.Equal(ids, []string{issued.id}) {
		t.Errorf("effects = %v, want the one that won the marker", ids)
	}
	if ids := called.ids(); !slices.Equal(ids, []string{issued.id + "#1"}) {
		t.Errorf("functions run = %v, want one, for the consumer that committed", ids)
	}
}

func TestAFunctionThatPanicsOrBlocksHoldsNeitherTheConsumerNorItsOffsetsBackAndAPanicIsLogged(t *testing.T) {
	// The function that blocks keeps its time throughout the test, so that a consumer that waited
	// for it would hold the next record and the offsets back until the test fails.
	inbox.AfterCommitWithin(t, time.Minute)
	pool := newDatabase(t)
	k := newKafka(t, 1)
	var logs buffer
	opts := k.options()
	opts.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
	panicking, nested := newEvent(invitation, "panicking"), newEvent(invitation, "nested")
	blocking, later := newEvent(invitation, "blocking"), newEvent(invitation, "later")
	release := make(chan struct{})
	var called calls
	stop := run(t, pool, opts, func(ctx context.Context, e inbox.Event) (inbox.Effect, error) {
		switch e.ID {
		case panicking.id:
			inbox.AfterCommit(ctx, func(context.Context) { panic("the counter is broken") })
		case nested.id:
			// A function's context is not a handler's, so registering from it panics.
			inbox.AfterCommit(ctx, func(ctx context.Context) { inbox.AfterCommit(ctx, func(context.Context) {}) })
		case blocking.id:
			inbox.AfterCommit(ctx, func(context.Context) { <-release })
		default:
			inbox.AfterCommit(ctx, called.recorder(pool, e, 1))
		}
		return record(e), nil
	})
	// Released before the consumer stops, whichever way the test ends.
	var once sync.Once
	releaseBlocking := func() { once.Do(func() { close(release) }) }
	t.Cleanup(releaseBlocking)

	k.publish(t, panicking.record(), nested.record(), blocking.record(), later.record())

	waittest.Eventually(t, 10*time.Second, func() bool { return len(called.list()) == 1 },
		"the next event's function never ran while the earlier ones panicked and blocked")
	admin := k.client(t)
	waittest.Eventually(t, 10*time.Second, func() bool { return committedOffset(t, admin) == 4 },
		"the group's offset never passed the four records while a function blocked")
	releaseBlocking()
	stop()
	if out := logs.String(); !strings.Contains(out, "panicked") || !strings.Contains(out, "the counter is broken") {
		t.Errorf("logs = %s, want the panic reported", out)
	}
	if out := logs.String(); !strings.Contains(out, "AfterCommit needs the context") {
		t.Errorf("logs = %s, want the registration from inside a function reported", out)
	}
}

func TestRunReturnsOnceItsFunctionsHaveReturnedOrOverrunTheirTimeAndLogsAnOverrun(t *testing.T) {
	const timeout = 500 * time.Millisecond
	inbox.AfterCommitWithin(t, timeout)
	pool := newDatabase(t)
	k := newKafka(t, 1)
	var logs buffer
	opts := k.options()
	opts.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
	slow, stuck := newEvent(invitation, "slow"), newEvent(invitation, "stuck")
	stopping, release := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() { close(release) })
	var finished, cancelled atomic.Bool
	stop := run(t, pool, opts, func(ctx context.Context, e inbox.Event) (inbox.Effect, error) {
		switch e.ID {
		case slow.id:
			// It works for 200 ms once the stop has begun, well within its time.
			inbox.AfterCommit(ctx, func(ctx context.Context) {
				<-stopping
				select {
				case <-ctx.Done():
					cancelled.Store(true)
				case <-time.After(200 * time.Millisecond):
					finished.Store(true)
				}
			})
		case stuck.id:
			// It ignores its context, which Go cannot interrupt.
			inbox.AfterCommit(ctx, func(context.Context) { <-release })
		}
		return record(e), nil
	})

	k.publish(t, slow.record(), stuck.record())
	waittest.Eventually(t, 10*time.Second, func() bool { return len(effects(t, pool)) == 2 }, "the effects never committed")

	start := time.Now()
	close(stopping)
	stop()
	took := time.Since(start)
	if !finished.Load() || cancelled.Load() {
		t.Errorf("the slow function finished %t and was cancelled %t, want it finished before Run returned, its context untouched by the stop",
			finished.Load(), cancelled.Load())
	}
	if out := logs.String(); !strings.Contains(out, "did not return") {
		t.Errorf("logs = %s, want the function that overran its time reported before Run returned", out)
	}
	// Leaving the group with kfake takes well under the slack.
	const slack = 3 * time.Second
	if took > timeout+slack {
		t.Errorf("Run returned %v after its stop, want it no later than the functions' time of %v allows", took, timeout)
	}
}

package inbox_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/ancyloce/contelys-cloud-libs-service/inbox"
	"github.com/ancyloce/contelys-cloud-libs-service/internal/waittest"
)

// traced installs a tracer provider that keeps every ended span, as telemetry.Setup installs the
// domain service's, and returns the kept spans.
func traced(t *testing.T) *tracetest.InMemoryExporter {
	t.Helper()
	spans := tracetest.NewInMemoryExporter()
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(spans)))
	t.Cleanup(func() { otel.SetTracerProvider(previous) })
	return spans
}

// consumerSpan waits for the first span in which the event id was consumed.
func consumerSpan(t *testing.T, spans *tracetest.InMemoryExporter, id string) tracetest.SpanStub {
	t.Helper()
	var found []tracetest.SpanStub
	waittest.Eventually(t, 10*time.Second, func() bool {
		found = spansOf(spans, id)
		return len(found) > 0
	}, "no span of the event's consumption")
	return found[0]
}

// spansOf returns the ended spans in which the event id was consumed, in the order they ended.
func spansOf(spans *tracetest.InMemoryExporter, id string) []tracetest.SpanStub {
	var found []tracetest.SpanStub
	for _, span := range spans.GetSpans() {
		if attributeOf(span, "messaging.message.id") == id {
			found = append(found, span)
		}
	}
	return found
}

// attributeOf is the value of span's attribute key, or "".
func attributeOf(span tracetest.SpanStub, key attribute.Key) string {
	for _, kv := range span.Attributes {
		if kv.Key == key {
			return kv.Value.Emit()
		}
	}
	return ""
}

func TestAnEventIsConsumedInATraceOfItsOwnThatLinksToTheProducersSpan(t *testing.T) {
	spans := traced(t)
	pool := newDatabase(t)
	k := newKafka(t, 1)
	issued, untraced := newEvent(invitation, "issued"), newEvent(invitation, "untraced")
	issued.traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	var handlers [2]atomic.Value
	run(t, pool, k.options(), func(ctx context.Context, e inbox.Event) (inbox.Effect, error) {
		i := 0
		if e.ID == untraced.id {
			i = 1
		}
		handlers[i].Store(trace.SpanContextFromContext(ctx))
		return record(e), nil
	})
	k.publish(t, issued.record(), untraced.record())

	span := consumerSpan(t, spans, issued.id)
	if span.Name != "process "+topic || span.SpanKind != trace.SpanKindConsumer {
		t.Errorf("span = %q of kind %v, want the consumer span process %s", span.Name, span.SpanKind, topic)
	}
	if span.Parent.IsValid() || span.SpanContext.TraceID().String() == "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Errorf("span is in trace %s under %s, want the root of a trace of its own", span.SpanContext.TraceID(), span.Parent.SpanID())
	}
	if len(span.Links) != 1 || span.Links[0].SpanContext.TraceID().String() != "4bf92f3577b34da6a3ce929d0e0e4736" ||
		span.Links[0].SpanContext.SpanID().String() != "00f067aa0ba902b7" {
		t.Errorf("links = %v, want one to the producer's span from traceparent", span.Links)
	}
	want := map[attribute.Key]string{
		"messaging.system":              "kafka",
		"messaging.operation.name":      "process",
		"messaging.operation.type":      "process",
		"messaging.destination.name":    topic,
		"messaging.consumer.group.name": "notifications.invitations",
	}
	for _, kv := range span.Attributes {
		if value, ok := want[kv.Key]; ok && kv.Value.AsString() == value {
			delete(want, kv.Key)
		}
	}
	if len(want) != 0 {
		t.Errorf("the span lacks %v", want)
	}
	if handler, _ := handlers[0].Load().(trace.SpanContext); handler.SpanID() != span.SpanContext.SpanID() {
		t.Errorf("the handler ran under span %s, want the consumer span %s", handler.SpanID(), span.SpanContext.SpanID())
	}

	if untracedSpan := consumerSpan(t, spans, untraced.id); untracedSpan.Parent.IsValid() || len(untracedSpan.Links) != 0 {
		t.Errorf("an event without traceparent: parent %v and links %v, want a root and no link", untracedSpan.Parent, untracedSpan.Links)
	}
}

func TestAnEventWhoseHandlingFailsEndsItsSpanWithAnErrorThatCarriesNoText(t *testing.T) {
	spans := traced(t)
	pool := newDatabase(t)
	k := newKafka(t, 1)
	failing, undecodable, consumed := newEvent(invitation, "failing"), newEvent(invitation, "undecodable"), newEvent(invitation, "consumed")
	var attempts atomic.Int32
	run(t, pool, k.options(), func(_ context.Context, e inbox.Event) (inbox.Effect, error) {
		switch {
		case e.ID == failing.id && attempts.Add(1) == 1:
			// An error's text may carry personal data, as here an address.
			return nil, errors.New("the mail server refused ada@example.com")
		case e.ID == undecodable.id:
			return nil, fmt.Errorf("%w: proto: cannot parse invalid wire-format data", inbox.ErrUndecodable)
		}
		return record(e), nil
	})
	k.publish(t, failing.record(), undecodable.record(), consumed.record())
	waittest.Eventually(t, 10*time.Second, func() bool { return len(effects(t, pool)) == 2 }, "the effects never committed")

	for _, failed := range []struct{ name, id, errorType string }{
		{"a failing handler", failing.id, "*errors.errorString"},
		{"an undecodable record, sent to the dead letters", undecodable.id, "undecodable"},
	} {
		span := consumerSpan(t, spans, failed.id)
		if span.Status.Code != codes.Error || span.Status.Description != "" {
			t.Errorf("%s: status %v, want an error without a description", failed.name, span.Status)
		}
		if got := attributeOf(span, "error.type"); got != failed.errorType {
			t.Errorf("%s: error.type = %q, want %q", failed.name, got, failed.errorType)
		}
	}
	waittest.Eventually(t, 10*time.Second, func() bool { return len(spansOf(spans, failing.id)) == 2 }, "no span of the second attempt")
	for name, span := range map[string]tracetest.SpanStub{
		"the second attempt": spansOf(spans, failing.id)[1],
		"a consumed event":   consumerSpan(t, spans, consumed.id),
	} {
		if span.Status.Code != codes.Unset || attributeOf(span, "error.type") != "" {
			t.Errorf("%s: status %v and error.type %q, want neither", name, span.Status, attributeOf(span, "error.type"))
		}
	}
}

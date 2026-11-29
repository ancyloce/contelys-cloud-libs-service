// Package consumerspan traces the processing of one message, an event that the inbox consumes or a
// job that jobqueue works, in the consumer span of the OpenTelemetry conventions for messaging
// (ADR 0026).
package consumerspan

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// Message is the message whose processing a span traces.
type Message struct {
	// System is its messaging.system, such as "kafka" or "river".
	System string
	// Destination is its messaging.destination.name: a topic or a queue.
	Destination string
	// ID is its messaging.message.id.
	ID string
	// Carrier holds the producer's traceparent and tracestate, or neither.
	Carrier propagation.TextMapCarrier
}

// Measured are the attributes that the span of processing m and a histogram of its duration share:
// messaging.system, messaging.operation.name "process" and messaging.destination.name.
func (m Message) Measured() []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.String("messaging.system", m.System),
		attribute.String("messaging.operation.name", "process"),
		attribute.String("messaging.destination.name", m.Destination),
	}
}

// Start starts the span "process <destination>" of kind consumer, with m's Measured attributes,
// messaging.operation.type "process", messaging.message.id and attrs. The span is the root of a
// trace of its own, linked to the producer's span when m's traceparent names a valid one, as
// issue 11 of the phase 1 platform asks for an asynchronous step.
func Start(ctx context.Context, tracer trace.Tracer, m Message, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	opts := []trace.SpanStartOption{
		trace.WithNewRoot(),
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(m.Measured()...),
		trace.WithAttributes(
			attribute.String("messaging.operation.type", "process"),
			attribute.String("messaging.message.id", m.ID),
		),
		trace.WithAttributes(attrs...),
	}
	if producer := trace.SpanContextFromContext(propagation.TraceContext{}.Extract(context.Background(), m.Carrier)); producer.IsValid() {
		opts = append(opts, trace.WithLinks(trace.Link{SpanContext: producer}))
	}
	return tracer.Start(ctx, "process "+m.Destination, opts...)
}

// Fail records on span that the processing failed, with errorType as error.type and the error
// status. The status has no description: the conventions set one only when it "is not expected to
// contain sensitive details", and an error's text may carry personal data, such as the address in
// a mail server's refusal.
func Fail(span trace.Span, errorType string) {
	span.SetAttributes(attribute.String("error.type", errorType))
	span.SetStatus(codes.Error, "")
}

// ErrorType is the error.type of err: its Go type, as %T names it. The name is one of few and
// carries none of the error's text, and River's own outcomes, such as *rivertype.JobCancelError,
// keep their names.
func ErrorType(err error) string {
	return fmt.Sprintf("%T", err)
}

// Package telemetry makes a domain service trace with W3C Trace Context and write log lines that
// carry the trace identifier, so that a log line can be found from a trace (issue 11 of the
// phase 1 platform).
package telemetry

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"path"
	"strings"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/ancyloce/contelys-cloud-libs-service/internal/minimumauthority"
)

// Setup makes the process trace with W3C Trace Context. It installs the propagator and a tracer
// provider whose resource names the process as service, its service.name, and which hands
// finished spans to exporter in batches, or drops them when exporter is nil.
// It returns a logger that writes one JSON line to out for each record, with the trace_id and
// span_id of the context that the record is logged with, and the function that flushes the
// spans and stops the provider.
func Setup(service string, exporter sdktrace.SpanExporter, out io.Writer) (*slog.Logger, func(context.Context) error) {
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(resource.NewSchemaless(attribute.String("service.name", service))),
	)
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	return slog.New(traced{slog.NewJSONHandler(out, nil)}), provider.Shutdown
}

// Handler continues the trace that an incoming request's traceparent header names, or starts
// one, for every request that next serves. Its span is named by the request's method and route, as
// the semantic conventions name a server span, and carries the route as http.route once a pattern
// has routed the request (ADR 0026). operation is handed to otelhttp, which names no span by it.
// A request to a shared operation whose path names a principal is recorded with the
// operation's route in place of its path, in url.path too, so that no span keeps the principal's
// identifier.
func Handler(next http.Handler, operation string) http.Handler {
	routed := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		span := trace.SpanFromContext(r.Context())
		if route, shared := sharedRoute(r.URL.Path); shared {
			span.SetAttributes(attribute.String("url.path", route))
		}
		next.ServeHTTP(w, r)
		if route := routeOf(r); route != "" {
			span.SetAttributes(attribute.String("http.route", route))
		}
	})
	return otelhttp.NewHandler(routed, operation, otelhttp.WithSpanNameFormatter(serverSpanName))
}

// Transport makes every call through base carry the trace of the request's context in a
// traceparent header, under a client span of its own. A call to a shared operation whose path
// names a principal is recorded with the operation's route in place of its path: the span is
// named by the method and the route, carries the route as url.template, and its url.full holds
// the route.
func Transport(base http.RoundTripper) http.RoundTripper {
	return otelhttp.NewTransport(routeOnClientSpan{base}, otelhttp.WithSpanNameFormatter(clientSpanName))
}

// sharedRoute returns the route that spans record for a path of the collection of a shared
// operation whose paths name a principal, whatever the rest of the path, so that a path that the
// operation refuses keeps no identifier either.
func sharedRoute(urlPath string) (string, bool) {
	if strings.HasPrefix(path.Clean("/"+urlPath)+"/", minimumauthority.Collection) {
		return minimumauthority.Route, true
	}
	return "", false
}

// routeOf is the route of a request: the route of a shared operation, or the path of the pattern
// that routed the request, as otelhttp derives it, or nothing before a pattern has routed it.
func routeOf(r *http.Request) string {
	if route, shared := sharedRoute(r.URL.Path); shared {
		return route
	}
	if i := strings.IndexByte(r.Pattern, '/'); i >= 0 {
		return r.Pattern[i:]
	}
	return ""
}

// methods are the methods that the semantic conventions name; a span names any other "HTTP".
var methods = map[string]bool{
	http.MethodConnect: true, http.MethodDelete: true, http.MethodGet: true, http.MethodHead: true,
	http.MethodOptions: true, http.MethodPatch: true, http.MethodPost: true, http.MethodPut: true,
	http.MethodTrace: true,
}

// spanName is "{method} {route}", or "{method}" without a route, as the semantic conventions name
// an HTTP span, with "HTTP" for a method that they do not name.
func spanName(method, route string) string {
	if !methods[method] {
		method = "HTTP"
	}
	if route == "" {
		return method
	}
	return method + " " + route
}

// serverSpanName names a server span as otelhttp names it by default, but from the route of a
// shared operation too.
func serverSpanName(_ string, r *http.Request) string {
	return spanName(r.Method, routeOf(r))
}

// clientSpanName names the client span of a call to a shared operation by its route, and any
// other as otelhttp names it by default.
func clientSpanName(_ string, r *http.Request) string {
	if route, shared := sharedRoute(r.URL.Path); shared {
		return spanName(r.Method, route)
	}
	return "HTTP " + r.Method
}

// routeOnClientSpan replaces, on the client span of a call to a shared operation, the url.full that
// otelhttp has recorded with one that holds the operation's route in place of the path, and adds
// the route as url.template. It runs within otelhttp's transport, once the span has its attributes.
type routeOnClientSpan struct{ base http.RoundTripper }

func (s routeOnClientSpan) RoundTrip(r *http.Request) (*http.Response, error) {
	if route, shared := sharedRoute(r.URL.Path); shared {
		trace.SpanFromContext(r.Context()).SetAttributes(
			attribute.String("url.full", r.URL.Scheme+"://"+r.URL.Host+route),
			attribute.String("url.template", route))
	}
	return s.base.RoundTrip(r)
}

// traced adds the trace and span identifiers of a record's context to the record.
type traced struct{ slog.Handler }

func (h traced) Handle(ctx context.Context, record slog.Record) error {
	if span := trace.SpanContextFromContext(ctx); span.IsValid() {
		record.AddAttrs(
			slog.String("trace_id", span.TraceID().String()),
			slog.String("span_id", span.SpanID().String()),
		)
	}
	return h.Handler.Handle(ctx, record)
}

func (h traced) WithAttrs(attrs []slog.Attr) slog.Handler {
	return traced{h.Handler.WithAttrs(attrs)}
}

func (h traced) WithGroup(name string) slog.Handler {
	return traced{h.Handler.WithGroup(name)}
}

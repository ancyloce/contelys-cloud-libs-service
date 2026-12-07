package barrier_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/ancyloce/contelys-cloud-libs-service/telemetry"
)

// keptSpans is the test's exporter, which keeps its spans when the provider shuts down.
type keptSpans struct{ *tracetest.InMemoryExporter }

func (keptSpans) Shutdown(context.Context) error { return nil }

// route is the template of the shared operation, as its contract names it.
const route = "/internal/v1/minimum-authority-versions/{kind}/{id}"

func TestTheSpansOfTheSharedOperationNameItsRouteAndNotThePrincipal(t *testing.T) {
	s := newService(t)
	// A registered domain service traces each route where it registers it, as the template's
	// router does, or traces its whole handler.
	routed := http.NewServeMux()
	routed.Handle("PUT "+route, telemetry.Handler(s.handler, "PUT "+route))
	for name, handler := range map[string]http.Handler{
		"traced where it is registered": routed,
		"traced as a whole":             telemetry.Handler(s.handler, "registered domain service"),
	} {
		t.Run(name, func(t *testing.T) {
			spans := tracetest.NewInMemoryExporter()
			_, shutdown := telemetry.Setup("projects", keptSpans{spans}, io.Discard)
			t.Cleanup(func() { _ = shutdown(context.Background()) })
			server := httptest.NewServer(handler)
			t.Cleanup(server.Close)

			// The operation installs the minimum of a principal, and refuses a kind that it does not
			// know with 400.
			for kind, status := range map[string]int{"principal": http.StatusNoContent, "principals": http.StatusBadRequest} {
				request, err := http.NewRequest(http.MethodPut,
					server.URL+"/internal/v1/minimum-authority-versions/"+kind+"/"+principal,
					strings.NewReader(`{"minimumAuthorityVersion":4}`))
				if err != nil {
					t.Fatal(err)
				}
				request.Header.Set("Content-Type", "application/json")
				request.Header.Set("Authorization", "Bearer "+s.token(t, "identity"))
				response, err := (&http.Client{Transport: telemetry.Transport(http.DefaultTransport)}).Do(request)
				if err != nil {
					t.Fatal(err)
				}
				response.Body.Close()
				if response.StatusCode != status {
					t.Fatalf("PUT of kind %s = %d, want %d", kind, response.StatusCode, status)
				}
			}
			server.Close()
			if err := shutdown(context.Background()); err != nil {
				t.Fatalf("shutdown: %v", err)
			}

			kinds := map[trace.SpanKind]bool{}
			for _, span := range spans.GetSpans() {
				kinds[span.SpanKind] = true
				if strings.Contains(fmt.Sprint(span.Name, span.Attributes, span.Events, span.Links, span.Status), principal) {
					t.Errorf("the %s span %q holds the principal's identifier: %v", span.SpanKind, span.Name, span.Attributes)
				}
				if span.Name != "PUT "+route {
					t.Errorf("the %s span is named %q, want %q", span.SpanKind, span.Name, "PUT "+route)
				}
				attributes := attribute.NewSet(span.Attributes...)
				key := attribute.Key("http.route")
				if span.SpanKind == trace.SpanKindClient {
					key = "url.template"
				}
				if got, _ := attributes.Value(key); got.AsString() != route {
					t.Errorf("the %s span's %s = %q, want %q", span.SpanKind, key, got.AsString(), route)
				}
			}
			if !kinds[trace.SpanKindServer] || !kinds[trace.SpanKindClient] {
				t.Errorf("span kinds recorded = %v, want a server span and a client span", kinds)
			}
		})
	}
}

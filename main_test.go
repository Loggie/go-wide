package wide_test

import (
	"context"
	"os"
	"strings"
	"sync"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// logs collects every log record the package emits. Tests run in parallel, so helpers pick records by span.
var logs = &memExporter{} //nolint:gochecknoglobals // installed by TestMain, read by the helpers

func TestMain(m *testing.M) {
	otel.SetLoggerProvider(sdklog.NewLoggerProvider(sdklog.WithProcessor(sdklog.NewSimpleProcessor(logs))))
	os.Exit(m.Run())
}

type memExporter struct {
	mu      sync.Mutex
	records []sdklog.Record
}

func (e *memExporter) Export(_ context.Context, records []sdklog.Record) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, r := range records {
		e.records = append(e.records, r.Clone())
	}

	return nil
}

func (*memExporter) Shutdown(context.Context) error   { return nil }
func (*memExporter) ForceFlush(context.Context) error { return nil }

// exceptionLogs returns the exception log records correlated with span.
func exceptionLogs(span sdktrace.ReadOnlySpan) []sdklog.Record {
	logs.mu.Lock()
	defer logs.mu.Unlock()

	var out []sdklog.Record
	for _, r := range logs.records {
		if r.EventName() == "exception" && r.SpanID() == span.SpanContext().SpanID() &&
			r.TraceID() == span.SpanContext().TraceID() {
			out = append(out, r)
		}
	}

	return out
}

func logAttrs(r sdklog.Record) map[string]attribute.Value {
	m := map[string]attribute.Value{}
	r.WalkAttributes(func(kv attribute.KeyValue) bool {
		m[string(kv.Key)] = kv.Value
		return true
	})

	return m
}

// checkNoExceptions asserts that span has no exception events and no exception logs: errors are not exceptions.
func checkNoExceptions(t *testing.T, span sdktrace.ReadOnlySpan) {
	t.Helper()
	for _, ev := range span.Events() {
		if ev.Name == "exception" {
			t.Errorf("exception span event: %v", ev.Attributes)
		}
	}

	if n := len(exceptionLogs(span)); n != 0 {
		t.Errorf("exception logs = %d, want 0", n)
	}
}

// checkPanicLog asserts that a recovered panic with message msg was logged once as an exception, correlated
// with span, and not added to the span as an event.
func checkPanicLog(t *testing.T, span sdktrace.ReadOnlySpan, msg string) {
	t.Helper()
	for _, ev := range span.Events() {
		if ev.Name == "exception" {
			t.Errorf("exception span event: %v", ev.Attributes)
		}
	}

	recs := exceptionLogs(span)
	if len(recs) != 1 {
		t.Fatalf("exception logs = %d, want 1", len(recs))
	}

	r := recs[0]
	if r.Severity() != log.SeverityError || r.SeverityText() != "ERROR" {
		t.Errorf("severity = %v %q, want ERROR", r.Severity(), r.SeverityText())
	}

	a := logAttrs(r)
	if a["exception.message"].AsString() != msg || a["exception.type"].AsString() != "string" {
		t.Errorf("exception.type/message = %v / %v", a["exception.type"], a["exception.message"])
	}

	if !strings.Contains(a["exception.stacktrace"].AsString(), "_test.go") {
		t.Errorf("exception.stacktrace = %q", a["exception.stacktrace"].AsString())
	}
}

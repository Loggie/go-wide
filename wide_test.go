package wide_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/loggie/go-wide"
)

// record runs fn inside a wide event and returns the ended span.
func record(t *testing.T, fn func(ctx context.Context)) sdktrace.ReadOnlySpan {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	ctx, span := tp.Tracer("test").Start(t.Context(), "op")
	fn(wide.NewContext(ctx, span))
	span.End()

	return rec.Ended()[0]
}

func attrs(span sdktrace.ReadOnlySpan) map[string]attribute.Value {
	m := map[string]attribute.Value{}
	for _, kv := range span.Attributes() {
		m[string(kv.Key)] = kv.Value
	}

	return m
}

func TestOutsideRequestIsNoop(t *testing.T) {
	t.Parallel()

	ctx := t.Context()

	wide.Set(ctx, attribute.String("a", "b"))
	wide.Add(ctx, "n", 1)
	wide.Error(ctx, errors.New("boom"))
}

func TestSetAdd(t *testing.T) {
	t.Parallel()

	span := record(t, func(ctx context.Context) {
		wide.Set(ctx, attribute.String("app.key", "k"))
		wide.Add(ctx, "app.retries", 2)
		wide.Add(ctx, "app.retries", 3)
	})

	a := attrs(span)
	if a["app.key"].AsString() != "k" {
		t.Errorf("app.key = %v", a["app.key"])
	}

	if a["app.retries"].AsInt64() != 5 {
		t.Errorf("app.retries = %v, want 5", a["app.retries"])
	}
}

func TestError(t *testing.T) {
	t.Parallel()

	err := status.Error(codes.NotFound, "nope")
	span := record(t, func(ctx context.Context) {
		wide.Error(ctx, err)
		wide.Error(ctx, err)
		wide.Error(ctx, nil)
	})

	a := attrs(span)
	if a["error.type"].AsString() != "NOT_FOUND" {
		t.Errorf("error.type = %v", a["error.type"])
	}

	if fn := a["code.function.name"].AsString(); !strings.HasSuffix(fn, "wide_test.TestError.func1") {
		t.Errorf("code.function.name = %q", fn)
	}

	if !strings.HasSuffix(a["code.file.path"].AsString(), "wide_test.go") || a["code.line.number"].AsInt64() == 0 {
		t.Errorf("code.file.path/line = %v:%v", a["code.file.path"], a["code.line.number"])
	}

	checkNoExceptions(t, span)
}

func TestErrorType(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		err  error
		want string
	}{
		{status.Error(codes.Unavailable, "x"), "UNAVAILABLE"},
		{status.Error(codes.InvalidArgument, "x"), "INVALID_ARGUMENT"},
		{fmt.Errorf("wrapped: %w", context.DeadlineExceeded), "DEADLINE_EXCEEDED"},
		{context.Canceled, "CANCELLED"},
		{status.Error(codes.Unknown, "x"), "_OTHER"},
		{errors.New("plain"), "_OTHER"},
	} {
		if got := wide.ErrorType(tt.err); got != tt.want {
			t.Errorf("ErrorType(%v) = %q, want %q", tt.err, got, tt.want)
		}
	}
}

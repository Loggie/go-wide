// Package wide makes a request's SERVER span its single wide event.
// Handlers add fields with Set, Add and Error instead of logging or
// opening child spans.
package wide

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"runtime/debug"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const logScope = "github.com/loggie/go-wide"

// ErrorTypePanic is error.type for a recovered panic.
const ErrorTypePanic = "PANIC"

type ctxKey struct{}

type event struct {
	span trace.Span

	mu       sync.Mutex
	counters map[string]int64
	panicked atomic.Bool
}

// NewContext makes span the wide event of ctx.
func NewContext(ctx context.Context, span trace.Span) context.Context {
	return context.WithValue(ctx, ctxKey{}, &event{
		span:     span,
		counters: map[string]int64{},
	})
}

func from(ctx context.Context) *event {
	e, _ := ctx.Value(ctxKey{}).(*event)
	return e
}

// Set adds attributes to the wide event.
func Set(ctx context.Context, attrs ...attribute.KeyValue) {
	if e := from(ctx); e != nil {
		e.span.SetAttributes(attrs...)
	}
}

// Add adds n to the counter key.
func Add(ctx context.Context, key string, n int64) {
	e := from(ctx)
	if e == nil {
		return
	}

	e.mu.Lock()
	e.counters[key] += n
	v := e.counters[key]
	e.mu.Unlock()

	e.span.SetAttributes(attribute.Int64(key, v))
}

// Error records error.type and code.* (the caller of Error).
func Error(ctx context.Context, err error) {
	e := from(ctx)
	if e == nil || err == nil {
		return
	}

	attrs := []attribute.KeyValue{semconv.ErrorTypeKey.String(ErrorType(err))}
	if pc, file, line, ok := runtime.Caller(1); ok {
		attrs = append(attrs, semconv.CodeFilePath(file), semconv.CodeLineNumber(line))
		if fn := runtime.FuncForPC(pc); fn != nil {
			attrs = append(attrs, semconv.CodeFunctionName(fn.Name()))
		}
	}

	e.span.SetAttributes(attrs...)
}

// recordPanic must be called from the deferred recover so the stack is the panicking one.
func (e *event) recordPanic(ctx context.Context, p any) {
	e.panicked.Store(true)
	e.span.SetAttributes(semconv.ErrorTypeKey.String(ErrorTypePanic))

	msg := fmt.Sprint(p)
	var r log.Record
	r.SetEventName(semconv.ExceptionEventName)
	r.SetTimestamp(time.Now())
	r.SetSeverity(log.SeverityError)
	r.SetSeverityText("ERROR")
	r.SetBody(attribute.StringValue(msg))
	r.AddAttributes(
		semconv.ExceptionType(fmt.Sprintf("%T", p)),
		semconv.ExceptionMessage(msg),
		semconv.ExceptionStacktrace(string(debug.Stack())),
	)

	otel.Logger(logScope).Emit(ctx, r)
}

func (e *event) hasPanicked() bool {
	return e.panicked.Load()
}

// ErrorType returns error.type for err: the canonical gRPC code name (e.g. NOT_FOUND, DEADLINE_EXCEEDED for a
// context deadline), or _OTHER.
func ErrorType(err error) string {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return canonicalCode(codes.DeadlineExceeded)
	case errors.Is(err, context.Canceled):
		return canonicalCode(codes.Canceled)
	}

	if s, ok := status.FromError(err); ok && s.Code() != codes.OK && s.Code() != codes.Unknown {
		return canonicalCode(s.Code())
	}

	return semconv.ErrorTypeOther.Value.AsString()
}

func canonicalCode(c codes.Code) string {
	switch c {
	case codes.OK:
		return "OK"
	case codes.Canceled:
		return "CANCELLED"
	case codes.Unknown:
		return "UNKNOWN"
	case codes.InvalidArgument:
		return "INVALID_ARGUMENT"
	case codes.DeadlineExceeded:
		return "DEADLINE_EXCEEDED"
	case codes.NotFound:
		return "NOT_FOUND"
	case codes.AlreadyExists:
		return "ALREADY_EXISTS"
	case codes.PermissionDenied:
		return "PERMISSION_DENIED"
	case codes.ResourceExhausted:
		return "RESOURCE_EXHAUSTED"
	case codes.FailedPrecondition:
		return "FAILED_PRECONDITION"
	case codes.Aborted:
		return "ABORTED"
	case codes.OutOfRange:
		return "OUT_OF_RANGE"
	case codes.Unimplemented:
		return "UNIMPLEMENTED"
	case codes.Internal:
		return "INTERNAL"
	case codes.Unavailable:
		return "UNAVAILABLE"
	case codes.DataLoss:
		return "DATA_LOSS"
	case codes.Unauthenticated:
		return "UNAUTHENTICATED"
	default:
		return strconv.FormatUint(uint64(c), 10)
	}
}

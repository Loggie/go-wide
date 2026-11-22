package wide_test

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/loggie/go-wide"
)

var serviceOpts = []wide.ServiceOption{wide.WithGRPCFaaS()} //nolint:gochecknoglobals // test fixture

func TestInterceptor(t *testing.T) {
	t.Parallel()

	intercept := wide.NewService(serviceOpts...).UnaryInterceptor()
	info := &grpc.UnaryServerInfo{FullMethod: "/app.v1.Service/Get"}
	md := metadata.Pairs(":authority", "app.example:443", "x-forwarded-for", "203.0.113.7, 10.0.0.1",
		"user-agent", "ua/1")

	call := func(handler grpc.UnaryHandler) (sdktrace.ReadOnlySpan, error) {
		var err error
		span := record(t, func(ctx context.Context) {
			ctx = metadata.NewIncomingContext(ctx, md)
			ctx, cancel := context.WithTimeout(ctx, time.Minute)
			defer cancel()
			_, err = intercept(ctx, nil, info, handler)
		})

		return span, err
	}

	first, err := call(func(context.Context, any) (any, error) { return "ok", nil })
	if err != nil {
		t.Fatal(err)
	}

	a := attrs(first)
	if first.Name() != "app.v1.Service/Get" {
		t.Errorf("name = %q", first.Name())
	}

	for k, want := range map[string]attribute.Value{
		"client.address":      attribute.StringValue("203.0.113.7"),
		"server.address":      attribute.StringValue("app.example"),
		"server.port":         attribute.Int64Value(443),
		"user_agent.original": attribute.StringValue("ua/1"),
		"faas.coldstart":      attribute.BoolValue(true),
		"faas.trigger":        attribute.StringValue("http"),
	} {
		if a[k] != want {
			t.Errorf("%s = %v, want %v", k, a[k], want)
		}
	}

	if d := a["wide.rpc.deadline_ms"].AsInt64(); d <= 0 || d > time.Minute.Milliseconds() {
		t.Errorf("wide.rpc.deadline_ms = %d", d)
	}

	if _, ok := a["error.type"]; ok {
		t.Error("error.type set on success")
	}

	failed, err := call(func(context.Context, any) (any, error) { return nil, status.Error(codes.Internal, "x") })
	if status.Code(err) != codes.Internal {
		t.Fatalf("err = %v", err)
	}

	a = attrs(failed)
	if a["faas.coldstart"].AsBool() || a["error.type"].AsString() != "INTERNAL" {
		t.Errorf("coldstart = %v, error.type = %v", a["faas.coldstart"], a["error.type"])
	}

	checkNoExceptions(t, failed)
}

func TestInterceptorZeroConfig(t *testing.T) {
	t.Parallel()

	intercept := wide.NewService().UnaryInterceptor()
	span := record(t, func(ctx context.Context) {
		ctx, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		_, _ = intercept(ctx, nil, &grpc.UnaryServerInfo{FullMethod: "/s/M"},
			func(context.Context, any) (any, error) { return "ok", nil })
	})

	a := attrs(span)
	for k := range a {
		if strings.HasPrefix(k, "faas.") {
			t.Errorf("unexpected %s", k)
		}
	}
}

func TestInterceptorRecoversPanic(t *testing.T) {
	t.Parallel()

	intercept := wide.NewService(serviceOpts...).UnaryInterceptor()
	var err error
	span := record(t, func(ctx context.Context) {
		_, err = intercept(ctx, nil, &grpc.UnaryServerInfo{FullMethod: "/s/M"},
			func(context.Context, any) (any, error) { panic("kaboom") })
	})

	if status.Code(err) != codes.Internal {
		t.Fatalf("err = %v, want INTERNAL", err)
	}

	if got := attrs(span)["error.type"].AsString(); got != wide.ErrorTypePanic {
		t.Errorf("error.type = %q", got)
	}

	checkPanicLog(t, span, "kaboom")
}

// fakeStream receives n messages, then [io.EOF].
type fakeStream struct {
	grpc.ServerStream

	ctx context.Context //nolint:containedctx // returned by Context
	n   int
}

func (s *fakeStream) Context() context.Context { return s.ctx }

func (s *fakeStream) RecvMsg(any) error {
	if s.n == 0 {
		return io.EOF
	}

	s.n--
	return nil
}

func (*fakeStream) SendMsg(any) error { return nil }

func TestStreamInterceptor(t *testing.T) {
	t.Parallel()

	svc := wide.NewService(serviceOpts...)
	info := &grpc.StreamServerInfo{FullMethod: "/app.v1.Service/Batch"}

	// A unary RPC first, so the stream isn't the cold start.
	record(t, func(ctx context.Context) {
		_, _ = svc.UnaryInterceptor()(ctx, nil, &grpc.UnaryServerInfo{FullMethod: "/s/M"},
			func(context.Context, any) (any, error) { return "ok", nil })
	})

	span := record(t, func(ctx context.Context) {
		err := svc.StreamInterceptor()(
			nil,
			&fakeStream{ctx: ctx, n: 3},
			info,
			func(_ any, ss grpc.ServerStream) error {
				wide.Set(ss.Context(), attribute.Bool("app.handler", true))
				for ss.RecvMsg(nil) == nil {
					if err := ss.SendMsg(nil); err != nil {
						return err
					}
				}

				return nil
			},
		)
		if err != nil {
			t.Error(err)
		}
	})

	a := attrs(span)
	if span.Name() != "app.v1.Service/Batch" {
		t.Errorf("name = %q", span.Name())
	}

	for k, want := range map[string]int64{"wide.rpc.messages.received": 3, "wide.rpc.messages.sent": 3} {
		if a[k].AsInt64() != want {
			t.Errorf("%s = %v, want %d", k, a[k], want)
		}
	}

	if !a["app.handler"].AsBool() {
		t.Error("app.handler not set: handler's stream context lacks the wide event")
	}

	if a["faas.coldstart"].AsBool() {
		t.Error("faas.coldstart = true on the second RPC")
	}

	if _, ok := a["error.type"]; ok {
		t.Error("error.type set on success")
	}
}

func TestStreamInterceptorErrorsAndPanics(t *testing.T) {
	t.Parallel()

	info := &grpc.StreamServerInfo{FullMethod: "/s/Stream"}
	for _, tt := range []struct {
		name    string
		handler grpc.StreamHandler
		want    string
	}{
		{"error", func(any, grpc.ServerStream) error { return status.Error(codes.Unavailable, "x") }, "UNAVAILABLE"},
		{"panic", func(any, grpc.ServerStream) error { panic("kaboom") }, wide.ErrorTypePanic},
	} {
		var err error
		span := record(t, func(ctx context.Context) {
			err = wide.NewService(serviceOpts...).
				StreamInterceptor()(
				nil,
				&fakeStream{ctx: ctx},
				info,
				tt.handler,
			)
		})

		if err == nil {
			t.Errorf("%s: no error returned", tt.name)
		}

		if got := attrs(span)["error.type"].AsString(); got != tt.want {
			t.Errorf("%s: error.type = %q, want %q", tt.name, got, tt.want)
		}

		if tt.want == wide.ErrorTypePanic {
			checkPanicLog(t, span, "kaboom")
		} else {
			checkNoExceptions(t, span)
		}
	}
}

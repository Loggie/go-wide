package wide

import (
	"context"
	"strings"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

const (
	fieldRPCDeadlineMS       = "wide.rpc.deadline_ms"
	fieldRPCMessagesReceived = "wide.rpc.messages.received"
	fieldRPCMessagesSent     = "wide.rpc.messages.sent"
)

// ServiceOption configures NewService.
type ServiceOption func(c *serviceConfig)

type serviceConfig struct {
	faas bool
}

// WithGRPCFaaS adds faas.trigger and faas.coldstart.
func WithGRPCFaaS() ServiceOption {
	return func(c *serviceConfig) { c.faas = true }
}

func newServiceConfig(opts []ServiceOption) serviceConfig {
	var c serviceConfig
	for _, o := range opts {
		o(&c)
	}
	return c
}

// Service makes each RPC's SERVER span its wide event.
type Service struct {
	cfg    serviceConfig
	served atomic.Bool
}

// NewService returns a Service configured by opts.
func NewService(opts ...ServiceOption) *Service {
	return &Service{cfg: newServiceConfig(opts)}
}

// UnaryInterceptor names the span "pkg.Service/Method", adds transport fields and the deadline (and faas.* with
// WithGRPCFaaS), records the returned error and turns panics into INTERNAL.
func (s *Service) UnaryInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		ctx, e := s.start(ctx, info.FullMethod)
		var resp any
		err := recoverPanic(ctx, e, func() error {
			var handlerErr error
			resp, handlerErr = handler(ctx, req)
			return handlerErr
		})
		e.finish(err)
		return resp, err
	}
}

// StreamInterceptor names the span "pkg.Service/Method", adds transport fields and the deadline (and faas.* with
// WithGRPCFaaS), counts messages received and sent, records the returned error and turns panics into INTERNAL.
func (s *Service) StreamInterceptor() grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		ctx, e := s.start(ss.Context(), info.FullMethod)
		ws := &wideStream{ServerStream: ss, ctx: ctx}
		Add(ctx, fieldRPCMessagesReceived, 0)
		Add(ctx, fieldRPCMessagesSent, 0)
		err := recoverPanic(ctx, e, func() error { return handler(srv, ws) })
		e.finish(err)
		return err
	}
}

func (s *Service) start(ctx context.Context, fullMethod string) (context.Context, *event) {
	span := trace.SpanFromContext(ctx)
	ctx = NewContext(ctx, span)

	span.SetName(strings.TrimPrefix(fullMethod, "/"))
	span.SetAttributes(transportAttributes(ctx)...)

	if s.cfg.faas {
		span.SetAttributes(semconv.FaaSTriggerHTTP,
			semconv.FaaSColdstart(!s.served.Swap(true)))
	}

	if deadline, ok := ctx.Deadline(); ok {
		ms := int(time.Until(deadline).Milliseconds())
		span.SetAttributes(attribute.Int(fieldRPCDeadlineMS, ms))
	}

	return ctx, from(ctx)
}

func (e *event) finish(err error) {
	if err != nil && !e.hasPanicked() {
		e.span.SetAttributes(semconv.ErrorTypeKey.String(ErrorType(err)))
	}
}

func recoverPanic(ctx context.Context, e *event, fn func() error) error {
	var err error
	func() {
		defer func() {
			if r := recover(); r != nil {
				e.recordPanic(ctx, r)
				err = status.Error(codes.Internal, "internal error")
			}
		}()
		err = fn()
	}()
	return err
}

type wideStream struct {
	grpc.ServerStream

	ctx context.Context
}

func (s *wideStream) Context() context.Context { return s.ctx }

func (s *wideStream) RecvMsg(m any) error {
	err := s.ServerStream.RecvMsg(m)
	if err == nil {
		Add(s.ctx, fieldRPCMessagesReceived, 1)
	}
	return err
}

func (s *wideStream) SendMsg(m any) error {
	err := s.ServerStream.SendMsg(m)
	if err == nil {
		Add(s.ctx, fieldRPCMessagesSent, 1)
	}
	return err
}

func transportAttributes(ctx context.Context) []attribute.KeyValue {
	attrs := []attribute.KeyValue{
		semconv.NetworkProtocolName("http"),
		semconv.NetworkProtocolVersion("2"),
		semconv.NetworkTransportTCP,
	}
	md, _ := metadata.FromIncomingContext(ctx)

	var peerHost string
	if p, ok := peer.FromContext(ctx); ok && p.Addr != nil {
		peerHost, _ = splitHostPort(p.Addr.String())
		attrs = append(attrs, peerAddrAttributes(p.Addr.String())...)
	}

	// Behind a proxy the first X-Forwarded-For hop is the caller.
	if xff := firstMD(md, "x-forwarded-for"); xff != "" {
		client, _, _ := strings.Cut(xff, ",")
		attrs = append(attrs, semconv.ClientAddress(strings.TrimSpace(client)))
	} else if peerHost != "" {
		attrs = append(attrs, semconv.ClientAddress(peerHost))
	}

	if authority := firstMD(md, ":authority"); authority != "" {
		host, port := splitHostPort(authority)
		attrs = append(attrs, semconv.ServerAddress(host))
		if port > 0 {
			attrs = append(attrs, semconv.ServerPort(port))
		}
	}

	if ua := firstMD(md, "user-agent"); ua != "" {
		attrs = append(attrs, semconv.UserAgentOriginal(ua))
	}
	return attrs
}

package wide

import (
	"cmp"
	"context"
	"net/url"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// ClientOption configures NewClient.
type ClientOption func(c *clientConfig)

type clientConfig struct {
	peerName      string
	peerNamespace string
}

// WithPeerService sets service.peer.name and service.peer.namespace.
func WithPeerService(name, namespace string) ClientOption {
	return func(c *clientConfig) {
		c.peerName = name
		c.peerNamespace = namespace
	}
}

func newClientConfig(opts []ClientOption) clientConfig {
	var c clientConfig
	for _, o := range opts {
		o(&c)
	}
	return c
}

// Client enriches grpc-go's CLIENT spans.
type Client struct {
	cfg clientConfig
}

// NewClient returns a Client configured by opts.
func NewClient(opts ...ClientOption) *Client {
	return &Client{cfg: newClientConfig(opts)}
}

// UnaryInterceptor names grpc-go's CLIENT span "pkg.Service/Method" and adds rpc.*, server.*, network.*,
// service.peer.* and tls.*.
func (c *Client) UnaryInterceptor() grpc.UnaryClientInterceptor {
	cfg := c.cfg
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker,
		opts ...grpc.CallOption,
	) error {
		span := trace.SpanFromContext(ctx)
		fullMethod := strings.TrimPrefix(method, "/")
		span.SetName(fullMethod)

		var p peer.Peer
		err := invoker(ctx, method, req, reply, cc, append(opts, grpc.Peer(&p))...)

		code := status.Code(err)
		attrs := []attribute.KeyValue{
			semconv.RPCSystemNameGRPC,
			semconv.RPCMethod(fullMethod),
			semconv.RPCResponseStatusCode(canonicalCode(code)),
			semconv.NetworkProtocolName("http"),
			semconv.NetworkProtocolVersion("2"),
			semconv.NetworkTransportTCP,
		}

		if cfg.peerName != "" {
			attrs = append(attrs, semconv.ServicePeerName(cfg.peerName))
		}

		if cfg.peerNamespace != "" {
			attrs = append(attrs, semconv.ServicePeerNamespace(cfg.peerNamespace))
		}

		attrs = append(attrs, targetAttributes(cc.CanonicalTarget())...)

		if p.Addr != nil {
			attrs = append(attrs, peerAddrAttributes(p.Addr.String())...)
		}

		if info, ok := p.AuthInfo.(credentials.TLSInfo); ok {
			attrs = append(attrs, tlsAttributes(&info.State)...)
		}

		span.SetAttributes(attrs...)
		return err
	}
}

// targetAttributes returns server.* attributes for a gRPC target string, see
// https://github.com/grpc/grpc/blob/master/doc/naming.md.
func targetAttributes(target string) []attribute.KeyValue {
	u, err := url.Parse(target)
	if err != nil {
		return nil
	}

	switch u.Scheme {
	case "unix", "unix-abstract":
		path := cmp.Or(u.Path, u.Opaque)
		if path == "" {
			return nil
		}
		return []attribute.KeyValue{semconv.ServerAddress(path)}
	}

	host, port := splitHostPort(cmp.Or(u.Opaque, strings.TrimPrefix(u.Path, "/")))
	if host == "" {
		return nil
	}

	attrs := []attribute.KeyValue{semconv.ServerAddress(host)}
	if port > 0 {
		attrs = append(attrs, semconv.ServerPort(port))
	}
	return attrs
}

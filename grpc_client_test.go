package wide_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	oteltracing "google.golang.org/grpc/experimental/opentelemetry"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats/opentelemetry"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/loggie/go-wide"
)

var clientOpts = []wide.ClientOption{ //nolint:gochecknoglobals // test fixture
	wide.WithPeerService("health", "demo"),
}

// clientSpanKeys are on every CLIENT span over bufconn, whose peer address "bufconn" has no port or IP type.
var clientSpanKeys = []string{ //nolint:gochecknoglobals // test fixture
	"rpc.system.name", "rpc.method", "rpc.response.status_code", "server.address", "server.port",
	"network.peer.address", "network.protocol.name", "network.protocol.version", "network.transport",
	"service.peer.name", "service.peer.namespace",
}

// healthServer serves the gRPC health service with "app" SERVING, failing every call with failCode if set,
// and records each call's metadata.
type healthServer struct {
	failCode codes.Code

	mu  sync.Mutex
	mds []metadata.MD
}

func (h *healthServer) intercept(
	ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler,
) (any, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	h.mu.Lock()
	h.mds = append(h.mds, md)
	h.mu.Unlock()

	if h.failCode != codes.OK {
		return nil, status.Error(h.failCode, "injected")
	}

	return handler(ctx, req)
}

// client dials a health server through grpc-go's OTel dial option (recording to rec) with the wide
// interceptor chained after it.
func (h *healthServer) client(t *testing.T, rec *tracetest.SpanRecorder, target string,
	creds credentials.TransportCredentials, serverOpts ...grpc.ServerOption,
) healthpb.HealthClient {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(append(serverOpts, grpc.UnaryInterceptor(h.intercept))...)
	hs := health.NewServer()
	hs.SetServingStatus("app", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(srv, hs)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	conn, err := grpc.NewClient(target,
		opentelemetry.DialOption(opentelemetry.Options{TraceOptions: oteltracing.TraceOptions{
			TracerProvider: tp, TextMapPropagator: propagation.TraceContext{},
		}}),
		grpc.WithChainUnaryInterceptor(wide.NewClient(clientOpts...).UnaryInterceptor()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(creds),
	)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = conn.Close() })
	return healthpb.NewHealthClient(conn)
}

// inRequest runs fn inside a wide event recorded by rec and returns its span context.
func inRequest(t *testing.T, rec *tracetest.SpanRecorder, fn func(ctx context.Context)) trace.SpanContext {
	t.Helper()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	ctx, span := tp.Tracer("test").Start(t.Context(), "GET /x", trace.WithSpanKind(trace.SpanKindServer))
	fn(wide.NewContext(ctx, span))
	span.End()

	return span.SpanContext()
}

func byKind(spans []sdktrace.ReadOnlySpan, kind trace.SpanKind) []sdktrace.ReadOnlySpan {
	var out []sdktrace.ReadOnlySpan
	for _, s := range spans {
		if s.SpanKind() == kind {
			out = append(out, s)
		}
	}

	return out
}

func TestClientSpans(t *testing.T) {
	t.Parallel()

	hs := &healthServer{}
	rec := tracetest.NewSpanRecorder()
	client := hs.client(t, rec, "passthrough:///app.test:8080", insecure.NewCredentials())

	server := inRequest(t, rec, func(ctx context.Context) {
		_, _ = client.Check(ctx, &healthpb.HealthCheckRequest{Service: "app"})
		_, _ = client.Check(ctx, &healthpb.HealthCheckRequest{Service: "missing"}) // NOT_FOUND
		_, _ = client.List(ctx, &healthpb.HealthListRequest{})
	})

	spans := rec.Ended()
	clients := byKind(spans, trace.SpanKindClient)
	wantNames := []string{
		"grpc.health.v1.Health/Check", "grpc.health.v1.Health/Check", "grpc.health.v1.Health/List",
	}

	if len(clients) != len(wantNames) {
		t.Fatalf("client spans = %d, want %d", len(clients), len(wantNames))
	}

	for i, s := range clients {
		if s.Name() != wantNames[i] {
			t.Errorf("span %d name = %q, want %q", i, s.Name(), wantNames[i])
		}

		if s.Parent().SpanID() != server.SpanID() {
			t.Errorf("span %d parent = %v, want the wide event", i, s.Parent().SpanID())
		}

		a := attrs(s)
		keys := make([]string, 0, len(a))
		for k := range a {
			keys = append(keys, k)
		}

		slices.Sort(keys)
		want := slices.Sorted(slices.Values(clientSpanKeys))
		if !slices.Equal(keys, want) {
			t.Errorf("span %d keys = %v, want %v", i, keys, want)
		}

		if a["server.address"].AsString() != "app.test" || a["server.port"].AsInt64() != 8080 ||
			a["service.peer.name"].AsString() != "health" || a["rpc.system.name"].AsString() != "grpc" {
			t.Errorf("span %d attrs = %v", i, a)
		}
	}

	if got := attrs(clients[1])["rpc.response.status_code"].AsString(); got != "NOT_FOUND" {
		t.Errorf("miss status = %q", got)
	}

	for _, md := range hs.mds {
		tp := md.Get("traceparent")
		if len(tp) != 1 || !strings.Contains(tp[0], server.TraceID().String()) {
			t.Errorf("traceparent = %v, want trace %s", tp, server.TraceID())
		}
	}
}

func TestClientSpanError(t *testing.T) {
	t.Parallel()

	hs := &healthServer{failCode: codes.Unavailable}
	rec := tracetest.NewSpanRecorder()
	client := hs.client(t, rec, "passthrough:///app.test:8080", insecure.NewCredentials())

	inRequest(t, rec, func(ctx context.Context) {
		_, _ = client.Check(ctx, &healthpb.HealthCheckRequest{Service: "app"})
	})

	c := byKind(rec.Ended(), trace.SpanKindClient)[0]

	a := attrs(c)
	if a["rpc.response.status_code"].AsString() != "UNAVAILABLE" {
		t.Errorf("attrs = %v", a)
	}

	checkNoExceptions(t, c)
}

func TestClientSpanTLS(t *testing.T) {
	t.Parallel()

	cert, pool := selfSigned(t, "app.test")
	hs := &healthServer{}
	rec := tracetest.NewSpanRecorder()
	creds := credentials.NewTLS(&tls.Config{RootCAs: pool, ServerName: "app.test", MinVersion: tls.VersionTLS12})
	client := hs.client(t, rec, "passthrough:///app.test:443", creds,
		grpc.Creds(credentials.NewServerTLSFromCert(&cert)))

	inRequest(t, rec, func(ctx context.Context) {
		if _, err := client.Check(ctx, &healthpb.HealthCheckRequest{Service: "app"}); err != nil {
			t.Error(err)
		}
	})

	a := attrs(byKind(rec.Ended(), trace.SpanKindClient)[0])
	leaf := cert.Leaf
	for k, v := range map[string]attribute.Value{
		"tls.protocol.name":     attribute.StringValue("tls"),
		"tls.protocol.version":  attribute.StringValue("1.3"),
		"tls.established":       attribute.BoolValue(true),
		"tls.resumed":           attribute.BoolValue(false),
		"tls.next_protocol":     attribute.StringValue("h2"),
		"tls.server.subject":    attribute.StringValue("CN=app.test"),
		"tls.server.issuer":     attribute.StringValue("CN=app.test"),
		"tls.server.not_before": attribute.StringValue(leaf.NotBefore.UTC().Format(time.RFC3339)),
		"tls.server.not_after":  attribute.StringValue(leaf.NotAfter.UTC().Format(time.RFC3339)),
		"server.port":           attribute.IntValue(443),
	} {
		if a[k] != v {
			t.Errorf("%s = %v, want %v", k, a[k].String(), v.String())
		}
	}

	if a["tls.cipher"].AsString() == "" || a["tls.curve"].AsString() == "" {
		t.Errorf("tls.cipher = %q, tls.curve = %q", a["tls.cipher"].AsString(), a["tls.curve"].AsString())
	}
}

// selfSigned returns a certificate for host and a pool that trusts it.
func selfSigned(t *testing.T, host string) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}

	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: host},
		DNSNames:     []string{host},
		NotBefore:    time.Now().Add(-time.Hour).Truncate(time.Second),
		NotAfter:     time.Now().Add(24 * time.Hour).Truncate(time.Second),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}

	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}

	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}

	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}, pool
}

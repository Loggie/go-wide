package wide

import (
	"net"
	"net/netip"
	"strconv"

	"go.opentelemetry.io/otel/attribute"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"google.golang.org/grpc/metadata"
)

// splitHostPort returns port 0 when it is absent or invalid.
func splitHostPort(hostport string) (string, int) {
	host, portStr, err := net.SplitHostPort(hostport)
	if err != nil {
		return hostport, 0
	}

	port, err := strconv.Atoi(portStr)
	if err != nil {
		return host, 0
	}

	return host, port
}

func networkType(host string) []attribute.KeyValue {
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return nil
	}

	if ip.Unmap().Is4() {
		return []attribute.KeyValue{semconv.NetworkTypeIPv4}
	}

	return []attribute.KeyValue{semconv.NetworkTypeIPv6}
}

func peerAddrAttributes(addr string) []attribute.KeyValue {
	host, port := splitHostPort(addr)
	attrs := []attribute.KeyValue{semconv.NetworkPeerAddress(host)}
	if port > 0 {
		attrs = append(attrs, semconv.NetworkPeerPort(port))
	}

	return append(attrs, networkType(host)...)
}

func firstMD(md metadata.MD, key string) string {
	if v := md.Get(key); len(v) > 0 {
		return v[0]
	}

	return ""
}

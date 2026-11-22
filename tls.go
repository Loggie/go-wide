package wide

import (
	"crypto/tls"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
)

func tlsAttributes(s *tls.ConnectionState) []attribute.KeyValue {
	attrs := []attribute.KeyValue{
		semconv.TLSProtocolNameTLS,
		semconv.TLSProtocolVersion(strings.TrimPrefix(tls.VersionName(s.Version), "TLS ")),
		semconv.TLSCipher(tls.CipherSuiteName(s.CipherSuite)),
		semconv.TLSEstablished(s.HandshakeComplete),
		semconv.TLSResumed(s.DidResume),
	}

	if s.CurveID != 0 {
		attrs = append(attrs, semconv.TLSCurve(s.CurveID.String())) // Go's name, e.g. X25519MLKEM768
	}

	if s.NegotiatedProtocol != "" {
		attrs = append(attrs, semconv.TLSNextProtocol(s.NegotiatedProtocol))
	}

	if len(s.PeerCertificates) > 0 {
		leaf := s.PeerCertificates[0]
		attrs = append(attrs,
			semconv.TLSServerSubject(leaf.Subject.String()),
			semconv.TLSServerIssuer(leaf.Issuer.String()),
			semconv.TLSServerNotBefore(leaf.NotBefore.UTC().Format(time.RFC3339)),
			semconv.TLSServerNotAfter(leaf.NotAfter.UTC().Format(time.RFC3339)),
		)
	}

	return attrs
}

package proxy

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"sort"
	"time"

	config "github.com/go-kratos/gateway/api/gateway/config/v1"
	"google.golang.org/protobuf/proto"
)

// defaultDrainTimeout is the grace period for retiring a route when no other
// deadline applies. It mirrors the legacy whole-router close timeout and can
// be overridden by PROXY_ROUTE_DRAIN_TIMEOUT.
var defaultDrainTimeout = loadDefaultDrainTimeout()

func loadDefaultDrainTimeout() time.Duration {
	const fallback = 120 * time.Second
	raw := os.Getenv("PROXY_ROUTE_DRAIN_TIMEOUT")
	if raw == "" {
		return fallback
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return fallback
	}
	return d
}

// routeKey identifies a route across router generations. It matches the
// matching dimensions used when registering the mux route.
func routeKey(e *config.Endpoint) string {
	return e.Method + "|" + e.Host + "|" + e.Path
}

// digestMessage returns a stable hex digest of a protobuf message.
func digestMessage(m proto.Message) string {
	if m == nil {
		return ""
	}
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(m)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// gatewayDigest identifies a full gateway configuration. Repeated
// notifications carrying the same generation digest are skipped entirely.
func gatewayDigest(c *config.Gateway) string {
	return digestMessage(c)
}

// endpointGeneration identifies the effective configuration of one endpoint,
// including the gateway-level middlewares that are part of its handler chain.
// Routes with the same key and generation are reused without draining.
func endpointGeneration(e *config.Endpoint, globalMiddlewares []*config.Middleware, tlsStore map[string]*config.TLS) string {
	h := sha256.New()
	h.Write([]byte(digestMessage(e)))
	h.Write([]byte{0})
	// The global middleware list is order-sensitive and shared by every
	// endpoint handler chain.
	for _, m := range globalMiddlewares {
		h.Write([]byte(digestMessage(m)))
		h.Write([]byte{0})
	}
	// Map iteration order is randomized, so sort TLS names to keep the digest
	// stable for identical configurations across generations.
	tlsNames := make([]string, 0, len(tlsStore))
	for name := range tlsStore {
		tlsNames = append(tlsNames, name)
	}
	sort.Strings(tlsNames)
	for _, name := range tlsNames {
		h.Write([]byte(name))
		h.Write([]byte{0})
		h.Write([]byte(digestMessage(tlsStore[name])))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

// routeDrainTimeout returns the route's own grace period for in-flight
// streams after it has been retired from the active router. Each retired
// route counts down independently; the value is carried on the route entry so
// routes with different deadlines are never closed by a shared timer.
func (p *Proxy) routeDrainTimeout(_ *config.Endpoint) time.Duration {
	return p.drainTimeout
}

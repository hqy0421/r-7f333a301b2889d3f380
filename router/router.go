package router

import (
	"context"
	"io"
	"net/http"
	"time"
)

// RouteMeta carries the identity and lifecycle metadata of a single route.
type RouteMeta struct {
	// Key uniquely identifies a route inside a router generation,
	// usually derived from method, host and path.
	Key string
	// Generation is the digest of the effective configuration that built
	// the route's handler. Routes with the same key and generation can be
	// reused across router updates without draining their in-flight streams.
	Generation string
	// DrainTimeout is the route's own grace period for in-flight streams
	// after the route has been removed from the active router.
	DrainTimeout time.Duration
}

// RouteEntry is a single route carrying its own lifecycle.
//
// An entry stays serving as long as it is registered on the active router.
// Once retired, Drain starts an independent grace period: streams that finish
// naturally release backend resources immediately; streams still alive when
// the deadline expires receive an explicit close signal before resources are
// released. Drain is idempotent and may be called more than once.
type RouteEntry interface {
	http.Handler
	// Meta returns the route metadata.
	Meta() RouteMeta
	// Drain retires the route and waits at most timeout for in-flight
	// requests to finish naturally before canceling them and closing the
	// backend resources. It is safe to call concurrently and repeatedly.
	Drain(timeout time.Duration)
	// Done is closed after the route has been fully drained and its
	// backend resources have been released.
	Done() <-chan struct{}
}

// Router is a gateway router.
type Router interface {
	http.Handler
	// HandleRoute registers a new route entry.
	HandleRoute(meta RouteMeta, pattern, method, host string, handler http.Handler, closer io.Closer) error
	// Reuse re-registers an existing entry (for example an unchanged route
	// carried over from a previous router generation) onto this router.
	Reuse(entry RouteEntry) error
	// Entry returns the registered entry for the given key.
	Entry(key string) (RouteEntry, bool)
	// Entries returns all registered route entries.
	Entries() []RouteEntry
	// SyncClose drains every route entry with its own deadline and waits
	// for them to finish, bounded by ctx.
	SyncClose(ctx context.Context) error
}

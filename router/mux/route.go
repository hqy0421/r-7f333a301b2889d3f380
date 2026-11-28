package mux

import (
	"context"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/go-kratos/kratos/v2/log"

	"github.com/go-kratos/gateway/router"
)

var _ router.RouteEntry = (*routeEntry)(nil)

// routeEntry binds a route handler to its own lifecycle.
//
// Every entry tracks the requests currently executing on it and owns the
// backend resources (closer) built for its router generation. After the entry
// is retired, draining follows the route's own deadline instead of a
// router-wide one.
type routeEntry struct {
	meta     router.RouteMeta
	handler  http.Handler
	closer   io.Closer
	pattern  string
	method   string
	host     string
	prefix   bool
	inFlight sync.WaitGroup

	// drainMu guards the drained flag so Add and the drain transition have a
	// happens-before edge and WaitGroup can never be reused after Wait.
	drainMu sync.RWMutex
	drained bool

	drainOnce sync.Once
	done      chan struct{}
	// drainCtx is canceled when the grace period expires, giving every
	// in-flight request an explicit close signal.
	drainCtx    context.Context
	drainCancel context.CancelFunc
}

func newRouteEntry(meta router.RouteMeta, pattern, method, host string, handler http.Handler, closer io.Closer) *routeEntry {
	drainCtx, drainCancel := context.WithCancel(context.Background())
	return &routeEntry{
		meta:        meta,
		handler:     handler,
		closer:      closer,
		pattern:     pattern,
		method:      method,
		host:        host,
		prefix:      len(pattern) > 0 && pattern[len(pattern)-1] == '*',
		done:        make(chan struct{}),
		drainCtx:    drainCtx,
		drainCancel: drainCancel,
	}
}

func (e *routeEntry) Meta() router.RouteMeta {
	return e.meta
}

func (e *routeEntry) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	e.drainMu.RLock()
	if e.drained {
		e.drainMu.RUnlock()
		http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
		return
	}
	e.inFlight.Add(1)
	e.drainMu.RUnlock()
	defer e.inFlight.Done()

	// Tie the request to the drain context: when the route's own drain
	// deadline expires, the request context is canceled and the bidirectional
	// stream receives an explicit close signal.
	ctx, cancel := withDrainContext(req.Context(), e.drainCtx)
	defer cancel()
	e.handler.ServeHTTP(w, req.WithContext(ctx))
}

func (e *routeEntry) Drain(timeout time.Duration) {
	e.drainOnce.Do(func() {
		e.drainMu.Lock()
		e.drained = true
		e.drainMu.Unlock()
		go e.runDrain(timeout)
	})
}

func (e *routeEntry) runDrain(timeout time.Duration) {
	// Streams that finish naturally release the backend resources immediately,
	// so the deadline timer is only needed while work is still in flight.
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	allDone := make(chan struct{})
	go func() {
		e.inFlight.Wait()
		close(allDone)
	}()
	select {
	case <-allDone:
	case <-deadline.C:
		// Grace period expired: send an explicit close signal to every stream
		// that is still alive and wait for the handlers to unwind.
		log.Warnf("route %s drain timed out after %s, force closing in-flight streams", e.meta.Key, timeout)
		e.drainCancel()
		<-allDone
	}
	e.release()
}

func (e *routeEntry) release() {
	if e.closer != nil {
		if err := e.closer.Close(); err != nil {
			log.Errorf("route %s failed to close backend resources: %+v", e.meta.Key, err)
		}
	}
	close(e.done)
}

func (e *routeEntry) Done() <-chan struct{} {
	return e.done
}

// withDrainContext returns a context that is canceled when either the parent
// context is canceled or the drain context is canceled.
func withDrainContext(parent, drain context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(parent)
	stop := context.AfterFunc(drain, cancel)
	return ctx, func() {
		stop()
		cancel()
	}
}

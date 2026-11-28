package mux

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-kratos/gateway/router"
)

type trackingCloser struct {
	closed int32
}

func (c *trackingCloser) Close() error {
	atomic.StoreInt32(&c.closed, 1)
	return nil
}

func (c *trackingCloser) Closed() bool {
	return atomic.LoadInt32(&c.closed) == 1
}

// blockingHandler blocks until its request context is canceled or release is
// signaled, recording how it ended.
type blockingHandler struct {
	started   chan struct{}
	release   chan struct{}
	ended     chan struct{}
	ctxCancel int32
}

func newBlockingHandler() *blockingHandler {
	return &blockingHandler{
		started: make(chan struct{}),
		release: make(chan struct{}),
		ended:   make(chan struct{}),
	}
}

func (h *blockingHandler) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	close(h.started)
	select {
	case <-req.Context().Done():
		atomic.StoreInt32(&h.ctxCancel, 1)
	case <-h.release:
	}
	close(h.ended)
}

func newTestRouter() *muxRouter {
	return NewRouter(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}), http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusMethodNotAllowed)
	})).(*muxRouter)
}

func TestRouteEntryDrainNaturalEndReleasesImmediately(t *testing.T) {
	r := newTestRouter()
	closer := &trackingCloser{}
	h := newBlockingHandler()
	meta := router.RouteMeta{Key: "GET||/stream", Generation: "g1", DrainTimeout: time.Second}
	if err := r.HandleRoute(meta, "/stream", "GET", "", h, closer); err != nil {
		t.Fatal(err)
	}

	w := httptest.NewRecorder()
	req := httptest.NewRequest("GET", "/stream", nil)
	serveDone := make(chan struct{})
	go func() {
		r.ServeHTTP(w, req)
		close(serveDone)
	}()
	<-h.started

	// Retire the route while the stream is still in flight.
	entry, ok := r.Entry(meta.Key)
	if !ok {
		t.Fatal("entry not found")
	}
	entry.Drain(200 * time.Millisecond)

	// Resources must not be released while the stream is still alive.
	select {
	case <-entry.Done():
		t.Fatal("backend resources released before the stream finished")
	case <-time.After(30 * time.Millisecond):
	}
	if closer.Closed() {
		t.Fatal("closer invoked while the stream is still draining")
	}

	// The stream finishes naturally: resources are released right away.
	close(h.release)
	select {
	case <-entry.Done():
	case <-time.After(time.Second):
		t.Fatal("entry not done after the stream finished naturally")
	}
	if !closer.Closed() {
		t.Fatal("backend resources not released after natural end")
	}
	<-serveDone
}

func TestRouteEntryDrainDeadlineSendsCloseSignal(t *testing.T) {
	r := newTestRouter()
	closer := &trackingCloser{}
	h := newBlockingHandler()
	meta := router.RouteMeta{Key: "GET||/stream", Generation: "g1", DrainTimeout: 60 * time.Millisecond}
	if err := r.HandleRoute(meta, "/stream", "GET", "", h, closer); err != nil {
		t.Fatal(err)
	}

	entry, _ := r.Entry(meta.Key)
	w := httptest.NewRecorder()
	req := httptest.NewRequest("GET", "/stream", nil)
	go r.ServeHTTP(w, req)
	<-h.started

	start := time.Now()
	entry.Drain(meta.DrainTimeout)

	select {
	case <-entry.Done():
	case <-time.After(time.Second):
		t.Fatal("entry not done after drain deadline")
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("drain took %s, expected to unblock around the deadline", elapsed)
	}
	if atomic.LoadInt32(&h.ctxCancel) != 1 {
		t.Fatal("in-flight stream did not receive an explicit context close signal")
	}
	if !closer.Closed() {
		t.Fatal("backend resources not released after forced drain")
	}
}

func TestRouteEntryDrainIsIdempotent(t *testing.T) {
	r := newTestRouter()
	var closes int32
	cl := closeFuncCloser(func() error {
		atomic.AddInt32(&closes, 1)
		return nil
	})
	meta := router.RouteMeta{Key: "GET||/s", Generation: "g1", DrainTimeout: time.Millisecond}
	if err := r.HandleRoute(meta, "/s", "GET", "", http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}), cl); err != nil {
		t.Fatal(err)
	}
	entry, _ := r.Entry(meta.Key)
	entry.Drain(meta.DrainTimeout)
	entry.Drain(meta.DrainTimeout)
	entry.Drain(meta.DrainTimeout)
	<-entry.Done()
	if got := atomic.LoadInt32(&closes); got != 1 {
		t.Fatalf("closer invoked %d times, want exactly 1", got)
	}
}

type closeFuncCloser func() error

func (f closeFuncCloser) Close() error { return f() }

func TestRouteEntryRejectedAfterDrain(t *testing.T) {
	r := newTestRouter()
	meta := router.RouteMeta{Key: "GET||/s", Generation: "g1", DrainTimeout: time.Second}
	if err := r.HandleRoute(meta, "/s", "GET", "", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}), nil); err != nil {
		t.Fatal(err)
	}
	entry, _ := r.Entry(meta.Key)
	entry.Drain(time.Second)

	// A request reaching a retired entry gets an explicit failure rather than
	// being accepted onto a closing route.
	w := httptest.NewRecorder()
	req := httptest.NewRequest("GET", "/s", nil)
	entry.ServeHTTP(w, req)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("want 503 after drain, got %d", w.Code)
	}
}

func TestReuseKeepsEntryServingWithoutDrain(t *testing.T) {
	old := newTestRouter()
	closer := &trackingCloser{}
	meta := router.RouteMeta{Key: "GET||/keep", Generation: "g1", DrainTimeout: time.Second}
	if err := old.HandleRoute(meta, "/keep", "GET", "", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}), closer); err != nil {
		t.Fatal(err)
	}
	entry, _ := old.Entry(meta.Key)

	next := newTestRouter()
	if err := next.Reuse(entry); err != nil {
		t.Fatal(err)
	}
	got, ok := next.Entry(meta.Key)
	if !ok || got != entry {
		t.Fatal("reused entry is not registered on the new router")
	}

	w := httptest.NewRecorder()
	req := httptest.NewRequest("GET", "/keep", nil)
	next.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("reused route not serving, got %d", w.Code)
	}
	if closer.Closed() {
		t.Fatal("reused route must not release backend resources")
	}
}

func TestSyncCloseDrainsAllEntries(t *testing.T) {
	r := newTestRouter()
	c1, c2 := &trackingCloser{}, &trackingCloser{}
	meta1 := router.RouteMeta{Key: "GET||/a", Generation: "g", DrainTimeout: 20 * time.Millisecond}
	meta2 := router.RouteMeta{Key: "GET||/b", Generation: "g", DrainTimeout: 20 * time.Millisecond}
	if err := r.HandleRoute(meta1, "/a", "GET", "", http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}), c1); err != nil {
		t.Fatal(err)
	}
	if err := r.HandleRoute(meta2, "/b", "GET", "", http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}), c2); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := r.SyncClose(ctx); err != nil {
		t.Fatalf("SyncClose: %v", err)
	}
	if !c1.Closed() || !c2.Closed() {
		t.Fatal("SyncClose did not release every entry's backend resources")
	}
}

func TestSyncCloseRespectsContextDeadline(t *testing.T) {
	r := newTestRouter()
	h := newBlockingHandler()
	closer := &trackingCloser{}
	meta := router.RouteMeta{Key: "GET||/long", Generation: "g", DrainTimeout: time.Hour}
	if err := r.HandleRoute(meta, "/long", "GET", "", h, closer); err != nil {
		t.Fatal(err)
	}
	go func() {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest("GET", "/long", nil))
	}()
	<-h.started

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := r.SyncClose(ctx); err == nil {
		t.Fatal("want context deadline error, got nil")
	}
}

func TestConcurrentDrainAndServeNoWaitGroupReuse(t *testing.T) {
	r := newTestRouter()
	meta := router.RouteMeta{Key: "GET||/c", Generation: "g", DrainTimeout: 50 * time.Millisecond}
	var served int64
	if err := r.HandleRoute(meta, "/c", "GET", "", http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		atomic.AddInt64(&served, 1)
	}), nil); err != nil {
		t.Fatal(err)
	}
	entry, _ := r.Entry(meta.Key)

	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w := httptest.NewRecorder()
			entry.ServeHTTP(w, httptest.NewRequest("GET", "/c", nil))
		}()
	}
	entry.Drain(50 * time.Millisecond)
	wg.Wait()
	<-entry.Done()
}

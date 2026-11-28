package proxy

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	config "github.com/go-kratos/gateway/api/gateway/config/v1"
	"github.com/go-kratos/gateway/client"
	"github.com/go-kratos/gateway/middleware"
	"github.com/go-kratos/gateway/middleware/logging"
	"google.golang.org/protobuf/types/known/durationpb"
)

// lifecycleClient is a client.Client whose RoundTrip blocks until released or
// the request context is canceled, mimicking a bidirectional stream waiting on
// its final frames.
type lifecycleClient struct {
	closed  int32
	created int32
	release chan struct{}
	started chan struct{}
	once    sync.Once
}

func newLifecycleClient() *lifecycleClient {
	return &lifecycleClient{release: make(chan struct{}), started: make(chan struct{})}
}

func (c *lifecycleClient) RoundTrip(req *http.Request) (*http.Response, error) {
	atomic.AddInt32(&c.created, 1)
	c.once.Do(func() { close(c.started) })
	select {
	case <-req.Context().Done():
		return nil, req.Context().Err()
	case <-c.release:
	}
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(nil))}, nil
}

func (c *lifecycleClient) Close() error {
	atomic.AddInt32(&c.closed, 1)
	return nil
}

func (c *lifecycleClient) ClosedCount() int32  { return atomic.LoadInt32(&c.closed) }
func (c *lifecycleClient) CreatedCount() int32 { return atomic.LoadInt32(&c.created) }

// immediateClient answers non-stream requests without blocking.
type immediateClient struct {
	closed int32
}

func (c *immediateClient) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(nil))}, nil
}

func (c *immediateClient) Close() error {
	atomic.AddInt32(&c.closed, 1)
	return nil
}

func newLifecycleProxy(t *testing.T, streamClients ...*lifecycleClient) *Proxy {
	t.Helper()
	idx := int32(-1)
	factory := client.Factory(func(*client.BuildContext, *config.Endpoint) (client.Client, error) {
		i := int(atomic.AddInt32(&idx, 1))
		if i >= len(streamClients) {
			t.Fatalf("stream client factory called %d times, only %d clients provided", i+1, len(streamClients))
		}
		return streamClients[i], nil
	})
	mwFactory := func(*config.Middleware) (middleware.MiddlewareV2, error) {
		return logging.Middleware(nil)
	}
	p, err := New(factory, mwFactory)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// streamAwareFactory returns the blocking client for stream endpoints and an
// immediate client for ordinary endpoints. It reports how many stream clients
// were built.
func streamAwareFactory(streamClients ...*lifecycleClient) (client.Factory, *int32) {
	idx := int32(-1)
	var calls int32
	var streamBuilds int32
	factory := client.Factory(func(_ *client.BuildContext, e *config.Endpoint) (client.Client, error) {
		atomic.AddInt32(&calls, 1)
		if !e.Stream {
			return &immediateClient{}, nil
		}
		atomic.AddInt32(&streamBuilds, 1)
		i := int(atomic.AddInt32(&idx, 1))
		return streamClients[i], nil
	})
	return factory, &streamBuilds
}

func newProxyWithFactory(t *testing.T, factory client.Factory, drainTimeout ...time.Duration) *Proxy {
	t.Helper()
	mwFactory := func(*config.Middleware) (middleware.MiddlewareV2, error) {
		return logging.Middleware(nil)
	}
	opts := []Option{}
	if len(drainTimeout) > 0 {
		opts = append(opts, WithDrainTimeout(drainTimeout[0]))
	}
	p, err := New(factory, mwFactory, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func streamEndpoint(path string, timeout time.Duration) *config.Endpoint {
	return &config.Endpoint{
		Protocol: config.Protocol_HTTP,
		Path:     path,
		Method:   http.MethodGet,
		Stream:   true,
		Timeout:  durationpb.New(timeout),
	}
}

func plainEndpoint(path string) *config.Endpoint {
	return &config.Endpoint{
		Protocol: config.Protocol_HTTP,
		Path:     path,
		Method:   http.MethodGet,
	}
}

func serveStream(t *testing.T, p *Proxy, path string) (*responseWriter, chan struct{}) {
	t.Helper()
	w := newResponseWriter()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	done := make(chan struct{})
	go func() {
		p.ServeHTTP(w, req)
		close(done)
	}()
	return w, done
}

// waitStarted blocks until the client has entered its blocking RoundTrip.
func waitStarted(t *testing.T, c *lifecycleClient) {
	t.Helper()
	select {
	case <-c.started:
	case <-time.After(time.Second):
		t.Fatal("stream client never started a RoundTrip")
	}
}

func waitFor(t *testing.T, cond func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// TestUpdateUnchangedRouteIsReused: an untouched route keeps serving with the
// same backend resources while another route is replaced.
func TestUpdateUnchangedRouteIsReused(t *testing.T) {
	keepClient, removedClient, newStreamClient := newLifecycleClient(), newLifecycleClient(), newLifecycleClient()
	factory, _ := streamAwareFactory(keepClient, removedClient, newStreamClient)
	p := newProxyWithFactory(t, factory)

	first := &config.Gateway{
		Name: "g",
		Endpoints: []*config.Endpoint{
			streamEndpoint("/keep", 5*time.Second),
			streamEndpoint("/removed", 5*time.Second),
		},
	}
	if err := p.Update(client.NewBuildContext(first), first); err != nil {
		t.Fatal(err)
	}

	// A stream on the untouched route is in flight across the update.
	_, keepDone := serveStream(t, p, "/keep")
	waitStarted(t, keepClient)

	second := &config.Gateway{
		Name: "g",
		Endpoints: []*config.Endpoint{
			streamEndpoint("/keep", 5*time.Second),
			plainEndpoint("/new"),
		},
	}
	if err := p.Update(client.NewBuildContext(second), second); err != nil {
		t.Fatal(err)
	}

	// The kept route never released its backend.
	if keepClient.ClosedCount() != 0 {
		t.Fatalf("unchanged route backend closed %d times, want 0", keepClient.ClosedCount())
	}
	// The removed route had no in-flight stream, so its resources are released
	// immediately by its own drain, independent of the kept route's stream.
	waitFor(t, func() bool { return removedClient.ClosedCount() == 1 }, "removed route backend release")

	close(keepClient.release)
	<-keepDone
}

// TestUpdateDuplicateGenerationIsNoOp: repeated notifications for the same
// generation neither rebuild handlers nor start any drain.
func TestUpdateDuplicateGenerationIsNoOp(t *testing.T) {
	c1 := newLifecycleClient()
	factory, streamBuilds := streamAwareFactory(c1)
	p := newProxyWithFactory(t, factory)

	cfg := &config.Gateway{Name: "g", Endpoints: []*config.Endpoint{streamEndpoint("/s", 5*time.Second)}}
	if err := p.Update(client.NewBuildContext(cfg), cfg); err != nil {
		t.Fatal(err)
	}
	before := atomic.LoadInt32(streamBuilds)

	for i := 0; i < 3; i++ {
		if err := p.Update(client.NewBuildContext(cfg), cfg); err != nil {
			t.Fatal(err)
		}
	}
	if got := atomic.LoadInt32(streamBuilds); got != before {
		t.Fatalf("duplicate generation rebuilt stream clients: before=%d after=%d", before, got)
	}
	if c1.ClosedCount() != 0 {
		t.Fatalf("duplicate generation closed backend %d times", c1.ClosedCount())
	}
	close(c1.release)
}

// TestUpdateFailedBuildKeepsOldRouter: a failing update never swaps the table
// and never drains the served generation.
func TestUpdateFailedBuildKeepsOldRouter(t *testing.T) {
	c1 := newLifecycleClient()
	p := newLifecycleProxy(t, c1)

	first := &config.Gateway{Name: "g", Endpoints: []*config.Endpoint{streamEndpoint("/s", 5*time.Second)}}
	if err := p.Update(client.NewBuildContext(first), first); err != nil {
		t.Fatal(err)
	}

	// Force every new client build to fail.
	p.clientFactory = client.Factory(func(*client.BuildContext, *config.Endpoint) (client.Client, error) {
		return nil, errBuildFailed
	})
	bad := &config.Gateway{
		Name:      "g",
		Endpoints: []*config.Endpoint{streamEndpoint("/s", 6*time.Second), streamEndpoint("/other", 5*time.Second)},
	}
	if err := p.Update(client.NewBuildContext(bad), bad); err == nil {
		t.Fatal("want update error, got nil")
	}

	// The old route is still served and its backend is untouched.
	if c1.ClosedCount() != 0 {
		t.Fatalf("failed update closed the old backend %d times", c1.ClosedCount())
	}
	_, done := serveStream(t, p, "/s")
	waitStarted(t, c1)
	close(c1.release)
	<-done
}

// TestDrainDeadlineClosesAliveStream: an old stream still waiting on its final
// frames receives an explicit close signal when the route deadline expires,
// and the old backend resources are released.
func TestDrainDeadlineClosesAliveStream(t *testing.T) {
	c1, c2 := newLifecycleClient(), newLifecycleClient()
	factory, _ := streamAwareFactory(c1, c2)
	p := newProxyWithFactory(t, factory, 80*time.Millisecond)

	// The request's own lifetime (5s) far exceeds the 80ms drain deadline so
	// that drain, not the request timeout, drives the close.
	first := &config.Gateway{Name: "g", Endpoints: []*config.Endpoint{streamEndpoint("/s", 5*time.Second)}}
	if err := p.Update(client.NewBuildContext(first), first); err != nil {
		t.Fatal(err)
	}
	_, streamDone := serveStream(t, p, "/s")
	waitStarted(t, c1)

	// Second generation differs (description changed) so the old route is
	// retired and drained on its own 80ms deadline.
	second := &config.Gateway{Name: "g", Endpoints: []*config.Endpoint{streamEndpoint("/s", 5*time.Second)}}
	second.Endpoints[0].Description = "changed"
	if err := p.Update(client.NewBuildContext(second), second); err != nil {
		t.Fatal(err)
	}

	// The new backend never serves the old in-flight stream.
	if c2.CreatedCount() != 0 {
		t.Fatal("new backend must not have served the old in-flight stream")
	}

	select {
	case <-streamDone:
	case <-time.After(time.Second):
		t.Fatal("old stream was not closed after the drain deadline")
	}
	waitFor(t, func() bool { return c1.ClosedCount() == 1 }, "old backend release after drain")
	close(c2.release)
}

// TestNaturalStreamEndReleasesBackendImmediately: when the old stream finishes
// before the deadline, the old backend is released without waiting.
func TestNaturalStreamEndReleasesBackendImmediately(t *testing.T) {
	c1, c2 := newLifecycleClient(), newLifecycleClient()
	factory, _ := streamAwareFactory(c1, c2)
	p := newProxyWithFactory(t, factory, 10*time.Second)

	first := &config.Gateway{Name: "g", Endpoints: []*config.Endpoint{streamEndpoint("/s", 10*time.Second)}}
	if err := p.Update(client.NewBuildContext(first), first); err != nil {
		t.Fatal(err)
	}
	_, streamDone := serveStream(t, p, "/s")
	waitStarted(t, c1)

	second := &config.Gateway{Name: "g", Endpoints: []*config.Endpoint{streamEndpoint("/s", 10*time.Second)}}
	second.Endpoints[0].Description = "changed"
	if err := p.Update(client.NewBuildContext(second), second); err != nil {
		t.Fatal(err)
	}

	// The stream ends on its own well before the 10s drain deadline.
	close(c1.release)
	select {
	case <-streamDone:
	case <-time.After(time.Second):
		t.Fatal("stream did not finish")
	}
	waitFor(t, func() bool { return c1.ClosedCount() == 1 }, "immediate backend release on natural end")
	close(c2.release)
}

// TestNewRouterOnlyAdmitsByCurrentRules: after the swap, a removed route
// returns not found while an added route is served by the new table.
func TestNewRouterOnlyAdmitsByCurrentRules(t *testing.T) {
	factory, _ := streamAwareFactory()
	p := newProxyWithFactory(t, factory)

	first := &config.Gateway{Name: "g", Endpoints: []*config.Endpoint{plainEndpoint("/old")}}
	if err := p.Update(client.NewBuildContext(first), first); err != nil {
		t.Fatal(err)
	}
	second := &config.Gateway{Name: "g", Endpoints: []*config.Endpoint{plainEndpoint("/new")}}
	if err := p.Update(client.NewBuildContext(second), second); err != nil {
		t.Fatal(err)
	}

	w := newResponseWriter()
	p.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/old", nil))
	if w.statusCode != http.StatusNotFound {
		t.Fatalf("removed route want 404, got %d", w.statusCode)
	}

	w2 := newResponseWriter()
	p.ServeHTTP(w2, httptest.NewRequest(http.MethodGet, "/new", nil))
	if w2.statusCode != http.StatusOK {
		t.Fatalf("added route want 200, got %d", w2.statusCode)
	}
}

// TestConcurrentUpdatesDoNotDoubleDrain: racing duplicate updates cannot start
// a second drain on the same generation.
func TestConcurrentUpdatesDoNotDoubleDrain(t *testing.T) {
	c1, c2 := newLifecycleClient(), newLifecycleClient()
	factory, _ := streamAwareFactory(c1, c2)
	p := newProxyWithFactory(t, factory, 50*time.Millisecond)

	first := &config.Gateway{Name: "g", Endpoints: []*config.Endpoint{streamEndpoint("/s", 5*time.Second)}}
	if err := p.Update(client.NewBuildContext(first), first); err != nil {
		t.Fatal(err)
	}
	second := &config.Gateway{Name: "g", Endpoints: []*config.Endpoint{streamEndpoint("/s", 5*time.Second)}}
	second.Endpoints[0].Description = "changed"

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = p.Update(client.NewBuildContext(second), second)
		}()
	}
	wg.Wait()

	waitFor(t, func() bool { return c1.ClosedCount() == 1 }, "single drain of retired backend")
	close(c2.release)
}

func TestRouteDrainTimeoutUsesConfiguredDefault(t *testing.T) {
	c1 := newLifecycleClient()
	factory, _ := streamAwareFactory(c1)
	p := newProxyWithFactory(t, factory)
	stream := streamEndpoint("/s", 3*time.Second)
	if got := p.routeDrainTimeout(stream); got != defaultDrainTimeout {
		t.Fatalf("stream drain timeout = %s, want default %s", got, defaultDrainTimeout)
	}
	plain := plainEndpoint("/p")
	if got := p.routeDrainTimeout(plain); got != defaultDrainTimeout {
		t.Fatalf("plain drain timeout = %s, want default %s", got, defaultDrainTimeout)
	}
	close(c1.release)
}

func TestDrainTimeoutOptionOverride(t *testing.T) {
	c1 := newLifecycleClient()
	factory, _ := streamAwareFactory(c1)
	p := newProxyWithFactory(t, factory, 250*time.Millisecond)
	if got := p.routeDrainTimeout(streamEndpoint("/s", time.Second)); got != 250*time.Millisecond {
		t.Fatalf("drain timeout = %s, want 250ms", got)
	}
	close(c1.release)
}

// TestEndpointGenerationStableWithTLSStore: the generation digest must not
// depend on Go's randomized map iteration order, and identical endpoints with
// identical global middleware/TLS config must hash to the same generation.
func TestEndpointGenerationStableWithTLSStore(t *testing.T) {
	ep := streamEndpoint("/s", time.Second)
	mws := []*config.Middleware{{Name: "logging"}}
	tlsStore := map[string]*config.TLS{
		"b": {Insecure: true},
		"a": {Cacert: "ca"},
		"c": {ServerName: "n"},
	}
	first := endpointGeneration(ep, mws, tlsStore)
	for i := 0; i < 20; i++ {
		if got := endpointGeneration(ep, mws, tlsStore); got != first {
			t.Fatalf("generation digest unstable across iterations: %s != %s", got, first)
		}
	}

	// An unrelated endpoint change must produce a different generation.
	changed := streamEndpoint("/s", time.Second)
	changed.Description = "changed"
	if endpointGeneration(changed, mws, tlsStore) == first {
		t.Fatal("changed endpoint produced the same generation digest")
	}
}

func TestDuplicateRouteKeyDoesNotReuseEntryTwice(t *testing.T) {
	c1, c2, c3 := newLifecycleClient(), newLifecycleClient(), newLifecycleClient()
	factory, streamBuilds := streamAwareFactory(c1, c2, c3)
	p := newProxyWithFactory(t, factory)

	first := &config.Gateway{Name: "g", Endpoints: []*config.Endpoint{streamEndpoint("/s", 5*time.Second)}}
	if err := p.Update(client.NewBuildContext(first), first); err != nil {
		t.Fatal(err)
	}
	if got := atomic.LoadInt32(streamBuilds); got != 1 {
		t.Fatalf("first generation stream builds = %d, want 1", got)
	}

	second := &config.Gateway{Name: "g", Endpoints: []*config.Endpoint{
		streamEndpoint("/s", 5*time.Second),
		streamEndpoint("/s", 5*time.Second),
	}}
	if err := p.Update(client.NewBuildContext(second), second); err != nil {
		t.Fatal(err)
	}

	// Two new endpoints share the same key: one reuses the old entry (no
	// build), the other cannot claim it again and must build a fresh client.
	if got := atomic.LoadInt32(streamBuilds); got != 2 {
		t.Fatalf("stream builds after duplicate-key update = %d, want 2 (one reuse + one fresh)", got)
	}
	close(c1.release)
	close(c2.release)
	close(c3.release)
}

var errBuildFailed = &buildError{"build failed"}

type buildError struct{ msg string }

func (e *buildError) Error() string { return e.msg }

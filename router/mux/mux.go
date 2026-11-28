package mux

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"

	"github.com/go-kratos/gateway/router"
	"github.com/go-kratos/kratos/v2/log"
	"github.com/gorilla/mux"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	// errIncompatibleRouteEntry is returned when Reuse receives an entry that
	// was not created by this mux package.
	errIncompatibleRouteEntry = errors.New("incompatible route entry")
)

var EnableStrictSlash = parseBool(os.Getenv("ENABLE_STRICT_SLASH"), false)

func parseBool(in string, defV bool) bool {
	if in == "" {
		return defV
	}
	v, err := strconv.ParseBool(in)
	if err != nil {
		return defV
	}
	return v
}

var _ router.Router = (*muxRouter)(nil)

type muxRouter struct {
	*mux.Router
	mu      sync.RWMutex
	entries []*routeEntry
}

func ProtectedHandler(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Forwarded-For") != "" {
			http.Error(w, http.StatusText(http.StatusForbidden), http.StatusForbidden)
			return
		}
		h.ServeHTTP(w, r)
	})
}

// NewRouter new a mux router.
func NewRouter(notFoundHandler, methodNotAllowedHandler http.Handler) router.Router {
	r := &muxRouter{
		Router:  mux.NewRouter().StrictSlash(EnableStrictSlash),
		entries: make([]*routeEntry, 0),
	}
	r.Router.Handle("/metrics", ProtectedHandler(promhttp.Handler()))
	r.Router.NotFoundHandler = notFoundHandler
	r.Router.MethodNotAllowedHandler = methodNotAllowedHandler
	return r
}

func cleanPath(p string) string {
	if p == "" {
		return "/"
	}
	if p[0] != '/' {
		p = "/" + p
	}
	np := path.Clean(p)
	// path.Clean removes trailing slash except for root;
	// put the trailing slash back if necessary.
	if p[len(p)-1] == '/' && np != "/" {
		np += "/"
	}

	return np
}

func (r *muxRouter) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	req.URL.Path = cleanPath(req.URL.Path)
	r.Router.ServeHTTP(w, req)
}

func registerRoute(rm *mux.Router, entry *routeEntry) error {
	next := rm.NewRoute().Handler(entry)
	if entry.host != "" {
		next = next.Host(entry.host)
	}
	if entry.prefix {
		// /api/echo/*
		next = next.PathPrefix(strings.TrimRight(entry.pattern, "*"))
	} else {
		// /api/echo/hello
		// /api/echo/[a-z]+
		// /api/echo/{name}
		next = next.Path(entry.pattern)
	}
	if entry.method != "" && entry.method != "*" {
		next = next.Methods(entry.method, http.MethodOptions)
	}
	return next.GetError()
}

func (r *muxRouter) HandleRoute(meta router.RouteMeta, pattern, method, host string, handler http.Handler, closer io.Closer) error {
	entry := newRouteEntry(meta, pattern, method, host, handler, closer)
	if err := registerRoute(r.Router, entry); err != nil {
		return err
	}
	r.mu.Lock()
	r.entries = append(r.entries, entry)
	r.mu.Unlock()
	return nil
}

func (r *muxRouter) Reuse(entry router.RouteEntry) error {
	re, ok := entry.(*routeEntry)
	if !ok {
		return errIncompatibleRouteEntry
	}
	if err := registerRoute(r.Router, re); err != nil {
		return err
	}
	r.mu.Lock()
	r.entries = append(r.entries, re)
	r.mu.Unlock()
	return nil
}

func (r *muxRouter) Entry(key string) (router.RouteEntry, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, entry := range r.entries {
		if entry.meta.Key == key {
			return entry, true
		}
	}
	return nil, false
}

func (r *muxRouter) Entries() []router.RouteEntry {
	r.mu.RLock()
	out := make([]router.RouteEntry, len(r.entries))
	for i, entry := range r.entries {
		out[i] = entry
	}
	r.mu.RUnlock()
	return out
}

// SyncClose drains every route entry with its own deadline and waits for them
// to finish releasing backend resources, bounded by ctx.
func (r *muxRouter) SyncClose(ctx context.Context) error {
	entries := r.Entries()
	for _, entry := range entries {
		entry.Drain(entry.Meta().DrainTimeout)
	}
	for _, entry := range entries {
		select {
		case <-entry.Done():
		case <-ctx.Done():
			log.Warnf("Timeout waiting route %s to drain: %+v", entry.Meta().Key, ctx.Err())
			return ctx.Err()
		}
	}
	return nil
}

type RouterInspect struct {
	PathTemplate     string   `json:"path_template"`
	PathRegexp       string   `json:"path_regexp"`
	QueriesTemplates []string `json:"queries_templates"`
	QueriesRegexps   []string `json:"queries_regexps"`
	Methods          []string `json:"methods"`
}

func InspectMuxRouter(in interface{}) []*RouterInspect {
	r, ok := in.(*muxRouter)
	if !ok {
		return nil
	}
	var out []*RouterInspect
	_ = r.Walk(func(route *mux.Route, router *mux.Router, ancestors []*mux.Route) error {
		pathTemplate, _ := route.GetPathTemplate()
		pathRegexp, _ := route.GetPathRegexp()
		queriesTemplates, _ := route.GetQueriesTemplates()
		queriesRegexps, _ := route.GetQueriesRegexp()
		methods, _ := route.GetMethods()
		out = append(out, &RouterInspect{
			PathTemplate:     pathTemplate,
			PathRegexp:       pathRegexp,
			QueriesTemplates: queriesTemplates,
			QueriesRegexps:   queriesRegexps,
			Methods:          methods,
		})
		return nil
	})
	return out
}

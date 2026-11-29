package filter

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
)

type readResult struct {
	line string
	err  error
}

func readLine(reader *bufio.Reader) <-chan readResult {
	out := make(chan readResult, 1)
	go func() {
		line, err := reader.ReadString('\n')
		out <- readResult{line: line, err: err}
	}()
	return out
}

func TestListWatchStreams(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })
	defer releaseOnce()

	const (
		added    = `{"type":"ADDED","object":{"metadata":{"name":"a"}}}` + "\n"
		modified = `{"type":"MODIFIED","object":{"metadata":{"name":"a"}}}` + "\n"
	)

	h := newHarness(t, listUpstream(steveHandler("a"), func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			t.Error("the upstream response writer has no flusher")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, added)
		flusher.Flush()
		<-release
		_, _ = io.WriteString(w, modified)
		flusher.Flush()
	}))

	resp, err := h.proxy.Client().Do(h.request(t, http.MethodGet, listPath+"?watch=true", nil, callerHeader()))
	if err != nil {
		t.Fatalf("do request: %v", err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}

	reader := bufio.NewReader(resp.Body)
	select {
	case got := <-readLine(reader):
		if got.err != nil {
			t.Fatalf("read the first event: %v", got.err)
		}
		if got.line != added {
			t.Fatalf("first event = %q, want the ADDED event", got.line)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the first event did not arrive before the second write")
	}

	releaseOnce()

	select {
	case got := <-readLine(reader):
		if got.err != nil {
			t.Fatalf("read the second event: %v", got.err)
		}
		if got.line != modified {
			t.Errorf("second event = %q, want the MODIFIED event", got.line)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the second event did not arrive")
	}

	privileged := h.upstream.privileged(t)
	if got := privileged.query.Get("watch"); got != "true" {
		t.Errorf("privileged watch = %q, want true", got)
	}
	if got := privileged.query.Get("labelSelector"); got != "" {
		t.Errorf("privileged labelSelector = %q, want no selector", got)
	}
	if got := privileged.header.Get("Accept"); got != "application/json" {
		t.Errorf("privileged Accept = %q, want application/json", got)
	}
}

// TestWatchSendsProjectSelector checks the selector of a caller whose
// namespaces are all in its own projects. The selector of the caller merges
// into it, as it does on a list.
func TestWatchSendsProjectSelector(t *testing.T) {
	t.Parallel()
	h := newHarness(t, listUpstreamWithProjects(
		steveLabeledHandler(steveNamespace{name: "a", project: "p-1"}),
		projectsHandler("p-1"),
		func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
		},
	))

	resp, _ := h.do(t, h.request(t, http.MethodGet, listPath+"?watch=true&labelSelector=team%3Dx", nil, callerHeader()))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}

	privileged := h.upstream.privileged(t)
	want := "team=x,field.cattle.io/projectId in (p-1)"
	if got := privileged.query.Get("labelSelector"); got != want {
		t.Errorf("labelSelector = %q, want %q", got, want)
	}
}

// TestWatchSendsEmptySelector checks the selector of a caller with no
// namespace and no project.
func TestWatchSendsEmptySelector(t *testing.T) {
	t.Parallel()
	h := newHarness(t, listUpstream(steveHandler(), func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
	}))

	resp, _ := h.do(t, h.request(t, http.MethodGet, listPath+"?watch=true&labelSelector=team%3Dx", nil, callerHeader()))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}

	privileged := h.upstream.privileged(t)
	want := "team=x,kubernetes.io/metadata.name,!kubernetes.io/metadata.name"
	if got := privileged.query.Get("labelSelector"); got != want {
		t.Errorf("labelSelector = %q, want %q", got, want)
	}
}

// TestWatchFiltersEventsWithEmptySelector checks that the event filter runs
// on a watch with the selector that matches no namespace. Rancher sends no
// such event, and the filter is the second gate.
func TestWatchFiltersEventsWithEmptySelector(t *testing.T) {
	t.Parallel()
	h := newHarness(t, listUpstream(steveHandler(), func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"type":"ADDED","object":{"metadata":{"name":"a"}}}`+"\n")
	}))

	resp, body := h.do(t, h.request(t, http.MethodGet, listPath+"?watch=true", nil, callerHeader()))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if len(body) != 0 {
		t.Errorf("body = %q, want no event", body)
	}
}

// TestWatchFiltersEventsWithProjectSelector checks that the event filter runs
// on a watch with a project selector. Rancher sends no event outside the
// selector, and the filter is the second gate.
func TestWatchFiltersEventsWithProjectSelector(t *testing.T) {
	t.Parallel()
	const allowed = `{"type":"ADDED","object":{"metadata":{"name":"a","labels":{"field.cattle.io/projectId":"p-1"}}}}` + "\n"
	h := newHarness(t, listUpstreamWithProjects(
		steveLabeledHandler(steveNamespace{name: "a", project: "p-1"}),
		projectsHandler("p-1"),
		func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `{"type":"ADDED","object":{"metadata":{"name":"z"}}}`+"\n")
			_, _ = io.WriteString(w, allowed)
		},
	))

	resp, body := h.do(t, h.request(t, http.MethodGet, listPath+"?watch=true", nil, callerHeader()))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if string(body) != allowed {
		t.Errorf("body = %q, want the allowed event %q", body, allowed)
	}
}

func TestWatchDropsDisallowedNamespace(t *testing.T) {
	t.Parallel()
	h := newHarness(t, listUpstream(steveHandler("a"), func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"type":"ADDED","object":{"metadata":{"name":"a"}}}`+"\n")
		_, _ = io.WriteString(w, `{"type":"ADDED","object":{"metadata":{"name":"z"}}}`+"\n")
	}))

	resp, body := h.do(t, h.request(t, http.MethodGet, listPath+"?watch=true", nil, callerHeader()))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	want := `{"type":"ADDED","object":{"metadata":{"name":"a"}}}` + "\n"
	if string(body) != want {
		t.Errorf("body = %q, want %q", body, want)
	}
}

// TestWatchKeepsTheLastAllowedSetWhenTheFetchIsThrottled checks that the
// event filter decides on the last allowed set of the stream when the cache
// entry expired and the shared fetch limit has no token, for at most two
// cache TTLs after the fetch of that set. A 429 of the limit of the caller
// drops the event. A rate of 0.001 per second gives a burst of 1, which the
// first fetch takes.
func TestWatchKeepsTheLastAllowedSetWhenTheFetchIsThrottled(t *testing.T) {
	t.Parallel()
	shared := func(cfg *Config) { cfg.FetchRate = 0.001 }
	caller := func(cfg *Config) { cfg.FetchRatePerCaller = 0.001 }
	allowed := namespaceLine(watchAdded, "a", "")
	for _, test := range []struct {
		name    string
		limit   func(*Config)
		advance time.Duration
		want    string
	}{
		{"the shared limit one cache TTL later", shared, defaultCacheTTL, allowed},
		{"the shared limit three cache TTLs later", shared, 3 * defaultCacheTTL, ""},
		{"the limit of the caller", caller, defaultCacheTTL, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			send := make(chan struct{})
			h := newHarnessOpt(t, listUpstream(steveHandler("a"), func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", jsonContentType)
				w.WriteHeader(http.StatusOK)
				writeWatchLines(w, nil)
				<-send
				_, _ = io.WriteString(w, allowed+namespaceLine(watchAdded, "z", ""))
			}), test.limit)

			resp, err := h.proxy.Client().Do(h.request(t, http.MethodGet, listPath+"?watch=true", nil, callerHeader()))
			if err != nil {
				t.Fatalf("do request: %v", err)
			}
			defer func() { _ = resp.Body.Close() }()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("status = %d, want 200", resp.StatusCode)
			}
			h.clock.advance(test.advance)
			close(send)

			body, err := io.ReadAll(resp.Body)
			if err != nil {
				t.Fatalf("read the stream: %v", err)
			}
			if string(body) != test.want {
				t.Errorf("body = %q, want %q", body, test.want)
			}
		})
	}
}

// TestWatchDropsTheEventsOfALostNamespaceWhileTheLimitOfTheCallerIsEmpty
// checks that a caller that keeps its own fetch limit empty does not get the
// events of a namespace that it lost. A rate of 0.001 per second gives a
// burst of 1, which the first fetch takes.
func TestWatchDropsTheEventsOfALostNamespaceWhileTheLimitOfTheCallerIsEmpty(t *testing.T) {
	t.Parallel()
	send := make(chan struct{})
	set := newNamespaceSet(steveNamespace{name: "a"}, steveNamespace{name: "x"})
	h := newHarnessOpt(t, listUpstream(set.handler(), func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", jsonContentType)
		w.WriteHeader(http.StatusOK)
		writeWatchLines(w, nil)
		<-send
		_, _ = io.WriteString(w, namespaceLine(watchModified, "x", ""))
	}), func(cfg *Config) { cfg.FetchRatePerCaller = 0.001 })

	resp, err := h.proxy.Client().Do(h.request(t, http.MethodGet, listPath+"?watch=true", nil, callerHeader()))
	if err != nil {
		t.Fatalf("do request: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	set.set(steveNamespace{name: "a"})
	h.clock.advance(10 * defaultCacheTTL)
	close(send)

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read the stream: %v", err)
	}
	if len(body) != 0 {
		t.Errorf("body = %q, want no event of the lost namespace x", body)
	}
}

// TestWatchEndsWhenTheLimitOfTheCallerStaysEmpty checks that the tracker ends
// the stream after the ERROR event with the Status 410 Expired, when its
// re-read gets a 429 of the limit of the caller and the last set of the
// stream is older than two cache TTLs.
func TestWatchEndsWhenTheLimitOfTheCallerStaysEmpty(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)
	h := newHarnessOpt(t, listUpstream(steveHandler("a"), openWatch(release)), shortTTL,
		func(cfg *Config) { cfg.FetchRatePerCaller = 0.001 })

	reader := startWatch(t, h)
	h.clock.advance(time.Second)

	wantExpiredEvent(t, nextEvent(t, reader), "the allowed namespaces of the caller changed")
	wantCleanEnd(t, reader, "the stream stayed open while the limit of the caller had no token")
	wantLog(t, h, "ended a namespace watch, because the allowed-set fetch answered 429", "cluster=c-1", "limit=caller")
}

// TestWatchEndsWhenTheFetchSlotsStayFull checks that the tracker ends the
// stream after the ERROR event with the Status 410 Expired, when its re-read
// gets a 429 of the fetch slots and the last set of the stream is older than
// two cache TTLs. The fetches of other callers can hold every fetch slot. The
// event filter then drops each event, and without the end the client does
// not learn that its view is stale.
func TestWatchEndsWhenTheFetchSlotsStayFull(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)
	h := newHarnessOpt(t, listUpstream(steveHandler("a"), openWatch(release)), shortTTL)
	h.svc.fetchSlotWait = 50 * time.Millisecond
	reader := startWatch(t, h)

	for i := range maxParallelFetches {
		caller := fmt.Sprintf("other-%d", i/maxParallelFetchesPerCaller)
		if !h.svc.fetchSlots.acquire(t.Context(), caller) {
			t.Fatal("take a fetch slot for another caller")
		}
		defer h.svc.fetchSlots.release(caller)
	}
	h.clock.advance(3 * defaultCacheTTL)

	wantExpiredEvent(t, nextEvent(t, reader), "the allowed namespaces of the caller changed")
	wantCleanEnd(t, reader, "the stream stayed open while every fetch slot was taken")
	wantLog(t, h, "ended a namespace watch, because the allowed-set fetch answered 429", "cluster=c-1", "limit=parallel")
}

// laterEventWatch answers a watch with a BOOKMARK event, and with the event
// line once send closes. It keeps the stream open until the request ends.
func laterEventWatch(send <-chan struct{}, line string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", jsonContentType)
		w.WriteHeader(http.StatusOK)
		writeWatchLines(w, []string{bookmarkEvent})
		<-send
		writeWatchLines(w, []string{line})
		<-r.Context().Done()
	}
}

// secondTTL is a cache TTL of one second. The tracker of a watch then
// re-reads once per second, so a test can send an event between two re-reads.
func secondTTL(cfg *Config) { cfg.CacheTTL = time.Second }

// TestWatchDropsAnEventOfANamespaceThatTheTrackerDeleted checks that the event
// filter does not pass an event of a namespace after the tracker sent its
// DELETED event, when the fetch of the event filter is throttled. The event
// filter then decides on the set of the re-read of the tracker. The set of
// the start of the stream is still inside the age limit of two cache TTLs,
// and it has the namespace. A shared rate of 0.001 per second gives a burst
// of 1, which the start of the stream takes. Steve answers 500 after the
// re-read, so no later fetch fills the cache.
func TestWatchDropsAnEventOfANamespaceThatTheTrackerDeleted(t *testing.T) {
	t.Parallel()
	send := make(chan struct{})
	var calls atomic.Int32
	steve := func(w http.ResponseWriter, r *http.Request) {
		switch calls.Add(1) {
		case 1:
			steveHandler("a", "x")(w, r)
		case 2:
			steveHandler("a")(w, r)
		default:
			errorStatus(w, r)
		}
	}
	h := newHarnessOpt(t, listUpstream(steve, laterEventWatch(send, namespaceLine(watchModified, "x", ""))),
		secondTTL, func(cfg *Config) { cfg.FetchRate = 0.001 })
	reader := startWatch(t, h)

	h.clock.advance(h.svc.cache.ttl)
	if got := nextEvent(t, reader); got != deletedLine("x") {
		t.Fatalf("event = %q, want the DELETED event of x", got)
	}
	h.clock.advance(h.svc.cache.ttl)
	close(send)
	wantNoEvent(t, reader)
}

// TestWatchDropsAnEventAfterTheTrackerGetsA403 checks that the tracker clears
// the last set of the stream on a 403 of the re-read, so a throttled fetch of
// the event filter does not pass an event of a namespace of the set from
// before. The set of the start of the stream is still inside the age limit of
// two cache TTLs. Steve answers 500 after the 403, so no later fetch fills
// the cache.
func TestWatchDropsAnEventAfterTheTrackerGetsA403(t *testing.T) {
	t.Parallel()
	send := make(chan struct{})
	var calls atomic.Int32
	steve := func(w http.ResponseWriter, r *http.Request) {
		switch calls.Add(1) {
		case 1:
			steveHandler("a")(w, r)
		case 2:
			http.Error(w, "forbidden", http.StatusForbidden)
		default:
			errorStatus(w, r)
		}
	}
	h := newHarnessOpt(t, listUpstream(steve, laterEventWatch(send, namespaceLine(watchModified, "a", ""))),
		secondTTL, func(cfg *Config) { cfg.FetchRate = 0.001 })
	reader := startWatch(t, h)

	h.clock.advance(h.svc.cache.ttl)
	if got := nextEvent(t, reader); got != deletedLine("a") {
		t.Fatalf("event = %q, want the DELETED event of a", got)
	}
	h.clock.advance(h.svc.cache.ttl)
	close(send)
	wantNoEvent(t, reader)
}

func TestWatchAllowsProjectMember(t *testing.T) {
	t.Parallel()
	h := newHarness(t, listUpstreamWithProjects(
		steveLabeledHandler(steveNamespace{name: "a"}, steveNamespace{name: "b", project: "p-1"}),
		projectsHandler("p-1"),
		func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, namespaceLine(watchAdded, "z", "p-1"))
		},
	))

	resp, body := h.do(t, h.request(t, http.MethodGet, listPath+"?watch=true", nil, callerHeader()))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	want := namespaceLine(watchAdded, "z", "p-1")
	if string(body) != want {
		t.Errorf("body = %q, want %q", body, want)
	}
}

// projectEvent returns an ADDED event of the namespace name with the project
// label p-v and the project annotation annotation. An empty annotation omits
// the annotation.
func projectEvent(name, annotation string) string {
	annotations := ""
	if annotation != "" {
		annotations = `,"annotations":{"` + projectLabel + `":"` + annotation + `"}`
	}
	return `{"type":"ADDED","object":{"metadata":{"name":"` + name + `","labels":{"` + projectLabel + `":"p-v"}` + annotations + `}}}` + "\n"
}

// TestWatchDropsAnEventWhoseProjectAnnotationDisagreesWithItsLabel checks that
// the event filter passes the event of a namespace of a complete project of
// the caller only when the project annotation of the namespace, with the id
// of the cluster, has the project of its label. A member of another project
// can set the label of its own namespace to the project of the caller.
func TestWatchDropsAnEventWhoseProjectAnnotationDisagreesWithItsLabel(t *testing.T) {
	t.Parallel()
	allowed := projectEvent("v-2", "c-1:p-v")
	h := newHarness(t, listUpstreamWithProjects(
		steveLabeledHandler(steveNamespace{name: "v-1", project: "p-v"}),
		projectsHandler("p-v"),
		func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", jsonContentType)
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, projectEvent("other-project", "c-1:p-a")+projectEvent("other-cluster", "c-2:p-v")+
				projectEvent("no-annotation", "")+allowed)
		},
	))
	h.upstream.setProjectNamespaces(steveNamespace{name: "v-1", project: "p-v"})

	resp, body := h.do(t, h.request(t, http.MethodGet, listPath+"?watch=true", nil, callerHeader()))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if string(body) != allowed {
		t.Errorf("body = %q, want only the event of the namespace of p-v %q", body, allowed)
	}
}

// tableEventWithoutObject is the ADDED event of a table watch with
// includeObject=None: its row has the cells of the namespace hidden, and no
// object.
const tableEventWithoutObject = `{"type":"ADDED","object":{"kind":"Table","apiVersion":"meta.k8s.io/v1","metadata":{"resourceVersion":"1"},` +
	`"columnDefinitions":[],"rows":[{"cells":["hidden","Active","1d"],"object":null}]}}` + "\n"

// TestWatchDropsATableRowWithoutAnObject checks that a watch without a
// selector drops a table row without an object. The caller has a namespace
// outside its complete projects, so its watch has no selector, and the row
// can be of any namespace of the cluster.
func TestWatchDropsATableRowWithoutAnObject(t *testing.T) {
	t.Parallel()
	allowed := string(eventLine("a"))
	h := newHarness(t, listUpstreamWithProjects(
		steveLabeledHandler(steveNamespace{name: "a"}, steveNamespace{name: "b", project: "p-1"}),
		projectsHandler("p-1"),
		func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", jsonContentType)
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, tableEventWithoutObject+allowed)
		},
	))
	h.upstream.setProjectNamespaces(steveNamespace{name: "b", project: "p-1"})
	header := callerHeader()
	header.Set("Accept", "application/json;as=Table;v=v1;g=meta.k8s.io")

	resp, body := h.do(t, h.request(t, http.MethodGet, listPath+"?watch=true&includeObject=None", nil, header))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if string(body) != allowed {
		t.Errorf("body = %q, want only the event of a %q", body, allowed)
	}
}

// serverOrderEvent returns the event of a namespace of project in the form of
// the API server: the labels before the annotations, and the keys of each map
// sorted. The namespace has count labels of 48 bytes before its project label.
func serverOrderEvent(typ, name, project string, count int) string {
	labels := make([]string, 0, count+1)
	for i := range count {
		labels = append(labels, fmt.Sprintf(`"a%05d":%q`, i, strings.Repeat("v", 40)))
	}
	labels = append(labels, fmt.Sprintf(`%q:%q`, projectLabel, project))
	return fmt.Sprintf(`{"type":%q,"object":{"kind":"Namespace","apiVersion":"v1","metadata":{"name":%q,"uid":"u","resourceVersion":"9",`+
		`"labels":{%s},"annotations":{"cattle.io/status":"{}",%q:"c-1:%s"}},"spec":{"finalizers":["kubernetes"]},"status":{"phase":"Active"}}}`,
		typ, name, strings.Join(labels, ","), projectLabel, project) + "\n"
}

// TestWatchPassesTheEventOfANewNamespaceWithLargeLabelsToAProjectMember checks
// that a member of p-1 gets the ADDED event of a new namespace of p-1 with
// labels above maxUndecidedEvent. The cached allowed set of the member does
// not have the new name yet, so the filter decides at the project annotation.
// A project member controls the labels of its namespaces.
func TestWatchPassesTheEventOfANewNamespaceWithLargeLabelsToAProjectMember(t *testing.T) {
	t.Parallel()
	event := serverOrderEvent("ADDED", "new", "p-1", 800)
	if len(event) <= maxUndecidedEvent {
		t.Fatalf("the event has %d bytes, want more than %d", len(event), maxUndecidedEvent)
	}
	h := newHarness(t, listUpstreamWithProjects(
		steveLabeledHandler(steveNamespace{name: "a", project: "p-1"}),
		projectsHandler("p-1"),
		func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", jsonContentType)
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, event)
		},
	))
	h.upstream.setProjectNamespaces(steveNamespace{name: "a", project: "p-1"})

	resp, body := h.do(t, h.request(t, http.MethodGet, listPath+"?watch=true", nil, callerHeader()))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if string(body) != event {
		t.Errorf("body = %.160q, want the ADDED event of new", body)
	}
}

// TestWatchKeepsTheProjectSelectorWhenANamespaceOfAnotherProjectHasItsLabel
// checks that a namespace with the label of p-v, and the annotation of
// another project, does not make p-v incomplete. The watch of a member of p-v
// thus keeps its project selector, and the event filter drops the events of
// that namespace.
func TestWatchKeepsTheProjectSelectorWhenANamespaceOfAnotherProjectHasItsLabel(t *testing.T) {
	t.Parallel()
	h := newHarness(t, listUpstreamWithProjects(
		steveLabeledHandler(steveNamespace{name: "v-1", project: "p-v"}),
		projectsHandler("p-v"),
		func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", jsonContentType)
			w.WriteHeader(http.StatusOK)
		},
	))
	h.upstream.setProjectNamespaces(steveNamespace{name: "v-1", project: "p-v"}, steveNamespace{name: "other", project: "p-v", annotated: "p-a"})

	resp, _ := h.do(t, h.request(t, http.MethodGet, listPath+"?watch=true", nil, callerHeader()))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if got, want := h.upstream.privileged(t).query.Get("labelSelector"), projectLabel+" in (p-v)"; got != want {
		t.Errorf("labelSelector = %q, want %q", got, want)
	}
}

// TestWatchKeepsItsProjectSelectorWithALargeNamespaceOfAnotherProject checks
// that a namespace of another project with the label of p-v, and with
// metadata above maxSteveBody in total, does not end the project-selector
// watch of a member of p-v.
func TestWatchKeepsItsProjectSelectorWithALargeNamespaceOfAnotherProject(t *testing.T) {
	// We run this test alone. Under the race detector, the filter uses most of
	// the CPU to read its large namespace, and the timers of the parallel tests
	// then fire late.
	item := escapedNamespace(t, "other", "p-v", "c-1:p-a")
	release := make(chan struct{})
	defer close(release)
	h := newHarnessOpt(t, listUpstreamWithProjects(
		steveLabeledHandler(steveNamespace{name: "v-1", project: "p-v"}),
		projectsHandler("p-v"),
		openWatch(release),
	), shortTTL)
	h.upstream.setProjectNamespaces(steveNamespace{name: "v-1", project: "p-v"})

	reader := startWatch(t, h)
	h.upstream.setProjectList(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", jsonContentType)
		_, _ = io.WriteString(w, `{"kind":"PartialObjectMetadataList","apiVersion":"meta.k8s.io/v1","metadata":{},"items":[`+
			`{"metadata":{"name":"v-1"`+steveNamespace{name: "v-1", project: "p-v"}.projectMetadata()+`}},`)
		_, _ = w.Write(item)
		_, _ = io.WriteString(w, `]}`)
	})
	wantOpenAfterTick(t, h, reader)
	if got, want := privilegedWatches(h.upstream)[0].query.Get("labelSelector"), projectLabel+" in (p-v)"; got != want {
		t.Errorf("labelSelector = %q, want %q", got, want)
	}
	if got := len(privilegedWatches(h.upstream)); got != 1 {
		t.Errorf("privileged watches = %d, want 1", got)
	}
}

func TestWatchPassesBookmark(t *testing.T) {
	t.Parallel()
	h := newHarness(t, listUpstream(steveHandler(), func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"type":"BOOKMARK","object":{"metadata":{"resourceVersion":"99"}}}`+"\n")
	}))

	resp, body := h.do(t, h.request(t, http.MethodGet, listPath+"?watch=true", nil, callerHeader()))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	want := `{"type":"BOOKMARK","object":{"metadata":{"resourceVersion":"99"}}}` + "\n"
	if string(body) != want {
		t.Errorf("body = %q, want %q", body, want)
	}
}

// filteredOnEveryTransport runs events through the event filter of a chunked
// watch and of an upgraded watch, with allow. It returns the events that reach
// the client on each transport, each with the newline of the stream.
func filteredOnEveryTransport(t *testing.T, allow namespaceFilter, events ...string) map[string][]string {
	t.Helper()
	stream := []byte(strings.Join(events, "\n") + "\n")

	registry, slot := newTestRegistry(t)
	body, _ := filterWatchBody(context.Background(), io.NopCloser(bytes.NewReader(stream)), allow, testLogger(), registry, slot, testMetrics(t), "c-1")
	chunked, err := io.ReadAll(body)
	if err != nil {
		t.Fatalf("read the chunked stream: %v", err)
	}
	lines := strings.SplitAfter(string(chunked), "\n")

	h := newUpgradeHarness(t, bytes.NewReader(wsStream("", stream)), allow, testMetrics(t), "")
	var upgraded []string
	for {
		if _, err := h.reader.Peek(1); err != nil {
			break
		}
		upgraded = append(upgraded, h.nextMessage(t, ""))
	}
	return map[string][]string{"chunked": lines[:len(lines)-1], "upgraded": upgraded}
}

// wantFiltered checks that exactly want, in order, reach the client of each
// transport when the upstream sends events.
func wantFiltered(t *testing.T, allow namespaceFilter, events, want []string) {
	t.Helper()
	lines := make([]string, 0, len(want))
	for _, event := range want {
		lines = append(lines, event+"\n")
	}
	for transport, got := range filteredOnEveryTransport(t, allow, events...) {
		if !slices.Equal(got, lines) {
			t.Errorf("%s events = %q, want %q", transport, got, lines)
		}
	}
}

// TestEventFilterChecksTheNameOfABookmark checks that a BOOKMARK event without
// a name passes, and that a BOOKMARK event with a name passes only for an
// allowed namespace.
func TestEventFilterChecksTheNameOfABookmark(t *testing.T) {
	t.Parallel()
	plain := `{"type":"BOOKMARK","object":{"kind":"Namespace","apiVersion":"v1","metadata":{"resourceVersion":"7"}}}`
	allowed := `{"type":"BOOKMARK","object":{"metadata":{"name":"a","resourceVersion":"8"}}}`
	denied := `{"type":"BOOKMARK","object":{"metadata":{"name":"z","resourceVersion":"9"}}}`
	wantFiltered(t, allowNames("a"), []string{plain, denied, allowed}, []string{plain, allowed})
}

// TestEventFilterPassesOnlyAStatusInAnErrorEvent checks that an ERROR event of
// the upstream passes with a Status, for example the 410 that asks the client
// for a new list, and that an ERROR event with any other object is dropped.
func TestEventFilterPassesOnlyAStatusInAnErrorEvent(t *testing.T) {
	t.Parallel()
	status := `{"type":"ERROR","object":{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure",` +
		`"message":"too old resource version: 1 (2)","reason":"Expired","code":410}}`
	namespace := `{"type":"ERROR","object":{"kind":"Namespace","apiVersion":"v1","metadata":{"name":"z"}}}`
	wantFiltered(t, allowNames("a"), []string{namespace, status}, []string{status})
}

// TestEventFilterDropsAnEventOfAnUnknownType checks that an event whose type
// is not a watch event type is dropped, also with an allowed namespace.
func TestEventFilterDropsAnEventOfAnUnknownType(t *testing.T) {
	t.Parallel()
	added := `{"type":"ADDED","object":{"metadata":{"name":"a"}}}`
	wantFiltered(t, allowNames("a"), []string{
		`{"type":"SNAPSHOT","object":{"metadata":{"name":"z"}}}`,
		`{"type":"SNAPSHOT","object":{"metadata":{"name":"a"}}}`,
		`{"object":{"metadata":{"name":"z"}}}`,
		added,
	}, []string{added})
}

// TestEventFilterDropsAValueThatIsNoWatchEvent checks that a JSON value that
// does not decode as a watch event is dropped.
func TestEventFilterDropsAValueThatIsNoWatchEvent(t *testing.T) {
	t.Parallel()
	added := `{"type":"ADDED","object":{"metadata":{"name":"a"}}}`
	wantFiltered(t, allowNames("a"), []string{
		`{"type":"ADDED","object":{"metadata":{"name":"z","labels":{"team":1}}}}`,
		`["not an event"]`,
		`"z"`,
		added,
	}, []string{added})
}

func TestWatchAllowsTableRow(t *testing.T) {
	t.Parallel()
	event := `{"type":"ADDED","object":{"kind":"Table","apiVersion":"meta.k8s.io/v1","metadata":{"resourceVersion":"1"},` +
		`"rows":[{"cells":["a","Active","1h"],"object":{"kind":"PartialObjectMetadata","apiVersion":"meta.k8s.io/v1",` +
		`"metadata":{"name":"a"}}}]}}` + "\n"
	h := newHarness(t, listUpstream(steveHandler("a"), func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, event)
	}))

	resp, body := h.do(t, h.request(t, http.MethodGet, listPath+"?watch=true", nil, callerHeader()))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if string(body) != event {
		t.Errorf("body = %q, want the unchanged table event %q", body, event)
	}
}

func TestWatchDropsTableRowOutsideProjects(t *testing.T) {
	t.Parallel()
	event := `{"type":"ADDED","object":{"kind":"Table","apiVersion":"meta.k8s.io/v1","metadata":{"resourceVersion":"1"},` +
		`"rows":[{"cells":["z","Active","1h"],"object":{"kind":"PartialObjectMetadata","apiVersion":"meta.k8s.io/v1",` +
		`"metadata":{"name":"z"}}}]}}` + "\n"
	h := newHarness(t, listUpstream(steveHandler("a"), func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, event)
	}))

	resp, body := h.do(t, h.request(t, http.MethodGet, listPath+"?watch=true", nil, callerHeader()))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if len(body) != 0 {
		t.Errorf("body = %q, want no event", body)
	}
}

func TestWatchAllowsTableRowWithProjectLabel(t *testing.T) {
	t.Parallel()
	event := `{"type":"ADDED","object":{"kind":"Table","apiVersion":"meta.k8s.io/v1","metadata":{"resourceVersion":"1"},` +
		`"rows":[{"cells":["z","Active","1h"],"object":{"kind":"PartialObjectMetadata","apiVersion":"meta.k8s.io/v1",` +
		`"metadata":{"name":"z","labels":{"field.cattle.io/projectId":"p-1"},"annotations":{"field.cattle.io/projectId":"c-1:p-1"}}}}]}}` + "\n"
	h := newHarness(t, listUpstreamWithProjects(
		steveLabeledHandler(steveNamespace{name: "a"}, steveNamespace{name: "b", project: "p-1"}),
		projectsHandler("p-1"),
		func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, event)
		},
	))

	resp, body := h.do(t, h.request(t, http.MethodGet, listPath+"?watch=true", nil, callerHeader()))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if string(body) != event {
		t.Errorf("body = %q, want the unchanged table event %q", body, event)
	}
}

// TestWatchAllowsPartialObjectMetadata covers a metadata-only informer, which
// asks for application/json;as=PartialObjectMetadataList;v=v1;g=meta.k8s.io.
// Its event object has the kind PartialObjectMetadata, not Table, with the
// name and the labels directly under object.metadata.
func TestWatchAllowsPartialObjectMetadata(t *testing.T) {
	t.Parallel()
	event := `{"type":"ADDED","object":{"kind":"PartialObjectMetadata","apiVersion":"meta.k8s.io/v1",` +
		`"metadata":{"name":"a","labels":{"team":"x"}}}}` + "\n"
	h := newHarness(t, listUpstream(steveHandler("a"), func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, event)
	}))

	header := callerHeader()
	header.Set("Accept", "application/json;as=PartialObjectMetadataList;v=v1;g=meta.k8s.io")
	resp, body := h.do(t, h.request(t, http.MethodGet, listPath+"?watch=true", nil, header))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if string(body) != event {
		t.Errorf("body = %q, want the unchanged event %q", body, event)
	}
}

func TestWatchKeepsCallerTableAccept(t *testing.T) {
	t.Parallel()
	const kubectlTable = "application/json;as=Table;v=v1;g=meta.k8s.io," +
		"application/json;as=Table;v=v1beta1;g=meta.k8s.io,application/json"
	h := newHarness(t, listUpstream(steveHandler("a"), func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
	}))

	header := callerHeader()
	header.Set("Accept", kubectlTable)
	resp, _ := h.do(t, h.request(t, http.MethodGet, listPath+"?watch=true", nil, header))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}

	privileged := h.upstream.privileged(t)
	if got := privileged.header.Get("Accept"); got != kubectlTable {
		t.Errorf("privileged Accept = %q, want %q", got, kubectlTable)
	}
}

func TestWatchReplacesCallerProtobufAccept(t *testing.T) {
	t.Parallel()
	h := newHarness(t, listUpstream(steveHandler("a"), func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
	}))

	header := callerHeader()
	header.Set("Accept", protobufContentType)
	resp, _ := h.do(t, h.request(t, http.MethodGet, listPath+"?watch=true", nil, header))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}

	privileged := h.upstream.privileged(t)
	if got := privileged.header.Get("Accept"); got != jsonContentType {
		t.Errorf("privileged Accept = %q, want %q", got, jsonContentType)
	}
}

// TestListWatchWebsocketUpgrade checks that the event filter also reads the
// frames of a watch that Rancher answers with a protocol switch.
func TestListWatchWebsocketUpgrade(t *testing.T) {
	t.Parallel()
	read := make(chan struct{})
	defer close(read)

	allowed := eventLine("a")
	h := newHarness(t, listUpstream(steveHandler("a"), func(w http.ResponseWriter, r *http.Request) {
		hijacker, ok := w.(http.Hijacker)
		if !ok {
			t.Error("the upstream response writer has no hijacker")
			return
		}
		conn, buffered, err := hijacker.Hijack()
		if err != nil {
			t.Errorf("hijack: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()
		_, _ = buffered.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n")
		_, _ = buffered.Write(wsStream("", eventLine("z"), allowed))
		_, _ = buffered.Write(wsFrame(true, opcodeClose, nil))
		if err := buffered.Flush(); err != nil {
			t.Errorf("write the upgrade response: %v", err)
			return
		}
		<-read
	}))

	conn, err := net.Dial("tcp", strings.TrimPrefix(h.proxy.URL, "http://"))
	if err != nil {
		t.Fatalf("dial the proxy: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatalf("set the deadline: %v", err)
	}

	req := h.request(t, http.MethodGet, listPath+"?watch=true", nil, http.Header{
		"Authorization":            []string{callerToken},
		"Connection":               []string{"Upgrade"},
		"Upgrade":                  []string{"websocket"},
		"Sec-WebSocket-Key":        []string{"dGhlIHNhbXBsZSBub25jZQ=="},
		"Sec-WebSocket-Version":    []string{"13"},
		"Sec-WebSocket-Extensions": []string{"permessage-deflate"},
	})
	if err := req.Write(conn); err != nil {
		t.Fatalf("write the request: %v", err)
	}

	reader := bufio.NewReader(conn)
	resp, err := http.ReadResponse(reader, req)
	if err != nil {
		t.Fatalf("read the response: %v", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("status = %d, want 101", resp.StatusCode)
	}
	if got := resp.Header.Get("Upgrade"); !strings.EqualFold(got, "websocket") {
		t.Errorf("Upgrade = %q, want websocket", got)
	}

	frame, err := readWSFrame(reader)
	if err != nil {
		t.Fatalf("read the first frame: %v", err)
	}
	if string(frame.payload) != string(allowed) {
		t.Errorf("first frame = %q, want the allowed event %q", frame.payload, allowed)
	}
	frame, err = readWSFrame(reader)
	if err != nil {
		t.Fatalf("read the second frame: %v", err)
	}
	if frame.opcode != opcodeClose {
		t.Errorf("second frame opcode = %#x, want the close frame %#x", frame.opcode, opcodeClose)
	}

	requests := h.upstream.all()
	if len(requests) != 5 {
		t.Fatalf("upstream requests = %d, want 5", len(requests))
	}
	privileged := h.upstream.privileged(t)
	if got := privileged.header.Get("Authorization"); got != serviceAuth {
		t.Errorf("privileged Authorization = %q, want %q", got, serviceAuth)
	}
	if got := privileged.query.Get("labelSelector"); got != "" {
		t.Errorf("privileged labelSelector = %q, want no selector", got)
	}
	if got := privileged.header.Get("Upgrade"); got != "websocket" {
		t.Errorf("privileged Upgrade = %q, want websocket", got)
	}
	if got := privileged.header.Get("Connection"); !strings.EqualFold(got, "Upgrade") {
		t.Errorf("privileged Connection = %q, want Upgrade", got)
	}
	if got := privileged.header.Get(extensionsHeader); got != "" {
		t.Errorf("privileged %s = %q, want no extension", extensionsHeader, got)
	}
}

// TestUpgradedWatchClosesTheConnectionAfterTheEnd checks that the service
// closes the connection of a websocket client after the end of an upgraded
// namespace watch, also when the client does not close it. The upstream ends
// the stream with a close frame, and it keeps its connection open.
func TestUpgradedWatchClosesTheConnectionAfterTheEnd(t *testing.T) {
	t.Parallel()
	read := make(chan struct{})
	defer close(read)

	allowed := eventLine("a")
	h := newHarnessOpt(t, listUpstream(steveHandler("a"), func(w http.ResponseWriter, r *http.Request) {
		conn, buffered, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Errorf("hijack: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()
		_, _ = buffered.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n")
		_, _ = buffered.Write(wsStream("", allowed))
		_, _ = buffered.Write(wsFrame(true, opcodeClose, nil))
		if err := buffered.Flush(); err != nil {
			t.Errorf("write the upgrade response: %v", err)
			return
		}
		<-read
	}), func(cfg *Config) { cfg.closeWait = 50 * time.Millisecond })
	serverURL, closed := closingServer(t, h)

	conn, err := net.Dial("tcp", strings.TrimPrefix(serverURL, "http://"))
	if err != nil {
		t.Fatalf("dial the service: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := conn.SetDeadline(time.Now().Add(20 * time.Second)); err != nil {
		t.Fatalf("set the deadline: %v", err)
	}
	req := h.request(t, http.MethodGet, listPath+"?watch=true", nil, http.Header{
		"Authorization":         []string{callerToken},
		"Connection":            []string{"Upgrade"},
		"Upgrade":               []string{"websocket"},
		"Sec-WebSocket-Key":     []string{handshakeKey},
		"Sec-WebSocket-Version": []string{"13"},
	})
	if err := req.Write(conn); err != nil {
		t.Fatalf("write the request: %v", err)
	}
	reader := bufio.NewReader(conn)
	resp, err := http.ReadResponse(reader, req)
	if err != nil {
		t.Fatalf("read the response: %v", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("status = %d, want 101", resp.StatusCode)
	}

	if frame := nextFrame(t, reader); string(frame.payload) != string(allowed) {
		t.Fatalf("frame = %q, want the event %q", frame.payload, allowed)
	}
	if frame := nextFrame(t, reader); frame.opcode != opcodeClose {
		t.Fatalf("frame = %+v, want the close frame", frame)
	}
	if _, err := reader.ReadByte(); !errors.Is(err, io.EOF) {
		t.Fatalf("read after the close frame = %v, want io.EOF", err)
	}
	wantConnectionClosed(t, closed)
}

// idleUpgradedWatches answers a privileged namespace watch with a protocol
// switch and the BOOKMARK event, and then sends nothing until release closes.
// A watch with a selector other than the match-nothing selector gets a
// websocket extension in the answer, so the swap of the upstream fails.
func idleUpgradedWatches(t *testing.T, release <-chan struct{}) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		conn, buffered, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Errorf("hijack: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()
		extension := ""
		if r.URL.Query().Get("labelSelector") != matchNothing {
			extension = extensionsHeader + ": x-other\r\n"
		}
		_, _ = buffered.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" + extension + "\r\n")
		_, _ = buffered.Write(wsTextMessage([]byte(bookmarkEvent)))
		_ = buffered.Flush()
		<-release
	}
}

// TestServiceEndedUpgradedWatchClosesTheConnection checks that the service
// closes the connection of a websocket client after it ends an upgraded
// namespace watch itself, while the upstream watch sends nothing. The service
// ends the stream after a failed swap, and at a drain.
func TestServiceEndedUpgradedWatchClosesTheConnection(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name string
		end  func(h *harness, namespaces *namespaceSet)
	}{
		{"failed swap", func(h *harness, namespaces *namespaceSet) {
			namespaces.set(steveNamespace{name: "a", project: "p-1"})
			h.clock.advance(time.Minute)
		}},
		{"drain", func(h *harness, _ *namespaceSet) { go h.svc.StartDrain() }},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			release := make(chan struct{})
			defer close(release)

			namespaces := newNamespaceSet()
			h := newHarnessOpt(t, listUpstreamWithProjects(
				namespaces.handler(), newProjectSet("p-1").handler(), idleUpgradedWatches(t, release),
			), shortTTL, func(cfg *Config) { cfg.closeWait = 50 * time.Millisecond })
			serverURL, closed := closingServer(t, h)

			resp, reader, _ := dialMergedWatchAt(t, h, serverURL, listPath+"?watch=true", base64Subprotocol)
			if resp.StatusCode != http.StatusSwitchingProtocols {
				t.Fatalf("status = %d, want 101", resp.StatusCode)
			}
			if got := frameEvent(t, nextFrame(t, reader)); got != bookmarkEvent {
				t.Fatalf("event = %q, want the BOOKMARK event", got)
			}

			test.end(h, namespaces)
			for {
				frame := nextFrame(t, reader)
				if frame.opcode == opcodeClose {
					break
				}
			}
			if _, err := reader.ReadByte(); !errors.Is(err, io.EOF) {
				t.Fatalf("read after the close frame = %v, want io.EOF", err)
			}
			wantConnectionClosed(t, closed)
		})
	}
}

// TestDrainClosesTheConnectionOfAnUpgradedMergedWatch checks that the service
// closes the connection of a websocket client after a drain ends its merged
// stream, also when the client does not close it.
func TestDrainClosesTheConnectionOfAnUpgradedMergedWatch(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	h := newHarnessOpt(t, collectionUpstream(
		steveHandler("a"),
		namespaceWatches(release, map[string][]string{"a": {podEvent("a")}}),
	), withFanout, func(cfg *Config) { cfg.closeWait = 50 * time.Millisecond })
	serverURL, closed := closingServer(t, h)

	resp, reader, _ := dialMergedWatchAt(t, h, serverURL, podsPath+"?watch=true", binarySubprotocol)
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("status = %d, want 101", resp.StatusCode)
	}
	if got := frameEvent(t, nextFrame(t, reader)); got != podEvent("a") {
		t.Fatalf("event = %q, want %q", got, podEvent("a"))
	}

	go h.svc.StartDrain()
	if frame := nextFrame(t, reader); frame.opcode != opcodeClose {
		t.Fatalf("frame = %+v, want the close frame", frame)
	}
	if _, err := reader.ReadByte(); !errors.Is(err, io.EOF) {
		t.Fatalf("read after the close frame = %v, want io.EOF", err)
	}
	wantConnectionClosed(t, closed)
}

// bookmarkEvent is the first event of openWatch. A BOOKMARK passes the event
// filter, so it tells the test that the stream is open.
const bookmarkEvent = `{"type":"BOOKMARK","object":{"metadata":{"resourceVersion":"1"}}}` + "\n"

// projectSet is the project id list that an upstream handler answers. A test
// changes it while a watch runs.
type projectSet struct {
	mu  sync.Mutex
	ids []string
}

func newProjectSet(ids ...string) *projectSet {
	return &projectSet{ids: ids}
}

func (p *projectSet) set(ids ...string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.ids = ids
}

func (p *projectSet) handler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		p.mu.Lock()
		ids := slices.Clone(p.ids)
		p.mu.Unlock()
		projectsHandler(ids...)(w, r)
	}
}

// shortTTL shortens the cache TTL, which is also the interval of the ticker
// that re-reads the projects of a watch. It keeps the bound on the age of the
// allowed set of a merged watch long, because a fetch under the race detector
// can take longer than two short TTLs.
func shortTTL(cfg *Config) {
	cfg.CacheTTL = 20 * time.Millisecond
	cfg.staleAfter = 10 * time.Second
}

// openWatch answers a watch with one BOOKMARK event, and keeps the stream
// open until release closes.
func openWatch(release <-chan struct{}) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, bookmarkEvent)
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		<-release
	}
}

// startWatch opens a namespace watch through the proxy, and reads the
// BOOKMARK event of openWatch, so the stream runs when it returns.
func startWatch(t *testing.T, h *harness) *bufio.Reader {
	t.Helper()
	return startWatchWith(t, h, listPath+"?watch=true", callerHeader())
}

// startWatchWith is startWatch with the target and the headers of the
// request.
func startWatchWith(t *testing.T, h *harness, target string, header http.Header) *bufio.Reader {
	t.Helper()
	resp, err := h.proxy.Client().Do(h.request(t, http.MethodGet, target, nil, header))
	if err != nil {
		t.Fatalf("do request: %v", err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}

	reader := bufio.NewReader(resp.Body)
	select {
	case got := <-readLine(reader):
		if got.err != nil {
			t.Fatalf("read the bookmark: %v", got.err)
		}
		if got.line != bookmarkEvent {
			t.Fatalf("first event = %q, want the BOOKMARK event", got.line)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the bookmark did not arrive")
	}
	return reader
}

// streamEnd reads the rest of the stream. It reports a nil error for a clean
// end of the stream.
func streamEnd(body io.Reader) <-chan error {
	out := make(chan error, 1)
	go func() {
		_, err := io.Copy(io.Discard, body)
		out <- err
	}()
	return out
}

// waitFor polls condition until it holds, or until 10 s pass.
func waitFor(condition func() bool) bool {
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return false
}

// matchNothing is the watch selector of a caller with no namespace.
const matchNothing = "kubernetes.io/metadata.name,!kubernetes.io/metadata.name"

// namespaceLine returns the watch event of type for the namespace, with its
// project label and its project annotation when project is not empty, and
// with the newline of the stream.
func namespaceLine(eventType, name, project string) string {
	return `{"type":"` + eventType + `","object":{"metadata":{"name":"` + name + `"` +
		steveNamespace{name: name, project: project}.projectMetadata() + `}}}` + "\n"
}

// deletedLine returns the DELETED event that the service writes for a
// namespace that the caller loses.
func deletedLine(name string) string {
	return `{"type":"DELETED","object":{"kind":"Namespace","apiVersion":"v1","metadata":{"name":"` + name + `"}}}` + "\n"
}

// privilegedWatches returns the recorded namespace watches with the service
// token.
func privilegedWatches(up *upstream) []recorded {
	var watches []recorded
	for _, request := range up.all() {
		if request.path == listPath && request.header.Get("Authorization") == serviceAuth {
			watches = append(watches, request)
		}
	}
	return watches
}

// swappedWatches answers a privileged namespace watch by its labelSelector.
// The watch with the selector first sends the BOOKMARK event, and it closes
// closed once the service closes it. A watch with another selector sends the
// events that lines holds for that selector, and it stays open until release
// closes. A selector without an entry answers 500.
func swappedWatches(first string, closed chan<- struct{}, release <-chan struct{}, lines map[string][]string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		selector := r.URL.Query().Get("labelSelector")
		if selector == first {
			w.Header().Set("Content-Type", jsonContentType)
			w.WriteHeader(http.StatusOK)
			writeWatchLines(w, []string{bookmarkEvent})
			select {
			case <-r.Context().Done():
				close(closed)
			case <-release:
			}
			return
		}
		events, ok := lines[selector]
		if !ok {
			errorStatus(w, r)
			return
		}
		w.Header().Set("Content-Type", jsonContentType)
		w.WriteHeader(http.StatusOK)
		writeWatchLines(w, events)
		<-release
	}
}

// wantSwappedQuery checks that the privileged watch of a swap has selector,
// and no parameter that sets the start of the stream.
func wantSwappedQuery(t *testing.T, watch recorded, selector string) {
	t.Helper()
	if got := watch.query.Get("labelSelector"); got != selector {
		t.Errorf("labelSelector of the swap = %q, want %q", got, selector)
	}
	if got := watch.query.Get("watch"); got != "true" {
		t.Errorf("watch of the swap = %q, want true", got)
	}
	for _, key := range []string{"resourceVersion", "resourceVersionMatch", "sendInitialEvents"} {
		if watch.query.Has(key) {
			t.Errorf("query of the swap = %v, want no %s", watch.query, key)
		}
	}
	if got := watch.header.Get("Authorization"); got != serviceAuth {
		t.Errorf("Authorization of the swap = %q, want %q", got, serviceAuth)
	}
}

// wantClosed waits until closed closes.
func wantClosed(t *testing.T, closed <-chan struct{}, message string) {
	t.Helper()
	select {
	case <-closed:
	case <-time.After(10 * time.Second):
		t.Fatal(message)
	}
}

// TestWatchSwapsTheUpstreamOnTheFirstNamespace checks the first namespace of
// a project of a caller with an empty allowed set. The watch starts with the
// selector that matches nothing. After the tick the service opens a second
// privileged watch with the project selector and without the resourceVersion
// of the caller, and the client gets its ADDED event. The service closes the
// first upstream watch, and the stream stays open.
func TestWatchSwapsTheUpstreamOnTheFirstNamespace(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)
	closed := make(chan struct{})

	const projectSelector = projectLabel + " in (p-1)"
	added := namespaceLine(watchAdded, "a", "p-1")
	namespaces := newNamespaceSet()
	h := newHarnessOpt(t, listUpstreamWithProjects(
		namespaces.handler(),
		newProjectSet("p-1").handler(),
		swappedWatches(matchNothing, closed, release, map[string][]string{projectSelector: {added}}),
	), shortTTL)

	reader := startWatchWith(t, h, listPath+"?watch=true&resourceVersion=42", callerHeader())
	namespaces.set(steveNamespace{name: "a", project: "p-1"})
	h.clock.advance(time.Minute)

	if got := nextEvent(t, reader); got != added {
		t.Fatalf("event = %q, want the ADDED event %q of the swapped upstream", got, added)
	}
	watches := privilegedWatches(h.upstream)
	if len(watches) != 2 {
		t.Fatalf("privileged watches = %d, want 2", len(watches))
	}
	if got := watches[0].query.Get("labelSelector"); got != matchNothing {
		t.Errorf("labelSelector of the first watch = %q, want %q", got, matchNothing)
	}
	if got := watches[0].query.Get("resourceVersion"); got != "42" {
		t.Errorf("resourceVersion of the first watch = %q, want 42", got)
	}
	wantSwappedQuery(t, watches[1], projectSelector)
	wantClosed(t, closed, "the service did not close the first upstream watch")
	wantLog(t, h, `msg="swapped the upstream of a namespace watch`, "cluster=c-1", "lost=0", "gained=1")
	wantOpenAfterTick(t, h, reader)
}

// namespaceReads answers the privileged read of one namespace with read, and
// every other privileged request with watch.
func namespaceReads(read, watch http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, listPath+"/") {
			read(w, r)
			return
		}
		watch(w, r)
	}
}

// namespaceObject answers the read of a namespace with its object, with the
// project label project.
func namespaceObject(project string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		name := strings.TrimPrefix(r.URL.Path, listPath+"/")
		w.Header().Set("Content-Type", jsonContentType)
		_, _ = io.WriteString(w, `{"kind":"Namespace","apiVersion":"v1","metadata":{"name":"`+name+
			`","labels":{"`+projectLabel+`":"`+project+`"}}}`)
	}
}

// namespaceNotFound answers the read of a namespace with the 404 Status of
// the API server.
func namespaceNotFound(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimPrefix(r.URL.Path, listPath+"/")
	w.Header().Set("Content-Type", jsonContentType)
	w.WriteHeader(http.StatusNotFound)
	_, _ = io.WriteString(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","message":"namespaces \"`+name+
		`\" not found","reason":"NotFound","code":404}`)
}

// wantNamespaceReads checks that the service read the namespace name want
// times, with the service token, as plain JSON.
func wantNamespaceReads(t *testing.T, up *upstream, name string, want int) {
	t.Helper()
	var reads []recorded
	for _, request := range up.all() {
		if request.path == listPath+"/"+name {
			reads = append(reads, request)
		}
	}
	if len(reads) != want {
		t.Fatalf("reads of namespace %s = %d, want %d", name, len(reads), want)
	}
	for _, read := range reads {
		if got := read.header.Get("Authorization"); got != serviceAuth {
			t.Errorf("Authorization of the read = %q, want %q", got, serviceAuth)
		}
		if got := read.header.Get("Accept"); got != jsonContentType {
			t.Errorf("Accept of the read = %q, want %q", got, jsonContentType)
		}
	}
}

// TestWatchSwapsTheUpstreamOnALostNamespace checks a caller that loses the
// only namespace of a project. The client gets the DELETED event of that
// namespace first, without a read of that namespace, and then the ADDED event
// of the swapped upstream, whose selector names the other project only. The
// stream stays open.
func TestWatchSwapsTheUpstreamOnALostNamespace(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)
	closed := make(chan struct{})

	const (
		bothProjects = projectLabel + " in (p-1,p-2)"
		oneProject   = projectLabel + " in (p-1)"
	)
	added := namespaceLine(watchAdded, "a", "p-1")
	namespaces := newNamespaceSet(steveNamespace{name: "a", project: "p-1"}, steveNamespace{name: "b", project: "p-2"})
	h := newHarnessOpt(t, listUpstreamWithProjects(
		namespaces.handler(),
		newProjectSet("p-1", "p-2").handler(),
		swappedWatches(bothProjects, closed, release, map[string][]string{oneProject: {added}}),
	), shortTTL)

	reader := startWatch(t, h)
	namespaces.set(steveNamespace{name: "a", project: "p-1"})
	h.clock.advance(time.Minute)

	if got := nextEvent(t, reader); got != deletedLine("b") {
		t.Fatalf("event = %q, want the DELETED event %q", got, deletedLine("b"))
	}
	if got := nextEvent(t, reader); got != added {
		t.Fatalf("event = %q, want the ADDED event %q of the swapped upstream", got, added)
	}
	watches := privilegedWatches(h.upstream)
	if len(watches) != 2 {
		t.Fatalf("privileged watches = %d, want 2", len(watches))
	}
	wantSwappedQuery(t, watches[1], oneProject)
	wantClosed(t, closed, "the service did not close the first upstream watch")
	wantLog(t, h, `msg="swapped the upstream of a namespace watch`, "lost=1", "gained=0")
	wantNamespaceReads(t, h.upstream, "b", 0)
	wantOpenAfterTick(t, h, reader)
}

// lostReads are the answers to the read of namespace b, which the caller loses
// together with its project p-2. sent reports whether the upstream watch with
// the selector on p-1 and p-2 sent the DELETED event of b itself.
var lostReads = []struct {
	name string
	read http.HandlerFunc
	sent bool
}{
	{"the namespace keeps its project label", namespaceObject("p-2"), false},
	{"the read answers 500", errorStatus, false},
	{"the namespace is deleted", namespaceNotFound, true},
	{"the namespace moves to another project", namespaceObject("p-3"), true},
}

// TestTableWatchEndsOnALostNamespace checks a watch of a server-side table
// whose caller loses b, the only namespace of project p-2. That watch takes no
// event of the service, because a table event needs the columns of the
// stream. The service reads b once. When b keeps the project label p-2, or
// when the read fails, the stream ends after the ERROR event with the Status
// 410 Expired, and kubectl lists again. When b is deleted or moves to another
// project, the upstream watch sent the DELETED event of b, so the stream
// swaps its upstream and stays open.
func TestTableWatchEndsOnALostNamespace(t *testing.T) {
	t.Parallel()
	const (
		bothProjects = projectLabel + " in (p-1,p-2)"
		oneProject   = projectLabel + " in (p-1)"
	)
	added := namespaceLine(watchAdded, "a", "p-1")
	for _, test := range lostReads {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			release := make(chan struct{})
			defer close(release)
			closed := make(chan struct{})

			namespaces := newNamespaceSet(steveNamespace{name: "a", project: "p-1"}, steveNamespace{name: "b", project: "p-2"})
			h := newHarnessOpt(t, listUpstreamWithProjects(
				namespaces.handler(),
				newProjectSet("p-1", "p-2").handler(),
				namespaceReads(test.read, swappedWatches(bothProjects, closed, release, map[string][]string{oneProject: {added}})),
			), shortTTL)

			header := callerHeader()
			header.Set("Accept", tableAccept)
			reader := startWatchWith(t, h, listPath+"?watch=true", header)
			namespaces.set(steveNamespace{name: "a", project: "p-1"})
			h.clock.advance(time.Minute)

			if !test.sent {
				wantExpiredEvent(t, nextEvent(t, reader), "the allowed namespaces of the caller changed")
				wantCleanEnd(t, reader, "the table watch stayed open after the caller lost a namespace")
				wantLog(t, h, "ended a namespace watch that takes no event of the service", "cluster=c-1")
				if got := len(privilegedWatches(h.upstream)); got != 1 {
					t.Errorf("privileged watches = %d, want 1", got)
				}
				wantNamespaceReads(t, h.upstream, "b", 1)
				return
			}
			if got := nextEvent(t, reader); got != added {
				t.Fatalf("event = %q, want the ADDED event %q of the swapped upstream", got, added)
			}
			if got := len(privilegedWatches(h.upstream)); got != 2 {
				t.Errorf("privileged watches = %d, want 2", got)
			}
			wantNamespaceReads(t, h.upstream, "b", 1)
			wantOpenAfterTick(t, h, reader)
		})
	}
}

// TestWatchSwapsToMatchNothingOnADeletedLastNamespace checks a caller whose
// last namespace b is deleted. The service swaps the upstream to the selector
// that matches nothing, and the stream stays open. A plain watch gets the
// DELETED event of the service without a read of b. A table watch reads b,
// and the read answers 404, because the upstream watch with the project
// selector sent the DELETED event of b. The table watch then gets no ERROR
// event.
func TestWatchSwapsToMatchNothingOnADeletedLastNamespace(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name  string
		table bool
	}{
		{"plain", false},
		{"table", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			release := make(chan struct{})
			defer close(release)
			closed := make(chan struct{})

			namespaces := newNamespaceSet(steveNamespace{name: "b", project: "p-1"})
			h := newHarnessOpt(t, listUpstreamWithProjects(
				namespaces.handler(),
				newProjectSet("p-1").handler(),
				namespaceReads(namespaceNotFound, swappedWatches(projectLabel+" in (p-1)", closed, release,
					map[string][]string{matchNothing: {bookmarkLine}})),
			), shortTTL)

			header := callerHeader()
			if test.table {
				header.Set("Accept", tableAccept)
			}
			reader := startWatchWith(t, h, listPath+"?watch=true", header)
			namespaces.set()
			h.clock.advance(time.Minute)

			if !test.table {
				if got := nextEvent(t, reader); got != deletedLine("b") {
					t.Fatalf("event = %q, want the DELETED event %q", got, deletedLine("b"))
				}
			}
			if got := nextEvent(t, reader); got != bookmarkLine {
				t.Fatalf("event = %q, want the BOOKMARK event %q of the swapped upstream", got, bookmarkLine)
			}
			watches := privilegedWatches(h.upstream)
			if len(watches) != 2 {
				t.Fatalf("privileged watches = %d, want 2", len(watches))
			}
			wantSwappedQuery(t, watches[1], matchNothing)
			wantClosed(t, closed, "the service did not close the first upstream watch")
			if test.table {
				wantLog(t, h, `msg="kept a namespace watch open on a lost namespace`, "namespace=b", "status=404")
				wantNamespaceReads(t, h.upstream, "b", 1)
			} else {
				wantNamespaceReads(t, h.upstream, "b", 0)
			}
			wantOpenAfterTick(t, h, reader)
		})
	}
}

// TestWatchKeepsItsUpstreamWhenALostNamespaceMovesOut checks a caller that
// loses b, while a keeps project p-1 in the allowed set. b moves to project
// p-3, so the upstream watch sent the DELETED event of b. The selector stays
// the same, so the upstream stays, and the stream stays open. A plain watch
// gets the DELETED event of the service without a read of b. A table watch
// reads b, gets the label p-3, and gets no ERROR event.
func TestWatchKeepsItsUpstreamWhenALostNamespaceMovesOut(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name  string
		table bool
	}{
		{"plain", false},
		{"table", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			release := make(chan struct{})
			defer close(release)

			namespaces := newNamespaceSet(steveNamespace{name: "a", project: "p-1"}, steveNamespace{name: "b", project: "p-1"})
			h := newHarnessOpt(t, listUpstreamWithProjects(
				namespaces.handler(),
				newProjectSet("p-1").handler(),
				namespaceReads(namespaceObject("p-3"), openWatch(release)),
			), shortTTL)

			header := callerHeader()
			if test.table {
				header.Set("Accept", tableAccept)
			}
			reader := startWatchWith(t, h, listPath+"?watch=true", header)
			namespaces.set(steveNamespace{name: "a", project: "p-1"})
			h.clock.advance(time.Minute)

			if test.table {
				wantLog(t, h, `msg="kept a namespace watch open on a lost namespace`, "namespace=b", "status=200")
			} else if got := nextEvent(t, reader); got != deletedLine("b") {
				t.Fatalf("event = %q, want the DELETED event %q", got, deletedLine("b"))
			}
			wantOpenAfterTick(t, h, reader)
			reads := 0
			if test.table {
				reads = 1
			}
			wantNamespaceReads(t, h.upstream, "b", reads)
			if got := len(privilegedWatches(h.upstream)); got != 1 {
				t.Errorf("privileged watches = %d, want 1", got)
			}
		})
	}
}

// TestWatchWithoutSelectorAddsAGainedNamespace checks a watch without a
// selector, of a caller with a namespace outside its projects. A gained name
// gets one privileged read of that namespace, and the client gets an ADDED
// event with the object of the answer. The upstream watch stays the same. A
// read that answers 403 gets a new try at the next tick.
func TestWatchWithoutSelectorAddsAGainedNamespace(t *testing.T) {
	t.Parallel()
	const object = `{"kind":"Namespace","apiVersion":"v1","metadata":{"name":"b","resourceVersion":"7"}}`
	for _, test := range []struct {
		name  string
		fails int32
		reads int32
	}{
		{"the read answers 200", 0, 1},
		{"the first read answers 403", 1, 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			release := make(chan struct{})
			defer close(release)

			var reads atomic.Int32
			watch := openWatch(release)
			namespaces := newNamespaceSet(steveNamespace{name: "a"})
			h := newHarnessOpt(t, listUpstream(namespaces.handler(), func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != listPath+"/b" {
					watch(w, r)
					return
				}
				if reads.Add(1) <= test.fails {
					http.Error(w, "forbidden", http.StatusForbidden)
					return
				}
				w.Header().Set("Content-Type", jsonContentType)
				_, _ = io.WriteString(w, object)
			}), shortTTL)

			reader := startWatch(t, h)
			namespaces.set(steveNamespace{name: "a"}, steveNamespace{name: "b"})
			h.clock.advance(time.Minute)

			want := `{"type":"ADDED","object":` + object + "}\n"
			if got := nextEvent(t, reader); got != want {
				t.Fatalf("event = %q, want %q", got, want)
			}
			if got := reads.Load(); got != test.reads {
				t.Errorf("reads of namespace b = %d, want %d", got, test.reads)
			}
			for _, request := range h.upstream.all() {
				if request.path != listPath+"/b" {
					continue
				}
				if got := request.header.Get("Authorization"); got != serviceAuth {
					t.Errorf("Authorization of the read = %q, want %q", got, serviceAuth)
				}
				if got := request.header.Get("Accept"); got != jsonContentType {
					t.Errorf("Accept of the read = %q, want %q", got, jsonContentType)
				}
			}
			if got := len(privilegedWatches(h.upstream)); got != 1 {
				t.Errorf("privileged watches = %d, want 1", got)
			}
			wantLog(t, h, `msg="wrote a watch event of the service"`, "type=ADDED", "namespace=b")
			wantOpenAfterTick(t, h, reader)
		})
	}
}

// TestWatchWithoutSelectorDeletesALostNamespace checks that a watch without a
// selector gets the DELETED event of a lost namespace without a read of that
// namespace, that the upstream watch stays the same, and that the stream
// stays open.
func TestWatchWithoutSelectorDeletesALostNamespace(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	namespaces := newNamespaceSet(steveNamespace{name: "a"}, steveNamespace{name: "b"})
	h := newHarnessOpt(t, listUpstream(namespaces.handler(), openWatch(release)), shortTTL)

	reader := startWatch(t, h)
	namespaces.set(steveNamespace{name: "a"})
	h.clock.advance(time.Minute)

	if got := nextEvent(t, reader); got != deletedLine("b") {
		t.Fatalf("event = %q, want the DELETED event %q", got, deletedLine("b"))
	}
	if got := len(privilegedWatches(h.upstream)); got != 1 {
		t.Errorf("privileged watches = %d, want 1", got)
	}
	wantNamespaceReads(t, h.upstream, "b", 0)
	wantOpenAfterTick(t, h, reader)
}

// TestWatchDeletesEveryNamespaceWhenTheAllowedSetFetchIsDenied checks that the
// ticker of a namespace watch takes a 403 of the allowed-set fetch as an empty
// allowed set, so the client gets the DELETED event of every namespace. A 401
// ends the stream, and any other failure keeps the stream as it is until the
// next tick.
func TestWatchDeletesEveryNamespaceWhenTheAllowedSetFetchIsDenied(t *testing.T) {
	t.Parallel()
	for _, test := range deniedFetches {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			release := make(chan struct{})
			defer close(release)

			header, fetchPath, fetch, deny := deniedFetchCaller(test)
			upstream := listUpstream(fetch, openWatch(release))
			if test.serviceAccount {
				upstream = rulesUpstream(fetch, openWatch(release))
			}
			h := newHarnessOpt(t, upstream, shortTTL)

			reader := startWatchWith(t, h, listPath+"?watch=true", header)
			deny()
			before := h.upstream.countPath(fetchPath)
			h.clock.advance(time.Minute)
			if !test.ends {
				if !waitFor(func() bool { return h.upstream.countPath(fetchPath) > before }) {
					t.Fatal("the ticker did not re-read the allowed set of the caller")
				}
				wantNoEvent(t, reader)
				return
			}
			if test.status == http.StatusUnauthorized {
				wantEndWithoutEvent(t, reader)
				return
			}
			if got := nextEvent(t, reader); got != deletedLine("a") {
				t.Fatalf("event = %q, want the DELETED event %q", got, deletedLine("a"))
			}
		})
	}
}

// wantEndWithoutEvent checks that the stream ends cleanly, without a further
// event.
func wantEndWithoutEvent(t *testing.T, reader *bufio.Reader) {
	t.Helper()
	select {
	case got := <-readLine(reader):
		if got.line != "" || !errors.Is(got.err, io.EOF) {
			t.Fatalf("the stream gave the line %q with the error %v, want a clean end without an event", got.line, got.err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the stream stayed open")
	}
}

// deletedToken answers Steve with steve until deleteToken runs, and with 401
// after that, as Steve does for a deleted token.
func deletedToken(steve http.HandlerFunc) (answer http.HandlerFunc, deleteToken func()) {
	var deleted atomic.Bool
	return func(w http.ResponseWriter, r *http.Request) {
		if deleted.Load() {
			http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
			return
		}
		steve(w, r)
	}, func() { deleted.Store(true) }
}

// TestUpgradedWatchEndOnA401ClosesItsUpstreamAndFreesItsSlot checks the end
// of a websocket stream after a 401 of the re-read: the client gets only the
// close frame with status 1000, the service closes the upstream connection
// while the client keeps its connection, and the watch slot is free. The
// service closes the client connection closeFrameWait after the end, and that
// close also ends the upstream connection. The test thus wants the end of the
// upstream well before that time.
func TestUpgradedWatchEndOnA401ClosesItsUpstreamAndFreesItsSlot(t *testing.T) {
	t.Parallel()
	upstreamDone := make(chan struct{})
	event := eventLine("a")
	steve, deleteToken := deletedToken(steveLabeledHandler(steveNamespace{name: "a"}))
	h := newHarnessOpt(t, listUpstream(steve, func(w http.ResponseWriter, r *http.Request) {
		hijacker, _ := w.(http.Hijacker)
		conn, buffered, err := hijacker.Hijack()
		if err != nil {
			t.Errorf("hijack: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()
		_, _ = buffered.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n")
		_, _ = buffered.Write(wsMessage("", event))
		_ = buffered.Flush()
		_, _ = io.Copy(io.Discard, conn)
		close(upstreamDone)
	}), shortTTL)

	conn, err := net.Dial("tcp", strings.TrimPrefix(h.proxy.URL, "http://"))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	_ = conn.SetDeadline(time.Now().Add(20 * time.Second))
	req := h.request(t, http.MethodGet, listPath+"?watch=true", nil, http.Header{
		"Authorization":         []string{callerToken},
		"Connection":            []string{"Upgrade"},
		"Upgrade":               []string{"websocket"},
		"Sec-WebSocket-Key":     []string{"dGhlIHNhbXBsZSBub25jZQ=="},
		"Sec-WebSocket-Version": []string{"13"},
	})
	if err := req.Write(conn); err != nil {
		t.Fatalf("write the request: %v", err)
	}
	reader := bufio.NewReader(conn)
	resp, err := http.ReadResponse(reader, req)
	if err != nil || resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("answer = %v, %v, want 101", resp, err)
	}
	if frame, err := readWSFrame(reader); err != nil || string(frame.payload) != string(event) {
		t.Fatalf("first frame = %+v, %v, want the event of a", frame, err)
	}
	deleteToken()
	h.clock.advance(time.Minute)

	select {
	case <-upstreamDone:
	case <-time.After(closeFrameWait / 2):
		t.Fatalf("the upstream connection stayed open after the end, watch slots = %d", h.svc.watches.reservedCount())
	}
	if !waitFor(func() bool { return h.svc.watches.reservedCount() == 0 }) {
		t.Errorf("watch slots = %d after the end, want 0", h.svc.watches.reservedCount())
	}
	rest, _ := io.ReadAll(reader)
	if !bytes.Equal(rest, closeFrame) {
		t.Errorf("bytes after the 401 = % x, want only the close frame % x", rest, closeFrame)
	}
}

// TestWatchEndsWhenTheAllowedSetFetchAnswers401 checks that the ticker of a
// namespace watch ends the stream, without an event, when the re-read gets
// the 401 of a deleted token. The stream does not open a new upstream watch.
func TestWatchEndsWhenTheAllowedSetFetchAnswers401(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name       string
		namespaces []steveNamespace
		projects   []string
	}{
		{"without a selector", []steveNamespace{{name: "a"}}, nil},
		{"with a project selector", []steveNamespace{{name: "a", project: "p-1"}}, []string{"p-1"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			release := make(chan struct{})
			defer close(release)

			steve, deleteToken := deletedToken(steveLabeledHandler(test.namespaces...))
			h := newHarnessOpt(t, listUpstreamWithProjects(steve, projectsHandler(test.projects...), openWatch(release)), shortTTL)
			h.upstream.setProjectNamespaces(test.namespaces...)

			reader := startWatch(t, h)
			deleteToken()
			h.clock.advance(time.Minute)

			wantEndWithoutEvent(t, reader)
			wantLog(t, h, "ended a namespace watch, because the allowed-set fetch answered 401", "cluster=c-1")
			if got := len(privilegedWatches(h.upstream)); got != 1 {
				t.Errorf("privileged watches = %d, want 1", got)
			}
		})
	}
}

// TestWatchOfADeletedTokenFetchesOncePerTTL checks that the events of an open
// watch without a selector cost one allowed-set fetch per cache TTL after the
// token of the caller is deleted, not one fetch per event. The ticker does
// not run inside the test, because the cache TTL of the ticker is 15 s.
func TestWatchOfADeletedTokenFetchesOncePerTTL(t *testing.T) {
	t.Parallel()
	const events = 5
	send := make(chan struct{})
	steve, deleteToken := deletedToken(steveHandler("a"))
	h := newHarness(t, listUpstream(steve, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", jsonContentType)
		w.WriteHeader(http.StatusOK)
		writeWatchLines(w, nil)
		<-send
		for i := range events {
			_, _ = io.WriteString(w, namespaceLine(watchAdded, "other-"+strconv.Itoa(i), ""))
		}
	}))

	resp, err := h.proxy.Client().Do(h.request(t, http.MethodGet, listPath+"?watch=true", nil, callerHeader()))
	if err != nil {
		t.Fatalf("do request: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	deleteToken()
	h.clock.advance(defaultCacheTTL)
	before := h.upstream.countPath(stevePath)
	close(send)

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read the stream: %v", err)
	}
	if len(body) != 0 {
		t.Errorf("body = %q, want no event", body)
	}
	if got := h.upstream.countPath(stevePath) - before; got != 1 {
		t.Errorf("Steve requests for %d events = %d, want 1", events, got)
	}
}

// TestWatchEndsWhenTheSwapFails checks that a stream ends after the ERROR
// event with the Status 410 Expired, when the swap of its upstream fails. The
// swap fails on an answer other than 200, and without a token of the fetch
// limit of the caller. A caller with rate 1 has a burst of 2: the first fetch
// takes one token, and the re-read after 21 ms takes the other.
func TestWatchEndsWhenTheSwapFails(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		advance time.Duration
		opts    []func(*Config)
		watches int
		reason  string
	}{
		{"the swap answers 500", time.Minute, nil, 2, "500 Internal Server Error"},
		{"no token", 21 * time.Millisecond, []func(*Config){func(cfg *Config) { cfg.FetchRatePerCaller = 1 }}, 1, "no free token"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			release := make(chan struct{})
			defer close(release)

			namespaces := newNamespaceSet(steveNamespace{name: "a", project: "p-1"})
			projects := newProjectSet("p-1")
			h := newHarnessOpt(t, listUpstreamWithProjects(
				namespaces.handler(),
				projects.handler(),
				swappedWatches(projectLabel+" in (p-1)", make(chan struct{}), release, nil),
			), append([]func(*Config){shortTTL}, test.opts...)...)

			reader := startWatch(t, h)
			namespaces.set(steveNamespace{name: "a", project: "p-1"}, steveNamespace{name: "c", project: "p-2"})
			projects.set("p-1", "p-2")
			h.clock.advance(test.advance)

			wantExpiredEvent(t, nextEvent(t, reader), "the allowed namespaces of the caller changed")
			wantCleanEnd(t, reader, "the stream stayed open after the swap failed")
			wantLog(t, h, "ended a namespace watch, because the swap of its upstream failed", test.reason)
			if got := len(privilegedWatches(h.upstream)); got != test.watches {
				t.Errorf("privileged watches = %d, want %d", got, test.watches)
			}
		})
	}
}

// TestWatchStaysOpenWithTheSameProjects checks that the ticker re-reads the
// allowed set, and that it keeps the stream open while the projects are the
// same.
func TestWatchStaysOpenWithTheSameProjects(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	projects := newProjectSet("p-1")
	h := newHarnessOpt(t, listUpstreamWithProjects(
		steveLabeledHandler(steveNamespace{name: "a", project: "p-1"}),
		projects.handler(),
		openWatch(release),
	), shortTTL)

	ended := streamEnd(startWatch(t, h))
	before := h.upstream.countPath(projectsPath)
	h.clock.advance(time.Minute)

	if !waitFor(func() bool { return h.upstream.countPath(projectsPath) > before }) {
		t.Fatal("the ticker did not re-read the projects of the caller")
	}
	select {
	case err := <-ended:
		t.Fatalf("the stream ended with %v, want an open stream", err)
	case <-time.After(100 * time.Millisecond):
	}
}

// TestWatchWithoutSelectorKeepsItsUpstream checks that the ticker also
// re-reads the allowed set of a watch without a selector, and that a new
// visible project with the same names keeps the stream and its upstream.
func TestWatchWithoutSelectorKeepsItsUpstream(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	projects := newProjectSet()
	h := newHarnessOpt(t, listUpstreamWithProjects(
		steveHandler("a"),
		projects.handler(),
		openWatch(release),
	), shortTTL)

	ended := streamEnd(startWatch(t, h))
	projects.set("p-1")
	h.clock.advance(time.Minute)

	if !waitFor(func() bool { return h.upstream.countPath(projectsPath) > 1 }) {
		t.Fatal("the ticker did not re-read the projects of the caller")
	}
	select {
	case err := <-ended:
		t.Fatalf("the stream ended with %v, want an open stream", err)
	case <-time.After(100 * time.Millisecond):
	}
	if got := len(privilegedWatches(h.upstream)); got != 1 {
		t.Errorf("privileged watches = %d, want 1", got)
	}
}

// TestUpgradedWatchEndsOnANamespaceOutsideProjects checks that an upgraded
// stream whose allowed set needs a watch without a selector gets the ERROR
// event with the Status 410 Expired as one text frame, then a close frame.
func TestUpgradedWatchEndsOnANamespaceOutsideProjects(t *testing.T) {
	t.Parallel()
	read := make(chan struct{})
	defer close(read)

	event := eventLine("a")
	namespaces := newNamespaceSet(steveNamespace{name: "a", project: "p-1"})
	h := newHarnessOpt(t, listUpstreamWithProjects(
		namespaces.handler(),
		newProjectSet("p-1").handler(),
		func(w http.ResponseWriter, r *http.Request) {
			hijacker, ok := w.(http.Hijacker)
			if !ok {
				t.Error("the upstream response writer has no hijacker")
				return
			}
			conn, buffered, err := hijacker.Hijack()
			if err != nil {
				t.Errorf("hijack: %v", err)
				return
			}
			defer func() { _ = conn.Close() }()
			_, _ = buffered.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n")
			_, _ = buffered.Write(wsMessage("", event))
			if err := buffered.Flush(); err != nil {
				t.Errorf("write the upgrade response: %v", err)
				return
			}
			<-read
		},
	), shortTTL)

	conn, err := net.Dial("tcp", strings.TrimPrefix(h.proxy.URL, "http://"))
	if err != nil {
		t.Fatalf("dial the proxy: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := conn.SetDeadline(time.Now().Add(20 * time.Second)); err != nil {
		t.Fatalf("set the deadline: %v", err)
	}

	req := h.request(t, http.MethodGet, listPath+"?watch=true", nil, http.Header{
		"Authorization":         []string{callerToken},
		"Connection":            []string{"Upgrade"},
		"Upgrade":               []string{"websocket"},
		"Sec-WebSocket-Key":     []string{"dGhlIHNhbXBsZSBub25jZQ=="},
		"Sec-WebSocket-Version": []string{"13"},
	})
	if err := req.Write(conn); err != nil {
		t.Fatalf("write the request: %v", err)
	}

	reader := bufio.NewReader(conn)
	resp, err := http.ReadResponse(reader, req)
	if err != nil {
		t.Fatalf("read the response: %v", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("status = %d, want 101", resp.StatusCode)
	}
	frame, err := readWSFrame(reader)
	if err != nil {
		t.Fatalf("read the first frame: %v", err)
	}
	if string(frame.payload) != string(event) {
		t.Fatalf("first frame = %q, want the allowed event %q", frame.payload, event)
	}

	namespaces.set(steveNamespace{name: "a", project: "p-1"}, steveNamespace{name: "b"})
	h.clock.advance(time.Minute)

	frame, err = readWSFrame(reader)
	if err != nil {
		t.Fatalf("read the ERROR frame: %v", err)
	}
	if frame.opcode != opcodeText {
		t.Errorf("opcode = %#x, want the text opcode %#x", frame.opcode, opcodeText)
	}
	wantExpiredEvent(t, string(frame.payload), "the allowed namespaces of the caller changed")
	frame, err = readWSFrame(reader)
	if err != nil {
		t.Fatalf("read the close frame: %v", err)
	}
	if frame.opcode != opcodeClose || string(frame.payload) != string([]byte{0x03, 0xe8}) {
		t.Errorf("frame = %+v, want the close frame with status 1000", frame)
	}
	if _, err := reader.ReadByte(); !errors.Is(err, io.EOF) {
		t.Errorf("read after the close frame = %v, want io.EOF", err)
	}
}

// TestWatchEndsOnNamespaceOutsideProjects checks that the ticker ends the
// stream once the caller gets a namespace outside its own projects, after the
// ERROR event with the Status 410 Expired. The allowed set then needs a watch
// without a selector, and a new upstream watch without a selector replays
// every namespace of the cluster.
func TestWatchEndsOnNamespaceOutsideProjects(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	namespaces := newNamespaceSet(steveNamespace{name: "a", project: "p-1"})
	h := newHarnessOpt(t, listUpstreamWithProjects(
		namespaces.handler(),
		newProjectSet("p-1").handler(),
		openWatch(release),
	), shortTTL)

	reader := startWatch(t, h)
	namespaces.set(steveNamespace{name: "a", project: "p-1"}, steveNamespace{name: "b"})
	h.clock.advance(time.Minute)

	wantExpiredEvent(t, nextEvent(t, reader), "the allowed namespaces of the caller changed")
	wantCleanEnd(t, reader, "the stream stayed open after the caller got a namespace outside its projects")
	wantLog(t, h, "ended a namespace watch, because the allowed namespaces of the caller need a watch without a selector")
	if got := len(privilegedWatches(h.upstream)); got != 1 {
		t.Errorf("privileged watches = %d, want 1", got)
	}
}

// TestWatchStaysOpenOnNamespaceInsideProjects checks that a new namespace in a
// project of the caller keeps the stream and its upstream. The selector for
// the same projects is the same string, and Rancher sends the event for that
// namespace.
func TestWatchStaysOpenOnNamespaceInsideProjects(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	namespaces := newNamespaceSet(steveNamespace{name: "a", project: "p-1"})
	h := newHarnessOpt(t, listUpstreamWithProjects(
		namespaces.handler(),
		newProjectSet("p-1").handler(),
		openWatch(release),
	), shortTTL)

	ended := streamEnd(startWatch(t, h))
	before := h.upstream.countPath(stevePath)
	namespaces.set(steveNamespace{name: "a", project: "p-1"}, steveNamespace{name: "b", project: "p-1"})
	h.clock.advance(time.Minute)

	if !waitFor(func() bool { return h.upstream.countPath(stevePath) > before }) {
		t.Fatal("the ticker did not re-read the allowed set of the caller")
	}
	select {
	case err := <-ended:
		t.Fatalf("the stream ended with %v, want an open stream", err)
	case <-time.After(100 * time.Millisecond):
	}
	if got := len(privilegedWatches(h.upstream)); got != 1 {
		t.Errorf("privileged watches = %d, want 1", got)
	}
}

// TestWatchIsRegisteredWhileOpen checks that watch=yes opens a watch, that
// the privileged request keeps that literal query value, and that the stream
// is registered while it is open.
func TestWatchIsRegisteredWhileOpen(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	h := newHarness(t, listUpstream(steveHandler("a"), openWatch(release)))

	resp, err := h.proxy.Client().Do(h.request(t, http.MethodGet, listPath+"?watch=yes", nil, callerHeader()))
	if err != nil {
		t.Fatalf("do request: %v", err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}

	if got := h.svc.watches.len(); got != 1 {
		t.Errorf("watches open = %d, want 1, the stream must be registered while it is open", got)
	}

	privileged := h.upstream.privileged(t)
	if got := privileged.query.Get("watch"); got != "yes" {
		t.Errorf("privileged watch = %q, want yes", got)
	}
}

// TestWatchKeepsQueryValueAndFiltersEvents checks the two truthy forms of
// watch that carry no explicit value, watch=yes and watch=, on the namespace
// path: the privileged request keeps the literal value, an event outside the
// allowed set is dropped, and the log line has watch=true.
func TestWatchKeepsQueryValueAndFiltersEvents(t *testing.T) {
	t.Parallel()
	for _, query := range []string{"watch=yes", "watch="} {
		t.Run(query, func(t *testing.T) {
			t.Parallel()
			h := newHarness(t, listUpstream(steveHandler("a"), func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, `{"type":"ADDED","object":{"metadata":{"name":"z"}}}`+"\n")
			}))

			resp, body := h.do(t, h.request(t, http.MethodGet, listPath+"?"+query, nil, callerHeader()))
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("status = %d, want 200", resp.StatusCode)
			}
			if len(body) != 0 {
				t.Errorf("body = %q, want the event outside the allowed set dropped", body)
			}

			privileged := h.upstream.privileged(t)
			if !privileged.query.Has("watch") {
				t.Fatal("the privileged query has no watch parameter")
			}
			if want := strings.TrimPrefix(query, "watch="); privileged.query.Get("watch") != want {
				t.Errorf("privileged watch = %q, want %q", privileged.query.Get("watch"), want)
			}

			if !strings.Contains(h.logs.String(), "watch=true") {
				t.Errorf("logs have no watch=true line: %s", h.logs.String())
			}
		})
	}
}

// TestWatchStripsAcceptEncodingAndContentEncoding checks that the privileged
// watch request carries no Accept-Encoding, also when the caller sends one,
// and that the filtered 200 answer carries no Content-Encoding, also when
// the upstream sets one.
func TestWatchStripsAcceptEncodingAndContentEncoding(t *testing.T) {
	t.Parallel()
	h := newHarness(t, listUpstream(steveHandler("a"), func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Accept-Encoding"); got != "" {
			t.Errorf("privileged Accept-Encoding = %q, want no header", got)
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Encoding", "gzip")
		w.WriteHeader(http.StatusOK)
	}))

	header := callerHeader()
	header.Set("Accept-Encoding", "gzip")
	resp, _ := h.do(t, h.request(t, http.MethodGet, listPath+"?watch=true", nil, header))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if got := resp.Header.Get("Content-Encoding"); got != "" {
		t.Errorf("filtered Content-Encoding = %q, want no header", got)
	}
}

// TestMaxWatchesCapsANamespaceWatch checks that a namespace watch above
// MaxWatches answers 503 while an earlier watch stays open, that the log
// line names the capped outcome, and that a plain list is not capped.
func TestMaxWatchesCapsANamespaceWatch(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })
	defer releaseOnce()

	h := newHarnessOpt(t, listUpstream(steveHandler("a"), func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if !watchRequested(r.URL.Query()) {
			_, _ = io.WriteString(w, `{"kind":"NamespaceList","items":[]}`)
			return
		}
		flusher, ok := w.(http.Flusher)
		if !ok {
			t.Error("the upstream response writer has no flusher")
			return
		}
		w.WriteHeader(http.StatusOK)
		flusher.Flush()
		<-release
	}), func(cfg *Config) { cfg.MaxWatches = 1 })

	resp1, err := h.proxy.Client().Do(h.request(t, http.MethodGet, listPath+"?watch=true", nil, callerHeader()))
	if err != nil {
		t.Fatalf("first watch: %v", err)
	}
	t.Cleanup(func() { _ = resp1.Body.Close() })
	if resp1.StatusCode != http.StatusOK {
		t.Fatalf("first watch status = %d, want 200", resp1.StatusCode)
	}
	if got := h.svc.watches.len(); got != 1 {
		t.Fatalf("watches open = %d, want 1", got)
	}

	resp2, body2 := h.do(t, h.request(t, http.MethodGet, listPath+"?watch=true", nil, callerHeader()))
	if resp2.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("second watch status = %d, want 503", resp2.StatusCode)
	}
	var status statusBody
	if err := json.Unmarshal(body2, &status); err != nil {
		t.Fatalf("parse the response %q: %v", body2, err)
	}
	if status.Reason != reasonUnavailable {
		t.Errorf("reason = %q, want %q", status.Reason, reasonUnavailable)
	}
	if !strings.Contains(status.Message, "1") {
		t.Errorf("message = %q, want it to name the limit 1", status.Message)
	}
	if !strings.Contains(h.logs.String(), "outcome=capped") {
		t.Errorf("logs have no outcome=capped line: %s", h.logs.String())
	}
	if !strings.Contains(h.logs.String(), "status=503") {
		t.Errorf("logs have no status=503 line: %s", h.logs.String())
	}

	resp3, _ := h.do(t, h.request(t, http.MethodGet, listPath, nil, callerHeader()))
	if resp3.StatusCode != http.StatusOK {
		t.Errorf("plain list status = %d, want 200, the cap must not affect a non-watch request", resp3.StatusCode)
	}
}

// TestMaxWatchesPerCallerCapsANamespaceWatch checks that a namespace watch of
// a caller at MaxWatchesPerCaller answers 503 with the per-caller message, and
// that drover.filter.watches.rejected names the caller limit. A second caller
// still opens a watch.
func TestMaxWatchesPerCallerCapsANamespaceWatch(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	metricReader := sdkmetric.NewManualReader()
	h := newHarnessOpt(t, listUpstream(steveHandler("a"), openWatch(release)),
		recordingMeter(metricReader), func(cfg *Config) { cfg.MaxWatchesPerCaller = 2 })

	for range 2 {
		startWatch(t, h)
	}
	resp, body := h.do(t, h.request(t, http.MethodGet, listPath+"?watch=true", nil, callerHeader()))
	wantWatchCapped(t, resp, body, "per-caller limit of 2")
	wantRejected(t, metricReader, limitCaller, 1)

	if got := watchStatus(t, h, listPath+"?watch=true", otherCallerHeader()); got != http.StatusOK {
		t.Errorf("watch status of a second caller = %d, want 200", got)
	}
}

// TestMaxWatchesHoldsAgainstAParallelBurst checks that a parallel burst of
// twice MaxWatches namespace watches opens at most MaxWatches privileged
// watches upstream, while the upstream keeps each of them open, and that
// every other watch answers 503.
func TestMaxWatchesHoldsAgainstAParallelBurst(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	const limit = 5
	metricReader := sdkmetric.NewManualReader()
	h := newHarnessOpt(t, listUpstream(steveHandler("a"), openWatch(release)),
		recordingMeter(metricReader), func(cfg *Config) {
			cfg.MaxWatches = limit
			cfg.MaxWatchesPerCaller = 2 * limit
		})

	statuses := make(chan int, 2*limit)
	var group sync.WaitGroup
	for range 2 * limit {
		group.Go(func() {
			statuses <- watchStatus(t, h, listPath+"?watch=true", callerHeader())
		})
	}
	group.Wait()
	close(statuses)

	counts := map[int]int{}
	for status := range statuses {
		counts[status]++
	}
	if counts[http.StatusOK] != limit || counts[http.StatusServiceUnavailable] != limit {
		t.Errorf("statuses = %v, want %d of 200 and %d of 503", counts, limit, limit)
	}
	privileged := 0
	for _, request := range h.upstream.all() {
		if request.path == listPath && request.header.Get("Authorization") == serviceAuth {
			privileged++
		}
	}
	if privileged > limit {
		t.Errorf("privileged watches upstream = %d, want at most %d", privileged, limit)
	}
	wantRejected(t, metricReader, limitShared, limit)
}

// TestNamespaceWatchReleasesTheSlotOnAFailure checks that a namespace watch
// that fails after the reserve frees its slot. The caller has one slot, so a
// leaked slot answers the next watch with 503.
func TestNamespaceWatchReleasesTheSlotOnAFailure(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// fail answers the privileged watch while the failure lasts. Nil
		// means that the token file is absent instead.
		fail http.HandlerFunc
		want int
	}{
		{"upstream error status", errorStatus, http.StatusInternalServerError},
		{"closed connection", closeConnection, http.StatusBadGateway},
		{"no token", nil, http.StatusBadGateway},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			release := make(chan struct{})
			defer close(release)

			var failing atomic.Bool
			failing.Store(true)
			watch := openWatch(release)
			privileged := func(w http.ResponseWriter, r *http.Request) {
				if failing.Load() && test.fail != nil {
					test.fail(w, r)
					return
				}
				watch(w, r)
			}
			tokenFile := filepath.Join(t.TempDir(), "token")
			if test.fail != nil {
				writeToken(t, tokenFile, "service")
			}
			h := newHarnessWithTokenFile(t, listUpstream(steveHandler("a"), privileged), tokenFile, func(cfg *Config) {
				cfg.MaxWatches = 1
				cfg.MaxWatchesPerCaller = 1
			})

			resp, _ := h.do(t, h.request(t, http.MethodGet, listPath+"?watch=true", nil, callerHeader()))
			if resp.StatusCode != test.want {
				t.Fatalf("status of the failed watch = %d, want %d", resp.StatusCode, test.want)
			}
			if got := h.svc.watches.reservedCount(); got != 0 {
				t.Errorf("reserved slots after the failure = %d, want 0", got)
			}

			failing.Store(false)
			writeToken(t, tokenFile, "service")
			startWatch(t, h)
		})
	}
}

// TestMaxWatchesPerCallerJoinsTheSpellingsOfOneToken checks that the
// spellings of one token share the watch slots of one caller, when the name
// lookup gives no user.
func TestMaxWatchesPerCallerJoinsTheSpellingsOfOneToken(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	notFound := func(w http.ResponseWriter, r *http.Request) { http.Error(w, "not found", http.StatusNotFound) }
	h := newHarnessOpt(t, listUpstreamFull(steveHandler("a"), projectsHandler(), notFound, openWatch(release)),
		func(cfg *Config) { cfg.MaxWatchesPerCaller = 1 })

	startWatch(t, h)
	for _, spelling := range []string{
		"bearer caller",
		"BEARER   caller",
		"Basic " + base64.URLEncoding.EncodeToString([]byte("caller")),
	} {
		header := http.Header{"Authorization": []string{spelling}}
		if got := watchStatus(t, h, listPath+"?watch=true", header); got != http.StatusServiceUnavailable {
			t.Errorf("watch status with %q = %d, want 503", spelling, got)
		}
	}
}

// TestMaxWatchesPerCallerJoinsTheTokensOfOneUser checks that two tokens of one
// user share the watch slots of one caller.
func TestMaxWatchesPerCallerJoinsTheTokensOfOneUser(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	h := newHarnessOpt(t, listUpstreamFull(steveHandler("a"), projectsHandler(),
		selfSubjectReviewHandler(callerUsername), openWatch(release)),
		func(cfg *Config) { cfg.MaxWatchesPerCaller = 1 })

	startWatch(t, h)
	if got := watchStatus(t, h, listPath+"?watch=true", otherCallerHeader()); got != http.StatusServiceUnavailable {
		t.Errorf("watch status of a second token of the user = %d, want 503", got)
	}
}

// TestSlotCallerKeysAServiceAccountPerCluster checks that a ServiceAccount
// subject is one caller per cluster, and that a user is one caller across
// clusters and tokens.
func TestSlotCallerKeysAServiceAccountPerCluster(t *testing.T) {
	t.Parallel()
	account := allowedSet{user: serviceAccountSubjectValue}
	if slotCaller("c-1", account, serviceAccountHeader()) == slotCaller("c-2", account, serviceAccountHeader()) {
		t.Error("a ServiceAccount of two clusters has one key, want one key per cluster")
	}
	user := allowedSet{user: callerUsername}
	if slotCaller("c-1", user, callerHeader()) != slotCaller("c-2", user, otherCallerHeader()) {
		t.Error("one user with two tokens in two clusters has two keys, want one")
	}
	if slotCaller("c-1", allowedSet{}, callerHeader()) != callerHash(callerHeader()) {
		t.Error("a caller without a user has no credential key")
	}
}

package filter

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// podEvent returns the ADDED event of the pod of one namespace, with the
// newline that separates two events of a watch stream.
func podEvent(namespace string) string {
	return `{"type":"ADDED","object":{"metadata":{"name":"pod-` + namespace + `","namespace":"` + namespace + `"}}}` + "\n"
}

// bookmarkLine is a BOOKMARK event of one upstream watch. Its resourceVersion
// belongs to that namespace alone.
const bookmarkLine = `{"type":"BOOKMARK","object":{"metadata":{"resourceVersion":"7"}}}` + "\n"

// writeWatchLines writes the events of one upstream watch, and flushes them,
// so the merge reads them before the handler returns.
func writeWatchLines(w http.ResponseWriter, lines []string) {
	for _, line := range lines {
		_, _ = io.WriteString(w, line)
	}
	if flusher, ok := w.(http.Flusher); ok {
		flusher.Flush()
	}
}

// namespaceWatches answers a namespaced watch with the events that lines
// holds for the namespace, and it keeps the stream open until release closes.
// A namespace without an entry answers 403, which is what a namespace where
// the caller may not watch gives.
func namespaceWatches(release <-chan struct{}, lines map[string][]string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		namespace, _, _ := splitNamespaced(r.URL.Path)
		events, ok := lines[namespace]
		if !ok {
			writeForbidden(w, namespacedForbidden)
			return
		}
		w.Header().Set("Content-Type", jsonContentType)
		w.WriteHeader(http.StatusOK)
		writeWatchLines(w, events)
		<-release
	}
}

// startMergedWatch opens a cluster-wide watch through the proxy, and returns
// the answer with a reader of the merged stream.
func startMergedWatch(t *testing.T, h *harness, target string) (*http.Response, *bufio.Reader) {
	t.Helper()
	return startMergedWatchWith(t, h, target, callerHeader())
}

// startMergedWatchWith is startMergedWatch with the headers of the request.
func startMergedWatchWith(t *testing.T, h *harness, target string, header http.Header) (*http.Response, *bufio.Reader) {
	t.Helper()
	resp, err := h.proxy.Client().Do(h.request(t, http.MethodGet, target, nil, header))
	if err != nil {
		t.Fatalf("do request: %v", err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	return resp, bufio.NewReader(resp.Body)
}

// nextEvent returns the next event of the merged stream.
func nextEvent(t *testing.T, reader *bufio.Reader) string {
	t.Helper()
	select {
	case got := <-readLine(reader):
		if got.err != nil {
			t.Fatalf("read an event: %v", got.err)
		}
		return got.line
	case <-time.After(10 * time.Second):
		t.Fatal("the event did not arrive")
	}
	return ""
}

// mergedEvents reads count events, and sorts them. The upstream watches run
// at the same time, so the events of two namespaces arrive in no fixed order.
func mergedEvents(t *testing.T, reader *bufio.Reader, count int) []string {
	t.Helper()
	events := make([]string, 0, count)
	for range count {
		events = append(events, nextEvent(t, reader))
	}
	slices.Sort(events)
	return events
}

// wantNoEvent checks that the stream stays open, and that it gives no event.
// A caller reads no further event after this check, because the read of it
// runs on.
func wantNoEvent(t *testing.T, reader *bufio.Reader) {
	t.Helper()
	select {
	case got := <-readLine(reader):
		t.Fatalf("the stream gave the line %q with the error %v, want no event", got.line, got.err)
	case <-time.After(100 * time.Millisecond):
	}
}

// wantCleanEnd checks that the rest of the stream ends without an error.
func wantCleanEnd(t *testing.T, reader io.Reader, message string) {
	t.Helper()
	select {
	case err := <-streamEnd(reader):
		if err != nil {
			t.Errorf("stream error = %v, want a clean end of the stream", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal(message)
	}
}

// TestMergedWatchAboveTheCapIsForbidden checks the limit of a merged watch,
// which is below the limit of a list, and that no upstream watch opens above
// it.
func TestMergedWatchAboveTheCapIsForbidden(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	h := newHarnessOpt(t, collectionUpstream(
		steveHandler("a", "b"),
		namespaceWatches(release, map[string][]string{"a": {podEvent("a")}, "b": {podEvent("b")}}),
	), withFanout, func(cfg *Config) { cfg.FanoutMaxWatchNamespaces = 1 })

	resp, body := h.do(t, h.request(t, http.MethodGet, podsPath+"?watch=true", nil, callerHeader()))
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("status = %d, want 403", resp.StatusCode)
	}

	var status statusBody
	if err := json.Unmarshal(body, &status); err != nil {
		t.Fatalf("parse the response %q: %v", body, err)
	}
	if status.Reason != reasonForbidden {
		t.Errorf("reason = %q, want %q", status.Reason, reasonForbidden)
	}
	if status.Code != http.StatusForbidden {
		t.Errorf("code = %d, want 403", status.Code)
	}
	numbers := regexp.MustCompile(`[0-9]+`).FindAllString(status.Message, -1)
	if !slices.Contains(numbers, "2") || !slices.Contains(numbers, "1") {
		t.Errorf("message = %q, want the allowed count 2 and the limit 1", status.Message)
	}
	if got := len(namespacedRecords(h.upstream)); got != 0 {
		t.Errorf("namespaced requests = %d, want 0", got)
	}
}

// TestMergedWatchWithoutAnAllowedNamespaceStreamsNoEvent checks that a caller
// that may see no namespace gets an open stream, as the list path gives it a
// collection without an element.
func TestMergedWatchWithoutAnAllowedNamespaceStreamsNoEvent(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	h := newHarnessOpt(t, collectionUpstreamWithDiscovery(
		steveHandler(), namespaceWatches(release, nil), coreDiscovery(),
	), withFanout)

	_, reader := startMergedWatch(t, h, podsPath+"?watch=true")
	if got := len(namespacedRecords(h.upstream)); got != 0 {
		t.Errorf("namespaced requests = %d, want 0", got)
	}
	wantNoEvent(t, reader)
	wantLog(t, h, "outcome=empty", "resource=pods", "watch=true", "count=0")
}

// TestMergedWatchWithoutAnAllowedNamespaceKeepsNativeForAClusterScopedKind
// checks that a kind without a namespace scope keeps the native answer, which
// discovery reports.
func TestMergedWatchWithoutAnAllowedNamespaceKeepsNativeForAClusterScopedKind(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	h := newHarnessOpt(t, collectionUpstreamWithDiscovery(
		steveHandler(), namespaceWatches(release, nil), coreDiscovery(),
	), withFanout)

	resp, body := h.do(t, h.request(t, http.MethodGet, nodesPath+"?watch=true", nil, callerHeader()))
	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("status = %d, want 403", resp.StatusCode)
	}
	if string(body) != nativeForbidden {
		t.Errorf("body = %q, want the native answer", body)
	}
	if got := len(namespacedRecords(h.upstream)); got != 0 {
		t.Errorf("namespaced requests = %d, want 0", got)
	}
}

// TestMergedWatchMergesEveryAllowedNamespace checks that the client gets the
// events of every allowed namespace, and that each upstream watch goes to the
// namespaced path with the credentials of the caller.
func TestMergedWatchMergesEveryAllowedNamespace(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	h := newHarnessOpt(t, collectionUpstream(
		steveHandler("b", "a"),
		namespaceWatches(release, map[string][]string{"a": {podEvent("a")}, "b": {podEvent("b")}}),
	), withFanout)

	_, reader := startMergedWatch(t, h, podsPath+"?watch=true")
	want := []string{podEvent("a"), podEvent("b")}
	if got := mergedEvents(t, reader, 2); !slices.Equal(got, want) {
		t.Errorf("events = %q, want %q", got, want)
	}

	wantPaths := []string{
		"/k8s/clusters/c-1/api/v1/namespaces/a/pods",
		"/k8s/clusters/c-1/api/v1/namespaces/b/pods",
	}
	if got := namespacedPaths(h.upstream); !slices.Equal(got, wantPaths) {
		t.Errorf("namespaced paths = %v, want %v", got, wantPaths)
	}
	for _, request := range namespacedRecords(h.upstream) {
		if got := request.header.Get("Authorization"); got != callerToken {
			t.Errorf("%s Authorization = %q, want %q", request.path, got, callerToken)
		}
		if got := request.query.Get("watch"); got != "true" {
			t.Errorf("%s watch = %q, want true", request.path, got)
		}
	}
}

// TestMergedWatchOpensEveryWatchAtTheSameTime checks that the upstream
// watches run at the same time. A merge that opens them one by one gives the
// events of the last namespace only after the watch before it ends.
func TestMergedWatchOpensEveryWatchAtTheSameTime(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	const namespaces = 3
	lines := map[string][]string{}
	names := make([]string, 0, namespaces)
	want := make([]string, 0, namespaces)
	for _, name := range []string{"a", "b", "c"} {
		names = append(names, name)
		lines[name] = []string{podEvent(name)}
		want = append(want, podEvent(name))
	}

	gate := newWave(namespaces)
	watches := namespaceWatches(release, lines)
	h := newHarnessOpt(t, collectionUpstream(
		steveHandler(names...),
		func(w http.ResponseWriter, r *http.Request) {
			gate.enter()
			defer gate.leave()
			watches(w, r)
		},
	), withFanout)

	_, reader := startMergedWatch(t, h, podsPath+"?watch=true")
	if got := mergedEvents(t, reader, namespaces); !slices.Equal(got, want) {
		t.Errorf("events = %q, want %q", got, want)
	}
	if got := gate.highestInFlight(); got != namespaces {
		t.Errorf("upstream watches at the same time = %d, want %d", got, namespaces)
	}
}

// TestMergedWatchSkipsForbiddenNamespace checks that a namespace that answers
// 403 drops out of the merge, and that the other namespace still streams.
func TestMergedWatchSkipsForbiddenNamespace(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	h := newHarnessOpt(t, collectionUpstream(
		steveHandler("a", "b"),
		namespaceWatches(release, map[string][]string{"b": {podEvent("b")}}),
	), withFanout)

	_, reader := startMergedWatch(t, h, podsPath+"?watch=true")
	if got := nextEvent(t, reader); got != podEvent("b") {
		t.Errorf("event = %q, want %q", got, podEvent("b"))
	}
	if got := len(namespacedRecords(h.upstream)); got != 2 {
		t.Errorf("namespaced requests = %d, want 2", got)
	}
	wantNoEvent(t, reader)
}

// TestMergedWatchWithANotFoundNamespaceKeepsNative checks the answer for a
// kind that has no namespace scope. Its namespaced path answers 404 in every
// namespace.
func TestMergedWatchWithANotFoundNamespaceKeepsNative(t *testing.T) {
	t.Parallel()
	h := newHarnessOpt(t, collectionUpstream(
		steveHandler("a", "b"), notFoundHandler,
	), withFanout)

	resp, body := h.do(t, h.request(t, http.MethodGet, podsPath+"?watch=true", nil, callerHeader()))
	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("status = %d, want 403", resp.StatusCode)
	}
	if string(body) != nativeForbidden {
		t.Errorf("body = %q, want the native answer", body)
	}
}

// TestMergedWatchWithEveryNamespaceForbiddenStreamsNoEvent checks the answer
// for an allowed set where the upstream answers 403 to the watch of every
// namespace. The caller then gets an open stream without an event. This is
// the same result as on the list path, where the filter answers an empty
// collection. The filter reads the scope of the kind from discovery, as on
// the list path.
func TestMergedWatchWithEveryNamespaceForbiddenStreamsNoEvent(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	h := newHarnessOpt(t, collectionUpstreamWithDiscovery(
		steveHandler("a", "b"), namespaceWatches(release, nil), coreDiscovery(),
	), withFanout)

	_, reader := startMergedWatch(t, h, podsPath+"?watch=true")
	if got := len(namespacedRecords(h.upstream)); got != 2 {
		t.Errorf("namespaced requests = %d, want 2", got)
	}
	wantNoEvent(t, reader)
	wantLog(t, h, "outcome=empty", "resource=pods", "watch=true", "count=2")
}

// TestMergedWatchWithEveryNamespaceForbiddenKeepsNativeForAClusterScopedKind
// checks that a caller keeps the native answer for a cluster-scoped kind when
// the upstream answers 403 to the watch of every namespace. The API server
// authorizes a request before it routes it, so a caller without the right
// gets 403, not 404, on the namespaced path of such a kind.
func TestMergedWatchWithEveryNamespaceForbiddenKeepsNativeForAClusterScopedKind(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	h := newHarnessOpt(t, collectionUpstreamWithDiscovery(
		steveHandler("a", "b"), namespaceWatches(release, nil), coreDiscovery(),
	), withFanout)

	resp, body := h.do(t, h.request(t, http.MethodGet, nodesPath+"?watch=true", nil, callerHeader()))
	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("status = %d, want 403", resp.StatusCode)
	}
	if string(body) != nativeForbidden {
		t.Errorf("body = %q, want the native answer", body)
	}
	if got := len(namespacedRecords(h.upstream)); got != 2 {
		t.Errorf("namespaced requests = %d, want 2", got)
	}
	if got := h.svc.watches.reservedCount(); got != 0 {
		t.Errorf("reserved slots = %d, want 0", got)
	}
}

// TestMergedWatchWithEveryNamespaceForbiddenKeepsNativeWhenDiscoveryFails
// checks that a caller keeps the native answer when the upstream answers 403
// to the watch of every namespace and discovery does not give the kind.
func TestMergedWatchWithEveryNamespaceForbiddenKeepsNativeWhenDiscoveryFails(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	h := newHarnessOpt(t, collectionUpstream(
		steveHandler("a", "b"), namespaceWatches(release, nil),
	), withFanout)

	resp, body := h.do(t, h.request(t, http.MethodGet, podsPath+"?watch=true", nil, callerHeader()))
	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("status = %d, want 403", resp.StatusCode)
	}
	if string(body) != nativeForbidden {
		t.Errorf("body = %q, want the native answer", body)
	}
}

// TestMergedWatchWithoutAnUpstreamWatchEndsAtItsTimeout checks that the
// filter ends a stream without an upstream watch with a clean end at the
// timeoutSeconds of the caller. The API server ends a watch in the same way.
// The test also checks that the filter frees the slot of the stream.
func TestMergedWatchWithoutAnUpstreamWatchEndsAtItsTimeout(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	h := newHarnessOpt(t, collectionUpstreamWithDiscovery(
		steveHandler("a", "b"), namespaceWatches(release, nil), coreDiscovery(),
	), withFanout)

	_, reader := startMergedWatch(t, h, podsPath+"?watch=true&timeoutSeconds=1")
	wantCleanEnd(t, reader, "the stream did not end at its timeout")
	if !waitFor(func() bool { return h.svc.watches.reservedCount() == 0 }) {
		t.Errorf("reserved slots = %d after the end, want 0", h.svc.watches.reservedCount())
	}
	wantLog(t, h, `msg="ended a merged watch that started without an upstream watch, at its timeout"`, "timeout=1s")
}

// TestMergedWatchWithMixedFailuresKeepsNative checks a caller for whom the
// filter does not open any upstream watch, and the upstream does not answer
// 403 for every namespace. The caller then keeps the native answer. A client
// then watches again after a backoff, and it gets a stream when the upstream
// recovers. The filter stops the tries of a namespace after 3 tries, and an
// outage can be longer.
func TestMergedWatchWithMixedFailuresKeepsNative(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	watches := namespaceWatches(release, nil)
	h := newHarnessOpt(t, collectionUpstream(steveHandler("a", "b"), func(w http.ResponseWriter, r *http.Request) {
		if namespace, _, _ := splitNamespaced(r.URL.Path); namespace == "b" {
			errorStatus(w, r)
			return
		}
		watches(w, r)
	}), withFanout)

	resp, body := h.do(t, h.request(t, http.MethodGet, podsPath+"?watch=true", nil, callerHeader()))
	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("status = %d, want 403", resp.StatusCode)
	}
	if string(body) != nativeForbidden {
		t.Errorf("body = %q, want the native answer", body)
	}
	if got := h.svc.watches.reservedCount(); got != 0 {
		t.Errorf("reserved slots = %d, want 0", got)
	}
}

// TestMergedWatchWithEveryNamespaceForbiddenAddsTheNamespacesOnANewTry checks
// a caller for whom the upstream first denies the watch of every namespace.
// The caller then gets the events of a namespace in the same stream when the
// upstream allows its watch on a new try.
func TestMergedWatchWithEveryNamespaceForbiddenAddsTheNamespacesOnANewTry(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	var opens sync.Map
	watches := namespaceWatches(release, map[string][]string{"a": {podEvent("a")}, "b": {podEvent("b")}})
	h := newHarnessOpt(t, collectionUpstreamWithDiscovery(steveHandler("a", "b"), func(w http.ResponseWriter, r *http.Request) {
		namespace, _, _ := splitNamespaced(r.URL.Path)
		if _, seen := opens.LoadOrStore(namespace, true); !seen {
			writeForbidden(w, namespacedForbidden)
			return
		}
		watches(w, r)
	}, coreDiscovery()), withFanout, shortTTL)

	_, reader := startMergedWatch(t, h, podsPath+"?watch=true")
	if got := mergedEvents(t, reader, 2); got[0] != podEvent("a") || got[1] != podEvent("b") {
		t.Fatalf("events = %q, want the ADDED events of a and b after a new try", got)
	}
	if got := len(namespacedRecords(h.upstream)); got != 4 {
		t.Errorf("namespaced requests = %d, want 4, two per namespace", got)
	}
	wantLog(t, h, `msg="added a namespace to a merged watch"`, "namespace=a")
	wantLog(t, h, `msg="added a namespace to a merged watch"`, "namespace=b")
}

// TestMergedWatchKeepsEveryEventOfOneNamespace checks that the events of one
// upstream watch reach the client unchanged, and in their order.
func TestMergedWatchKeepsEveryEventOfOneNamespace(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	const (
		added    = `{"type":"ADDED","object":{"metadata":{"name":"pod-a","namespace":"a"}}}` + "\n"
		modified = `{"type":"MODIFIED","object":{"metadata":{"name":"pod-a","namespace":"a"}}}` + "\n"
		deleted  = `{"type":"DELETED","object":{"metadata":{"name":"pod-a","namespace":"a"}}}` + "\n"
	)
	h := newHarnessOpt(t, collectionUpstream(
		steveHandler("a"),
		namespaceWatches(release, map[string][]string{"a": {added, modified, deleted}}),
	), withFanout)

	_, reader := startMergedWatch(t, h, podsPath+"?watch=true")
	for _, want := range []string{added, modified, deleted} {
		if got := nextEvent(t, reader); got != want {
			t.Errorf("event = %q, want %q", got, want)
		}
	}
}

// TestMergedWatchDropsBookmark checks that no BOOKMARK reaches the client.
// The resourceVersion of a bookmark belongs to one namespace, so it is no
// resume point of the merge.
func TestMergedWatchDropsBookmark(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	h := newHarnessOpt(t, collectionUpstream(
		steveHandler("a"),
		namespaceWatches(release, map[string][]string{"a": {bookmarkLine, podEvent("a")}}),
	), withFanout)

	_, reader := startMergedWatch(t, h, podsPath+"?watch=true")
	if got := nextEvent(t, reader); got != podEvent("a") {
		t.Errorf("event = %q, want the ADDED event %q", got, podEvent("a"))
	}
	wantNoEvent(t, reader)
}

// TestMergedWatchKeepsTheCallerQuery checks the query of an upstream watch.
// It keeps the window that the caller asks for, and it drops the parameters
// that belong to one namespace.
func TestMergedWatchKeepsTheCallerQuery(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	h := newHarnessOpt(t, collectionUpstream(
		steveHandler("a", "b"),
		namespaceWatches(release, map[string][]string{"a": {podEvent("a")}, "b": {podEvent("b")}}),
	), withFanout)

	target := podsPath + "?watch=true&resourceVersion=42&timeoutSeconds=300&allowWatchBookmarks=true" +
		"&limit=500&continue=tok&labelSelector=team%3Dx"
	_, reader := startMergedWatch(t, h, target)
	if got := len(mergedEvents(t, reader, 2)); got != 2 {
		t.Fatalf("events = %d, want 2", got)
	}

	records := namespacedRecords(h.upstream)
	if len(records) != 2 {
		t.Fatalf("namespaced requests = %d, want 2", len(records))
	}
	for _, request := range records {
		if got := request.query.Get("resourceVersion"); got != "42" {
			t.Errorf("%s resourceVersion = %q, want 42", request.path, got)
		}
		if got := request.query.Get("timeoutSeconds"); got != "300" {
			t.Errorf("%s timeoutSeconds = %q, want 300", request.path, got)
		}
		if got := request.query.Get("labelSelector"); got != "team=x" {
			t.Errorf("%s labelSelector = %q, want team=x", request.path, got)
		}
		if request.query.Has("limit") || request.query.Has("continue") || request.query.Has("allowWatchBookmarks") {
			t.Errorf("%s query = %v, want no limit, no continue and no allowWatchBookmarks", request.path, request.query)
		}
	}
}

// TestMergedWatchEndsWhenAnUpstreamWatchEnds checks that the end of one
// upstream watch ends the merged stream. The client then re-lists, and it
// reads no stale data.
func TestMergedWatchEndsWhenAnUpstreamWatchEnds(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	// The watch of namespace b ends on this signal, after the client read
	// every event. The end of the merge drops an event that is still on its
	// way, so an earlier end makes the count of the events uncertain.
	endB := make(chan struct{})
	endBOnce := sync.OnceFunc(func() { close(endB) })
	defer endBOnce()

	h := newHarnessOpt(t, collectionUpstream(
		steveHandler("a", "b"),
		func(w http.ResponseWriter, r *http.Request) {
			namespace, _, _ := splitNamespaced(r.URL.Path)
			w.Header().Set("Content-Type", jsonContentType)
			w.WriteHeader(http.StatusOK)
			writeWatchLines(w, []string{podEvent(namespace)})
			if namespace == "b" {
				<-endB
				return
			}
			<-release
		},
	), withFanout)

	_, reader := startMergedWatch(t, h, podsPath+"?watch=true")
	want := []string{podEvent("a"), podEvent("b")}
	if got := mergedEvents(t, reader, 2); !slices.Equal(got, want) {
		t.Errorf("events = %q, want %q", got, want)
	}

	endBOnce()
	wantCleanEnd(t, reader, "the merged stream stayed open after an upstream watch ended")
}

// modifiedEvent returns the MODIFIED event of the pod of one namespace.
func modifiedEvent(namespace string) string {
	return `{"type":"MODIFIED","object":{"metadata":{"name":"pod-` + namespace + `","namespace":"` + namespace + `"}}}` + "\n"
}

// gainedNamespaceWatches answers the watch of every namespace with the ADDED
// event of its pod. The watch of namespace b then sends the MODIFIED event of
// that pod once live closes. Every upstream watch stays open until release
// closes.
func gainedNamespaceWatches(release, live <-chan struct{}) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		namespace, _, _ := splitNamespaced(r.URL.Path)
		w.Header().Set("Content-Type", jsonContentType)
		w.WriteHeader(http.StatusOK)
		writeWatchLines(w, []string{podEvent(namespace)})
		if namespace == "b" {
			select {
			case <-live:
				writeWatchLines(w, []string{modifiedEvent(namespace)})
			case <-release:
				return
			}
		}
		<-release
	}
}

// namespaceRecords returns the recorded watch requests of one namespace.
func namespaceRecords(up *upstream, namespace string) []recorded {
	var records []recorded
	for _, request := range namespacedRecords(up) {
		if got, _, _ := splitNamespaced(request.path); got == namespace {
			records = append(records, request)
		}
	}
	return records
}

// wantExpiredEvent checks that line is the ERROR event with the Status 410
// Expired, with a message that contains text.
func wantExpiredEvent(t *testing.T, line, text string) {
	t.Helper()
	var event struct {
		Type   string     `json:"type"`
		Object statusBody `json:"object"`
	}
	if err := json.Unmarshal([]byte(line), &event); err != nil {
		t.Fatalf("decode %q: %v", line, err)
	}
	status := event.Object
	if event.Type != "ERROR" || status.Kind != "Status" || status.Status != "Failure" ||
		status.Code != http.StatusGone || status.Reason != reasonExpired {
		t.Errorf("event = %q, want an ERROR event with the Status 410 Expired", line)
	}
	if !strings.Contains(status.Message, text) {
		t.Errorf("message = %q, want it to contain %q", status.Message, text)
	}
}

// wantLog checks that the log gets a line that contains every text.
func wantLog(t *testing.T, h *harness, texts ...string) {
	t.Helper()
	found := waitFor(func() bool {
		for _, line := range strings.Split(h.logs.String(), "\n") {
			if !slices.ContainsFunc(texts, func(text string) bool { return !strings.Contains(line, text) }) {
				return true
			}
		}
		return false
	})
	if !found {
		t.Errorf("no log line contains %q, log:\n%s", texts, h.logs.String())
	}
}

// wantOpenAfterTick checks that the ticker re-reads the allowed set, and that
// the stream stays open after that.
func wantOpenAfterTick(t *testing.T, h *harness, reader *bufio.Reader) {
	t.Helper()
	before := h.upstream.countPath(stevePath)
	h.clock.advance(time.Minute)
	if !waitFor(func() bool { return h.upstream.countPath(stevePath) > before }) {
		t.Fatal("the ticker did not re-read the allowed set of the caller")
	}
	wantNoEvent(t, reader)
}

// TestMergedWatchAddsAGainedNamespace checks that a namespace that the caller
// gains joins the running merge. Its upstream watch has no resourceVersion, so
// the client gets the objects that exist in it as ADDED events, then its live
// events, and the stream stays open.
func TestMergedWatchAddsAGainedNamespace(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)
	live := make(chan struct{})

	namespaces := newNamespaceSet(steveNamespace{name: "a"})
	h := newHarnessOpt(t, collectionUpstream(
		namespaces.handler(), gainedNamespaceWatches(release, live),
	), withFanout, shortTTL)

	_, reader := startMergedWatch(t, h, podsPath+"?watch=true&resourceVersion=42")
	if got := nextEvent(t, reader); got != podEvent("a") {
		t.Fatalf("event = %q, want %q", got, podEvent("a"))
	}

	namespaces.set(steveNamespace{name: "a"}, steveNamespace{name: "b"})
	h.clock.advance(time.Minute)
	if got := nextEvent(t, reader); got != podEvent("b") {
		t.Fatalf("event = %q, want the ADDED event %q of the gained namespace", got, podEvent("b"))
	}
	close(live)
	if got := nextEvent(t, reader); got != modifiedEvent("b") {
		t.Fatalf("event = %q, want the live event %q", got, modifiedEvent("b"))
	}

	records := namespaceRecords(h.upstream, "b")
	if len(records) != 1 {
		t.Fatalf("watch requests of namespace b = %d, want 1", len(records))
	}
	query := records[0].query
	if got := query.Get("watch"); got != "true" {
		t.Errorf("watch = %q, want true", got)
	}
	for _, key := range []string{"resourceVersion", "resourceVersionMatch", "sendInitialEvents", "allowWatchBookmarks"} {
		if query.Has(key) {
			t.Errorf("query of namespace b = %v, want no %s", query, key)
		}
	}
	if got := namespaceRecords(h.upstream, "a")[0].query.Get("resourceVersion"); got != "42" {
		t.Errorf("resourceVersion of namespace a = %q, want 42", got)
	}
	wantLog(t, h, `msg="added a namespace to a merged watch"`, "cluster=c-1", "resource=pods", "namespace=b")
	wantOpenAfterTick(t, h, reader)
}

// TestMergedWatchEndsOnALostNamespace checks that the ticker ends the stream
// once the caller loses a namespace of the merge, after an ERROR event with
// the Status 410 Expired. The client then lists again, and it drops the
// objects of that namespace.
func TestMergedWatchEndsOnALostNamespace(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	namespaces := newNamespaceSet(steveNamespace{name: "a"}, steveNamespace{name: "b"})
	h := newHarnessOpt(t, collectionUpstream(
		namespaces.handler(),
		namespaceWatches(release, map[string][]string{"a": {podEvent("a")}, "b": {podEvent("b")}}),
	), withFanout, shortTTL)

	_, reader := startMergedWatch(t, h, podsPath+"?watch=true")
	want := []string{podEvent("a"), podEvent("b")}
	if got := mergedEvents(t, reader, 2); !slices.Equal(got, want) {
		t.Fatalf("events = %q, want %q", got, want)
	}

	namespaces.set(steveNamespace{name: "a"})
	h.clock.advance(time.Minute)
	wantExpiredEvent(t, nextEvent(t, reader), "lost a namespace")
	wantCleanEnd(t, reader, "the stream stayed open after the caller lost a namespace")
	wantLog(t, h, "ended a merged watch, because the allowed namespaces of the caller changed")
}

// TestMergedWatchEndsOnAGainAboveTheCap checks that a gain above the fan-out
// watch limit ends the stream, after an ERROR event with the Status 410
// Expired, and that no upstream watch opens for the gained namespace.
func TestMergedWatchEndsOnAGainAboveTheCap(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	namespaces := newNamespaceSet(steveNamespace{name: "a"})
	h := newHarnessOpt(t, collectionUpstream(
		namespaces.handler(),
		namespaceWatches(release, map[string][]string{"a": {podEvent("a")}, "b": {podEvent("b")}}),
	), withFanout, shortTTL, func(cfg *Config) { cfg.FanoutMaxWatchNamespaces = 1 })

	_, reader := startMergedWatch(t, h, podsPath+"?watch=true")
	if got := nextEvent(t, reader); got != podEvent("a") {
		t.Fatalf("event = %q, want %q", got, podEvent("a"))
	}

	namespaces.set(steveNamespace{name: "a"}, steveNamespace{name: "b"})
	h.clock.advance(time.Minute)
	wantExpiredEvent(t, nextEvent(t, reader), "above the fan-out watch limit of 1")
	wantCleanEnd(t, reader, "the stream stayed open after a gain above the fan-out watch limit")
	wantLog(t, h, "ended a merged watch, because the allowed namespaces of the caller are above the fan-out watch limit",
		"count=2", "limit=1")
	if got := len(namespaceRecords(h.upstream, "b")); got != 0 {
		t.Errorf("watch requests of namespace b = %d, want 0", got)
	}
}

// TestMergedWatchRetriesAGainedNamespace checks that a gained namespace whose
// watch answers 403 gets a new try on the next tick, and that the stream stays
// open in between. Rancher creates the role bindings of a new namespace some
// seconds after the namespace.
func TestMergedWatchRetriesAGainedNamespace(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	var opensOfB atomic.Int32
	watches := namespaceWatches(release, map[string][]string{"a": {podEvent("a")}, "b": {podEvent("b")}})
	namespaces := newNamespaceSet(steveNamespace{name: "a"})
	h := newHarnessOpt(t, collectionUpstream(namespaces.handler(), func(w http.ResponseWriter, r *http.Request) {
		if namespace, _, _ := splitNamespaced(r.URL.Path); namespace == "b" && opensOfB.Add(1) == 1 {
			writeForbidden(w, namespacedForbidden)
			return
		}
		watches(w, r)
	}), withFanout, shortTTL)

	_, reader := startMergedWatch(t, h, podsPath+"?watch=true")
	if got := nextEvent(t, reader); got != podEvent("a") {
		t.Fatalf("event = %q, want %q", got, podEvent("a"))
	}

	namespaces.set(steveNamespace{name: "a"}, steveNamespace{name: "b"})
	h.clock.advance(time.Minute)
	if got := nextEvent(t, reader); got != podEvent("b") {
		t.Fatalf("event = %q, want the ADDED event %q of the gained namespace", got, podEvent("b"))
	}
	if got := opensOfB.Load(); got != 2 {
		t.Errorf("watch requests of namespace b = %d, want 2", got)
	}
	wantLog(t, h, `msg="the namespaced watch returned no stream"`, "namespace=b", "status=403")
	wantLog(t, h, `msg="added a namespace to a merged watch"`, "namespace=b")
	wantOpenAfterTick(t, h, reader)
}

// TestMergedWatchRetriesANamespaceOfTheFirstSet checks that a namespace of
// the first set whose watch answers 403 gets a new try on the next tick, as a
// gained namespace does.
func TestMergedWatchRetriesANamespaceOfTheFirstSet(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	var opensOfB atomic.Int32
	watches := namespaceWatches(release, map[string][]string{"a": {podEvent("a")}, "b": {podEvent("b")}})
	h := newHarnessOpt(t, collectionUpstream(steveHandler("a", "b"), func(w http.ResponseWriter, r *http.Request) {
		if namespace, _, _ := splitNamespaced(r.URL.Path); namespace == "b" && opensOfB.Add(1) == 1 {
			writeForbidden(w, namespacedForbidden)
			return
		}
		watches(w, r)
	}), withFanout, shortTTL)

	_, reader := startMergedWatch(t, h, podsPath+"?watch=true")
	if got := nextEvent(t, reader); got != podEvent("a") {
		t.Fatalf("event = %q, want %q", got, podEvent("a"))
	}
	if got := nextEvent(t, reader); got != podEvent("b") {
		t.Fatalf("event = %q, want the ADDED event %q after a new try", got, podEvent("b"))
	}
	if got := opensOfB.Load(); got != 2 {
		t.Errorf("watch requests of namespace b = %d, want 2", got)
	}
	wantLog(t, h, `msg="added a namespace to a merged watch"`, "namespace=b")
}

// TestMergedWatchStopsTheTriesOfANamespace checks that a namespace whose
// watch never opens gets three tries per stream, in the first set and as a
// gained namespace alike.
func TestMergedWatchStopsTheTriesOfANamespace(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name  string
		first []steveNamespace
	}{
		{"first set", []steveNamespace{{name: "a"}, {name: "b"}}},
		{"gained", []steveNamespace{{name: "a"}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			release := make(chan struct{})
			defer close(release)

			var opensOfB atomic.Int32
			watches := namespaceWatches(release, map[string][]string{"a": {podEvent("a")}})
			namespaces := newNamespaceSet(test.first...)
			h := newHarnessOpt(t, collectionUpstream(namespaces.handler(), func(w http.ResponseWriter, r *http.Request) {
				if namespace, _, _ := splitNamespaced(r.URL.Path); namespace == "b" {
					opensOfB.Add(1)
				}
				watches(w, r)
			}), withFanout, shortTTL)

			_, reader := startMergedWatch(t, h, podsPath+"?watch=true")
			if got := nextEvent(t, reader); got != podEvent("a") {
				t.Fatalf("event = %q, want %q", got, podEvent("a"))
			}
			namespaces.set(steveNamespace{name: "a"}, steveNamespace{name: "b"})
			h.clock.advance(time.Minute)

			if !waitFor(func() bool { return opensOfB.Load() >= 3 }) {
				t.Fatalf("watch requests of namespace b = %d, want 3", opensOfB.Load())
			}
			wantOpenAfterTick(t, h, reader)
			if got := opensOfB.Load(); got != 3 {
				t.Errorf("watch requests of namespace b = %d, want 3", got)
			}
		})
	}
}

// deniedFetch is one case of an allowed-set fetch that fails on a tick. A
// ServiceAccount caller whose rules name no namespace gets a 403 from the
// fetch. A Rancher caller gets the status of Steve, for example the 401 of a
// deleted token. ends reports whether the tick takes the answer as an empty
// allowed set.
type deniedFetch struct {
	name           string
	serviceAccount bool
	status         int
	ends           bool
}

var deniedFetches = []deniedFetch{
	{"the rules name no namespace", true, 0, true},
	{"steve answers 401", false, http.StatusUnauthorized, true},
	{"steve answers 403", false, http.StatusForbidden, true},
	{"steve answers 500", false, http.StatusInternalServerError, false},
}

// deniedFetchCaller returns the headers of the caller of test, the path of
// its allowed-set fetch, the handler of that fetch, and a function that makes
// the next fetch fail. The allowed set of the caller is the namespace a.
func deniedFetchCaller(test deniedFetch) (header http.Header, fetchPath string, fetch http.HandlerFunc, deny func()) {
	if test.serviceAccount {
		rules := newRuleSet(namespaceRule("a"))
		return serviceAccountHeader(), rulesReviewTestPath, rules.handler(), func() { rules.set() }
	}
	var failed atomic.Bool
	steve := func(w http.ResponseWriter, r *http.Request) {
		if failed.Load() {
			http.Error(w, http.StatusText(test.status), test.status)
			return
		}
		steveHandler("a")(w, r)
	}
	return callerHeader(), stevePath, steve, func() { failed.Store(true) }
}

// TestMergedWatchEndsWhenTheAllowedSetFetchIsDenied checks that the ticker
// takes a 401 or a 403 of the allowed-set fetch as an empty allowed set, so
// the stream ends after the ERROR event with the Status 410 Expired. Any other
// failure keeps the stream as it is until the next tick.
func TestMergedWatchEndsWhenTheAllowedSetFetchIsDenied(t *testing.T) {
	t.Parallel()
	for _, test := range deniedFetches {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			release := make(chan struct{})
			defer close(release)

			watches := namespaceWatches(release, map[string][]string{"a": {podEvent("a"), modifiedEvent("a")}})
			header, fetchPath, fetch, deny := deniedFetchCaller(test)
			upstream := collectionUpstream(fetch, watches)
			if test.serviceAccount {
				upstream = rulesCollectionUpstream(fetch, watches)
			}
			h := newHarnessOpt(t, upstream, withFanout, shortTTL)

			_, reader := startMergedWatchWith(t, h, podsPath+"?watch=true", header)
			if got := mergedEvents(t, reader, 2); !slices.Equal(got, []string{podEvent("a"), modifiedEvent("a")}) {
				t.Fatalf("events = %q, want the events of namespace a", got)
			}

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
			wantExpiredEvent(t, nextEvent(t, reader), "lost a namespace")
			wantCleanEnd(t, reader, "the stream stayed open after the allowed-set fetch denied the caller")
		})
	}
}

// TestMergedWatchStaysOpenWithTheSameAllowedSet checks that the ticker
// re-reads the allowed set, and that it keeps the stream open while that set
// is the same.
func TestMergedWatchStaysOpenWithTheSameAllowedSet(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	namespaces := newNamespaceSet(steveNamespace{name: "a"})
	h := newHarnessOpt(t, collectionUpstream(
		namespaces.handler(),
		namespaceWatches(release, map[string][]string{"a": {podEvent("a")}}),
	), withFanout, shortTTL)

	_, reader := startMergedWatch(t, h, podsPath+"?watch=true")
	if got := nextEvent(t, reader); got != podEvent("a") {
		t.Fatalf("event = %q, want %q", got, podEvent("a"))
	}

	before := h.upstream.countPath(stevePath)
	ended := streamEnd(reader)
	h.clock.advance(time.Minute)

	if !waitFor(func() bool { return h.upstream.countPath(stevePath) > before }) {
		t.Fatal("the ticker did not re-read the allowed set of the caller")
	}
	select {
	case err := <-ended:
		t.Fatalf("the stream ended with %v, want an open stream", err)
	case <-time.After(100 * time.Millisecond):
	}
}

// inflightUsers returns the count of requests of caller that hold or wait for
// an in-flight slot.
func inflightUsers(svc *Service, caller string) int {
	svc.inflight.mu.Lock()
	defer svc.inflight.mu.Unlock()
	if entry, ok := svc.inflight.callers[caller]; ok {
		return entry.users
	}
	return 0
}

// TestMergedWatchEndsOnALostNamespaceWhileAnOpenWaitsForASlot checks that the
// ticker re-reads the allowed set while the open of a gained namespace waits
// for an in-flight slot, and that the stream then ends on a lost namespace.
// The test holds the only in-flight slot of the caller, as the lists of a
// client that does not read its answers hold such slots.
func TestMergedWatchEndsOnALostNamespaceWhileAnOpenWaitsForASlot(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	namespaces := newNamespaceSet(steveNamespace{name: "a"})
	h := newHarnessOpt(t, collectionUpstream(
		namespaces.handler(),
		namespaceWatches(release, map[string][]string{"a": {podEvent("a")}, "b": {podEvent("b")}}),
	), withFanout, shortTTL, func(cfg *Config) { cfg.FanoutMaxInflightPerCaller = 1 })

	_, reader := startMergedWatch(t, h, podsPath+"?watch=true")
	if got := nextEvent(t, reader); got != podEvent("a") {
		t.Fatalf("event = %q, want %q", got, podEvent("a"))
	}

	caller := slotCaller("c-1", allowedSet{user: callerUsername}, callerHeader())
	if !h.svc.inflight.acquire(context.Background(), caller) {
		t.Fatal("the test did not get the in-flight slot of the caller")
	}
	t.Cleanup(func() { h.svc.inflight.release(caller) })

	namespaces.set(steveNamespace{name: "a"}, steveNamespace{name: "b"})
	h.clock.advance(time.Minute)
	if !waitFor(func() bool { return inflightUsers(h.svc, caller) == 2 }) {
		t.Fatal("the open of the gained namespace did not wait for the in-flight slot")
	}

	namespaces.set(steveNamespace{name: "b"})
	h.clock.advance(time.Minute)
	wantExpiredEvent(t, nextEvent(t, reader), "lost a namespace")
	wantCleanEnd(t, reader, "the stream stayed open after the caller lost a namespace")
}

// TestMergedWatchEndsWhenTheAllowedSetIsNotRead checks that the stream ends,
// after the ERROR event with the Status 410 Expired, when no re-read of the
// allowed set succeeds within the bound. A re-read that does not answer
// counts as a failed re-read at the bound. Without this end, a caller that
// loses a namespace in that time keeps the events of that namespace.
func TestMergedWatchEndsWhenTheAllowedSetIsNotRead(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name string
		fail http.HandlerFunc
	}{
		{"steve answers 500", errorStatus},
		{"steve does not answer", func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			release := make(chan struct{})
			defer close(release)

			var failed atomic.Bool
			steve := func(w http.ResponseWriter, r *http.Request) {
				if failed.Load() {
					test.fail(w, r)
					return
				}
				steveHandler("a")(w, r)
			}
			h := newHarnessOpt(t, collectionUpstream(
				steve, namespaceWatches(release, map[string][]string{"a": {podEvent("a")}}),
			), withFanout, shortTTL, func(cfg *Config) { cfg.staleAfter = 200 * time.Millisecond })

			_, reader := startMergedWatch(t, h, podsPath+"?watch=true")
			if got := nextEvent(t, reader); got != podEvent("a") {
				t.Fatalf("event = %q, want %q", got, podEvent("a"))
			}

			failed.Store(true)
			h.clock.advance(time.Minute)
			wantExpiredEvent(t, nextEvent(t, reader), "could not read the allowed namespaces")
			wantCleanEnd(t, reader, "the stream stayed open without a read of the allowed set")
			wantLog(t, h, "ended a merged watch, because the allowed namespaces of the caller could not be read")
		})
	}
}

// TestMergedWatchStaysOpenAfterOneFailedReRead checks that one failed re-read
// of the allowed set does not end the stream, when the next re-read succeeds.
// The next re-read can take more than half a cache TTL. The bound on the age
// of the allowed set keeps its default, two cache TTLs.
func TestMergedWatchStaysOpenAfterOneFailedReRead(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name string
		next time.Duration
	}{
		{"next re-read is fast", 0},
		{"next re-read takes more than half a TTL", 250 * time.Millisecond},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			release := make(chan struct{})
			defer close(release)

			var fail, slow atomic.Bool
			var fetches atomic.Int32
			steve := func(w http.ResponseWriter, r *http.Request) {
				if fail.CompareAndSwap(true, false) {
					slow.Store(true)
					fetches.Add(1)
					errorStatus(w, r)
					return
				}
				if slow.CompareAndSwap(true, false) {
					time.Sleep(test.next)
				}
				fetches.Add(1)
				steveHandler("a")(w, r)
			}
			h := newHarnessOpt(t, collectionUpstream(steve, namespaceWatches(release, map[string][]string{"a": {podEvent("a")}})),
				withFanout, func(cfg *Config) { cfg.CacheTTL = 400 * time.Millisecond })

			_, reader := startMergedWatch(t, h, podsPath+"?watch=true")
			if got := nextEvent(t, reader); got != podEvent("a") {
				t.Fatalf("event = %q, want %q", got, podEvent("a"))
			}

			fail.Store(true)
			before := fetches.Load()
			h.clock.advance(time.Minute)
			lines := readLine(reader)
			if !waitFor(func() bool { return fetches.Load() >= before+2 || len(lines) > 0 }) {
				t.Fatalf("re-reads after the failure = %d, want 2", fetches.Load()-before)
			}
			select {
			case got := <-lines:
				t.Fatalf("the stream gave %q with the error %v after one failed re-read, want an open stream", got.line, got.err)
			case <-time.After(time.Second):
			}
		})
	}
}

// emptySharedFetchLimit sets a shared fetch rate so low that the burst of one
// token does not come back within a test. The first fetch of a test takes
// that token.
func emptySharedFetchLimit(cfg *Config) { cfg.FetchRate = 1e-6 }

// TestTrackedSetSkipsTheSharedFetchLimit checks that the re-read of an open
// watch does not wait for the shared fetch limit. Other tokens can empty that
// limit with fetches that the cache does not keep, and a re-read that fails
// ends a merged watch.
func TestTrackedSetSkipsTheSharedFetchLimit(t *testing.T) {
	t.Parallel()
	h := newHarnessOpt(t, collectionUpstream(steveHandler("a"), errorStatus), withFanout, emptySharedFetchLimit)
	if _, denied, err := h.svc.allowed(t.Context(), "c-1", otherCallerHeader()); denied != nil || err != nil {
		t.Fatalf("first fetch: denied %v, error %v", denied, err)
	}

	set, ok := h.svc.trackedSet(t.Context(), "c-1", callerHeader())
	if !ok || !slices.Equal(set.names, []string{"a"}) {
		t.Errorf("re-read with an empty shared fetch limit = %v, %v, want the allowed set", set.names, ok)
	}
}

// TestMergedWatchStaysOpenWhileTheSharedFetchLimitIsEmpty checks that a merged
// watch keeps its re-reads, and stays open, while the shared fetch limit does
// not have a token.
func TestMergedWatchStaysOpenWhileTheSharedFetchLimitIsEmpty(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	h := newHarnessOpt(t, collectionUpstream(steveHandler("a"), namespaceWatches(release, map[string][]string{"a": {podEvent("a")}})),
		withFanout, shortTTL, emptySharedFetchLimit, func(cfg *Config) { cfg.staleAfter = 2 * time.Second })

	_, reader := startMergedWatch(t, h, podsPath+"?watch=true")
	if got := nextEvent(t, reader); got != podEvent("a") {
		t.Fatalf("event = %q, want %q", got, podEvent("a"))
	}

	lines := readLine(reader)
	// A fetch stores its set with an expiry from the fake clock at its end,
	// so the test advances the clock until the next fetch starts.
	for range 3 {
		before := h.upstream.countPath(stevePath)
		if !waitFor(func() bool {
			h.clock.advance(time.Minute)
			return h.upstream.countPath(stevePath) > before || len(lines) > 0
		}) {
			t.Fatal("the ticker did not re-read the allowed set of the caller")
		}
	}
	select {
	case got := <-lines:
		t.Fatalf("the stream gave %q with the error %v while the shared fetch limit was empty, want an open stream", got.line, got.err)
	case <-time.After(300 * time.Millisecond):
	}
}

// unreadMergedWatch opens a cluster-wide watch through RoundTrip, without a
// connection, and returns the answer. The body is a pipe that the test does
// not read, so a write of the merge waits until the write timeout.
func unreadMergedWatch(t *testing.T, h *harness, header http.Header) *http.Response {
	t.Helper()
	return unreadMergedWatchIn(t, t.Context(), h, header)
}

// unreadMergedWatchIn is unreadMergedWatch with the context of the request.
// The end of that context ends the merge, as the end of the request does.
func unreadMergedWatchIn(t *testing.T, ctx context.Context, h *harness, header http.Header) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.upstream.server.URL+podsPath+"?watch=true", nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	for name, values := range header {
		req.Header[name] = values
	}
	resp, err := h.svc.RoundTrip(req)
	if err != nil {
		t.Fatalf("round trip: %v", err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	return resp
}

// eventSlotsHeld returns the event slots that caller holds, and the event
// slots that all callers hold together.
func eventSlotsHeld(svc *Service, caller string) (held, total int) {
	slots := svc.eventSlots
	slots.mu.Lock()
	defer slots.mu.Unlock()
	if entry, ok := slots.callers[caller]; ok {
		held = len(entry.slots)
	}
	return held, len(slots.global)
}

// TestMergedWatchEventSlotsBoundTheEventsOfAClientThatDoesNotRead checks that
// the merged watches of one caller whose client does not read hold at most
// the event slots of the caller, so at most that count of events is in
// memory, whatever the count of streams and namespaces. It also checks that
// the write timeout ends each stream and returns its slot.
func TestMergedWatchEventSlotsBoundTheEventsOfAClientThatDoesNotRead(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	// Each upstream watch sends its event after the gate opens, so the
	// writes of the first streams do not end before the last stream opens.
	gate := make(chan struct{})
	var ended atomic.Int32
	h := newHarnessOpt(t, collectionUpstream(steveHandler("a", "b", "c"), func(w http.ResponseWriter, r *http.Request) {
		namespace, _, _ := splitNamespaced(r.URL.Path)
		w.Header().Set("Content-Type", jsonContentType)
		w.WriteHeader(http.StatusOK)
		writeWatchLines(w, nil)
		select {
		case <-gate:
			writeWatchLines(w, []string{podEvent(namespace)})
		case <-r.Context().Done():
			ended.Add(1)
			return
		}
		select {
		case <-r.Context().Done():
			ended.Add(1)
		case <-release:
		}
	}), withFanout, func(cfg *Config) {
		cfg.eventSlots = 3
		cfg.eventSlotsPerCaller = 2
		cfg.writeTimeout = 200 * time.Millisecond
	})

	const streams, namespaces = 4, 3
	for range streams {
		unreadMergedWatch(t, h, callerHeader())
	}
	close(gate)

	caller := slotCaller("c-1", allowedSet{user: callerUsername}, callerHeader())
	most := 0
	if !waitFor(func() bool {
		held, _ := eventSlotsHeld(h.svc, caller)
		most = max(most, held)
		return ended.Load() == streams*namespaces
	}) {
		t.Fatalf("upstream watches that ended = %d, want %d", ended.Load(), streams*namespaces)
	}
	if most != 2 {
		t.Errorf("most event slots of the caller at one time = %d, want the limit 2", most)
	}
	if !waitFor(func() bool { held, total := eventSlotsHeld(h.svc, caller); return held == 0 && total == 0 }) {
		held, total := eventSlotsHeld(h.svc, caller)
		t.Errorf("event slots after the end = %d of the caller and %d in total, want 0", held, total)
	}
}

// TestMergedWatchOfASecondCallerGetsItsEventsWhileTheFirstHoldsItsSlots
// checks that a caller whose clients do not read holds its own event slots
// only, so that the merged watch of another caller still gets its events.
func TestMergedWatchOfASecondCallerGetsItsEventsWhileTheFirstHoldsItsSlots(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	h := newHarnessOpt(t, collectionUpstream(
		steveHandler("a"),
		namespaceWatches(release, map[string][]string{"a": {podEvent("a")}}),
	), withFanout, func(cfg *Config) {
		cfg.eventSlots = 3
		cfg.eventSlotsPerCaller = 2
	})

	for range 3 {
		unreadMergedWatch(t, h, callerHeader())
	}
	caller := slotCaller("c-1", allowedSet{user: callerUsername}, callerHeader())
	if !waitFor(func() bool { held, _ := eventSlotsHeld(h.svc, caller); return held == 2 }) {
		held, _ := eventSlotsHeld(h.svc, caller)
		t.Fatalf("event slots of the first caller = %d, want 2", held)
	}

	_, reader := startMergedWatchWith(t, h, podsPath+"?watch=true", otherCallerHeader())
	if got := nextEvent(t, reader); got != podEvent("a") {
		t.Errorf("event of the second caller = %q, want %q", got, podEvent("a"))
	}
	if held, _ := eventSlotsHeld(h.svc, caller); held != 2 {
		t.Errorf("event slots of the first caller = %d, want 2", held)
	}
}

// TestMergedWatchGetsAnEventSlotSoonWhileOtherCallersDoNotRead checks that a
// caller gets an event slot within the contended write limit, and not within
// the full write limit, while the clients of other callers that do not read
// hold every event slot of the service.
func TestMergedWatchGetsAnEventSlotSoonWhileOtherCallersDoNotRead(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	h := newHarnessOpt(t, collectionUpstream(
		steveHandler("a"),
		namespaceWatches(release, map[string][]string{"a": {podEvent("a")}}),
	), withFanout, func(cfg *Config) {
		cfg.eventSlots = 2
		cfg.eventSlotsPerCaller = 1
		cfg.contendedWriteTimeout = 100 * time.Millisecond
	})

	for _, token := range []string{"Bearer first", "Bearer second"} {
		unreadMergedWatch(t, h, http.Header{"Authorization": []string{token}})
	}
	if !waitFor(func() bool { _, total := eventSlotsHeld(h.svc, ""); return total == 2 }) {
		_, total := eventSlotsHeld(h.svc, "")
		t.Fatalf("event slots of the service = %d, want 2", total)
	}

	_, reader := startMergedWatchWith(t, h, podsPath+"?watch=true", otherCallerHeader())
	select {
	case got := <-readLine(reader):
		if got.line != podEvent("a") {
			t.Errorf("event = %q, %v, want %q", got.line, got.err, podEvent("a"))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the caller did not get its event while the other callers held every event slot")
	}
	wantLog(t, h, "ended a merged watch, because its client did not read an event in time", "timeout=100ms")
}

// TestMergedWatchAboveTheConnectionLimitsGets429 checks that a merged watch
// that needs more upstream watch connections than the caller or the service
// has left gets 429 with a Retry-After, and that the end of a merged watch
// returns its connections.
func TestMergedWatchAboveTheConnectionLimitsGets429(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name   string
		config func(*Config)
		second http.Header
		limit  string
		text   string
	}{
		{"caller limit", func(cfg *Config) { cfg.FanoutMaxWatchConnectionsPerCaller = 3 }, callerHeader(),
			limitCallerConnections, "per-caller limit of 3"},
		{"service limit", func(cfg *Config) { cfg.FanoutMaxWatchConnections = 3 }, otherCallerHeader(),
			limitConnections, "at the limit of 3"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			release := make(chan struct{})
			defer close(release)

			metricReader := sdkmetric.NewManualReader()
			h := newHarnessOpt(t, collectionUpstream(
				steveHandler("a", "b"),
				namespaceWatches(release, map[string][]string{"a": {podEvent("a")}, "b": {podEvent("b")}}),
			), withFanout, recordingMeter(metricReader), test.config)

			ctx, cancel := context.WithCancel(t.Context())
			unreadMergedWatchIn(t, ctx, h, callerHeader())
			resp, body := h.do(t, h.request(t, http.MethodGet, podsPath+"?watch=true", nil, test.second))
			if resp.StatusCode != http.StatusTooManyRequests || !strings.Contains(string(body), test.text) {
				t.Fatalf("second merged watch = %d %q, want 429 with %q", resp.StatusCode, body, test.text)
			}
			if got := resp.Header.Get("Retry-After"); got != "10" {
				t.Errorf("Retry-After = %q, want 10", got)
			}
			var status statusBody
			if err := json.Unmarshal(body, &status); err != nil {
				t.Fatalf("parse the answer %q: %v", body, err)
			}
			if status.Reason != reasonThrottled || status.Details == nil || status.Details.RetryAfterSeconds != 10 {
				t.Errorf("Status = %+v, want reason %s and retryAfterSeconds 10", status, reasonThrottled)
			}
			wantRejected(t, metricReader, test.limit, 1)

			cancel()
			if !waitFor(func() bool {
				h.svc.watchConns.mu.Lock()
				defer h.svc.watchConns.mu.Unlock()
				return h.svc.watchConns.total == 0
			}) {
				t.Fatal("the end of the first merged watch did not return its connections")
			}
			if got := watchStatus(t, h, podsPath+"?watch=true", test.second); got != http.StatusOK {
				t.Errorf("merged watch after the end of the first = %d, want 200", got)
			}
		})
	}
}

// TestMergedWatchEndsOnAGainAboveTheConnectionLimit checks that a gained
// namespace above the connection limit of the caller ends the stream after
// the ERROR event with the Status 410 Expired, so that the client lists again
// and its next watch gets 503.
func TestMergedWatchEndsOnAGainAboveTheConnectionLimit(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	namespaces := newNamespaceSet(steveNamespace{name: "a"})
	h := newHarnessOpt(t, collectionUpstream(
		namespaces.handler(),
		namespaceWatches(release, map[string][]string{"a": {podEvent("a")}, "b": {podEvent("b")}}),
	), withFanout, shortTTL, func(cfg *Config) { cfg.FanoutMaxWatchConnectionsPerCaller = 1 })

	_, reader := startMergedWatch(t, h, podsPath+"?watch=true")
	if got := nextEvent(t, reader); got != podEvent("a") {
		t.Fatalf("event = %q, want %q", got, podEvent("a"))
	}
	namespaces.set(steveNamespace{name: "a"}, steveNamespace{name: "b"})
	h.clock.advance(time.Minute)
	wantExpiredEvent(t, nextEvent(t, reader), "connections of the merged watches are at their limit")
	wantCleanEnd(t, reader, "the stream stayed open after a gain above the connection limit")
	if got := len(namespaceRecords(h.upstream, "b")); got != 0 {
		t.Errorf("watch requests of namespace b = %d, want 0", got)
	}
}

// TestMergedWatchUpstreamSocketsHaveASmallReceiveBuffer checks that the
// sockets of the upstream watches of a merge have the small receive buffer,
// and that the sockets of the other requests to the upstream keep the
// default of the system.
func TestMergedWatchUpstreamSocketsHaveASmallReceiveBuffer(t *testing.T) {
	t.Parallel()
	dial := setReceiveBuffer(watchReceiveBuffer)
	if dial == nil {
		t.Skip("the system does not set the receive buffer")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { _ = conn.Close() })
		}
	}()

	receiveBuffer := func(dialer *net.Dialer) int {
		conn, err := dialer.Dial("tcp", listener.Addr().String())
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer func() { _ = conn.Close() }()
		raw, err := conn.(*net.TCPConn).SyscallConn()
		if err != nil {
			t.Fatalf("raw connection: %v", err)
		}
		var size int
		var sizeErr error
		if err := raw.Control(func(fd uintptr) {
			size, sizeErr = syscall.GetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF)
		}); err != nil || sizeErr != nil {
			t.Fatalf("read the receive buffer: %v %v", err, sizeErr)
		}
		return size
	}
	small := receiveBuffer(&net.Dialer{Control: dial})
	other := receiveBuffer(&net.Dialer{})
	// Linux reports twice the value that a socket sets.
	if small > 2*watchReceiveBuffer {
		t.Errorf("receive buffer of an upstream watch socket = %d, want at most %d", small, 2*watchReceiveBuffer)
	}
	if other <= small {
		t.Errorf("receive buffer of another socket = %d, want more than %d", other, small)
	}
}

// TestMergedWatchEndsOnAnEventAboveTheSizeLimit checks that an upstream event
// above the size limit ends the stream after the ERROR event with the Status
// 410 Expired, so that the client lists again.
func TestMergedWatchEndsOnAnEventAboveTheSizeLimit(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	large := sizedEvent("a", 1, 2048) + "\n"
	h := newHarnessOpt(t, collectionUpstream(
		steveHandler("a"),
		namespaceWatches(release, map[string][]string{"a": {podEvent("a"), large}}),
	), withFanout, func(cfg *Config) { cfg.maxEventSize = 1024 })

	_, reader := startMergedWatch(t, h, podsPath+"?watch=true")
	if got := nextEvent(t, reader); got != podEvent("a") {
		t.Fatalf("event = %q, want %q", got, podEvent("a"))
	}
	wantExpiredEvent(t, nextEvent(t, reader), "above the size limit of 1024 bytes")
	wantCleanEnd(t, reader, "the stream stayed open after an event above the size limit")
	wantLog(t, h, "ended a merged watch, because an upstream event is above the size limit", "namespace=a", "limit=1024")
}

// sizedEvent returns the ADDED event of pod n of the namespace, with an
// annotation of pad bytes. Another annotation has the characters that end a
// JSON object or array inside a string, with an escaped quote.
func sizedEvent(namespace string, n, pad int) string {
	return `{"type":"ADDED","object":{"metadata":{"name":"pod-` + strconv.Itoa(n) + `","namespace":"` + namespace +
		`","annotations":{"pad":"` + strings.Repeat("x", pad) + `","text":"} ] \" \\"}}}}`
}

// TestMergedWatchKeepsTheOrderOfEventsOfDifferentSizes checks that a client
// that reads gets each event of each upstream watch, in the order of that
// upstream watch, on each transport. The events are smaller and larger than
// the read buffer and the read blocks, and two of them have no newline
// between them.
func TestMergedWatchKeepsTheOrderOfEventsOfDifferentSizes(t *testing.T) {
	t.Parallel()
	a := []string{sizedEvent("a", 0, 0), sizedEvent("a", 1, 200<<10), sizedEvent("a", 2, 10), sizedEvent("a", 3, 70<<10), sizedEvent("a", 4, 100)}
	b := []string{sizedEvent("b", 0, 100), sizedEvent("b", 1, 300<<10)}
	lines := map[string][]string{
		"a": {a[0] + "\n", a[1] + "\n", a[2] + a[3] + "\n", a[4] + "\r\n  "},
		"b": {b[0] + "\n", b[1] + "\n"},
	}
	want := map[string][]string{}
	for _, event := range append(slices.Clone(a), b...) {
		var parsed struct {
			Object struct {
				Metadata struct {
					Namespace string `json:"namespace"`
				} `json:"metadata"`
			} `json:"object"`
		}
		if err := json.Unmarshal([]byte(event), &parsed); err != nil {
			t.Fatalf("parse the test event: %v", err)
		}
		want[parsed.Object.Metadata.Namespace] = append(want[parsed.Object.Metadata.Namespace], event+"\n")
	}

	for _, upgraded := range []bool{false, true} {
		t.Run(map[bool]string{false: "chunked", true: "websocket"}[upgraded], func(t *testing.T) {
			t.Parallel()
			release := make(chan struct{})
			defer close(release)
			h := newHarnessOpt(t, collectionUpstream(steveHandler("a", "b"), namespaceWatches(release, lines)), withFanout)

			var next func() string
			if upgraded {
				resp, reader, _ := dialMergedWatch(t, h, podsPath+"?watch=true", binarySubprotocol)
				if resp.StatusCode != http.StatusSwitchingProtocols {
					t.Fatalf("status = %d, want 101", resp.StatusCode)
				}
				next = func() string { return frameEvent(t, nextFrame(t, reader)) }
			} else {
				_, reader := startMergedWatch(t, h, podsPath+"?watch=true")
				next = func() string { return nextEvent(t, reader) }
			}

			got := map[string][]string{}
			for range len(a) + len(b) {
				event := next()
				namespace := "a"
				if strings.Contains(event, `"namespace":"b"`) {
					namespace = "b"
				}
				got[namespace] = append(got[namespace], event)
			}
			for _, namespace := range []string{"a", "b"} {
				if !slices.Equal(got[namespace], want[namespace]) {
					t.Errorf("events of namespace %s: got %d events, want %d in the order of the upstream watch", namespace, len(got[namespace]), len(want[namespace]))
				}
			}
		})
	}
}

// TestMergedWatchEndsWhenItsClientDoesNotRead checks that the merge ends the
// stream when its client does not take an event within the write timeout. It
// also checks that the merge then closes its upstream watches, and that it
// frees the watch slot. The test reads the answer of RoundTrip without a
// connection. The body is a pipe, so a write waits until the test reads.
func TestMergedWatchEndsWhenItsClientDoesNotRead(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)
	closed := make(chan struct{})

	h := newHarnessOpt(t, collectionUpstream(steveHandler("a"), func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", jsonContentType)
		w.WriteHeader(http.StatusOK)
		writeWatchLines(w, []string{podEvent("a")})
		select {
		case <-r.Context().Done():
			close(closed)
		case <-release:
		}
	}), withFanout, func(cfg *Config) { cfg.writeTimeout = 50 * time.Millisecond })

	resp := unreadMergedWatch(t, h, callerHeader())

	select {
	case <-closed:
	case <-time.After(10 * time.Second):
		t.Fatal("the upstream watch stayed open while the client did not read")
	}
	wantLog(t, h, "ended a merged watch, because its client did not read an event in time", "timeout=50ms")
	if !waitFor(func() bool { return h.svc.watches.reservedCount() == 0 }) {
		t.Errorf("reserved slots after the end = %d, want 0", h.svc.watches.reservedCount())
	}
	if _, err := io.ReadAll(resp.Body); err == nil {
		t.Error("the stream ended with a clean end, want an error that stops a proxy from reusing the connection")
	}
}

// openWatchCount returns the value of drover.filter.watches.open.
func openWatchCount(t *testing.T, reader *sdkmetric.ManualReader) int64 {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &data); err != nil {
		t.Fatalf("collect metrics: %v", err)
	}
	var total int64
	for _, point := range findSum(t, data, "drover.filter.watches.open").DataPoints {
		total += point.Value
	}
	return total
}

// TestDrainEndsMergedWatch checks that a drain ends the merged stream with a
// plain end of the stream, and that the open-watch metric returns to zero.
func TestDrainEndsMergedWatch(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	metricReader := sdkmetric.NewManualReader()
	h := newHarnessOpt(t, collectionUpstream(
		steveHandler("a"),
		namespaceWatches(release, map[string][]string{"a": {podEvent("a")}}),
	), withFanout, func(cfg *Config) {
		cfg.MeterProvider = sdkmetric.NewMeterProvider(sdkmetric.WithReader(metricReader))
	})

	_, reader := startMergedWatch(t, h, podsPath+"?watch=true")
	if got := nextEvent(t, reader); got != podEvent("a") {
		t.Fatalf("event = %q, want %q", got, podEvent("a"))
	}
	if got := openWatchCount(t, metricReader); got != 1 {
		t.Errorf("drover.filter.watches.open = %d, want 1", got)
	}

	if got := h.svc.StartDrain(); got != 1 {
		t.Errorf("StartDrain = %d, want 1", got)
	}
	wantCleanEnd(t, reader, "the merged stream stayed open after the drain")

	if !waitFor(func() bool { return openWatchCount(t, metricReader) == 0 }) {
		t.Errorf("drover.filter.watches.open = %d, want 0 after the drain", openWatchCount(t, metricReader))
	}
}

// TestMergedWatchIsCappedByMaxWatches checks that the MaxWatches bound also
// caps a merged cluster-wide watch, because it shares the same registry as a
// namespace watch.
func TestMergedWatchIsCappedByMaxWatches(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	h := newHarnessOpt(t, collectionUpstream(
		steveHandler("a"),
		namespaceWatches(release, map[string][]string{"a": {podEvent("a")}}),
	), withFanout, func(cfg *Config) { cfg.MaxWatches = 1 })

	startMergedWatch(t, h, podsPath+"?watch=true")
	if got := h.svc.watches.len(); got != 1 {
		t.Fatalf("watches open = %d, want 1", got)
	}

	resp, _ := h.do(t, h.request(t, http.MethodGet, podsPath+"?watch=true", nil, callerHeader()))
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want 503", resp.StatusCode)
	}
}

// TestMaxWatchesPerCallerCapsAMergedWatch checks that a merged watch of a
// caller at MaxWatchesPerCaller answers 503 with the per-caller message, and
// that drover.filter.watches.rejected names the caller limit. A second caller
// still opens a merged watch.
func TestMaxWatchesPerCallerCapsAMergedWatch(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	metricReader := sdkmetric.NewManualReader()
	h := newHarnessOpt(t, collectionUpstream(
		steveHandler("a"),
		namespaceWatches(release, map[string][]string{"a": {podEvent("a")}}),
	), withFanout, recordingMeter(metricReader), func(cfg *Config) { cfg.MaxWatchesPerCaller = 1 })

	startMergedWatch(t, h, podsPath+"?watch=true")
	resp, body := h.do(t, h.request(t, http.MethodGet, podsPath+"?watch=true", nil, callerHeader()))
	wantWatchCapped(t, resp, body, "per-caller limit of 1")
	wantRejected(t, metricReader, limitCaller, 1)

	if got := watchStatus(t, h, podsPath+"?watch=true", otherCallerHeader()); got != http.StatusOK {
		t.Errorf("merged watch status of a second caller = %d, want 200", got)
	}
}

// TestMergedWatchReleasesTheSlotOnAFailure checks a merged watch for which
// the filter does not open any upstream watch after the reserve, because of
// an error other than 403. It checks that the filter frees the slot of that
// watch, and that the caller keeps the native answer. The caller has one
// slot, so with a leaked slot the filter answers the next watch with 503.
func TestMergedWatchReleasesTheSlotOnAFailure(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		fail http.HandlerFunc
	}{
		{"upstream error status", errorStatus},
		{"closed connection", closeConnection},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			release := make(chan struct{})
			defer close(release)

			var failing atomic.Bool
			failing.Store(true)
			watches := namespaceWatches(release, map[string][]string{"a": {podEvent("a")}})
			h := newHarnessOpt(t, collectionUpstream(steveHandler("a"), func(w http.ResponseWriter, r *http.Request) {
				if failing.Load() {
					test.fail(w, r)
					return
				}
				watches(w, r)
			}), withFanout, func(cfg *Config) {
				cfg.MaxWatches = 1
				cfg.MaxWatchesPerCaller = 1
			})

			resp, body := h.do(t, h.request(t, http.MethodGet, podsPath+"?watch=true", nil, callerHeader()))
			if resp.StatusCode != http.StatusForbidden || string(body) != nativeForbidden {
				t.Fatalf("failed merged watch = %d %q, want the native answer", resp.StatusCode, body)
			}
			if got := h.svc.watches.reservedCount(); got != 0 {
				t.Errorf("reserved slots after the failure = %d, want 0", got)
			}

			failing.Store(false)
			_, reader := startMergedWatch(t, h, podsPath+"?watch=true")
			if got := nextEvent(t, reader); got != podEvent("a") {
				t.Errorf("event = %q, want %q", got, podEvent("a"))
			}
		})
	}
}

// endBookmark is the BOOKMARK event that ends the initial events of one
// upstream watch-list.
func endBookmark(version string) string {
	return `{"type":"BOOKMARK","object":{"kind":"Pod","apiVersion":"v1","metadata":{"resourceVersion":"` + version +
		`","annotations":{"k8s.io/initial-events-end":"true"}}}}` + "\n"
}

// decodeBookmark reads the fields of a merged end bookmark that a test checks.
func decodeBookmark(t *testing.T, line string) (kind, apiVersion, version string, annotations map[string]string) {
	t.Helper()
	var event struct {
		Type   string `json:"type"`
		Object struct {
			Kind       string `json:"kind"`
			APIVersion string `json:"apiVersion"`
			Metadata   struct {
				ResourceVersion string            `json:"resourceVersion"`
				Annotations     map[string]string `json:"annotations"`
			} `json:"metadata"`
		} `json:"object"`
	}
	if err := json.Unmarshal([]byte(line), &event); err != nil {
		t.Fatalf("decode %q: %v", line, err)
	}
	if event.Type != watchBookmark {
		t.Fatalf("event %q has the type %q, want BOOKMARK", line, event.Type)
	}
	return event.Object.Kind, event.Object.APIVersion, event.Object.Metadata.ResourceVersion, event.Object.Metadata.Annotations
}

const watchListQuery = "?watch=true&sendInitialEvents=true&resourceVersionMatch=NotOlderThan&allowWatchBookmarks=true"

// TestMergedWatchListEndsTheInitialEventsOnce checks that a watch-list gets
// the initial events of every namespace, then one end bookmark with the lowest
// resourceVersion, and that a plain bookmark still stays out.
func TestMergedWatchListEndsTheInitialEventsOnce(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	h := newHarnessOpt(t, collectionUpstream(
		steveHandler("a", "b"),
		namespaceWatches(release, map[string][]string{
			"a": {podEvent("a"), bookmarkLine, endBookmark("10")},
			"b": {podEvent("b"), endBookmark("7")},
		}),
	), withFanout)

	_, reader := startMergedWatch(t, h, podsPath+watchListQuery)
	added := []string{nextEvent(t, reader), nextEvent(t, reader)}
	slices.Sort(added)
	if want := []string{podEvent("a"), podEvent("b")}; !slices.Equal(added, want) {
		t.Errorf("initial events = %q, want %q", added, want)
	}
	kind, apiVersion, version, annotations := decodeBookmark(t, nextEvent(t, reader))
	if kind != "Pod" || apiVersion != "v1" || version != "7" || annotations[initialEventsEndAnnotation] != "true" {
		t.Errorf("end bookmark = %s %s %q %v, want Pod v1 7 with the end annotation", kind, apiVersion, version, annotations)
	}
	wantNoEvent(t, reader)

	for _, record := range namespacedRecords(h.upstream) {
		if record.query.Get("allowWatchBookmarks") != "true" || record.query.Get("sendInitialEvents") != "true" {
			t.Errorf("upstream query of %s = %v, want allowWatchBookmarks and sendInitialEvents", record.path, record.query)
		}
	}
}

// TestMergedWatchListWithoutAnAllowedNamespaceEndsAtOnce checks that a caller
// with no namespace gets the end bookmark from discovery, so a watch-list
// client does not wait.
func TestMergedWatchListWithoutAnAllowedNamespaceEndsAtOnce(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	h := newHarnessOpt(t, collectionUpstreamWithDiscovery(
		steveHandler(), namespaceWatches(release, nil), coreDiscovery(),
	), withFanout)

	_, reader := startMergedWatch(t, h, podsPath+watchListQuery)
	kind, apiVersion, version, annotations := decodeBookmark(t, nextEvent(t, reader))
	if kind != "Pod" || apiVersion != "v1" || version != "" || annotations[initialEventsEndAnnotation] != "true" {
		t.Errorf("end bookmark = %s %s %q %v, want Pod v1 with an empty resourceVersion and the end annotation", kind, apiVersion, version, annotations)
	}
	wantNoEvent(t, reader)
}

// TestMergedWatchListWithEveryNamespaceForbiddenEndsAtOnce checks that a
// caller gets the end bookmark from discovery when the upstream denies the
// watch of every namespace. A caller without an allowed namespace gets the end
// bookmark in the same way.
func TestMergedWatchListWithEveryNamespaceForbiddenEndsAtOnce(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	h := newHarnessOpt(t, collectionUpstreamWithDiscovery(
		steveHandler("a", "b"), namespaceWatches(release, nil), coreDiscovery(),
	), withFanout)

	_, reader := startMergedWatch(t, h, podsPath+watchListQuery)
	kind, apiVersion, version, annotations := decodeBookmark(t, nextEvent(t, reader))
	if kind != "Pod" || apiVersion != "v1" || version != "" || annotations[initialEventsEndAnnotation] != "true" {
		t.Errorf("end bookmark = %s %s %q %v, want Pod v1 with an empty resourceVersion and the end annotation", kind, apiVersion, version, annotations)
	}
	wantNoEvent(t, reader)
}

// TestMergedWatchListWithEveryNamespaceForbiddenKeepsNativeWhenDiscoveryFails
// checks a watch-list for which the upstream denies the watch of every
// namespace. When discovery does not give a kind for the end bookmark, the
// caller gets the native answer.
func TestMergedWatchListWithEveryNamespaceForbiddenKeepsNativeWhenDiscoveryFails(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	h := newHarnessOpt(t, collectionUpstream(
		steveHandler("a", "b"), namespaceWatches(release, nil),
	), withFanout)

	resp, body := h.do(t, h.request(t, http.MethodGet, podsPath+watchListQuery, nil, callerHeader()))
	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("status = %d, want 403", resp.StatusCode)
	}
	if string(body) != nativeForbidden {
		t.Errorf("body = %q, want the native answer", body)
	}
	if got := h.svc.watches.reservedCount(); got != 0 {
		t.Errorf("reserved slots = %d, want 0", got)
	}
}

// TestMergedWatchDropsAnEndBookmarkWithoutAWatchList checks that the end
// bookmark of an upstream stays out of a plain watch.
func TestMergedWatchDropsAnEndBookmarkWithoutAWatchList(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	h := newHarnessOpt(t, collectionUpstream(
		steveHandler("a"),
		namespaceWatches(release, map[string][]string{"a": {endBookmark("10"), podEvent("a")}}),
	), withFanout)

	_, reader := startMergedWatch(t, h, podsPath+"?watch=true")
	if got := nextEvent(t, reader); got != podEvent("a") {
		t.Errorf("event = %q, want the ADDED event", got)
	}
	wantNoEvent(t, reader)
}

// TestMergedWatchOpensTakeInflightSlots checks that the upstream watches of a
// merged watch open inside the global in-flight slots. With one slot, the
// second open waits until the first upstream watch answers.
func TestMergedWatchOpensTakeInflightSlots(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	gate := newBlockGate(0)
	timer := time.AfterFunc(200*time.Millisecond, gate.open)
	t.Cleanup(func() {
		timer.Stop()
		gate.open()
	})
	watches := namespaceWatches(release, map[string][]string{"a": {podEvent("a")}, "b": {podEvent("b")}})
	h := newHarnessOpt(t, collectionUpstream(
		steveHandler("a", "b"),
		func(w http.ResponseWriter, r *http.Request) {
			gate.wait(r.Context())
			watches(w, r)
		},
	), withFanout, func(cfg *Config) { cfg.FanoutMaxInflight = 1 })

	_, reader := startMergedWatch(t, h, podsPath+"?watch=true")
	if got, want := mergedEvents(t, reader, 2), []string{podEvent("a"), podEvent("b")}; !slices.Equal(got, want) {
		t.Errorf("events = %q, want %q", got, want)
	}
	if got := gate.highest.Load(); got != 1 {
		t.Errorf("upstream watch opens at the same time = %d, want 1", got)
	}
}

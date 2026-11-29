package filter

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// fetchOK returns a fetch func for cache.do that answers a fixed allowedSet,
// with no upstream call.
func fetchOK(name string) func() (allowedSet, *http.Response, error) {
	return func() (allowedSet, *http.Response, error) {
		return allowedSet{names: []string{name}}, nil, nil
	}
}

func TestCacheEvictsEarliestAtBound(t *testing.T) {
	t.Parallel()
	clock := newClock()
	c := newCache(time.Minute, 2, clock.Now)
	ctx := context.Background()

	if _, _, err := c.do(ctx, "a", fetchOK("a")); err != nil {
		t.Fatalf("do a: %v", err)
	}
	clock.advance(time.Second)
	if _, _, err := c.do(ctx, "b", fetchOK("b")); err != nil {
		t.Fatalf("do b: %v", err)
	}
	clock.advance(time.Second)
	if _, _, err := c.do(ctx, "c", fetchOK("c")); err != nil {
		t.Fatalf("do c: %v", err)
	}

	if _, ok := c.entries["a"]; ok {
		t.Error("the bound keeps entry a, want it evicted as the earliest")
	}
	if _, ok := c.entries["b"]; !ok {
		t.Error("the bound evicts entry b, want it kept")
	}
	if _, ok := c.entries["c"]; !ok {
		t.Error("the bound evicts entry c, want it kept")
	}
	if len(c.entries) != 2 {
		t.Errorf("entries = %d, want 2", len(c.entries))
	}
}

func TestCacheServesALiveEntryFromTheBoundSet(t *testing.T) {
	t.Parallel()
	clock := newClock()
	c := newCache(time.Minute, 2, clock.Now)
	ctx := context.Background()

	calls := 0
	fetchA := func() (allowedSet, *http.Response, error) {
		calls++
		return allowedSet{names: []string{"a"}}, nil, nil
	}
	if _, _, err := c.do(ctx, "a", fetchA); err != nil {
		t.Fatalf("do a: %v", err)
	}
	clock.advance(time.Second)
	if _, _, err := c.do(ctx, "b", fetchOK("b")); err != nil {
		t.Fatalf("do b: %v", err)
	}

	set, resp, err := c.do(ctx, "a", fetchA)
	if err != nil || resp != nil {
		t.Fatalf("do a again: resp=%v err=%v", resp, err)
	}
	if calls != 1 {
		t.Errorf("fetch calls for a = %d, want 1, the cache must serve the live entry", calls)
	}
	if len(set.names) != 1 || set.names[0] != "a" {
		t.Errorf("names = %v, want [a]", set.names)
	}
}

func TestLimiterWithinRateNotDelayed(t *testing.T) {
	t.Parallel()
	clock := newClock()
	l := newLimiter(defaultFetchRate, 2*defaultFetchRate, clock.Now)
	ctx := context.Background()

	for i := range 10 {
		if err := l.wait(ctx, fetchWaitCap); err != nil {
			t.Fatalf("wait %d: %v, want no delay inside the burst", i, err)
		}
	}
}

func TestFetchThrottledAnswers429(t *testing.T) {
	t.Parallel()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))

	h := newHarnessOpt(t, listUpstream(steveHandler("a"), namespaceListHandler), func(cfg *Config) {
		cfg.FetchRate = 0.001
		cfg.MeterProvider = provider
	})

	resp1, _ := h.do(t, h.request(t, http.MethodGet, listPath, nil, http.Header{"Authorization": []string{"Bearer caller-1"}}))
	if resp1.StatusCode != http.StatusOK {
		t.Fatalf("first status = %d, want 200", resp1.StatusCode)
	}

	resp2, body2 := h.do(t, h.request(t, http.MethodGet, listPath, nil, http.Header{"Authorization": []string{"Bearer caller-2"}}))
	if resp2.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("second status = %d, want 429", resp2.StatusCode)
	}
	var status statusBody
	if err := json.Unmarshal(body2, &status); err != nil {
		t.Fatalf("unmarshal status body: %v", err)
	}
	if status.Reason != reasonThrottled {
		t.Errorf("reason = %q, want %q", status.Reason, reasonThrottled)
	}
	if got := h.upstream.countPath(stevePath); got != 1 {
		t.Errorf("Steve requests = %d, want 1, the throttled fetch must skip the upstream call", got)
	}

	var data metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &data); err != nil {
		t.Fatalf("collect metrics: %v", err)
	}
	sum := findSum(t, data, "drover.filter.fetch.throttled")
	if len(sum.DataPoints) != 1 || sum.DataPoints[0].Value != 1 {
		t.Fatalf("fetch throttled data points = %+v, want one point with value 1", sum.DataPoints)
	}
	if limit, _ := sum.DataPoints[0].Attributes.Value(attribute.Key("limit")); limit.AsString() != limitShared {
		t.Errorf("limit attribute = %q, want %q", limit.AsString(), limitShared)
	}
}

// TestFetchThrottledPerCaller checks that the misses of one credential past
// the burst of the limit per caller answer 429, while a fetch of another
// credential still gets a token. A failed Steve answer is not cached, so
// each request of that credential is a miss.
func TestFetchThrottledPerCaller(t *testing.T) {
	t.Parallel()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))

	const attacker = "Bearer attacker"
	steve := func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == attacker {
			errorStatus(w, r)
			return
		}
		steveHandler("a")(w, r)
	}
	// A rate of 0.1 per second gives a burst of 1, and the next token is 10 s
	// away, above fetchWaitCap.
	h := newHarnessOpt(t, listUpstream(steve, namespaceListHandler), func(cfg *Config) {
		cfg.FetchRatePerCaller = 0.1
		cfg.MeterProvider = provider
	})
	attackerHeader := http.Header{"Authorization": []string{attacker}}

	resp, _ := h.do(t, h.request(t, http.MethodGet, listPath, nil, attackerHeader))
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("status = %d, want the 502 of the failed fetch inside the burst", resp.StatusCode)
	}

	resp, body := h.do(t, h.request(t, http.MethodGet, listPath, nil, attackerHeader))
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("status past the burst = %d, want 429", resp.StatusCode)
	}
	var status statusBody
	if err := json.Unmarshal(body, &status); err != nil {
		t.Fatalf("unmarshal status body: %v", err)
	}
	if want := serviceName + ": the fetch rate limit per caller has no free token"; status.Message != want {
		t.Errorf("message = %q, want %q", status.Message, want)
	}
	if got := h.upstream.countPath(stevePath); got != 1 {
		t.Errorf("Steve requests = %d, want 1, the throttled fetch must skip the upstream call", got)
	}

	resp, _ = h.do(t, h.request(t, http.MethodGet, listPath, nil, callerHeader()))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status of another credential = %d, want 200", resp.StatusCode)
	}

	var data metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &data); err != nil {
		t.Fatalf("collect metrics: %v", err)
	}
	sum := findSum(t, data, "drover.filter.fetch.throttled")
	if len(sum.DataPoints) != 1 || sum.DataPoints[0].Value != 1 {
		t.Fatalf("fetch throttled data points = %+v, want one point with value 1", sum.DataPoints)
	}
	if limit, _ := sum.DataPoints[0].Attributes.Value(attribute.Key("limit")); limit.AsString() != limitCaller {
		t.Errorf("limit attribute = %q, want %q", limit.AsString(), limitCaller)
	}
}

// clusterUpstream routes the list flow of a caller in any cluster, with the
// handlers of Steve and of the caller identity lookup.
func clusterUpstream(steve, identity http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		_, rest, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/k8s/clusters/"), "/")
		switch {
		case r.URL.Path == projectsPath:
			projectsHandler()(w, r)
		case rest == "v1/namespaces":
			steve(w, r)
		case rest == "apis/authentication.k8s.io/v1/selfsubjectreviews":
			identity(w, r)
		case r.Header.Get("Authorization") == serviceAuth:
			namespaceListHandler(w, r)
		default:
			http.Error(w, "forbidden", http.StatusForbidden)
		}
	}
}

// TestFetchLimitPerCallerIsSharedByTheTokensOfOneUser checks that two tokens
// of one user take one fetch limiter once a fetch resolved that user. The
// first fetch of each token takes a token of the limiter of that token,
// because the user is not known before it. A rate of 0.1 per second gives a
// burst of 1, and the next token is 10 s away, above fetchWaitCap. The list
// in the second cluster misses the cache.
func TestFetchLimitPerCallerIsSharedByTheTokensOfOneUser(t *testing.T) {
	t.Parallel()
	h := newHarnessOpt(t, clusterUpstream(steveHandler("a"), selfSubjectReviewHandler("u-shared")), func(cfg *Config) {
		cfg.FetchRatePerCaller = 0.1
	})
	first := http.Header{"Authorization": []string{"Bearer token-1"}}
	second := http.Header{"Authorization": []string{"Bearer token-2"}}
	for _, header := range []http.Header{first, second} {
		resp, _ := h.do(t, h.request(t, http.MethodGet, listPath, nil, header))
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status of the first fetch = %d, want 200", resp.StatusCode)
		}
	}
	h.clock.advance(10 * time.Second)

	const otherList = "/k8s/clusters/c-2/api/v1/namespaces"
	resp, _ := h.do(t, h.request(t, http.MethodGet, otherList, nil, first))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status of the first token = %d, want 200", resp.StatusCode)
	}
	resp, body := h.do(t, h.request(t, http.MethodGet, otherList, nil, second))
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("status of the second token = %d, want 429, because the limiter of the user has no token", resp.StatusCode)
	}
	var status statusBody
	if err := json.Unmarshal(body, &status); err != nil {
		t.Fatalf("unmarshal status body: %v", err)
	}
	if want := serviceName + ": the fetch rate limit per caller has no free token"; status.Message != want {
		t.Errorf("message = %q, want %q", status.Message, want)
	}
}

// TestAllowedSetCachesADeniedFetchForOneTTL checks that a 401 or a 403 of
// Steve costs one fetch per cache TTL, and that the caller gets the native
// 403 on each request.
func TestAllowedSetCachesADeniedFetchForOneTTL(t *testing.T) {
	t.Parallel()
	for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			t.Parallel()
			h := newHarness(t, listUpstream(func(w http.ResponseWriter, r *http.Request) {
				http.Error(w, http.StatusText(status), status)
			}, namespaceListHandler))

			for i := range 3 {
				resp, body := h.do(t, h.request(t, http.MethodGet, listPath, nil, callerHeader()))
				if resp.StatusCode != http.StatusForbidden || string(body) != "forbidden\n" {
					t.Fatalf("request %d = %d %q, want the native 403", i, resp.StatusCode, body)
				}
			}
			if got := h.upstream.countPath(stevePath); got != 1 {
				t.Fatalf("Steve requests = %d, want 1 inside one cache TTL", got)
			}

			h.clock.advance(defaultCacheTTL)
			resp, _ := h.do(t, h.request(t, http.MethodGet, listPath, nil, callerHeader()))
			if resp.StatusCode != http.StatusForbidden {
				t.Fatalf("status after the TTL = %d, want the native 403", resp.StatusCode)
			}
			if got := h.upstream.countPath(stevePath); got != 2 {
				t.Errorf("Steve requests = %d, want 2 after the TTL", got)
			}
		})
	}
}

// TestAllowedSetFetchCompletesAfterTheCallerCancels checks that a caller that
// ends its request during the fetch gets its context error at once, and that
// the fetch runs on and fills the cache for the next request.
func TestAllowedSetFetchCompletesAfterTheCallerCancels(t *testing.T) {
	t.Parallel()
	arrived := make(chan struct{}, 1)
	release := make(chan struct{})
	h := newHarness(t, listUpstream(func(w http.ResponseWriter, r *http.Request) {
		arrived <- struct{}{}
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		steveHandler("a")(w, r)
	}, namespaceListHandler))

	ctx, cancel := context.WithCancel(context.Background())
	errs := make(chan error, 1)
	go func() {
		_, _, err := h.svc.allowed(ctx, "c-1", callerHeader())
		errs <- err
	}()
	<-arrived
	cancel()
	if err := <-errs; !errors.Is(err, context.Canceled) {
		t.Fatalf("allowed = %v, want context.Canceled", err)
	}
	close(release)

	set, denied, err := h.svc.allowed(context.Background(), "c-1", callerHeader())
	if denied != nil || err != nil {
		t.Fatalf("allowed: denied=%v err=%v", denied, err)
	}
	if !slices.Equal(set.names, []string{"a"}) {
		t.Errorf("names = %v, want [a]", set.names)
	}
	if got := h.upstream.countPath(stevePath); got != 1 {
		t.Errorf("Steve requests = %d, want 1, the fetch of the canceled caller must fill the cache", got)
	}
}

// TestAllowedSetFetchesRunUpToTheParallelLimit checks that the fetches of
// more callers than maxParallelFetches do not reach Steve at the same time,
// and that each fetch completes once a slot is free.
func TestAllowedSetFetchesRunUpToTheParallelLimit(t *testing.T) {
	t.Parallel()
	const callers = maxParallelFetches + 4
	var mu sync.Mutex
	running, peak := 0, 0
	arrived := make(chan struct{}, callers)
	release := make(chan struct{})
	h := newHarness(t, listUpstream(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		running++
		peak = max(peak, running)
		mu.Unlock()
		arrived <- struct{}{}
		<-release
		mu.Lock()
		running--
		mu.Unlock()
		steveHandler("a")(w, r)
	}, namespaceListHandler))

	statuses := make(chan int, callers)
	for i := range callers {
		request := h.request(t, http.MethodGet, listPath, nil, http.Header{"Authorization": []string{fmt.Sprintf("Bearer caller-%d", i)}})
		go func() {
			resp, err := h.proxy.Client().Do(request)
			if err != nil {
				t.Errorf("do request: %v", err)
				statuses <- 0
				return
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			statuses <- resp.StatusCode
		}()
	}
	for range maxParallelFetches {
		<-arrived
	}
	select {
	case <-arrived:
		t.Errorf("a fetch reached Steve while %d fetches ran", maxParallelFetches)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)

	for range callers {
		if status := <-statuses; status != http.StatusOK {
			t.Errorf("status = %d, want 200", status)
		}
	}
	if peak > maxParallelFetches {
		t.Errorf("fetches at the same time = %d, want at most %d", peak, maxParallelFetches)
	}
}

// TestAllowedSetFetchAnswers429WithoutAFreeSlot checks that a fetch that does
// not get a slot inside the wait answers 429, without a request to Steve, and
// that the throttle metric has the limit parallel.
func TestAllowedSetFetchAnswers429WithoutAFreeSlot(t *testing.T) {
	t.Parallel()
	reader := sdkmetric.NewManualReader()
	h := newHarnessOpt(t, listUpstream(steveHandler("a"), namespaceListHandler), recordingMeter(reader))
	h.svc.fetchSlotWait = time.Millisecond
	for range maxParallelFetches {
		h.svc.fetchSlots.global <- struct{}{}
	}

	_, denied, err := h.svc.allowed(context.Background(), "c-1", callerHeader())
	if err != nil {
		t.Fatalf("allowed: %v", err)
	}
	if denied == nil || denied.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("answer = %v, want 429", denied)
	}
	var status statusBody
	if err := json.NewDecoder(denied.Body).Decode(&status); err != nil {
		t.Fatalf("decode the status: %v", err)
	}
	if want := fmt.Sprintf("%s: the parallel fetches of the allowed set are at the limit of %d, or of %d per caller", serviceName, maxParallelFetches, maxParallelFetchesPerCaller); status.Message != want {
		t.Errorf("message = %q, want %q", status.Message, want)
	}
	if got := h.upstream.countPath(stevePath); got != 0 {
		t.Errorf("Steve requests = %d, want 0", got)
	}

	var data metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &data); err != nil {
		t.Fatalf("collect metrics: %v", err)
	}
	sum := findSum(t, data, "drover.filter.fetch.throttled")
	if len(sum.DataPoints) != 1 || sum.DataPoints[0].Value != 1 {
		t.Fatalf("fetch throttled data points = %+v, want one point with value 1", sum.DataPoints)
	}
	if limit, _ := sum.DataPoints[0].Attributes.Value(attribute.Key("limit")); limit.AsString() != limitParallel {
		t.Errorf("limit attribute = %q, want %q", limit.AsString(), limitParallel)
	}
}

// TestAllowedNamespaceForgetsTheLastSetAfterADenial checks that the event
// filter does not fall back to the set from before a 403 of the fetch when a
// later fetch is throttled. A shared rate of 0.04 per second gives a burst of
// 1. One cache TTL later, the next token is 10 s away, above fetchWaitCap.
func TestAllowedNamespaceForgetsTheLastSetAfterADenial(t *testing.T) {
	t.Parallel()
	h := newHarnessOpt(t, listUpstream(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "forbidden", http.StatusForbidden)
	}, namespaceListHandler), func(cfg *Config) { cfg.FetchRate = 0.04 })
	ctx := context.Background()
	last := &lastSet{set: allowedSet{names: []string{"a"}, fetched: h.clock.Now()}}

	if h.svc.allowedNamespace(ctx, "c-1", callerHeader(), last, "a", "", "") {
		t.Fatal("allowedNamespace = true after a 403 of the fetch, want false")
	}
	if names := last.load().names; len(names) != 0 {
		t.Errorf("last names = %v after a 403 of the fetch, want none", names)
	}
	h.clock.advance(defaultCacheTTL)
	if h.svc.allowedNamespace(ctx, "c-1", callerHeader(), last, "a", "", "") {
		t.Error("allowedNamespace = true on a 429 after a 403, want false")
	}
	if got := h.upstream.countPath(stevePath); got != 1 {
		t.Errorf("Steve requests = %d, want 1, the second fetch is throttled", got)
	}
}

func TestItemProject(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name       string
		label      string
		annotation string
		want       string
	}{
		{"label and annotation agree", "p-1", "c-1:p-1", "p-1"},
		{"the annotation has another project", "p-1", "c-1:p-2", ""},
		{"the annotation has another cluster", "p-1", "c-2:p-1", ""},
		{"the annotation has no cluster", "p-1", "p-1", ""},
		{"no annotation", "p-1", "", ""},
		{"no label", "", "c-1:p-1", ""},
		{"an empty project", "", "c-1:", ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			if got := itemProject("c-1", test.label, test.annotation); got != test.want {
				t.Errorf("itemProject = %q, want %q", got, test.want)
			}
		})
	}
}

// TestOneUserTakesAtMostItsPartOfTheFetchSlots checks that the fetches of
// the tokens of one user take at most maxParallelFetchesPerCaller slots, also
// on the first fetch of each token, and that another user then gets a slot.
func TestOneUserTakesAtMostItsPartOfTheFetchSlots(t *testing.T) {
	t.Parallel()
	const tokens = 4
	arrived := make(chan string, tokens+1)
	release := make(chan struct{})
	steve := func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		arrived <- auth
		if strings.HasPrefix(auth, "Bearer busy-") {
			<-release
		}
		steveHandler("a")(w, r)
	}
	identity := func(w http.ResponseWriter, r *http.Request) {
		user := "u-other"
		if strings.HasPrefix(r.Header.Get("Authorization"), "Bearer busy-") {
			user = "u-busy"
		}
		selfSubjectReviewHandler(user)(w, r)
	}
	h := newHarness(t, listUpstreamFull(steve, projectsHandler(), identity, namespaceListHandler))

	errs := make(chan error, tokens)
	for i := range tokens {
		header := http.Header{"Authorization": []string{fmt.Sprintf("Bearer busy-%d", i)}}
		go func() {
			_, _, err := h.svc.allowed(context.Background(), "c-1", header)
			errs <- err
		}()
	}
	for range maxParallelFetchesPerCaller {
		<-arrived
	}
	if _, denied, err := h.svc.allowed(context.Background(), "c-1", http.Header{"Authorization": []string{"Bearer other"}}); denied != nil || err != nil {
		t.Fatalf("allowed of another user: denied=%v err=%v", denied, err)
	}
	if got := <-arrived; got != "Bearer other" {
		t.Errorf("Steve request = %q, want the request of the other user", got)
	}
	select {
	case got := <-arrived:
		t.Errorf("Steve got %q while the user had %d fetches open, want at most %d", got, maxParallelFetchesPerCaller, maxParallelFetchesPerCaller)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	for range tokens {
		if err := <-errs; err != nil {
			t.Errorf("allowed: %v", err)
		}
	}
}

// TestAllowedSetFetchGivesItsRateTokensBackWithoutASlot checks that a fetch
// that does not get a slot gives back the tokens of the limit of the caller
// and of the shared limit. Rates of 0.1 per second give a burst of 1, and the
// next token is 10 s away.
func TestAllowedSetFetchGivesItsRateTokensBackWithoutASlot(t *testing.T) {
	t.Parallel()
	h := newHarnessOpt(t, listUpstream(steveHandler("a"), namespaceListHandler), func(cfg *Config) {
		cfg.FetchRate = 0.1
		cfg.FetchRatePerCaller = 0.1
	})
	h.svc.fetchSlotWait = time.Millisecond
	for range maxParallelFetches {
		h.svc.fetchSlots.global <- struct{}{}
	}
	_, denied, err := h.svc.allowed(context.Background(), "c-1", callerHeader())
	if err != nil || denied == nil || denied.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("allowed without a slot: denied=%v err=%v, want 429", denied, err)
	}
	for range maxParallelFetches {
		<-h.svc.fetchSlots.global
	}

	set, denied, err := h.svc.allowed(context.Background(), "c-1", callerHeader())
	if denied != nil || err != nil {
		t.Fatalf("allowed with a free slot: denied=%v err=%v, want the set, because the first fetch gave its tokens back", denied, err)
	}
	if !slices.Equal(set.names, []string{"a"}) {
		t.Errorf("names = %v, want [a]", set.names)
	}
}

// TestNewTokensOfOneServiceAccountShareTheFetchSlotsOfItsSubject checks that
// the first fetches of new tokens of one ServiceAccount take at most
// maxParallelFetchesPerCaller slots together. A tenant can request new tokens
// of a ServiceAccount without a limit. The filter therefore takes the subject
// in the payload of each token as the caller before the first fetch.
func TestNewTokensOfOneServiceAccountShareTheFetchSlotsOfItsSubject(t *testing.T) {
	t.Parallel()
	const tokens = 4
	arrived := make(chan struct{}, tokens)
	release := make(chan struct{})
	rules := rulesReviewHandler()
	h := newHarness(t, rulesUpstream(func(w http.ResponseWriter, r *http.Request) {
		arrived <- struct{}{}
		<-release
		rules(w, r)
	}, namespaceListHandler))

	errs := make(chan error, tokens)
	for i := range tokens {
		header := http.Header{"Authorization": []string{"Bearer " + fakeJWT(fmt.Sprintf(`{"sub":%q,"jti":"%d"}`, serviceAccountSubjectValue, i))}}
		go func() {
			_, _, err := h.svc.allowed(context.Background(), "c-1", header)
			errs <- err
		}()
	}
	for range maxParallelFetchesPerCaller {
		<-arrived
	}
	select {
	case <-arrived:
		t.Errorf("a rules review started while the ServiceAccount had %d fetches open, want at most %d",
			maxParallelFetchesPerCaller, maxParallelFetchesPerCaller)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	for range tokens {
		if err := <-errs; err != nil {
			t.Errorf("allowed: %v", err)
		}
	}
}

// TestAllowedSetFetchEndsAtTheDeadlineOfTheCaller checks that a fetch that
// Steve does not answer ends at the deadline of the caller that starts it,
// for example the budget of the deciding re-read of a merged watch, and not
// at steveTimeout. A cancel of the caller without a deadline does not end the
// fetch. The deadline leaves time for the lookup of the user and for the
// start of the Steve request on a loaded test machine.
func TestAllowedSetFetchEndsAtTheDeadlineOfTheCaller(t *testing.T) {
	t.Parallel()
	ended := make(chan struct{})
	h := newHarness(t, listUpstream(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
		close(ended)
	}, namespaceListHandler))

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, _, err := h.svc.allowed(ctx, "c-1", callerHeader()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("allowed = %v, want the deadline of the caller", err)
	}
	select {
	case <-ended:
	case <-time.After(5 * time.Second):
		t.Fatal("the Steve request stayed open after the deadline of the caller")
	}
}

// TestAllowedSetFetchReadsTheUserOfABoundCredentialAfterTheFetch checks that
// the fetch of a credential with a bind to its user sends the Steve request
// before the lookup of the user. A slow lookup then cannot make the fetch miss
// the deadline of the deciding re-read of a merged watch. The first fetch of a
// credential reads the user first, because its fetch slots need the user.
func TestAllowedSetFetchReadsTheUserOfABoundCredentialAfterTheFetch(t *testing.T) {
	t.Parallel()
	h := newHarness(t, listUpstream(steveHandler("a"), namespaceListHandler))

	if _, denied, err := h.svc.allowed(context.Background(), "c-1", callerHeader()); denied != nil || err != nil {
		t.Fatalf("first fetch: denied=%v err=%v, want the set", denied, err)
	}
	first := len(h.upstream.all())
	h.clock.advance(time.Minute)
	set, denied, err := h.svc.allowed(context.Background(), "c-1", callerHeader())
	if denied != nil || err != nil {
		t.Fatalf("second fetch: denied=%v err=%v, want the set", denied, err)
	}
	if set.user == "" {
		t.Error("the set of the second fetch has no user, want the user of the lookup after the fetch")
	}

	paths := make([]string, 0, first+4)
	for _, request := range h.upstream.all() {
		paths = append(paths, request.path)
	}
	if paths[0] != selfSubjectReviewPath {
		t.Errorf("paths of the first fetch = %v, want the lookup of the user first", paths[:first])
	}
	second := paths[first:]
	if len(second) == 0 || second[0] != stevePath || second[len(second)-1] != selfSubjectReviewPath {
		t.Errorf("paths of the second fetch = %v, want the Steve request first and the lookup of the user last", second)
	}
}

// TestReReadWithoutASlotGivesNoSharedTokenBack checks that a re-read of an
// open watch, which skips the shared fetch limit, does not add a token to that
// limit when it does not get a fetch slot. A shared rate of 0.1 per second
// gives a burst of 1, which the first fetch takes.
func TestReReadWithoutASlotGivesNoSharedTokenBack(t *testing.T) {
	t.Parallel()
	h := newHarnessOpt(t, listUpstream(steveHandler("a"), namespaceListHandler), func(cfg *Config) { cfg.FetchRate = 0.1 })
	h.svc.fetchSlotWait = time.Millisecond
	ctx := context.Background()
	if _, denied, err := h.svc.allowed(ctx, "c-1", http.Header{"Authorization": []string{"Bearer first"}}); denied != nil || err != nil {
		t.Fatalf("first fetch: denied=%v err=%v", denied, err)
	}

	for range maxParallelFetches {
		h.svc.fetchSlots.global <- struct{}{}
	}
	_, denied, err := h.svc.allowed(withoutSharedFetchLimit(ctx), "c-1", http.Header{"Authorization": []string{"Bearer reread"}})
	if err != nil || denied == nil || denied.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("re-read without a slot: denied=%v err=%v, want 429", denied, err)
	}
	for range maxParallelFetches {
		<-h.svc.fetchSlots.global
	}

	set, denied, err := h.svc.allowed(ctx, "c-1", http.Header{"Authorization": []string{"Bearer third"}})
	if err != nil || denied == nil || denied.StatusCode != http.StatusTooManyRequests || set.throttled != limitShared {
		t.Errorf("fetch after the re-read: throttled=%q denied=%v err=%v, want the 429 of the empty shared limit", set.throttled, denied, err)
	}
}

// TestCallerLimitersStayBounded checks that more callers than the cache bound
// leave that count of limiters per caller, and that the limiter with the
// oldest refill goes first. Each fetch resolves the user of its token, so the
// limiter of each caller is the limiter of its user.
func TestCallerLimitersStayBounded(t *testing.T) {
	t.Parallel()
	h := newHarnessOpt(t, listUpstream(steveHandler("a"), namespaceListHandler), func(cfg *Config) {
		cfg.MaxCacheEntries = 2
	})

	for i := range 5 {
		header := http.Header{"Authorization": []string{fmt.Sprintf("Bearer caller-%d", i)}}
		resp, _ := h.do(t, h.request(t, http.MethodGet, listPath, nil, header))
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("request %d status = %d, want 200", i, resp.StatusCode)
		}
		h.clock.advance(time.Second)
	}

	h.svc.callers.mu.Lock()
	defer h.svc.callers.mu.Unlock()
	if got := len(h.svc.callers.limiters); got != 2 {
		t.Errorf("limiters = %d, want 2", got)
	}
	for _, i := range []int{3, 4} {
		if _, ok := h.svc.callers.limiters[hashKey(fmt.Sprintf("user\nu-caller-%d", i))]; !ok {
			t.Errorf("the limiter of caller-%d is evicted, want the two newest kept", i)
		}
	}
	if got := len(h.svc.callers.users); got != 5 {
		t.Errorf("bound credentials = %d, want 5, the binds have a bound of their own", got)
	}
}

// TestFetchLimitOfAUserHoldsForMoreTokensThanTheCacheBound checks that the
// tokens of one user share the limiter of that user also when they are more
// than the bound of the cache. A rate of 0.1 per second gives a burst of 1,
// which the first fetch of the first token takes.
func TestFetchLimitOfAUserHoldsForMoreTokensThanTheCacheBound(t *testing.T) {
	t.Parallel()
	h := newHarnessOpt(t, clusterUpstream(steveHandler("a"), selfSubjectReviewHandler("u-shared")), func(cfg *Config) {
		cfg.FetchRatePerCaller = 0.1
		cfg.MaxCacheEntries = 2
	})
	var tokens []http.Header
	for i := range 3 {
		tokens = append(tokens, http.Header{"Authorization": []string{fmt.Sprintf("Bearer token-%d", i)}})
	}
	for _, header := range tokens {
		h.clock.advance(time.Millisecond)
		resp, _ := h.do(t, h.request(t, http.MethodGet, listPath, nil, header))
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status of the first fetch = %d, want 200", resp.StatusCode)
		}
	}
	for cluster := 2; cluster <= 4; cluster++ {
		for i, header := range tokens {
			h.clock.advance(time.Millisecond)
			resp, _ := h.do(t, h.request(t, http.MethodGet, fmt.Sprintf("/k8s/clusters/c-%d/api/v1/namespaces", cluster), nil, header))
			if resp.StatusCode != http.StatusTooManyRequests {
				t.Errorf("status of token-%d in c-%d = %d, want 429 from the empty limiter of the user", i, cluster, resp.StatusCode)
			}
		}
	}
}

// TestCallerLimitersEvictTheBindWithTheOldestUse checks that a bind that a
// fetch used stays, and that the bind with the oldest use goes at the bound.
func TestCallerLimitersEvictTheBindWithTheOldestUse(t *testing.T) {
	t.Parallel()
	clock := newClock()
	c := newCallerLimiters(1, 2, 10, 2, clock.Now)
	c.bind("a", "user-a")
	clock.advance(time.Second)
	c.bind("b", "user-b")
	clock.advance(time.Second)
	c.get("a")
	clock.advance(time.Second)
	c.bind("c", "user-c")

	if _, ok := c.users["a"]; !ok {
		t.Error("the bind of a is evicted, want it kept, because a fetch used it last")
	}
	if _, ok := c.users["b"]; ok {
		t.Error("the bind of b is kept, want it evicted as the bind with the oldest use")
	}
	if _, ok := c.users["c"]; !ok {
		t.Error("the bind of c is evicted, want it kept")
	}
}

func TestConfigDefaults(t *testing.T) {
	t.Parallel()
	tokenFile := filepath.Join(t.TempDir(), "token")
	writeToken(t, tokenFile, "service")
	up := newUpstream(t, namespaceListHandler)
	target, err := url.Parse(up.server.URL)
	if err != nil {
		t.Fatalf("parse upstream URL: %v", err)
	}
	svc, err := New(Config{Upstream: target, TokenFile: tokenFile})
	if err != nil {
		t.Fatalf("new handler: %v", err)
	}

	if svc.cache.maxEntries != defaultMaxCacheEntries {
		t.Errorf("max cache entries = %d, want %d", svc.cache.maxEntries, defaultMaxCacheEntries)
	}
	if svc.limiter.rate != defaultFetchRate {
		t.Errorf("fetch rate = %v, want %v", svc.limiter.rate, defaultFetchRate)
	}
	if want := 2 * float64(defaultFetchRate); svc.limiter.burst != want {
		t.Errorf("fetch burst = %v, want %v", svc.limiter.burst, want)
	}
	if svc.callers.rate != defaultFetchRatePerCaller {
		t.Errorf("fetch rate per caller = %v, want %v", svc.callers.rate, defaultFetchRatePerCaller)
	}
	if want := 2 * float64(defaultFetchRatePerCaller); svc.callers.burst != want {
		t.Errorf("fetch burst per caller = %v, want %v", svc.callers.burst, want)
	}
	if svc.callers.maxEntries != defaultMaxCacheEntries {
		t.Errorf("max caller limiters = %d, want %d", svc.callers.maxEntries, defaultMaxCacheEntries)
	}
}

func TestFetchAllowedResolvesCallerName(t *testing.T) {
	t.Parallel()
	h := newHarness(t, listUpstreamFull(steveHandler("a"), projectsHandler(),
		selfSubjectReviewHandler("u-alice"), namespaceListHandler))

	set, denied, err := h.svc.allowed(context.Background(), "c-1", callerHeader())
	if denied != nil || err != nil {
		t.Fatalf("allowed: denied=%v err=%v", denied, err)
	}
	if set.user != "u-alice" {
		t.Errorf("user = %q, want u-alice", set.user)
	}
}

func TestFetchAllowedKeepsUserEmptyOnIdentityForbidden(t *testing.T) {
	t.Parallel()
	h := newHarness(t, listUpstreamFull(steveHandler("a"), projectsHandler(),
		func(w http.ResponseWriter, r *http.Request) { http.Error(w, "forbidden", http.StatusForbidden) },
		namespaceListHandler))

	set, denied, err := h.svc.allowed(context.Background(), "c-1", callerHeader())
	if denied != nil || err != nil {
		t.Fatalf("allowed: denied=%v err=%v", denied, err)
	}
	if set.user != "" {
		t.Errorf("user = %q, want empty on a 403 identity answer", set.user)
	}
	if len(set.names) != 1 || set.names[0] != "a" {
		t.Errorf("names = %v, want [a], the allowed set must stay correct", set.names)
	}
}

func TestFetchAllowedKeepsUserEmptyOnIdentityNotFound(t *testing.T) {
	t.Parallel()
	h := newHarness(t, listUpstreamFull(steveHandler("a"), projectsHandler(),
		func(w http.ResponseWriter, r *http.Request) { http.Error(w, "not found", http.StatusNotFound) },
		namespaceListHandler))

	set, denied, err := h.svc.allowed(context.Background(), "c-1", callerHeader())
	if denied != nil || err != nil {
		t.Fatalf("allowed: denied=%v err=%v", denied, err)
	}
	if set.user != "" {
		t.Errorf("user = %q, want empty on a 404 identity answer, as a cluster below 1.28 gives", set.user)
	}
}

func TestFetchAllowedKeepsUserEmptyOnMalformedIdentityBody(t *testing.T) {
	t.Parallel()
	h := newHarness(t, listUpstreamFull(steveHandler("a"), projectsHandler(),
		func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"status": tomato}`)
		},
		namespaceListHandler))

	set, denied, err := h.svc.allowed(context.Background(), "c-1", callerHeader())
	if denied != nil || err != nil {
		t.Fatalf("allowed: denied=%v err=%v", denied, err)
	}
	if set.user != "" {
		t.Errorf("user = %q, want empty on a body that does not parse", set.user)
	}
}

func TestCredentialKey(t *testing.T) {
	t.Parallel()
	basic := base64.URLEncoding.EncodeToString([]byte("token-a:secret"))
	tests := []struct {
		name   string
		header http.Header
		want   string
	}{
		{
			name:   "bearer",
			header: http.Header{"Authorization": []string{"Bearer x"}},
			want:   "token\nx",
		},
		{
			name:   "bearer ignores a cookie",
			header: http.Header{"Authorization": []string{"Bearer x"}, "Cookie": []string{"R_SESS=a"}},
			want:   "token\nx",
		},
		{
			name:   "bearer in lower case",
			header: http.Header{"Authorization": []string{"bearer x"}},
			want:   "token\nx",
		},
		{
			name:   "bearer in upper case with spaces around the token",
			header: http.Header{"Authorization": []string{" BEARER   x  "}},
			want:   "token\nx",
		},
		{
			name:   "basic in URL base64",
			header: http.Header{"Authorization": []string{"Basic " + basic}},
			want:   "token\ntoken-a:secret",
		},
		{
			name:   "basic in lower case",
			header: http.Header{"Authorization": []string{"basic  " + basic}},
			want:   "token\ntoken-a:secret",
		},
		{
			name:   "basic that does not decode",
			header: http.Header{"Authorization": []string{"Basic !"}, "Cookie": []string{"R_SESS=a"}},
			want:   noCredential,
		},
		{
			name:   "a tab after the scheme",
			header: http.Header{"Authorization": []string{"Bearer\tx"}},
			want:   noCredential,
		},
		{
			name:   "another scheme reads no cookie",
			header: http.Header{"Authorization": []string{"Token x"}, "Cookie": []string{"R_SESS=a"}},
			want:   noCredential,
		},
		{
			name:   "a bearer without a token",
			header: http.Header{"Authorization": []string{"Bearer"}},
			want:   noCredential,
		},
		{
			name:   "session cookie",
			header: http.Header{"Cookie": []string{"R_SESS=a"}},
			want:   "token\na",
		},
		{
			name:   "session cookie ignores another cookie on the same line",
			header: http.Header{"Cookie": []string{"CSRF=x; R_SESS=a"}},
			want:   "token\na",
		},
		{
			name:   "session cookie on a second Cookie line",
			header: http.Header{"Cookie": []string{"CSRF=x", "R_SESS=a"}},
			want:   "token\na",
		},
		{
			name:   "bearer ignores a second value",
			header: http.Header{"Authorization": []string{"Bearer x", "Bearer y"}},
			want:   "token\nx",
		},
		{
			name:   "session cookie ignores a second session cookie",
			header: http.Header{"Cookie": []string{"R_SESS=a; R_SESS=b"}},
			want:   "token\na",
		},
		{
			name:   "session cookie ignores a session cookie on a second Cookie line",
			header: http.Header{"Cookie": []string{"R_SESS=a", "R_SESS=b"}},
			want:   "token\na",
		},
		{
			name:   "empty authorization reads the session cookie",
			header: http.Header{"Authorization": []string{""}, "Cookie": []string{"R_SESS=a"}},
			want:   "token\na",
		},
		{
			name:   "blank authorization reads the session cookie",
			header: http.Header{"Authorization": []string{"  "}, "Cookie": []string{"R_SESS=a"}},
			want:   "token\na",
		},
		{
			name:   "empty authorization and no cookie",
			header: http.Header{"Authorization": []string{""}},
			want:   noCredential,
		},
		{
			name:   "no session cookie",
			header: http.Header{"Cookie": []string{"CSRF=x"}},
			want:   noCredential,
		},
		{
			name:   "no credential",
			header: http.Header{},
			want:   noCredential,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			if got := credentialKey(test.header); got != test.want {
				t.Errorf("credentialKey(%v) = %q, want %q", test.header, got, test.want)
			}
		})
	}
}

// TestAllowedSetCacheKeyIgnoresCookieWithAuthorization checks that two
// requests with the same Authorization, and a different Cookie, share one
// allowed set fetch.
func TestAllowedSetCacheKeyIgnoresCookieWithAuthorization(t *testing.T) {
	t.Parallel()
	h := newHarness(t, listUpstream(steveHandler("a"), namespaceListHandler))

	header1 := callerHeader()
	header1.Set("Cookie", "CSRF=1")
	resp1, _ := h.do(t, h.request(t, http.MethodGet, listPath, nil, header1))
	if resp1.StatusCode != http.StatusOK {
		t.Fatalf("first status = %d, want 200", resp1.StatusCode)
	}

	header2 := callerHeader()
	header2.Set("Cookie", "CSRF=2")
	resp2, _ := h.do(t, h.request(t, http.MethodGet, listPath, nil, header2))
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("second status = %d, want 200", resp2.StatusCode)
	}

	if got := h.upstream.countPath(stevePath); got != 1 {
		t.Errorf("allowed set requests = %d, want 1", got)
	}
}

// TestAllowedSetCacheKeySeparatesSessionCookies checks that two callers with
// no Authorization, and a different R_SESS cookie, get two allowed set
// fetches.
func TestAllowedSetCacheKeySeparatesSessionCookies(t *testing.T) {
	t.Parallel()
	h := newHarness(t, listUpstream(steveHandler("a"), namespaceListHandler))

	resp1, _ := h.do(t, h.request(t, http.MethodGet, listPath, nil, http.Header{"Cookie": []string{"R_SESS=alice"}}))
	if resp1.StatusCode != http.StatusOK {
		t.Fatalf("first status = %d, want 200", resp1.StatusCode)
	}
	resp2, _ := h.do(t, h.request(t, http.MethodGet, listPath, nil, http.Header{"Cookie": []string{"R_SESS=bob"}}))
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("second status = %d, want 200", resp2.StatusCode)
	}

	if got := h.upstream.countPath(stevePath); got != 2 {
		t.Errorf("allowed set requests = %d, want 2", got)
	}
}

// TestAllowedSetCacheKeyIgnoresNonSessionCookie checks that two callers with
// the same R_SESS, and a different other cookie, share one allowed set
// fetch.
func TestAllowedSetCacheKeyIgnoresNonSessionCookie(t *testing.T) {
	t.Parallel()
	h := newHarness(t, listUpstream(steveHandler("a"), namespaceListHandler))

	resp1, _ := h.do(t, h.request(t, http.MethodGet, listPath, nil, http.Header{"Cookie": []string{"R_SESS=x; CSRF=x"}}))
	if resp1.StatusCode != http.StatusOK {
		t.Fatalf("first status = %d, want 200", resp1.StatusCode)
	}
	resp2, _ := h.do(t, h.request(t, http.MethodGet, listPath, nil, http.Header{"Cookie": []string{"R_SESS=x; CSRF=y"}}))
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("second status = %d, want 200", resp2.StatusCode)
	}

	if got := h.upstream.countPath(stevePath); got != 1 {
		t.Errorf("allowed set requests = %d, want 1", got)
	}
}

// TestAllowedSetCacheKeyReadsSecondCookieLine checks that an R_SESS cookie on
// the second Cookie header line is part of the cache key, and that the Steve
// request carries every Cookie line of the caller, joined with "; ".
func TestAllowedSetCacheKeyReadsSecondCookieLine(t *testing.T) {
	t.Parallel()
	h := newHarness(t, listUpstream(steveHandler("a"), namespaceListHandler))

	header1 := http.Header{}
	header1.Add("Cookie", "CSRF=abc")
	header1.Add("Cookie", "R_SESS=alice")
	resp1, _ := h.do(t, h.request(t, http.MethodGet, listPath, nil, header1))
	if resp1.StatusCode != http.StatusOK {
		t.Fatalf("first status = %d, want 200", resp1.StatusCode)
	}

	var steve recorded
	for _, request := range h.upstream.all() {
		if request.path == stevePath {
			steve = request
			break
		}
	}
	if want := "CSRF=abc; R_SESS=alice"; steve.header.Get("Cookie") != want {
		t.Errorf("Steve Cookie = %q, want %q", steve.header.Get("Cookie"), want)
	}

	header2 := http.Header{}
	header2.Add("Cookie", "CSRF=abc")
	header2.Add("Cookie", "R_SESS=bob")
	resp2, _ := h.do(t, h.request(t, http.MethodGet, listPath, nil, header2))
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("second status = %d, want 200", resp2.StatusCode)
	}

	if got := h.upstream.countPath(stevePath); got != 2 {
		t.Errorf("allowed set requests = %d, want 2, the R_SESS of the second line must be part of the key", got)
	}
}

// TestAllowedSetCacheKeyIgnoresSecondSessionCookie checks that list requests
// with one first R_SESS cookie, and a second R_SESS cookie that changes per
// request, share one allowed set fetch.
func TestAllowedSetCacheKeyIgnoresSecondSessionCookie(t *testing.T) {
	t.Parallel()
	h := newHarness(t, listUpstream(steveHandler("a"), namespaceListHandler))

	for i := range 5 {
		header := http.Header{"Cookie": []string{fmt.Sprintf("R_SESS=alice; R_SESS=random-%d", i)}}
		resp, _ := h.do(t, h.request(t, http.MethodGet, listPath, nil, header))
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("request %d status = %d, want 200", i, resp.StatusCode)
		}
	}

	if got := h.upstream.countPath(stevePath); got != 1 {
		t.Errorf("allowed set requests = %d, want 1", got)
	}
}

// TestAllowedSetCacheKeyIgnoresSecondAuthorization checks that list requests
// with one first Authorization value, and a second value that changes per
// request, share one allowed set fetch, and that the fetch sends the first
// value only.
func TestAllowedSetCacheKeyIgnoresSecondAuthorization(t *testing.T) {
	t.Parallel()
	h := newHarness(t, listUpstream(steveHandler("a"), namespaceListHandler))

	for i := range 5 {
		header := http.Header{"Authorization": []string{callerToken, fmt.Sprintf("Bearer random-%d", i)}}
		resp, _ := h.do(t, h.request(t, http.MethodGet, listPath, nil, header))
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("request %d status = %d, want 200", i, resp.StatusCode)
		}
	}

	if got := h.upstream.countPath(stevePath); got != 1 {
		t.Errorf("allowed set requests = %d, want 1", got)
	}
	for _, request := range h.upstream.all() {
		if request.path == stevePath && !slices.Equal(request.header.Values("Authorization"), []string{callerToken}) {
			t.Errorf("Steve Authorization = %q, want only %q", request.header.Values("Authorization"), callerToken)
		}
	}
}

// credentialSteveHandler answers Steve with the one namespace ns-<credential>,
// for the credential that Rancher reads: the first Authorization value
// without the Bearer prefix, else the first R_SESS cookie.
func credentialSteveHandler(w http.ResponseWriter, r *http.Request) {
	credential := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	if credential == "" {
		if session, err := r.Cookie(sessionCookie); err == nil {
			credential = session.Value
		}
	}
	steveHandler("ns-"+credential)(w, r)
}

// TestAllowedSetCacheKeySeparatesFirstCredentials checks that a caller whose
// second Authorization value or second R_SESS cookie is the credential of
// another caller gets its own fetch and its own allowed set, never the
// cached set of the other caller.
func TestAllowedSetCacheKeySeparatesFirstCredentials(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		victim   http.Header
		attacker http.Header
	}{
		{
			name:     "authorization",
			victim:   http.Header{"Authorization": []string{"Bearer bob"}},
			attacker: http.Header{"Authorization": []string{"Bearer alice", "Bearer bob"}, "Cookie": []string{"R_SESS=bob"}},
		},
		{
			name:     "session cookie",
			victim:   http.Header{"Cookie": []string{"R_SESS=bob"}},
			attacker: http.Header{"Cookie": []string{"R_SESS=alice; R_SESS=bob"}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			h := newHarness(t, listUpstream(credentialSteveHandler, namespaceListHandler))

			steps := []struct {
				header http.Header
				want   string
			}{
				{test.victim, "ns-bob"},
				{test.attacker, "ns-alice"},
				{test.victim, "ns-bob"},
				{test.attacker, "ns-alice"},
			}
			for i, step := range steps {
				resp, _ := h.do(t, h.request(t, http.MethodGet, listPath, nil, step.header))
				if resp.StatusCode != http.StatusOK {
					t.Fatalf("request %d status = %d, want 200", i, resp.StatusCode)
				}
				want := nameLabel + " in (" + step.want + ")"
				if got := h.upstream.privileged(t).query.Get("labelSelector"); got != want {
					t.Errorf("request %d labelSelector = %q, want %q", i, got, want)
				}
			}

			if got := h.upstream.countPath(stevePath); got != 2 {
				t.Errorf("allowed set requests = %d, want 2", got)
			}
		})
	}
}

// TestAllowedSetCacheKeyReadsCookieWithEmptyAuthorization checks that a
// request with an empty Authorization value keys on its R_SESS cookie, so two
// such requests with a different cookie get two allowed set fetches.
func TestAllowedSetCacheKeyReadsCookieWithEmptyAuthorization(t *testing.T) {
	t.Parallel()
	h := newHarness(t, listUpstream(steveHandler("a"), namespaceListHandler))

	for _, session := range []string{"alice", "bob"} {
		header := http.Header{"Authorization": []string{""}, "Cookie": []string{"R_SESS=" + session}}
		resp, _ := h.do(t, h.request(t, http.MethodGet, listPath, nil, header))
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status with R_SESS=%s = %d, want 200", session, resp.StatusCode)
		}
	}

	if native := h.upstream.all()[0].header.Values("Authorization"); !slices.Equal(native, []string{""}) {
		t.Fatalf("native Authorization = %q, want one empty value", native)
	}
	if got := h.upstream.countPath(stevePath); got != 2 {
		t.Errorf("allowed set requests = %d, want 2", got)
	}
}

// projectsHandlerRaw answers /v3/projects with the given ids unchanged,
// unlike projectsHandler, which prefixes every id with the test cluster. A
// test that needs an id of another cluster uses this instead.
func projectsHandlerRaw(ids ...string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		items := make([]string, 0, len(ids))
		for _, id := range ids {
			items = append(items, fmt.Sprintf(`{"id":%q}`, id))
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, fmt.Sprintf(`{"type":"collection","data":[%s]}`, strings.Join(items, ",")))
	}
}

// TestFetchProjectIDsIsClusterScoped checks that the project list request
// carries clusterId for the cluster of the caller, and that a project id of
// another cluster is dropped from the allowed set.
func TestFetchProjectIDsIsClusterScoped(t *testing.T) {
	t.Parallel()
	h := newHarness(t, listUpstreamWithProjects(
		steveLabeledHandler(steveNamespace{name: "a", project: "p-1"}),
		projectsHandlerRaw("c-1:p-1", "c-2:p-other"),
		namespaceListHandler,
	))

	resp, _ := h.do(t, h.request(t, http.MethodGet, listPath, nil, callerHeader()))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}

	var projects recorded
	for _, request := range h.upstream.all() {
		if request.path == projectsPath {
			projects = request
			break
		}
	}
	if got := projects.query.Get("clusterId"); got != "c-1" {
		t.Errorf("clusterId = %q, want c-1", got)
	}

	privileged := h.upstream.privileged(t)
	want := "field.cattle.io/projectId in (p-1)"
	if got := privileged.query.Get("labelSelector"); got != want {
		t.Errorf("labelSelector = %q, want %q, the id of the other cluster must not reach the selector", got, want)
	}
}

// TestConfigDefaultsWithNegativeValues checks that New substitutes the
// defaults for a negative CacheTTL, MaxCacheEntries, FetchRate,
// FetchRatePerCaller, MaxWatches and MaxWatchesPerCaller, the same as it
// does for zero.
func TestConfigDefaultsWithNegativeValues(t *testing.T) {
	t.Parallel()
	tokenFile := filepath.Join(t.TempDir(), "token")
	writeToken(t, tokenFile, "service")
	up := newUpstream(t, namespaceListHandler)
	target, err := url.Parse(up.server.URL)
	if err != nil {
		t.Fatalf("parse upstream URL: %v", err)
	}
	svc, err := New(Config{
		Upstream:            target,
		TokenFile:           tokenFile,
		CacheTTL:            -time.Second,
		MaxCacheEntries:     -1,
		FetchRate:           -1,
		FetchRatePerCaller:  -1,
		MaxWatches:          -1,
		MaxWatchesPerCaller: -1,
	})
	if err != nil {
		t.Fatalf("new handler: %v", err)
	}

	if svc.cache.ttl != defaultCacheTTL {
		t.Errorf("cache ttl = %v, want %v", svc.cache.ttl, defaultCacheTTL)
	}
	if svc.cache.maxEntries != defaultMaxCacheEntries {
		t.Errorf("max cache entries = %d, want %d", svc.cache.maxEntries, defaultMaxCacheEntries)
	}
	if svc.limiter.rate != defaultFetchRate {
		t.Errorf("fetch rate = %v, want %v", svc.limiter.rate, defaultFetchRate)
	}
	if svc.callers.rate != defaultFetchRatePerCaller {
		t.Errorf("fetch rate per caller = %v, want %v", svc.callers.rate, defaultFetchRatePerCaller)
	}
	if svc.watches.maxWatches != defaultMaxWatches {
		t.Errorf("max watches = %d, want %d", svc.watches.maxWatches, defaultMaxWatches)
	}
	if svc.watches.maxWatchesPerCaller != defaultMaxWatchesPerCaller {
		t.Errorf("max watches per caller = %d, want %d", svc.watches.maxWatchesPerCaller, defaultMaxWatchesPerCaller)
	}
}

// TestCacheDoesNotSpinWithNonPositiveMaxEntries checks that cache.do returns
// promptly when maxEntries is 0 or negative, instead of spinning in the
// eviction loop.
func TestCacheDoesNotSpinWithNonPositiveMaxEntries(t *testing.T) {
	t.Parallel()
	for _, maxEntries := range []int{0, -1} {
		t.Run(fmt.Sprintf("maxEntries=%d", maxEntries), func(t *testing.T) {
			t.Parallel()
			clock := newClock()
			c := newCache(time.Minute, maxEntries, clock.Now)

			done := make(chan error, 1)
			go func() {
				_, _, err := c.do(context.Background(), "a", fetchOK("a"))
				done <- err
			}()
			select {
			case err := <-done:
				if err != nil {
					t.Errorf("do: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("cache.do did not return with maxEntries %d", maxEntries)
			}
		})
	}
}

// TestAllowedSetCacheKeyJoinsTheSpellingsOfOneToken checks that the spellings
// of one token that Rancher reads as that token share one allowed set and one
// fetch limiter per caller.
func TestAllowedSetCacheKeyJoinsTheSpellingsOfOneToken(t *testing.T) {
	t.Parallel()
	h := newHarness(t, listUpstream(steveHandler("a"), namespaceListHandler))

	spellings := []http.Header{
		{"Authorization": []string{"Bearer caller"}},
		{"Authorization": []string{"bearer caller"}},
		{"Authorization": []string{"BEARER   caller"}},
		{"Authorization": []string{"Basic " + base64.URLEncoding.EncodeToString([]byte("caller"))}},
		{"Cookie": []string{"R_SESS=caller"}},
	}
	for _, header := range spellings {
		resp, _ := h.do(t, h.request(t, http.MethodGet, listPath, nil, header))
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status with %v = %d, want 200", header, resp.StatusCode)
		}
	}

	if got := h.upstream.countPath(stevePath); got != 1 {
		t.Errorf("Steve requests = %d, want 1 for one token", got)
	}
	h.svc.callers.mu.Lock()
	defer h.svc.callers.mu.Unlock()
	if got := len(h.svc.callers.limiters); got != 1 {
		t.Errorf("limiters = %d, want 1 for one token", got)
	}
}

// TestLimiterQueuesWaitsThatRunAtTheSameTime checks that waits which start
// together each get a token in turn, when the token of each is due inside the
// wait cap.
func TestLimiterQueuesWaitsThatRunAtTheSameTime(t *testing.T) {
	t.Parallel()
	const waits = 5
	l := newLimiter(50, 1, time.Now)
	if err := l.wait(context.Background(), fetchWaitCap); err != nil {
		t.Fatalf("take the burst: %v", err)
	}

	errs := make(chan error, waits)
	for range waits {
		go func() { errs <- l.wait(context.Background(), fetchWaitCap) }()
	}
	for range waits {
		if err := <-errs; err != nil {
			t.Errorf("wait = %v, want a token inside the wait cap", err)
		}
	}
}

// TestLimiterWaitGivesItsTokenBackOnCancel checks that a wait that its
// context ends gives its reserved token back.
func TestLimiterWaitGivesItsTokenBackOnCancel(t *testing.T) {
	t.Parallel()
	clock := newClock()
	l := newLimiter(1, 1, clock.Now)
	if err := l.wait(context.Background(), fetchWaitCap); err != nil {
		t.Fatalf("take the burst: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := l.wait(ctx, fetchWaitCap); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("wait = %v, want the deadline of the context", err)
	}

	clock.advance(time.Second)
	if err := l.wait(context.Background(), 0); err != nil {
		t.Errorf("wait one second later = %v, want the token that the canceled wait gave back", err)
	}
}

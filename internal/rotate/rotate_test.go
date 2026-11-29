package rotate

import (
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

var rotationRoutes = []string{
	"POST /v3-public/localProviders/local?action=login",
	"POST /v3/tokens",
	"GET /v3/tokens",
	"POST /v3/tokens?action=logout",
}

func TestRunFirstRotation(t *testing.T) {
	t.Parallel()
	kube := newFakeKube(t, nil)
	rancher := newFakeRancher(t)
	h := newHarness(t, kube, rancher)

	if err := h.run(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	assertRoutes(t, rancher.routes(), rotationRoutes)
	assertRoutes(t, kube.routes(), []string{"GET " + testSecretPath, "PATCH " + testSecretPath})

	names := rancher.names()
	if len(names) != 1 {
		t.Fatalf("the tokens after the run are %v, and the test expects one", names)
	}
	if got, want := kube.value(testKey), names[0]+":"+names[0]+"key"; got != want {
		t.Errorf("the Secret has the token %q, and the test expects %q", got, want)
	}

	calls := rancher.all()
	login, create, list := calls[0], calls[1], calls[2]
	if login.auth != "" {
		t.Errorf("the login has an Authorization header")
	}
	if login.agent != testUserAgent {
		t.Errorf("the login User-Agent is %q, and the test expects %q", login.agent, testUserAgent)
	}
	if got := login.field(t, "responseType"); got != "json" {
		t.Errorf("the login responseType is %q, and the test expects json", got)
	}
	if got, want := login.field(t, "description"), testDescription+" login"; got != want {
		t.Errorf("the login description is %q, and the test expects %q", got, want)
	}
	if got := create.field(t, "ttl"); got != "172800000" {
		t.Errorf("the create ttl is %q ms, and the test expects 172800000 ms", got)
	}
	if !strings.HasPrefix(create.auth, "Bearer token-session") {
		t.Errorf("the create runs as %q, and the test expects the session token", create.auth)
	}
	if got, want := list.auth, "Bearer "+kube.value(testKey); got != want {
		t.Errorf("the list runs as %q, and the test expects the new token", got)
	}
	for _, call := range kube.all() {
		if got, want := call.auth, "Bearer "+testKubeToken; got != want {
			t.Errorf("%s runs as %q, and the test expects the ServiceAccount token", call.route(), got)
		}
	}
	h.assertNoSecret(t)
}

func TestRunValidToken(t *testing.T) {
	t.Parallel()
	rancher := newFakeRancher(t)
	token := rancher.addToken("token-current", testDescription, time.Hour, 48*time.Hour, true)
	kube := newFakeKube(t, map[string]string{testKey: token.value})
	h := newHarness(t, kube, rancher)

	if err := h.run(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	assertRoutes(t, rancher.routes(), []string{"GET /v3/tokens/token-current"})
	assertRoutes(t, kube.routes(), []string{"GET " + testSecretPath})
	if got := kube.value(testKey); got != token.value {
		t.Errorf("the Secret changed to %q", got)
	}
	h.assertLog(t, "token is valid", `"expires_at":"2026-01-03T11:00:00Z"`)
	h.assertNoSecret(t)
}

func TestRunTokenInsideRenewWindow(t *testing.T) {
	t.Parallel()
	rancher := newFakeRancher(t)
	token := rancher.addToken("token-old", testDescription, 30*time.Hour, 48*time.Hour, true)
	kube := newFakeKube(t, map[string]string{testKey: token.value})
	h := newHarness(t, kube, rancher)

	if err := h.run(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	assertRoutes(t, rancher.routes(), slices.Concat([]string{"GET /v3/tokens/token-old"}, rotationRoutes))
	if got := kube.value(testKey); got == token.value {
		t.Errorf("the Secret still has the old token")
	}
	h.assertLog(t, "the token expires inside the renew window", `"reason":"window"`)
	h.assertNoSecret(t)
}

func TestRunRejectedToken(t *testing.T) {
	t.Parallel()
	rancher := newFakeRancher(t)
	kube := newFakeKube(t, map[string]string{testKey: "token-gone:token-gonekey"})
	h := newHarness(t, kube, rancher)

	if err := h.run(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	assertRoutes(t, rancher.routes(), slices.Concat([]string{"GET /v3/tokens/token-gone"}, rotationRoutes))
	h.assertLog(t, `"reason":"rejected"`)
	if got := kube.value(testKey); got == "token-gone:token-gonekey" {
		t.Errorf("the Secret still has the rejected token")
	}
	h.assertNoSecret(t)
}

func TestRunPrunesOldTokens(t *testing.T) {
	t.Parallel()
	rancher := newFakeRancher(t)
	for index, name := range []string{"token-old1", "token-old2", "token-old3", "token-old4"} {
		age := time.Duration(index+1) * 10 * time.Hour
		rancher.addToken(name, testDescription, age, 48*time.Hour, true)
	}
	rancher.addToken("token-foreign", "kubeconfig token", 50*time.Hour, 48*time.Hour, true)
	rancher.addToken("token-stale-login", testDescription+" login", 6*time.Hour, 16*time.Hour, false)

	kube := newFakeKube(t, nil)
	h := newHarness(t, kube, rancher)
	h.cfg.Keep = 3

	if err := h.run(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	deleted := []string{}
	for _, call := range rancher.all() {
		if call.method == "DELETE" {
			deleted = append(deleted, strings.TrimPrefix(call.path, tokensPath+"/"))
		}
	}
	assertRoutes(t, deleted, []string{"token-old3", "token-old4", "token-stale-login"})

	created, _, _ := strings.Cut(kube.value(testKey), ":")
	want := []string{created, "token-foreign", "token-old1", "token-old2"}
	slices.Sort(want)
	assertRoutes(t, rancher.names(), want)
	h.assertLog(t, `"step":"token_prune"`, `"kept":3`, `"deleted":3`)
	h.assertNoSecret(t)
}

func TestRunPruneKeepsTheNewTokenOnATie(t *testing.T) {
	t.Parallel()
	rancher := newFakeRancher(t)
	// Two tokens with the same creation second as the new token, and names
	// that sort before it. The new token stays, and only one of them stays.
	rancher.addToken("token-aaa", testDescription, 0, 48*time.Hour, true)
	rancher.addToken("token-bbb", testDescription, 0, 48*time.Hour, true)
	rancher.addToken("token-old", testDescription, 40*time.Hour, 48*time.Hour, true)

	kube := newFakeKube(t, nil)
	h := newHarness(t, kube, rancher)
	h.cfg.Keep = 2

	if err := h.run(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	created, _, _ := strings.Cut(kube.value(testKey), ":")
	want := []string{created, "token-aaa"}
	slices.Sort(want)
	assertRoutes(t, rancher.names(), want)
	h.assertLog(t, `"step":"token_prune"`, `"kept":2`, `"deleted":2`)
}

func TestRunPruneKeepsTheTokenOfTheSecret(t *testing.T) {
	t.Parallel()
	rancher := newFakeRancher(t)
	mounted := rancher.addToken("token-mounted", testDescription, 30*time.Hour, 48*time.Hour, true)
	// A token of an earlier run whose Secret patch failed. It is newer than
	// the token in the Secret.
	rancher.addToken("token-orphan", testDescription, 0, 48*time.Hour, true)

	kube := newFakeKube(t, map[string]string{testKey: mounted.value})
	h := newHarness(t, kube, rancher)
	h.cfg.Keep = 2

	if err := h.run(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	value := kube.value(testKey)
	if value == mounted.value {
		t.Fatalf("the Secret still has the mounted token")
	}
	created, _, _ := strings.Cut(value, ":")
	want := []string{created, "token-mounted"}
	slices.Sort(want)
	assertRoutes(t, rancher.names(), want)
	h.assertLog(t, `"step":"token_prune"`, `"kept":2`, `"deleted":1`, `"secret_token":"token-mounted"`)
	h.assertNoSecret(t)
}

func TestNewRejectsAKeepCountBelowTwo(t *testing.T) {
	t.Parallel()
	rancher := newFakeRancher(t)
	kube := newFakeKube(t, nil)
	h := newHarness(t, kube, rancher)
	h.cfg.Keep = 1

	if err := h.run(); err == nil || !strings.Contains(err.Error(), "keep count") {
		t.Fatalf("Run with keep 1 = %v, want a keep count error", err)
	}
}

func TestRunLoginFailure(t *testing.T) {
	t.Parallel()
	rancher := newFakeRancher(t)
	rancher.loginStatus = 401
	kube := newFakeKube(t, nil)
	h := newHarness(t, kube, rancher)

	err := h.run()
	if err == nil {
		t.Fatal("Run returned no error")
	}
	if !strings.Contains(err.Error(), "the user or the password is wrong") {
		t.Errorf("the error is %q, and the test expects the wrong password", err)
	}
	assertRoutes(t, kube.routes(), []string{"GET " + testSecretPath})
	if got := kube.value(testKey); got != "" {
		t.Errorf("the Secret has the token %q after the failure", got)
	}
	h.assertNoSecret(t)
}

func TestRunDoesNotFollowARedirect(t *testing.T) {
	t.Parallel()
	rancher := newFakeRancher(t)
	rancher.redirectLogin = true
	kube := newFakeKube(t, nil)
	h := newHarness(t, kube, rancher)

	err := h.run()
	if err == nil {
		t.Fatal("Run returned no error")
	}
	if !strings.Contains(err.Error(), "status 307") {
		t.Errorf("the error is %q, and the test expects status 307", err)
	}
	assertRoutes(t, rancher.routes(), []string{"POST /v3-public/localProviders/local?action=login"})
	if got := kube.value(testKey); got != "" {
		t.Errorf("the Secret has the token %q after the redirect", got)
	}
	h.assertNoSecret(t)
}

func TestNewRejectsAnHTTPRancherURL(t *testing.T) {
	t.Parallel()
	rancher := newFakeRancher(t)
	kube := newFakeKube(t, nil)
	h := newHarness(t, kube, rancher)
	h.cfg.Rancher = mustParseURL(t, "http://rancher.example")

	err := h.run()
	if err == nil {
		t.Fatal("Run returned no error")
	}
	if !strings.Contains(err.Error(), "https") {
		t.Errorf("the error is %q, and the test expects https", err)
	}
}

func TestRunMissingSecret(t *testing.T) {
	t.Parallel()
	kube := newFakeKube(t, nil)
	kube.token.missing = true
	rancher := newFakeRancher(t)
	h := newHarness(t, kube, rancher)

	err := h.run()
	if err == nil {
		t.Fatal("Run returned no error")
	}
	if !strings.Contains(err.Error(), "the Secret cattle-system/drover-token does not exist") {
		t.Errorf("the error is %q, and the test expects the absent Secret", err)
	}
	assertRoutes(t, rancher.routes(), []string{})
}

func TestRunClampedTTL(t *testing.T) {
	t.Parallel()
	rancher := newFakeRancher(t)
	rancher.grantedTTL = (30 * time.Hour).Milliseconds()
	kube := newFakeKube(t, nil)
	h := newHarness(t, kube, rancher)

	if err := h.run(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	h.assertLog(t, "rancher clamped the ttl", `"requested_ttl_ms":172800000`, `"granted_ttl_ms":108000000`)
	h.assertNoSecret(t)
}

func TestRunClampedTTLInsideTheRenewWindowFailsTheRun(t *testing.T) {
	t.Parallel()
	rancher := newFakeRancher(t)
	rancher.grantedTTL = (24 * time.Hour).Milliseconds()
	kube := newFakeKube(t, nil)
	h := newHarness(t, kube, rancher)

	err := h.run()
	if err == nil {
		t.Fatal("Run returned no error")
	}
	if !strings.Contains(err.Error(), "less than the renew window") {
		t.Errorf("the error is %q, and the test expects the renew window", err)
	}

	assertRoutes(t, rancher.routes(), rotationRoutes)
	names := rancher.names()
	if len(names) != 1 {
		t.Fatalf("the tokens after the run are %v, and the test expects one", names)
	}
	if got, want := kube.value(testKey), names[0]+":"+names[0]+"key"; got != want {
		t.Errorf("the Secret has the token %q, and the test expects %q", got, want)
	}
	h.assertLog(t, `"reason":"window"`, `"outcome":"clamped"`)
	h.assertNoSecret(t)
}

func TestRunReducedTTLNearTheRenewWindowFailsTheRun(t *testing.T) {
	t.Parallel()
	rancher := newFakeRancher(t)
	rancher.grantedTTL = (24*time.Hour + 30*time.Minute).Milliseconds()
	kube := newFakeKube(t, nil)
	h := newHarness(t, kube, rancher)

	err := h.run()
	if err == nil {
		t.Fatal("Run returned no error")
	}
	if !strings.Contains(err.Error(), "less than the renew window") {
		t.Errorf("the error is %q, and the test expects the renew window", err)
	}
	assertRoutes(t, rancher.routes(), rotationRoutes)
	h.assertLog(t, `"reason":"window"`, `"outcome":"clamped"`)
	h.assertNoSecret(t)
}

func TestRunRequestedTTLNearTheRenewWindowPasses(t *testing.T) {
	t.Parallel()
	rancher := newFakeRancher(t)
	kube := newFakeKube(t, nil)
	h := newHarness(t, kube, rancher)
	h.cfg.TTL = 24*time.Hour + 30*time.Minute

	if err := h.run(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	assertRoutes(t, rancher.routes(), rotationRoutes)
}

func TestRunRetryAfterAReducedTTLKeepsTheMountedToken(t *testing.T) {
	t.Parallel()
	rancher := newFakeRancher(t)
	rancher.grantedTTL = (24 * time.Hour).Milliseconds()
	mounted := rancher.addToken("token-mounted", testDescription, 30*time.Hour, 48*time.Hour, true)
	kube := newFakeKube(t, map[string]string{testKey: mounted.value})
	h := newHarness(t, kube, rancher)

	if err := h.run(); err == nil {
		t.Fatal("the first Run returned no error")
	}
	rotated := kube.value(testKey)
	if rotated == mounted.value {
		t.Fatal("the first Run did not rotate the token")
	}
	first := len(rancher.all())

	// A Job retry after the non-zero exit, before the kubelet updates the
	// mounted Secret.
	err := h.run()

	created, _, _ := strings.Cut(rotated, ":")
	want := []string{created, "token-mounted"}
	slices.Sort(want)
	assertRoutes(t, rancher.names(), want)
	assertRoutes(t, rancher.routes()[first:], []string{"GET /v3/tokens/" + created})
	if got := kube.value(testKey); got != rotated {
		t.Errorf("the retry changed the Secret to %q", got)
	}
	if err == nil || !strings.Contains(err.Error(), "younger than") {
		t.Errorf("the retry returned %v, and the test expects the young token", err)
	}
	h.assertNoSecret(t)
}

func TestRunTokenInsideRenewWindowByAge(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		age        time.Duration
		ttl        time.Duration
		wantRotate bool
	}{
		{"younger than the minimum age", minRotateAge - time.Second, 24 * time.Hour, false},
		{"at the minimum age", minRotateAge, 24 * time.Hour, true},
		{"young and expired", 2 * time.Minute, time.Minute, true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			rancher := newFakeRancher(t)
			token := rancher.addToken("token-current", testDescription, test.age, test.ttl, true)
			kube := newFakeKube(t, map[string]string{testKey: token.value})
			h := newHarness(t, kube, rancher)

			err := h.run()

			rotated := slices.Contains(rancher.routes(), "POST /v3-public/localProviders/local?action=login")
			if rotated != test.wantRotate {
				t.Errorf("the run rotated: %t, and the test expects %t", rotated, test.wantRotate)
			}
			if gotErr := err != nil; gotErr == test.wantRotate {
				t.Errorf("Run returned %v, and the test expects an error: %t", err, !test.wantRotate)
			}
			h.assertNoSecret(t)
		})
	}
}

func TestRunPruneKeepsALoginTokenOfTheSecret(t *testing.T) {
	t.Parallel()
	rancher := newFakeRancher(t)
	mounted := rancher.addToken("token-mounted", testDescription+" login", time.Hour, 16*time.Hour, false)
	rancher.addToken("token-stale-login", testDescription+" login", 2*time.Hour, 16*time.Hour, false)
	kube := newFakeKube(t, map[string]string{testKey: mounted.value})
	h := newHarness(t, kube, rancher)

	if err := h.run(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	created, _, _ := strings.Cut(kube.value(testKey), ":")
	want := []string{created, "token-mounted"}
	slices.Sort(want)
	assertRoutes(t, rancher.names(), want)
	h.assertLog(t, `"step":"token_prune"`, `"secret_token":"token-mounted"`, `"deleted":1`)
	h.assertNoSecret(t)
}

func TestNewRejectsAnHTTPKubeURL(t *testing.T) {
	t.Parallel()
	rancher := newFakeRancher(t)
	kube := newFakeKube(t, nil)
	h := newHarness(t, kube, rancher)
	h.cfg.Kube.Scheme = "http"

	err := h.run()
	if err == nil {
		t.Fatal("Run returned no error")
	}
	if !strings.Contains(err.Error(), "is not https") {
		t.Errorf("the error is %q, and the test expects https", err)
	}
	assertRoutes(t, kube.routes(), []string{})
}

func TestRunExpiryWithoutExpiresAt(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		age        time.Duration
		ttl        time.Duration
		wantRotate bool
	}{
		{"created and ttl end inside the window", 30 * time.Hour, 48 * time.Hour, true},
		{"created and ttl end after the window", time.Hour, 48 * time.Hour, false},
		{"the ttl zero never expires", 100 * time.Hour, 0, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			rancher := newFakeRancher(t)
			token := rancher.addToken("token-current", testDescription, test.age, test.ttl, true)
			token.noExpiresAt = true
			kube := newFakeKube(t, map[string]string{testKey: token.value})
			h := newHarness(t, kube, rancher)

			if err := h.run(); err != nil {
				t.Fatalf("Run: %v", err)
			}

			rotated := slices.Contains(rancher.routes(), "POST /v3-public/localProviders/local?action=login")
			if rotated != test.wantRotate {
				t.Errorf("the run rotated: %t, and the test expects %t", rotated, test.wantRotate)
			}
			h.assertNoSecret(t)
		})
	}
}

func TestRunReadsTheServiceAccountTokenPerRequest(t *testing.T) {
	t.Parallel()
	kube := newFakeKube(t, nil)
	rancher := newFakeRancher(t)
	const second = "second-service-account-token"
	kube.afterGet = func() {
		if err := os.WriteFile(kube.tokenFile, []byte(second+"\n"), 0o600); err != nil {
			t.Errorf("write the ServiceAccount token file: %v", err)
		}
	}
	h := newHarness(t, kube, rancher)

	if err := h.run(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	calls := kube.all()
	if len(calls) != 2 {
		t.Fatalf("the Kubernetes calls are %v, and the test expects two", kube.routes())
	}
	if got, want := calls[0].auth, "Bearer "+testKubeToken; got != want {
		t.Errorf("the get runs as %q, and the test expects %q", got, want)
	}
	if got, want := calls[1].auth, "Bearer "+second; got != want {
		t.Errorf("the patch runs as %q, and the test expects %q", got, want)
	}
}

// runConcurrentRuns starts two runs that both read the Secret before either run
// patches it. The gate of the Rancher fake and of the Kubernetes fake fixes
// the order of the later requests. It returns the errors of both runs.
func runConcurrentRuns(t *testing.T, loserFirst bool) (*fakeKube, *fakeRancher, []error) {
	t.Helper()
	rancher := newFakeRancher(t)
	rancher.addToken("token-old", testDescription, 72*time.Hour, 48*time.Hour, true)
	kube := newFakeKube(t, map[string]string{testKey: "token-old:token-oldkey"})

	wait := func(done <-chan struct{}) {
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("the test waited 10 s for a request that did not arrive")
		}
	}
	var reads, patches sync.WaitGroup
	reads.Add(2)
	patches.Add(2)
	winnerDone := make(chan struct{})
	loserDone := make(chan struct{})
	var winnerOnce, loserOnce sync.Once

	kube.gate = func(method string, status int) {
		switch method {
		case http.MethodGet:
			reads.Done()
			reads.Wait()
		case http.MethodPatch:
			patches.Done()
			patches.Wait()
			if status == http.StatusConflict && !loserFirst {
				wait(winnerDone)
			}
		}
	}
	// The first logout is the logout of the winner, because the loser ends its
	// run after it deletes its token. The first delete is the delete of the
	// loser when the winner waits for it before the list.
	rancher.before = func(r *http.Request) {
		if loserFirst && r.Method == http.MethodGet && r.URL.Path == tokensPath {
			wait(loserDone)
		}
	}
	rancher.after = func(r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Query().Get("action") == "logout":
			winnerOnce.Do(func() { close(winnerDone) })
		case r.Method == http.MethodDelete:
			loserOnce.Do(func() { close(loserDone) })
		}
	}

	errs := make(chan error, 2)
	for range 2 {
		h := newHarness(t, kube, rancher)
		go func() { errs <- h.run() }()
	}
	return kube, rancher, []error{<-errs, <-errs}
}

func TestRunConcurrentRunsLeaveAStoredToken(t *testing.T) {
	t.Parallel()
	for name, loserFirst := range map[string]bool{
		"the loser deletes its token before the prune of the winner": true,
		"the winner finishes before the loser deletes its token":     false,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			kube, rancher, errs := runConcurrentRuns(t, loserFirst)
			for _, err := range errs {
				if err != nil {
					t.Errorf("Run: %v", err)
				}
			}
			stored := tokenName(kube.value(testKey))
			derived := []string{}
			for _, name := range rancher.names() {
				if strings.HasPrefix(name, "token-derived") {
					derived = append(derived, name)
				}
			}
			if !slices.Equal(derived, []string{stored}) {
				t.Errorf("the Secret has the token %q, and Rancher has the new tokens %v", stored, derived)
			}
		})
	}
}

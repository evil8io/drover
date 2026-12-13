package projectsync

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// accountNamespaceIn returns a namespace of the account project p-acct with
// the name of the account namespace of project.
func accountNamespaceIn(project string) namespace {
	var ns namespace
	ns.Metadata.Name = accountNamespace(acctCluster, project)
	ns.Metadata.UID = "uid-" + ns.Metadata.Name
	ns.Metadata.Labels = map[string]string{accountProjectKey: project, projectLabel: "p-acct"}
	ns.Metadata.Annotations = map[string]string{projectAnnotation: acctCluster + ":p-acct"}
	return ns
}

// testCA is a Rancher CA chain in the tests. The service passes it on as it
// is, so it needs no valid certificate.
const testCA = "-----BEGIN CERTIFICATE-----\nMIIBtest\n-----END CERTIFICATE-----\n"

func wantOpenBaoRules() []policyRule {
	names := []string{"project-owner", "project-member", "read-only"}
	return []policyRule{
		{APIGroups: []string{""}, Resources: []string{"serviceaccounts"}, Verbs: []string{"get"}, ResourceNames: names},
		{APIGroups: []string{""}, Resources: []string{"serviceaccounts/token"}, Verbs: []string{"create"}, ResourceNames: names},
	}
}

func TestReconcileKeepsTheOpenBaoObjectsOfEveryAccountNamespace(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", nil)
	fake.addProject("p-beta", nil)
	fake.addNamespace(tenantNamespace("ns-a", "p-alpha"))
	setup := newOpenBaoSetup(t, fake)

	setup.syncer.reconcile(context.Background())

	var nsBodies []object
	for _, req := range filterMethod(fake.requestsOfPath(namespacesPath(acctCluster)), http.MethodPost) {
		if body := decodeBody[object](t, req.body); body.Metadata.Name == openbaoNamespace {
			nsBodies = append(nsBodies, body)
		}
	}
	if len(nsBodies) != 1 {
		t.Fatalf("create requests of %s = %d, want 1", openbaoNamespace, len(nsBodies))
	}
	if got, want := nsBodies[0].Metadata.Labels, map[string]string{accountRoleKey: openbaoLabel}; !reflect.DeepEqual(got, want) {
		t.Errorf("labels of %s = %v, want %v", openbaoNamespace, got, want)
	}
	if got, want := nsBodies[0].Metadata.Annotations[projectAnnotation], acctCluster+":p-acct"; got != want {
		t.Errorf("project annotation of %s = %q, want %q", openbaoNamespace, got, want)
	}

	saPosts := filterMethod(fake.requestsOfPath(serviceAccountsPath(acctCluster, openbaoNamespace)), http.MethodPost)
	if len(saPosts) != 1 {
		t.Fatalf("service account create requests in %s = %d, want 1", openbaoNamespace, len(saPosts))
	}
	if got := decodeBody[object](t, saPosts[0].body).Metadata.Name; got != openbaoAccount {
		t.Errorf("service account name = %q, want %q", got, openbaoAccount)
	}

	for _, project := range []string{"p-alpha", "p-beta"} {
		nsName := accountNamespace(acctCluster, project)
		wantLabels := map[string]string{accountProjectKey: project, accountRoleKey: openbaoLabel}

		rolePosts := filterMethod(fake.requestsOfPath(rolesPath(acctCluster, nsName)), http.MethodPost)
		if len(rolePosts) != 1 {
			t.Fatalf("role create requests in %s = %d, want 1", nsName, len(rolePosts))
		}
		gotRole := decodeBody[role](t, rolePosts[0].body)
		if gotRole.Metadata.Name != openbaoNamespace || !reflect.DeepEqual(gotRole.Metadata.Labels, wantLabels) {
			t.Errorf("role in %s = %s with labels %v, want %s with %v", nsName, gotRole.Metadata.Name, gotRole.Metadata.Labels, openbaoNamespace, wantLabels)
		}
		if !reflect.DeepEqual(gotRole.Rules, wantOpenBaoRules()) {
			t.Errorf("rules of the role in %s = %+v, want %+v", nsName, gotRole.Rules, wantOpenBaoRules())
		}

		var bindings []binding
		for _, req := range filterMethod(fake.requestsOfPath(roleBindingsPath(acctCluster, nsName)), http.MethodPost) {
			bindings = append(bindings, decodeBody[binding](t, req.body))
		}
		if len(bindings) != 1 {
			t.Fatalf("role binding create requests in %s = %d, want 1", nsName, len(bindings))
		}
		got := bindings[0]
		if got.Metadata.Name != openbaoNamespace || !reflect.DeepEqual(got.Metadata.Labels, wantLabels) {
			t.Errorf("role binding in %s = %s with labels %v, want %s with %v", nsName, got.Metadata.Name, got.Metadata.Labels, openbaoNamespace, wantLabels)
		}
		if want := (roleRef{APIGroup: rbacGroup, Kind: "Role", Name: openbaoNamespace}); got.RoleRef != want {
			t.Errorf("role ref in %s = %+v, want %+v", nsName, got.RoleRef, want)
		}
		if want := []subject{{Kind: "ServiceAccount", Name: openbaoAccount, Namespace: openbaoNamespace}}; !reflect.DeepEqual(got.Subjects, want) {
			t.Errorf("subjects in %s = %+v, want %+v", nsName, got.Subjects, want)
		}
		wantOwner := []ownerReference{{APIVersion: "v1", Kind: "Namespace", Name: openbaoNamespace, UID: fake.namespaceUID(openbaoNamespace)}}
		if !reflect.DeepEqual(got.Metadata.OwnerReferences, wantOwner) {
			t.Errorf("owner references in %s = %+v, want %+v", nsName, got.Metadata.OwnerReferences, wantOwner)
		}
	}
	for _, req := range filterMethod(fake.requestsOfPath(roleBindingsPath(acctCluster, "ns-a")), http.MethodPost) {
		if name := decodeBody[binding](t, req.body).Metadata.Name; name == openbaoNamespace {
			t.Errorf("role binding %s in the tenant namespace ns-a", name)
		}
	}

	fake.resetRequests()
	setup.bao.reset()
	setup.syncer.reconcile(context.Background())

	if got := fake.writes(); len(got) != 0 {
		t.Errorf("writes of the second run = %d, want 0:\n%v", len(got), got)
	}
	if got := fake.requestsOfPath(projectsPath + "/" + acctCluster + ":openbao"); len(got) != 0 {
		t.Errorf("project requests for the OpenBao namespace = %d, want 0", len(got))
	}
	if got := setup.bao.changes(); len(got) != 0 {
		t.Errorf("OpenBao writes of the second run = %d, want 0:\n%v", len(got), got)
	}
}

func TestReconcileCorrectsAChangedOrDeletedOpenBaoRoleAndRoleBinding(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", nil)
	fake.addProject("p-beta", nil)
	setup := newOpenBaoSetup(t, fake)
	setup.syncer.reconcile(context.Background())

	alpha, beta := accountNamespace(acctCluster, "p-alpha"), accountNamespace(acctCluster, "p-beta")
	fake.mutateRole(alpha, openbaoNamespace, func(item *role) {
		item.Rules[1].ResourceNames = []string{"project-owner", "project-member", "read-only", "someone-else"}
	})
	fake.removeRole(beta, openbaoNamespace)
	fake.mutateRoleBinding(alpha, openbaoNamespace, func(b *binding) {
		b.Subjects = append(b.Subjects, subject{Kind: "ServiceAccount", Name: "intruder", Namespace: "ns-a"})
	})
	fake.removeRoleBinding(beta, openbaoNamespace)

	fake.resetRequests()
	setup.syncer.reconcile(context.Background())

	rolePuts := filterMethod(fake.requestsOfPath(rolesPath(acctCluster, alpha)+"/"+openbaoNamespace), http.MethodPut)
	if len(rolePuts) != 1 {
		t.Fatalf("role update requests in %s = %d, want 1", alpha, len(rolePuts))
	}
	if got := decodeBody[role](t, rolePuts[0].body).Rules; !reflect.DeepEqual(got, wantOpenBaoRules()) {
		t.Errorf("rules after the update = %+v, want %+v", got, wantOpenBaoRules())
	}
	if got := filterMethod(fake.requestsOfPath(rolesPath(acctCluster, beta)), http.MethodPost); len(got) != 1 {
		t.Errorf("role create requests in %s = %d, want 1", beta, len(got))
	}

	bindingPuts := filterMethod(fake.requestsOfPath(roleBindingsPath(acctCluster, alpha)+"/"+openbaoNamespace), http.MethodPut)
	if len(bindingPuts) != 1 {
		t.Fatalf("role binding update requests in %s = %d, want 1", alpha, len(bindingPuts))
	}
	want := []subject{{Kind: "ServiceAccount", Name: openbaoAccount, Namespace: openbaoNamespace}}
	if got := decodeBody[binding](t, bindingPuts[0].body).Subjects; !reflect.DeepEqual(got, want) {
		t.Errorf("subjects after the update = %+v, want %+v", got, want)
	}
	if got := filterMethod(fake.requestsOfPath(roleBindingsPath(acctCluster, beta)), http.MethodPost); len(got) != 1 {
		t.Errorf("role binding create requests in %s = %d, want 1", beta, len(got))
	}

	if got := fake.writes(); len(got) != 4 {
		t.Errorf("writes of the second run = %d, want 4:\n%v", len(got), got)
	}
}

func TestReconcileGivesNoOpenBaoConfigWhenATenantOwnsTheNamespace(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	markedProject(fake, "p-acct")
	fake.addProject("p-alpha", nil)
	fake.addProject("p-beta", nil)
	fake.addNamespace(accountNamespaceIn("p-alpha"))
	// An OpenBao RoleBinding from before the tenant took the name.
	fake.addRoleBinding(accountNamespace(acctCluster, "p-alpha"), openbaoRoleBinding(acctCluster, "p-alpha", "uid-old"))
	fake.addNamespace(tenantNamespace(openbaoNamespace, "p-beta"))
	setup := newOpenBaoSetup(t, fake)

	setup.syncer.reconcile(context.Background())

	want := `level=WARN msg="the OpenBao namespace is in another project, and the cluster gets no OpenBao config" ` +
		`cluster=c-1 namespace=` + openbaoNamespace + ` namespace_project=p-beta`
	if !strings.Contains(setup.logs.String(), want) {
		t.Errorf("no warning line:\n%s", setup.logs.String())
	}
	stale := roleBindingsPath(acctCluster, accountNamespace(acctCluster, "p-alpha")) + "/" + openbaoNamespace
	if got := filterMethod(fake.requestsOfPath(stale), http.MethodDelete); len(got) != 1 {
		t.Errorf("DELETE requests of the OpenBao role binding = %d, want 1", len(got))
	}
	nsRequests := fake.requestsOfPath(namespacePath(acctCluster, openbaoNamespace))
	if len(filterMethod(nsRequests, http.MethodPatch))+len(filterMethod(nsRequests, http.MethodDelete)) != 0 {
		t.Errorf("writes of the tenant namespace = %v, want none", nsRequests)
	}
	if got := filterMethod(fake.requestsOfPath(serviceAccountsPath(acctCluster, openbaoNamespace)), http.MethodPost); len(got) != 0 {
		t.Errorf("service account create requests in %s = %d, want 0", openbaoNamespace, len(got))
	}
	for _, project := range []string{"p-alpha", "p-beta"} {
		if got := filterMethod(fake.requestsOfPath(rolesPath(acctCluster, accountNamespace(acctCluster, project))), http.MethodPost); len(got) != 0 {
			t.Errorf("role create requests of %s = %d, want 0", project, len(got))
		}
	}
	if got := fake.requestsOfPath(tokenRequestPath(acctCluster)); len(got) != 0 {
		t.Errorf("token requests = %d, want 0", len(got))
	}
	if got := fake.requestsOfPath(rancherCAPath); len(got) != 0 {
		t.Errorf("Rancher CA requests without a ready cluster = %d, want 0", len(got))
	}
	if got := setup.bao.all(); len(got) != 0 {
		t.Errorf("OpenBao requests = %d, want 0", len(got))
	}
}

func TestReconcileDeletesTheOpenBaoRoleBindingOfAProjectWithoutAccounts(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	markedProject(fake, "p-acct")
	fake.addProject("p-alpha", nil)
	fake.addProject("p-beta", nil)
	taken := tenantNamespace(accountNamespace(acctCluster, "p-alpha"), "p-beta")
	fake.addNamespace(taken)
	fake.addRoleBinding(taken.Metadata.Name, openbaoRoleBinding(acctCluster, "p-alpha", "uid-old"))
	setup := newOpenBaoSetup(t, fake)

	setup.syncer.reconcile(context.Background())

	path := roleBindingsPath(acctCluster, taken.Metadata.Name) + "/" + openbaoNamespace
	if got := filterMethod(fake.requestsOfPath(path), http.MethodDelete); len(got) != 1 {
		t.Errorf("DELETE requests of %s = %d, want 1", path, len(got))
	}
	if got := filterMethod(fake.requestsOfPath(rolesPath(acctCluster, taken.Metadata.Name)), http.MethodPost); len(got) != 0 {
		t.Errorf("role create requests in %s = %d, want 0", taken.Metadata.Name, len(got))
	}
	if got := filterMethod(fake.requestsOfPath(rolesPath(acctCluster, accountNamespace(acctCluster, "p-beta"))), http.MethodPost); len(got) != 1 {
		t.Errorf("role create requests of p-beta = %d, want 1", len(got))
	}
}

func TestReconcileMovesAnOpenBaoNamespaceInNoProjectOnlyWithProof(t *testing.T) {
	t.Parallel()
	orphanUID := "uid-" + openbaoNamespace

	cases := []struct {
		name string
		// proofIn is the namespace of an OpenBao role binding that names the
		// orphan as owner, or "" for none.
		proofIn string
		moved   bool
	}{
		{name: "with a role binding in an account namespace", proofIn: accountNamespace(acctCluster, "p-alpha"), moved: true},
		{name: "with a role binding in a tenant namespace only", proofIn: "ns-a"},
		{name: "without a role binding"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fake := newAccountsFake(t)
			markedProject(fake, "p-acct")
			fake.addProject("p-alpha", nil)
			fake.addNamespace(accountNamespaceIn("p-alpha"))
			fake.addNamespace(tenantNamespace("ns-a", "p-alpha"))
			var orphan namespace
			orphan.Metadata.Name = openbaoNamespace
			orphan.Metadata.UID = orphanUID
			fake.addNamespace(orphan)
			if tc.proofIn != "" {
				proof := openbaoRoleBinding(acctCluster, "p-alpha", orphanUID)
				proof.Metadata.Namespace = tc.proofIn
				fake.addRoleBinding(tc.proofIn, proof)
			}
			setup := newOpenBaoSetup(t, fake)

			setup.syncer.reconcile(context.Background())

			patches := filterMethod(fake.requestsOfPath(namespacePath(acctCluster, openbaoNamespace)), http.MethodPatch)
			if !tc.moved {
				if len(patches) != 0 {
					t.Errorf("PATCH requests of %s = %d, want 0", openbaoNamespace, len(patches))
				}
				want := `level=WARN msg="the OpenBao namespace has no project and no binding of the service, and the cluster gets no OpenBao config" ` +
					`cluster=c-1 namespace=` + openbaoNamespace
				if !strings.Contains(setup.logs.String(), want) {
					t.Errorf("no warning line:\n%s", setup.logs.String())
				}
				if tc.proofIn != "" {
					path := roleBindingsPath(acctCluster, tc.proofIn) + "/" + openbaoNamespace
					if got := filterMethod(fake.requestsOfPath(path), http.MethodDelete); len(got) != 1 {
						t.Errorf("DELETE requests of %s = %d, want 1", path, len(got))
					}
				}
				if got := setup.bao.all(); len(got) != 0 {
					t.Errorf("OpenBao requests = %d, want 0", len(got))
				}
				return
			}

			if len(patches) != 1 {
				t.Fatalf("PATCH requests of %s = %d, want 1", openbaoNamespace, len(patches))
			}
			body := decodeBody[object](t, patches[0].body)
			if got, want := body.Metadata.Annotations[projectAnnotation], acctCluster+":p-acct"; got != want {
				t.Errorf("project annotation of the move = %q, want %q", got, want)
			}
			want := `msg="account object changed" cluster=c-1 kind=namespace action=move namespace="" name=` + openbaoNamespace + ` project=""`
			if !strings.Contains(setup.logs.String(), want) {
				t.Errorf("no move line:\n%s", setup.logs.String())
			}
			if got := setup.bao.writes(acctCluster); len(got) != 1 {
				t.Errorf("OpenBao config writes = %d, want 1", len(got))
			}
		})
	}
}

func TestReconcileWritesTheConfigOfAClusterIntoOpenBao(t *testing.T) {
	t.Parallel()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", nil)
	fake.setCA(testCA, 0)
	setup := newOpenBaoSetup(t, fake, func(cfg *Config) { cfg.MeterProvider = provider })

	setup.syncer.reconcile(context.Background())

	tokenRequests := fake.requestsOfPath(tokenRequestPath(acctCluster))
	if len(tokenRequests) != 1 || tokenRequests[0].method != http.MethodPost {
		t.Fatalf("token requests = %v, want one POST", tokenRequests)
	}
	wantRequest := map[string]any{
		"apiVersion": "authentication.k8s.io/v1",
		"kind":       "TokenRequest",
		"spec":       map[string]any{"expirationSeconds": float64(86400)},
	}
	if got := decodeMap(t, tokenRequests[0].body); !reflect.DeepEqual(got, wantRequest) {
		t.Errorf("token request body = %v, want %v", got, wantRequest)
	}

	requests := setup.bao.all()
	logins, writes := setup.bao.logins(), setup.bao.writes(acctCluster)
	if len(logins) != 1 || len(writes) != 1 {
		t.Fatalf("OpenBao logins and config writes = %d and %d, want 1 and 1", len(logins), len(writes))
	}
	login, write := logins[0], writes[0]
	if requests[0].path != "/v1/auth/kubernetes/login" {
		t.Fatalf("first OpenBao request = %s, want the login", requests[0].path)
	}
	if got, want := decodeMap(t, login.body), map[string]any{"role": baoRole, "jwt": "jwt-1"}; !reflect.DeepEqual(got, want) {
		t.Errorf("login body = %v, want %v", got, want)
	}
	if got := login.header.Get("X-Vault-Token"); got != "" {
		t.Errorf("login token header = %q, want none", got)
	}
	if write.path != "/v1/kubernetes/c-1/config" || write.method != http.MethodPost {
		t.Fatalf("second OpenBao request = %s %s, want POST /v1/kubernetes/c-1/config", write.method, write.path)
	}
	if got := write.header.Get("X-Vault-Token"); got != "bao-1" {
		t.Errorf("write token header = %q, want bao-1", got)
	}
	wantConfig := map[string]any{
		"kubernetes_host":      baoRancher + "/k8s/clusters/c-1",
		"kubernetes_ca_cert":   testCA,
		"service_account_jwt":  "sa-token-1",
		"disable_local_ca_jwt": true,
	}
	if got := decodeMap(t, write.body); !reflect.DeepEqual(got, wantConfig) {
		t.Errorf("config body = %v, want %v", got, wantConfig)
	}

	logs := setup.logs.String()
	if !strings.Contains(logs, `level=INFO msg="the OpenBao config is written" cluster=c-1 expires=2026-01-02T00:00:00Z`) {
		t.Errorf("no write line:\n%s", logs)
	}
	for _, secret := range []string{"sa-token-1", "jwt-1", "bao-1"} {
		if strings.Contains(logs, secret) {
			t.Errorf("the logs have the secret %s:\n%s", secret, logs)
		}
	}

	var data metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &data); err != nil {
		t.Fatalf("collect metrics: %v", err)
	}
	sum := findSum(t, data, "drover.sync.openbao.writes")
	if len(sum.DataPoints) != 1 || sum.DataPoints[0].Value != 1 {
		t.Fatalf("drover.sync.openbao.writes points = %v, want one point with value 1", sum.DataPoints)
	}
	attrs := sum.DataPoints[0].Attributes
	if v, _ := attrs.Value(attribute.Key("outcome")); v.AsString() != outcomeOK {
		t.Errorf("outcome = %q, want %q", v.AsString(), outcomeOK)
	}
	if v, _ := attrs.Value(attribute.Key("drover.cluster")); v.AsString() != acctCluster {
		t.Errorf("cluster = %q, want %q", v.AsString(), acctCluster)
	}
}

func TestReconcileWritesAgainAfterHalfOfTheRealTokenLifetime(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		// cap is the longest lifetime that the API server grants, zero for
		// the requested 24h.
		cap    time.Duration
		before time.Duration
		after  time.Duration
	}{
		{name: "the requested lifetime", before: 11*time.Hour + 59*time.Minute, after: 2 * time.Minute},
		{name: "a lifetime that the API server shortens", cap: 2 * time.Hour, before: 59 * time.Minute, after: 2 * time.Minute},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fake := newAccountsFake(t)
			fake.addProject("p-alpha", nil)
			fake.mu.Lock()
			fake.tokenCap = tc.cap
			fake.mu.Unlock()
			setup := newOpenBaoSetup(t, fake)
			setup.syncer.reconcile(context.Background())
			if got := setup.bao.writes(acctCluster); len(got) != 1 {
				t.Fatalf("OpenBao config writes of the first run = %d, want 1", len(got))
			}

			setup.clock.advance(tc.before)
			fake.resetRequests()
			setup.bao.reset()
			setup.syncer.reconcile(context.Background())
			if got := fake.requestsOfPath(tokenRequestPath(acctCluster)); len(got) != 0 {
				t.Errorf("token requests inside the first half = %d, want 0", len(got))
			}
			if got := setup.bao.writes(acctCluster); len(got) != 0 {
				t.Errorf("OpenBao config writes inside the first half = %d, want 0", len(got))
			}

			setup.clock.advance(tc.after)
			setup.bao.reset()
			setup.syncer.reconcile(context.Background())
			tokenRequests := fake.requestsOfPath(tokenRequestPath(acctCluster))
			if len(tokenRequests) != 1 {
				t.Fatalf("token requests after the first half = %d, want 1", len(tokenRequests))
			}
			spec, _ := decodeMap(t, tokenRequests[0].body)["spec"].(map[string]any)
			if got := spec["expirationSeconds"]; got != float64(86400) {
				t.Errorf("requested lifetime = %v, want 86400", got)
			}
			writes := setup.bao.writes(acctCluster)
			if len(writes) != 1 {
				t.Fatalf("OpenBao config writes after the first half = %d, want 1", len(writes))
			}
			if got := decodeMap(t, writes[0].body)["service_account_jwt"]; got != "sa-token-2" {
				t.Errorf("written token = %v, want sa-token-2", got)
			}
		})
	}
}

func TestReconcileReadsTheJWTFileAtEveryLogin(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", nil)
	setup := newOpenBaoSetup(t, fake)
	setup.syncer.reconcile(context.Background())

	writeToken(t, setup.jwtFile, "jwt-2\n")
	setup.clock.advance(13 * time.Hour)
	setup.syncer.reconcile(context.Background())

	logins := setup.bao.logins()
	if len(logins) != 2 {
		t.Fatalf("OpenBao logins = %d, want 2", len(logins))
	}
	for i, want := range []string{"jwt-1", "jwt-2"} {
		if got := decodeMap(t, logins[i].body)["jwt"]; got != want {
			t.Errorf("jwt of login %d = %v, want %s", i+1, got, want)
		}
	}
}

func TestReconcileTriesAMissingMountAgainInTheNextRun(t *testing.T) {
	t.Parallel()
	for _, status := range []int{http.StatusNotFound, http.StatusBadRequest} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			t.Parallel()
			reader := sdkmetric.NewManualReader()
			provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			fake := newAccountsFake(t)
			fake.addProject("p-alpha", nil)
			setup := newOpenBaoSetup(t, fake, func(cfg *Config) { cfg.MeterProvider = provider })
			setup.bao.setMissing(acctCluster, status)

			setup.syncer.reconcile(context.Background())

			logs := setup.logs.String()
			if !strings.Contains(logs, `level=INFO msg="the OpenBao mount does not exist yet" cluster=c-1 mount=kubernetes/c-1`) {
				t.Errorf("no info line for the missing mount:\n%s", logs)
			}
			if !strings.Contains(logs, "errors=0") {
				t.Errorf("the summary line counts the missing mount as an error:\n%s", logs)
			}
			var data metricdata.ResourceMetrics
			if err := reader.Collect(context.Background(), &data); err != nil {
				t.Fatalf("collect metrics: %v", err)
			}
			sum := findSum(t, data, "drover.sync.openbao.writes")
			if len(sum.DataPoints) != 1 {
				t.Fatalf("drover.sync.openbao.writes points = %d, want 1", len(sum.DataPoints))
			}
			if v, _ := sum.DataPoints[0].Attributes.Value(attribute.Key("outcome")); v.AsString() != outcomeMissingMount {
				t.Errorf("outcome = %q, want %q", v.AsString(), outcomeMissingMount)
			}

			setup.syncer.reconcile(context.Background())
			if got := setup.bao.writes(acctCluster); len(got) != 2 {
				t.Errorf("OpenBao config writes after the second run = %d, want 2", len(got))
			}

			setup.bao.setMissing(acctCluster, 0)
			setup.syncer.reconcile(context.Background())
			setup.syncer.reconcile(context.Background())
			if got := setup.bao.writes(acctCluster); len(got) != 3 {
				t.Errorf("OpenBao config writes after the mount exists = %d, want 3", len(got))
			}
		})
	}
}

func TestReconcileTriesAFailedLoginAgainInTheNextRun(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", nil)
	setup := newOpenBaoSetup(t, fake)
	setup.bao.setLoginStatus(http.StatusForbidden)

	setup.syncer.reconcile(context.Background())

	logs := setup.logs.String()
	if !strings.Contains(logs, `level=ERROR msg="the OpenBao login failed"`) {
		t.Errorf("no error line for the login:\n%s", logs)
	}
	if !strings.Contains(logs, "errors=1") {
		t.Errorf("the summary line does not count the failed login:\n%s", logs)
	}
	if got := fake.requestsOfPath(tokenRequestPath(acctCluster)); len(got) != 0 {
		t.Errorf("token requests after a failed login = %d, want 0", len(got))
	}

	setup.bao.setLoginStatus(0)
	setup.syncer.reconcile(context.Background())
	if got := setup.bao.writes(acctCluster); len(got) != 1 {
		t.Errorf("OpenBao config writes after the second run = %d, want 1", len(got))
	}
}

func TestReconcileWritesAgainForANewServiceAccount(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", nil)
	setup := newOpenBaoSetup(t, fake)
	setup.syncer.reconcile(context.Background())

	fake.removeServiceAccount(openbaoNamespace, openbaoAccount)
	fake.addServiceAccount(object{Metadata: objectMeta{
		Name: openbaoAccount, Namespace: openbaoNamespace, UID: "uid-new",
		Labels: map[string]string{accountRoleKey: openbaoLabel},
	}})
	setup.syncer.reconcile(context.Background())

	if got := setup.bao.writes(acctCluster); len(got) != 2 {
		t.Errorf("OpenBao config writes = %d, want 2", len(got))
	}
}

func TestReconcileSendsAnEmptyCAForAPublicRancherCertificate(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", nil)
	setup := newOpenBaoSetup(t, fake)

	setup.syncer.reconcile(context.Background())

	writes := setup.bao.writes(acctCluster)
	if len(writes) != 1 {
		t.Fatalf("OpenBao config writes = %d, want 1", len(writes))
	}
	ca, ok := decodeMap(t, writes[0].body)["kubernetes_ca_cert"]
	if !ok || ca != "" {
		t.Errorf("kubernetes_ca_cert = %v, present %v; want an empty string", ca, ok)
	}
}

func TestReconcileWritesANewRancherCAInsideTheWindow(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", nil)
	fake.setCA(testCA, 0)
	setup := newOpenBaoSetup(t, fake)
	setup.syncer.reconcile(context.Background())

	rotated := strings.Replace(testCA, "MIIB", "MIIC", 1)
	fake.setCA(rotated, 0)
	setup.clock.advance(time.Hour)
	setup.syncer.reconcile(context.Background())
	setup.syncer.reconcile(context.Background())

	writes := setup.bao.writes(acctCluster)
	if len(writes) != 2 {
		t.Fatalf("OpenBao config writes = %d, want 2", len(writes))
	}
	if got := decodeMap(t, writes[1].body)["kubernetes_ca_cert"]; got != rotated {
		t.Errorf("kubernetes_ca_cert of the second write = %v, want the new CA", got)
	}
}

func TestReconcileWritesNothingAfterAFailedRancherCARead(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", nil)
	fake.setCA(testCA, http.StatusInternalServerError)
	setup := newOpenBaoSetup(t, fake)

	setup.syncer.reconcile(context.Background())

	logs := setup.logs.String()
	if !strings.Contains(logs, `level=ERROR msg="the Rancher CA request failed"`) {
		t.Errorf("no error line for the CA read:\n%s", logs)
	}
	if !strings.Contains(logs, "errors=1") {
		t.Errorf("the summary line does not count the failed CA read:\n%s", logs)
	}
	if got := fake.requestsOfPath(tokenRequestPath(acctCluster)); len(got) != 0 {
		t.Errorf("token requests after a failed CA read = %d, want 0", len(got))
	}
	if got := setup.bao.all(); len(got) != 0 {
		t.Errorf("OpenBao requests after a failed CA read = %d, want 0", len(got))
	}

	fake.setCA(testCA, 0)
	setup.syncer.reconcile(context.Background())
	writes := setup.bao.writes(acctCluster)
	if len(writes) != 1 {
		t.Fatalf("OpenBao config writes after the second run = %d, want 1", len(writes))
	}
	if got := decodeMap(t, writes[0].body)["kubernetes_ca_cert"]; got != testCA {
		t.Errorf("kubernetes_ca_cert = %v, want the CA", got)
	}
}

func TestRefreshOpenBaoLogsInOncePerRun(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	setup := newOpenBaoSetup(t, fake)

	var run counters
	setup.syncer.refreshOpenBao(context.Background(), serviceToken, []string{"c-1", "c-2"},
		map[string]openbaoTarget{"c-1": {account: "uid-1"}, "c-2": {account: "uid-2"}}, nil, &run)

	if got := setup.bao.logins(); len(got) != 1 {
		t.Errorf("OpenBao logins = %d, want 1", len(got))
	}
	if got := fake.requestsOfPath(rancherCAPath); len(got) != 1 {
		t.Errorf("Rancher CA requests = %d, want 1", len(got))
	}
	for _, cluster := range []string{"c-1", "c-2"} {
		if got := fake.requestsOfPath(tokenRequestPath(cluster)); len(got) != 1 {
			t.Errorf("token requests of %s = %d, want 1", cluster, len(got))
		}
		if got := setup.bao.writes(cluster); len(got) != 1 {
			t.Errorf("OpenBao config writes of %s = %d, want 1", cluster, len(got))
		}
	}
	if run.errors != 0 {
		t.Errorf("errors = %d, want 0", run.errors)
	}
}

func TestNewChecksTheOpenBaoConfig(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	target, _ := url.Parse(fake.server.URL)
	address, _ := url.Parse("http://openbao.example.com:8200")
	rancher, _ := url.Parse(baoRancher)
	valid := func() OpenBaoConfig {
		return OpenBaoConfig{
			Address: address, AuthPath: "kubernetes", Role: baoRole, JWTFile: "/token",
			MountPrefix: "kubernetes", RancherURL: rancher, TokenTTL: 24 * time.Hour,
			CredentialTTL: 15 * time.Minute, CredentialMaxTTL: 2 * time.Hour,
		}
	}
	insecure, _ := url.Parse("http://rancher.example.com")
	withPath, _ := url.Parse("https://rancher.example.com/rancher")

	cases := []struct {
		name            string
		edit            func(*OpenBaoConfig)
		serviceAccounts bool
	}{
		{name: "without the service accounts", edit: func(*OpenBaoConfig) {}},
		{name: "an http Rancher URL", edit: func(c *OpenBaoConfig) { c.RancherURL = insecure }, serviceAccounts: true},
		{name: "a Rancher URL with a path", edit: func(c *OpenBaoConfig) { c.RancherURL = withPath }, serviceAccounts: true},
		{name: "no JWT file", edit: func(c *OpenBaoConfig) { c.JWTFile = "" }, serviceAccounts: true},
		{name: "a lifetime below 10 minutes", edit: func(c *OpenBaoConfig) { c.TokenTTL = 5 * time.Minute }, serviceAccounts: true},
		{name: "an empty auth path", edit: func(c *OpenBaoConfig) { c.AuthPath = "/" }, serviceAccounts: true},
		{name: "a mount prefix with an empty segment", edit: func(c *OpenBaoConfig) { c.MountPrefix = "a//b" }, serviceAccounts: true},
		{name: "an empty role", edit: func(c *OpenBaoConfig) { c.Role = "" }, serviceAccounts: true},
		{name: "a mount prefix with an uppercase letter", edit: func(c *OpenBaoConfig) { c.MountPrefix = "Kubernetes" }, serviceAccounts: true},
		{name: "a zero credential lifetime", edit: func(c *OpenBaoConfig) { c.CredentialTTL = 0 }, serviceAccounts: true},
		{name: "a credential lifetime below 10 minutes", edit: func(c *OpenBaoConfig) { c.CredentialTTL = 9 * time.Minute }, serviceAccounts: true},
		{name: "a credential lifetime over its maximum", edit: func(c *OpenBaoConfig) { c.CredentialMaxTTL = time.Minute }, serviceAccounts: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := valid()
			tc.edit(&cfg)
			_, err := New(Config{RancherURL: target, TokenFile: "/token", Labels: []string{"team"}, ServiceAccounts: tc.serviceAccounts, OpenBao: &cfg})
			if err == nil {
				t.Error("New = nil error, want an error")
			}
		})
	}

	cfg := valid()
	if _, err := New(Config{RancherURL: target, TokenFile: "/token", ServiceAccounts: true, OpenBao: &cfg}); err != nil {
		t.Errorf("New with a valid OpenBao config = %v, want no error", err)
	}
}

// listNewProject runs the lister for the new project p-new of acctCluster,
// with the account project p-acct and the OpenBao namespace uid space in the
// account view, and no reconcile run. A non-empty space is also the uid of the
// OpenBao namespace in p-acct.
func listNewProject(t *testing.T, setup *openbaoSetup, space string) {
	t.Helper()
	markedProject(setup.fake, "p-acct")
	if space != "" {
		var ns namespace
		ns.Metadata.Name, ns.Metadata.UID = openbaoNamespace, space
		ns.Metadata.Annotations = map[string]string{projectAnnotation: acctCluster + ":p-acct"}
		setup.fake.addNamespace(ns)
	}
	setup.syncer.setAccounts(acctCluster, accountState{projects: []string{"p-acct"}, openbao: space})
	setup.syncer.setClusters(map[string]map[string]project{
		acctCluster: {"p-new": {ID: acctCluster + ":p-new", ClusterID: acctCluster, Name: "p-new"}},
	})
	setup.syncer.listProject(context.Background(), acctCluster, "p-new", newClusterWatch(10).patches)
}

func TestListProjectGivesANewProjectTheOpenBaoRoleAndRoleBinding(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	setup := newOpenBaoSetup(t, fake)

	listNewProject(t, setup, "uid-bao")

	nsName := accountNamespace(acctCluster, "p-new")
	rolePosts := filterMethod(fake.requestsOfPath(rolesPath(acctCluster, nsName)), http.MethodPost)
	if len(rolePosts) != 1 {
		t.Fatalf("role create requests in %s = %d, want 1", nsName, len(rolePosts))
	}
	if got := decodeBody[role](t, rolePosts[0].body).Rules; !reflect.DeepEqual(got, wantOpenBaoRules()) {
		t.Errorf("rules = %+v, want %+v", got, wantOpenBaoRules())
	}
	var created *binding
	for _, req := range filterMethod(fake.requestsOfPath(roleBindingsPath(acctCluster, nsName)), http.MethodPost) {
		if b := decodeBody[binding](t, req.body); b.Metadata.Name == openbaoNamespace {
			created = &b
		}
	}
	if created == nil {
		t.Fatalf("no create of the role binding %s in %s", openbaoNamespace, nsName)
	}
	wantOwner := []ownerReference{{APIVersion: "v1", Kind: "Namespace", Name: openbaoNamespace, UID: "uid-bao"}}
	if !reflect.DeepEqual(created.Metadata.OwnerReferences, wantOwner) {
		t.Errorf("owner references = %+v, want %+v", created.Metadata.OwnerReferences, wantOwner)
	}

	if got := fake.requestsOfPath(projectsPath); len(got) != 0 {
		t.Errorf("project list requests = %d, want 0, because no reconcile run ran", len(got))
	}
	if got := fake.requestsOfPath(rolesPath(acctCluster, "")); len(got) != 0 {
		t.Errorf("role list requests = %d, want 0", len(got))
	}
	if got := fake.requestsOfPath(namespacePath(acctCluster, openbaoNamespace)); len(got) != 1 || got[0].method != http.MethodGet {
		t.Errorf("requests of the OpenBao namespace = %v, want one GET", got)
	}
	state, _ := setup.syncer.accountsOf(acctCluster)
	if state.openbao != "uid-bao" {
		t.Errorf("OpenBao namespace uid after the lister = %q, want uid-bao", state.openbao)
	}
}

func TestListProjectGivesNoOpenBaoObjectsWithoutATrustedNamespace(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	setup := newOpenBaoSetup(t, fake)

	listNewProject(t, setup, "")

	nsName := accountNamespace(acctCluster, "p-new")
	if got := fake.requestsOfPath(rolesPath(acctCluster, nsName)); len(got) != 0 {
		t.Errorf("role requests in %s = %d, want 0", nsName, len(got))
	}
	if got := fake.requestsOfPath(roleBindingsPath(acctCluster, nsName)); len(got) != 0 {
		t.Errorf("role binding requests in %s = %d, want 0", nsName, len(got))
	}
	if got := setup.bao.all(); len(got) != 0 {
		t.Errorf("OpenBao requests = %d, want 0", len(got))
	}
	if got := filterMethod(fake.requestsOfPath(serviceAccountsPath(acctCluster, nsName)), http.MethodPost); len(got) != 3 {
		t.Errorf("service account create requests = %d, want 3", len(got))
	}
}

func TestListProjectCorrectsTheOpenBaoRoleBindingOfAnExistingProject(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", nil)
	setup := newOpenBaoSetup(t, fake)
	setup.syncer.reconcile(context.Background())

	nsName := accountNamespace(acctCluster, "p-alpha")
	fake.mutateRoleBinding(nsName, openbaoNamespace, func(b *binding) {
		b.Subjects = append(b.Subjects, subject{Kind: "ServiceAccount", Name: "intruder", Namespace: "ns-a"})
	})
	fake.resetRequests()
	setup.syncer.listProject(context.Background(), acctCluster, "p-alpha", newClusterWatch(10).patches)

	path := roleBindingsPath(acctCluster, nsName) + "/" + openbaoNamespace
	puts := filterMethod(fake.requestsOfPath(path), http.MethodPut)
	if len(puts) != 1 {
		t.Fatalf("role binding update requests = %d, want 1", len(puts))
	}
	want := []subject{{Kind: "ServiceAccount", Name: openbaoAccount, Namespace: openbaoNamespace}}
	if got := decodeBody[binding](t, puts[0].body).Subjects; !reflect.DeepEqual(got, want) {
		t.Errorf("subjects after the update = %+v, want %+v", got, want)
	}
	rolePath := rolesPath(acctCluster, nsName) + "/" + openbaoNamespace
	if got := filterMethod(fake.requestsOfPath(rolePath), http.MethodPut); len(got) != 0 {
		t.Errorf("role update requests = %d, want 0", len(got))
	}
}

func TestReconcileKeepsTheOpenBaoNamespaceUidOnlyWhileItIsTrusted(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", nil)
	fake.addProject("p-beta", nil)
	setup := newOpenBaoSetup(t, fake)

	setup.syncer.reconcile(context.Background())
	state, _ := setup.syncer.accountsOf(acctCluster)
	if want := fake.namespaceUID(openbaoNamespace); state.openbao != want || want == "" {
		t.Fatalf("OpenBao namespace uid after a trusted run = %q, want %q", state.openbao, want)
	}

	fake.mutateNamespace(openbaoNamespace, func(ns *namespace) {
		ns.Metadata.Annotations = map[string]string{projectAnnotation: acctCluster + ":p-beta"}
	})
	setup.syncer.reconcile(context.Background())
	state, _ = setup.syncer.accountsOf(acctCluster)
	if state.openbao != "" {
		t.Errorf("OpenBao namespace uid after an untrusted run = %q, want empty", state.openbao)
	}
}

// wantRoleData returns the role of project and role as the OpenBao fake
// stores the body of a role write.
func wantRoleData(project, role string) map[string]any {
	return map[string]any{
		"service_account_name":                  role,
		"allowed_kubernetes_namespaces":         []any{accountNamespace(acctCluster, project)},
		"allowed_kubernetes_namespace_selector": "",
		"kubernetes_role_name":                  "",
		"generated_role_rules":                  "",
		"token_default_audiences":               []any{},
		"token_default_ttl":                     float64(900),
		"token_max_ttl":                         float64(7200),
	}
}

func wantPolicyText(project, role string) string {
	return policyTextOf(acctCluster, project, role)
}

func policyTextOf(cluster, project, role string) string {
	return "path \"kubernetes/" + cluster + "/creds/" + project + "-" + role + "\" {\n  capabilities = [\"update\"]\n" +
		"  allowed_parameters = {\n    \"kubernetes_namespace\" = []\n    \"ttl\" = []\n  }\n}\n"
}

// legacyPolicyText is the policy text of the releases before the restriction
// of the parameters.
func legacyPolicyText(project, role string) string {
	return "path \"kubernetes/c-1/creds/" + project + "-" + role + "\" {\n  capabilities = [\"update\"]\n}\n"
}

func policyNameOf(project, role string) string {
	return "kubernetes-c-1-" + project + "-" + role
}

// assertCredentials checks the roles and the policies of projects in the
// OpenBao fake.
func assertCredentials(t *testing.T, bao *fakeOpenBao, projects ...string) {
	t.Helper()
	for _, project := range projects {
		for _, role := range []string{"project-owner", "project-member", "read-only"} {
			data, ok := bao.role(acctCluster, project+"-"+role)
			if !ok || !reflect.DeepEqual(data, wantRoleData(project, role)) {
				t.Errorf("role %s-%s = %v, want %v", project, role, data, wantRoleData(project, role))
			}
			text, ok := bao.policy(policyNameOf(project, role))
			if !ok || text != wantPolicyText(project, role) {
				t.Errorf("policy %s = %q, want %q", policyNameOf(project, role), text, wantPolicyText(project, role))
			}
		}
	}
}

func countRequests(requests []recorded, method, path string) int {
	n := 0
	for _, req := range requests {
		if req.method == method && req.path == path {
			n++
		}
	}
	return n
}

func TestReconcileCreatesTheMountTheRolesAndThePolicies(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", nil)
	fake.addProject("p-beta", nil)
	setup := newOpenBaoSetup(t, fake)

	setup.syncer.reconcile(context.Background())

	requests := setup.bao.all()
	mountPath := "/v1/sys/mounts/kubernetes/c-1"
	mountIndex, configIndex := -1, -1
	for i, req := range requests {
		if req.method == http.MethodPost && req.path == mountPath && mountIndex == -1 {
			mountIndex = i
			if got := decodeMap(t, req.body); !reflect.DeepEqual(got, map[string]any{"type": "kubernetes"}) {
				t.Errorf("mount body = %v, want the type kubernetes", got)
			}
		}
		if req.method == http.MethodPost && req.path == "/v1/kubernetes/c-1/config" {
			configIndex = i
		}
	}
	if mountIndex == -1 || configIndex < mountIndex {
		t.Errorf("mount create at request %d, config write at %d; want the mount first", mountIndex, configIndex)
	}
	assertCredentials(t, setup.bao, "p-alpha", "p-beta")
	if !strings.Contains(setup.logs.String(), "errors=0") {
		t.Errorf("the run has errors:\n%s", setup.logs.String())
	}

	setup.bao.reset()
	setup.clock.advance(time.Minute)
	setup.syncer.reconcile(context.Background())

	if got := setup.bao.changes(); len(got) != 0 {
		t.Errorf("OpenBao writes of the second run = %d, want 0:\n%v", len(got), got)
	}
	for _, req := range setup.bao.all() {
		if req.method == http.MethodGet && req.query.Get("list") == "" && req.path != mountPath && req.path != "/v1/sys/mounts" {
			t.Errorf("read %s inside the read interval", req.path)
		}
	}
	if got := setup.bao.logins(); len(got) != 0 {
		t.Errorf("OpenBao logins of the second run = %d, want 0, because the client token is still valid", len(got))
	}
}

func TestReconcileCorrectsAChangedRoleAndPolicyAfterTheReadInterval(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", nil)
	setup := newOpenBaoSetup(t, fake)
	setup.syncer.reconcile(context.Background())

	changed := wantRoleData("p-alpha", "project-owner")
	changed["allowed_kubernetes_namespaces"] = []any{"*"}
	setup.bao.setRole(acctCluster, "p-alpha-project-owner", changed)
	setup.bao.setPolicy(policyNameOf("p-alpha", "read-only"), "path \"*\" {\n  capabilities = [\"sudo\"]\n}\n")

	setup.clock.advance(9 * time.Minute)
	setup.syncer.reconcile(context.Background())
	if data, _ := setup.bao.role(acctCluster, "p-alpha-project-owner"); reflect.DeepEqual(data, wantRoleData("p-alpha", "project-owner")) {
		t.Error("the role is corrected inside the read interval, want a read only after 10 minutes")
	}

	setup.bao.reset()
	setup.clock.advance(time.Minute)
	setup.syncer.reconcile(context.Background())

	assertCredentials(t, setup.bao, "p-alpha")
	requests := setup.bao.all()
	for _, role := range []string{"project-owner", "project-member", "read-only"} {
		if got := countRequests(requests, http.MethodGet, "/v1/kubernetes/c-1/roles/p-alpha-"+role); got != 1 {
			t.Errorf("reads of the role p-alpha-%s = %d, want 1", role, got)
		}
		if got := countRequests(requests, http.MethodGet, "/v1/sys/policies/acl/"+policyNameOf("p-alpha", role)); got != 1 {
			t.Errorf("reads of the policy of %s = %d, want 1", role, got)
		}
	}
	if got := setup.bao.changes(); len(got) != 2 {
		t.Errorf("OpenBao writes = %d, want the role and the policy:\n%v", len(got), got)
	}
}

// operatorObjects writes a policy and a role of another writer whose names
// are the names of the service for the project grafana: the policy of
// project-member, and the role of read-only.
func operatorObjects(bao *fakeOpenBao) (string, map[string]any) {
	text := "path \"secret/grafana/*\" {\n  capabilities = [\"read\"]\n}\n"
	data := map[string]any{"service_account_name": "grafana", "allowed_kubernetes_namespaces": []any{"monitoring"}}
	bao.addMount("kubernetes/c-1")
	bao.setPolicy(policyNameOf("grafana", "project-member"), text)
	bao.setRole(acctCluster, "grafana-read-only", data)
	return text, data
}

// assertOperatorObjects checks that the objects of operatorObjects keep the
// values of the other writer, that the service wrote no policy for the role
// of the other writer, and that it wrote no login role for the policy of the
// other writer.
func assertOperatorObjects(t *testing.T, setup *openbaoSetup, text string, data map[string]any) {
	t.Helper()
	if got, _ := setup.bao.policy(policyNameOf("grafana", "project-member")); got != text {
		t.Errorf("policy of project-member = %q, want the text of the other writer", got)
	}
	if got, _ := setup.bao.role(acctCluster, "grafana-read-only"); !reflect.DeepEqual(got, data) {
		t.Errorf("role grafana-read-only = %v, want the role of the other writer", got)
	}
	if _, ok := setup.bao.policy(policyNameOf("grafana", "read-only")); ok {
		t.Error("the service wrote the policy for the role of the other writer")
	}
	if _, ok := setup.bao.login(githubMount, "c-1_grafana_deploy"); ok {
		t.Error("the service wrote a login role with the policy of the other writer")
	}
	for _, line := range []string{
		`level=WARN msg="the OpenBao policy has another writer, so the service does not write it" cluster=c-1 name=kubernetes-c-1-grafana-project-member`,
		`level=WARN msg="the OpenBao role has another writer, so the service does not write it" cluster=c-1 name=grafana-read-only`,
	} {
		if !strings.Contains(setup.logs.String(), line) {
			t.Errorf("no line %s:\n%s", line, setup.logs.String())
		}
	}
}

func TestReconcileKeepsTheRoleAndPolicyOfAnotherWriter(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("grafana", trusted(oneStatement))
	setup := newTrustSetup(t, fake)
	text, data := operatorObjects(setup.bao)

	setup.syncer.reconcile(context.Background())

	assertOperatorObjects(t, setup, text, data)
	if got, _ := setup.bao.policy(policyNameOf("grafana", "project-owner")); got != wantPolicyText("grafana", "project-owner") {
		t.Errorf("policy of project-owner = %q, want the policy of the service", got)
	}
	status, _ := fake.projectAnnotation("grafana", trustStatusKey)
	if want := `{"name":"deploy","ready":false,"reason":"WriteFailed"`; !strings.Contains(status, want) {
		t.Errorf("status = %s, want %s", status, want)
	}
}

func TestListProjectKeepsTheRoleAndPolicyOfAnotherWriter(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("grafana", trusted(oneStatement))
	setup := newTrustSetup(t, fake)
	text, data := operatorObjects(setup.bao)
	markedProject(fake, "p-acct")
	var space namespace
	space.Metadata.Name, space.Metadata.UID = openbaoNamespace, "uid-bao"
	space.Metadata.Annotations = map[string]string{projectAnnotation: acctCluster + ":p-acct"}
	fake.addNamespace(space)
	setup.syncer.setAccounts(acctCluster, accountState{projects: []string{"p-acct"}, openbao: "uid-bao"})
	setup.syncer.setClusters(map[string]map[string]project{acctCluster: {}})

	listTrustProject(t, setup, "grafana")

	assertOperatorObjects(t, setup, text, data)
}

// TestListProjectLogsNoErrorForAMissingMountOfAnOlderServer checks a project
// event before the reconcile run creates the mount, against an older server
// that answers 400 under a mount that does not exist.
func TestListProjectLogsNoErrorForAMissingMountOfAnOlderServer(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	setup := newOpenBaoSetup(t, fake)
	setup.bao.setMissing(acctCluster, http.StatusBadRequest)

	listNewProject(t, setup, "uid-bao")

	logs := setup.logs.String()
	if !strings.Contains(logs, `level=INFO msg="the OpenBao mount does not exist yet" cluster=c-1 mount=kubernetes/c-1`) {
		t.Errorf("no info line for the missing mount:\n%s", logs)
	}
	if strings.Contains(logs, "level=ERROR") {
		t.Errorf("an error line for the missing mount:\n%s", logs)
	}
}

// TestListProjectReadsAnObjectOfAnotherWriterOncePerInterval checks two
// events of a project whose names collide with objects of another writer. A
// project owner can edit the project in a loop.
func TestListProjectReadsAnObjectOfAnotherWriterOncePerInterval(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("grafana", trusted(oneStatement))
	setup := newTrustSetup(t, fake)
	operatorObjects(setup.bao)
	markedProject(fake, "p-acct")
	var space namespace
	space.Metadata.Name, space.Metadata.UID = openbaoNamespace, "uid-bao"
	space.Metadata.Annotations = map[string]string{projectAnnotation: acctCluster + ":p-acct"}
	fake.addNamespace(space)
	setup.syncer.setAccounts(acctCluster, accountState{projects: []string{"p-acct"}, openbao: "uid-bao"})
	setup.syncer.setClusters(map[string]map[string]project{acctCluster: {}})
	listTrustProject(t, setup, "grafana")
	setup.bao.reset()
	offset := len(setup.logs.String())

	setup.clock.advance(time.Minute)
	listTrustProject(t, setup, "grafana")

	requests := setup.bao.all()
	for _, path := range []string{
		"/v1/sys/policies/acl/" + policyNameOf("grafana", "project-member"),
		"/v1/kubernetes/c-1/roles/grafana-read-only",
	} {
		if got := countRequests(requests, http.MethodGet, path); got != 0 {
			t.Errorf("reads of %s in the second event = %d, want 0", path, got)
		}
	}
	if logs := setup.logs.String()[offset:]; strings.Contains(logs, "has another writer") {
		t.Errorf("the second event wrote a conflict line:\n%s", logs)
	}
	if _, ok := setup.bao.login(githubMount, "c-1_grafana_deploy"); ok {
		t.Error("the second event wrote the login role for the policy of the other writer")
	}
}

func TestReconcileUpdatesTheRoleAndPolicyOfAnEarlierRelease(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", nil)
	setup := newOpenBaoSetup(t, fake)
	setup.bao.addMount("kubernetes/c-1")
	old := wantRoleData("p-alpha", "read-only")
	old["allowed_kubernetes_namespaces"] = []any{"drover-p-alpha"}
	old["token_max_ttl"] = float64(3600)
	setup.bao.setRole(acctCluster, "p-alpha-read-only", old)
	setup.bao.setPolicy(policyNameOf("p-alpha", "read-only"), legacyPolicyText("p-alpha", "read-only"))

	setup.syncer.reconcile(context.Background())

	assertCredentials(t, setup.bao, "p-alpha")
	if logs := setup.logs.String(); !strings.Contains(logs, "errors=0") {
		t.Errorf("the run has errors:\n%s", logs)
	}
}

// policyOfAnotherWriterAfterADelete runs three steps. The service writes the
// policies of the project grafana. The project is deleted, and the run that
// deletes its policies ends early for the cluster after a failed mount read.
// Another writer then writes a policy with a free name of grafana, and the
// project grafana is created again. It returns the name and the text of that
// policy.
func policyOfAnotherWriterAfterADelete(t *testing.T, earlyEnd bool) (*openbaoSetup, string, string) {
	t.Helper()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", nil)
	fake.addProject("grafana", trusted(oneStatement))
	setup := newTrustSetup(t, fake)
	ctx := context.Background()
	setup.syncer.reconcile(ctx)
	name := policyNameOf("grafana", "project-member")
	if got, _ := setup.bao.policy(name); got != wantPolicyText("grafana", "project-member") {
		t.Fatalf("policy after the first run = %q, want the policy of the service", got)
	}

	fake.removeProject("grafana")
	if earlyEnd {
		setup.bao.fail("sys/mounts/kubernetes/c-1", http.StatusInternalServerError)
	}
	setup.clock.advance(time.Minute)
	setup.syncer.reconcile(ctx)
	if _, ok := setup.bao.policy(name); ok {
		t.Fatal("the policy of the deleted project stays")
	}
	setup.bao.fail("sys/mounts/kubernetes/c-1", 0)

	foreign := "path \"secret/grafana/*\" {\n  capabilities = [\"read\"]\n}\n"
	setup.bao.setPolicy(name, foreign)
	fake.addProject("grafana", trusted(oneStatement))
	return setup, name, foreign
}

func TestReconcileWritesNoLoginRoleForAPolicyOfAnotherWriterAfterAnEarlyEnd(t *testing.T) {
	t.Parallel()
	setup, name, foreign := policyOfAnotherWriterAfterADelete(t, true)
	setup.clock.advance(time.Minute)
	setup.syncer.reconcile(context.Background())

	if got, _ := setup.bao.policy(name); got != foreign {
		t.Errorf("policy = %q, want the text of the other writer", got)
	}
	if login, ok := setup.bao.login(githubMount, "c-1_grafana_deploy"); ok {
		t.Errorf("the service wrote the login role with token_policies %v, and that policy has the text of another writer", login["token_policies"])
	}
}

func TestReconcileKeepsAPolicyOfAnotherWriterAfterAnEarlyEnd(t *testing.T) {
	t.Parallel()
	setup, name, foreign := policyOfAnotherWriterAfterADelete(t, true)
	setup.clock.advance(11 * time.Minute)
	setup.syncer.reconcile(context.Background())

	if got, _ := setup.bao.policy(name); got != foreign {
		t.Errorf("policy = %q, want the text of the other writer", got)
	}
}

func TestReconcileKeepsAPolicyOfAnotherWriterWithTheNameOfADeletedProject(t *testing.T) {
	t.Parallel()
	setup, name, foreign := policyOfAnotherWriterAfterADelete(t, false)
	setup.clock.advance(time.Minute)
	setup.syncer.reconcile(context.Background())

	if got, _ := setup.bao.policy(name); got != foreign {
		t.Errorf("policy = %q, want the text of the other writer", got)
	}
	if _, ok := setup.bao.login(githubMount, "c-1_grafana_deploy"); ok {
		t.Error("the service wrote the login role for the policy of another writer")
	}
}

// TestReconcileWritesNoPolicyWithoutTheRoleList checks a run whose role list
// fails. The role grafana-read-only has another writer, and the service
// cannot check it, so it does not write the policy of that role.
func TestReconcileWritesNoPolicyWithoutTheRoleList(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("grafana", trusted(oneStatement))
	setup := newTrustSetup(t, fake)
	operatorObjects(setup.bao)
	setup.bao.fail("kubernetes/c-1/roles", http.StatusInternalServerError)

	setup.syncer.reconcile(context.Background())

	if text, ok := setup.bao.policy(policyNameOf("grafana", "read-only")); ok {
		t.Errorf("the service wrote the policy for the role of the other writer: %q", text)
	}
}

// TestReconcileKeepsARoleOfAnotherWriterOfAGoneProject checks a role and a
// policy of another writer whose names have the form of the service, for the
// project grafana that Rancher does not have.
func TestReconcileKeepsARoleOfAnotherWriterOfAGoneProject(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", nil)
	setup := newOpenBaoSetup(t, fake)
	setup.bao.addMount("kubernetes/c-1")
	setup.bao.setRole(acctCluster, "grafana-read-only", map[string]any{
		"service_account_name": "grafana", "allowed_kubernetes_namespaces": []any{"monitoring"},
	})
	setup.bao.setPolicy(policyNameOf("grafana", "read-only"), "path \"kubernetes/c-1/creds/grafana-read-only\" {\n  capabilities = [\"update\", \"read\"]\n}\n")
	// A role of the service of the gone project p-gone, without a policy.
	setup.bao.setRole(acctCluster, "p-gone-read-only", wantRoleData("p-gone", "read-only"))

	setup.syncer.reconcile(context.Background())

	if _, ok := setup.bao.role(acctCluster, "grafana-read-only"); !ok {
		t.Error("the service deleted the role of the other writer")
	}
	if _, ok := setup.bao.policy(policyNameOf("grafana", "read-only")); !ok {
		t.Error("the service deleted the policy of the other writer")
	}
	if _, ok := setup.bao.role(acctCluster, "p-gone-read-only"); ok {
		t.Error("the role of the service of the gone project stays")
	}
	line := `level=DEBUG msg="the OpenBao role has another text, so the service keeps it" cluster=c-1 name=grafana-read-only`
	if !strings.Contains(setup.logs.String(), line) {
		t.Errorf("no line %s:\n%s", line, setup.logs.String())
	}
}

// TestDeletePolicyForgetsThePolicy checks a policy that the service deletes
// in a run that does not keep the OpenBao objects of its cluster. Another
// writer can take the name next.
func TestDeletePolicyForgetsThePolicy(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", nil)
	setup := newOpenBaoSetup(t, fake)
	setup.syncer.reconcile(context.Background())
	name := policyNameOf("p-alpha", "read-only")
	w := setup.syncer.openbao
	if err := w.credentialsOf(acctCluster, name); err != nil || !w.claim(acctCluster, policyKey(name), false) {
		t.Fatalf("the run left no entry of %s: %v", name, err)
	}

	if !setup.syncer.deletePolicy(context.Background(), acctCluster, name) {
		t.Fatalf("the delete of %s failed", name)
	}

	if w.claim(acctCluster, policyKey(name), false) {
		t.Error("the service still owns the name of the deleted policy")
	}
	if err := w.credentialsOf(acctCluster, name); !errors.Is(err, errNotChecked) {
		t.Errorf("credentials of the deleted policy = %v, want %v", err, errNotChecked)
	}
}

func TestReconcileDeletesTheRolesAndPoliciesOfAGoneProject(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", nil)
	fake.addProject("p-beta", nil)
	setup := newOpenBaoSetup(t, fake)
	setup.syncer.reconcile(context.Background())
	// A role of a project that the list does not have, but that Rancher still
	// knows.
	setup.bao.setRole(acctCluster, "p-new-read-only", wantRoleData("p-new", "read-only"))
	fake.addUnlistedProject("p-new", nil)

	fake.removeProject("p-beta")
	setup.bao.reset()
	setup.syncer.reconcile(context.Background())

	requests := setup.bao.all()
	for _, role := range []string{"project-owner", "project-member", "read-only"} {
		policyPath := "/v1/sys/policies/acl/" + policyNameOf("p-beta", role)
		rolePath := "/v1/kubernetes/c-1/roles/p-beta-" + role
		policyAt, roleAt := -1, -1
		for i, req := range requests {
			if req.method == http.MethodDelete && req.path == policyPath {
				policyAt = i
			}
			if req.method == http.MethodDelete && req.path == rolePath {
				roleAt = i
			}
		}
		if policyAt == -1 || roleAt == -1 || policyAt > roleAt {
			t.Errorf("deletes of %s: policy at %d, role at %d; want both, the policy first", role, policyAt, roleAt)
		}
	}
	if _, ok := setup.bao.role(acctCluster, "p-new-read-only"); !ok {
		t.Error("the role of a project that Rancher still knows is deleted")
	}
	assertCredentials(t, setup.bao, "p-alpha")
}

func TestReconcileDeletesNoCredentialWithoutTheFullProjectList(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", nil)
	fake.addProject("p-beta", nil)
	setup := newOpenBaoSetup(t, fake)
	setup.syncer.reconcile(context.Background())

	fake.removeProject("p-beta")
	fake.setListStatus(http.StatusInternalServerError)
	setup.bao.reset()
	setup.syncer.reconcile(context.Background())

	for _, req := range setup.bao.all() {
		if req.method == http.MethodDelete {
			t.Errorf("DELETE %s without the full project list", req.path)
		}
	}
	assertCredentials(t, setup.bao, "p-alpha", "p-beta")
}

func TestListProjectWritesTheRolesAndPoliciesOfANewProject(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	setup := newOpenBaoSetup(t, fake)
	setup.bao.addMount("kubernetes/c-1")

	listNewProject(t, setup, "uid-bao")

	assertCredentials(t, setup.bao, "p-new")
	requests := setup.bao.all()
	for _, role := range []string{"project-owner", "project-member", "read-only"} {
		for _, path := range []string{"/v1/kubernetes/c-1/roles/p-new-" + role, "/v1/sys/policies/acl/" + policyNameOf("p-new", role)} {
			if got := countRequests(requests, http.MethodGet, path); got != 1 {
				t.Errorf("reads of %s in the watch path = %d, want 1 before the write", path, got)
			}
		}
	}
	if !strings.Contains(setup.logs.String(), `msg="OpenBao object changed" cluster=c-1 kind=policy action=create name=kubernetes-c-1-p-new-read-only`) {
		t.Errorf("no create line for the policy:\n%s", setup.logs.String())
	}
	if got := fake.requestsOfPath(projectsPath); len(got) != 0 {
		t.Errorf("project list requests = %d, want 0, because no reconcile run ran", len(got))
	}

	setup.bao.reset()
	setup.syncer.listProject(context.Background(), acctCluster, "p-new", newClusterWatch(10).patches)
	if got := setup.bao.all(); len(got) != 0 {
		t.Errorf("OpenBao requests of a second event inside the read interval = %d, want 0", len(got))
	}
}

func TestOpenBaoLogsInAgainOnceAfterA403(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", nil)
	setup := newOpenBaoSetup(t, fake)
	setup.syncer.reconcile(context.Background())

	setup.bao.revokeTokens()
	setup.bao.reset()
	setup.syncer.reconcile(context.Background())
	if got := setup.bao.logins(); len(got) != 1 {
		t.Errorf("logins after a revoked token = %d, want 1", len(got))
	}
	if strings.Count(setup.logs.String(), "errors=0") != 2 {
		t.Errorf("a run after a revoked token has errors:\n%s", setup.logs.String())
	}

	setup.bao.deny("sys/policies/acl")
	setup.bao.reset()
	setup.syncer.reconcile(context.Background())
	if got := countRequests(setup.bao.all(), http.MethodGet, "/v1/sys/policies/acl"); got != 2 {
		t.Errorf("policy list requests with a denied path = %d, want 2", got)
	}
	if got := setup.bao.logins(); len(got) != 1 {
		t.Errorf("logins with a denied path = %d, want 1", len(got))
	}
	if !strings.Contains(setup.logs.String(), `level=ERROR msg="the OpenBao policy list request failed"`) {
		t.Errorf("no error line for the denied policy list:\n%s", setup.logs.String())
	}
}

// TestOpenBaoSetsTheStatusOkOnlyOnTheSpanOfAListWithoutKeys checks the
// status of the client span of three answers with 404. The span of a LIST
// without keys has the status Ok. The span of a LIST under a missing mount
// and the span of a read of a missing policy have the status Error.
func TestOpenBaoSetsTheStatusOkOnlyOnTheSpanOfAListWithoutKeys(t *testing.T) {
	t.Parallel()
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	setup := newOpenBaoSetup(t, newAccountsFake(t), func(cfg *Config) {
		cfg.TracerProvider = provider
	})
	setup.bao.addAuthMount(jwtAuthPrefix + "github")
	w := setup.syncer.openbao
	ctx, parent := provider.Tracer("test").Start(context.Background(), "test")

	if keys, err := w.list(ctx, jwtAuthPrefix+"github/role"); err != nil || len(keys) != 0 {
		t.Fatalf("list without keys = %v, %v, want no keys and no error", keys, err)
	}
	if _, err := w.list(ctx, jwtAuthPrefix+"gitlab/role"); !missingMount(err) {
		t.Fatalf("list under a missing mount = %v, want the error of a missing mount", err)
	}
	if _, err := w.readPolicy(ctx, "missing"); !hasOpenBaoStatus(err, http.StatusNotFound) {
		t.Fatalf("read of a missing policy = %v, want status 404", err)
	}
	parent.End()

	got := make(map[string]codes.Code)
	for _, span := range recorder.Ended() {
		if span.SpanKind() != trace.SpanKindClient {
			continue
		}
		for _, kv := range span.Attributes() {
			if kv.Key != "url.full" {
				continue
			}
			if u, err := url.Parse(kv.Value.AsString()); err == nil {
				got[u.Path] = span.Status().Code
			}
		}
	}
	want := map[string]codes.Code{
		"/v1/" + jwtAuthPrefix + "github/role": codes.Ok,
		"/v1/" + jwtAuthPrefix + "gitlab/role": codes.Error,
		"/v1/sys/policies/acl/missing":         codes.Error,
	}
	for path, code := range want {
		if got[path] != code {
			t.Errorf("status of the span of %s = %v, want %v", path, got[path], code)
		}
	}
}

func TestParsePolicyNameTakesTheLongestClusterId(t *testing.T) {
	t.Parallel()
	w := &openbaoWriter{mountPrefix: "kubernetes"}
	clusters := []string{"c-1", "c-1-x", "local"}

	cases := []struct {
		name, cluster, project, role string
		ok                           bool
	}{
		{"kubernetes-c-1-p-a-read-only", "c-1", "p-a", "read-only", true},
		{"kubernetes-c-1-x-p-a-project-owner", "c-1-x", "p-a", "project-owner", true},
		{"kubernetes-local-p-b-project-member", "local", "p-b", "project-member", true},
		{"kubernetes-c-9-p-a-read-only", "", "", "", false},
		{"kubernetes-c-1-p-a-admin", "", "", "", false},
		{"kubernetes-c-1-read-only", "", "", "", false},
		{"other-c-1-p-a-read-only", "", "", "", false},
	}
	for _, tc := range cases {
		cluster, project, role, ok := w.parsePolicyName(tc.name, clusters)
		if ok != tc.ok || cluster != tc.cluster || project != tc.project || role.name != tc.role {
			t.Errorf("parsePolicyName(%q) = %q, %q, %q, %v; want %q, %q, %q, %v",
				tc.name, cluster, project, role.name, ok, tc.cluster, tc.project, tc.role, tc.ok)
		}
	}
}

func TestReconcileDeletesAnOrphanPolicyOfAGoneProject(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", nil)
	fake.addUnlistedProject("p-known", nil)
	setup := newOpenBaoSetup(t, fake)
	setup.syncer.reconcile(context.Background())

	kept := []string{
		policyNameOf("p-known", "read-only"),
		"kubernetes-c-9-p-gone-read-only",
		"kubernetes-c-1-p-gone-admin",
		"kubernetes-c-1",
	}
	orphan := policyNameOf("p-gone", "project-owner")
	legacy := policyNameOf("p-gone", "read-only")
	setup.bao.setPolicy(orphan, wantPolicyText("p-gone", "project-owner"))
	setup.bao.setPolicy(legacy, legacyPolicyText("p-gone", "read-only"))
	for _, name := range kept {
		setup.bao.setPolicy(name, "# test")
	}
	setup.bao.setPolicy(kept[0], wantPolicyText("p-known", "read-only"))
	setup.bao.reset()
	setup.syncer.reconcile(context.Background())

	for _, name := range []string{orphan, legacy} {
		if _, ok := setup.bao.policy(name); ok {
			t.Errorf("the orphan policy %s stays", name)
		}
		if got := countRequests(setup.bao.all(), http.MethodDelete, "/v1/sys/policies/acl/"+name); got != 1 {
			t.Errorf("deletes of the orphan policy %s = %d, want 1", name, got)
		}
	}
	for _, name := range kept {
		if _, ok := setup.bao.policy(name); !ok {
			t.Errorf("the policy %s is deleted", name)
		}
	}
	if got := fake.requestsOfPath(projectsPath + "/c-9:p-gone"); len(got) != 0 {
		t.Errorf("project requests of a cluster outside the run = %d, want 0", len(got))
	}
	assertCredentials(t, setup.bao, "p-alpha")
}

func TestReconcileDeletesNoOrphanPolicyWithoutTheFullProjectList(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", nil)
	setup := newOpenBaoSetup(t, fake)
	setup.syncer.reconcile(context.Background())

	orphan := policyNameOf("p-gone", "project-owner")
	setup.bao.setPolicy(orphan, wantPolicyText("p-gone", "project-owner"))
	fake.setListStatus(http.StatusInternalServerError)
	setup.syncer.reconcile(context.Background())

	if _, ok := setup.bao.policy(orphan); !ok {
		t.Error("the orphan policy is deleted without the full project list")
	}
}

func TestParsePolicyNameRejectsAProjectThatIsNotALabelValue(t *testing.T) {
	t.Parallel()
	w := &openbaoWriter{mountPrefix: "kubernetes"}
	for _, name := range []string{
		"kubernetes-c-1-a/b-read-only",
		"kubernetes-c-1-a?b-read-only",
		"kubernetes-c-1--p-a-read-only",
		"kubernetes-c-1-" + strings.Repeat("p", 64) + "-read-only",
	} {
		if cluster, project, role, ok := w.parsePolicyName(name, []string{acctCluster}); ok {
			t.Errorf("parsePolicyName(%q) = %q, %q, %q, true; want false", name, cluster, project, role.name)
		}
	}
}

func TestReconcileKeepsAPolicyWithAnotherText(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", nil)
	setup := newOpenBaoSetup(t, fake)
	setup.syncer.reconcile(context.Background())

	// Two policies of another writer whose names have the form of a policy of
	// the service, for the project grafana that Rancher does not have. The
	// mount has a role for the second one.
	orphan, paired := policyNameOf("grafana", "read-only"), policyNameOf("grafana", "project-owner")
	foreign := "path \"secret/grafana/*\" {\n  capabilities = [\"read\"]\n}\n"
	setup.bao.setPolicy(orphan, foreign)
	setup.bao.setPolicy(paired, foreign)
	setup.bao.setRole(acctCluster, "grafana-project-owner", wantRoleData("grafana", "project-owner"))
	setup.bao.reset()
	before := len(setup.logs.String())
	setup.syncer.reconcile(context.Background())

	for _, name := range []string{orphan, paired} {
		if text, ok := setup.bao.policy(name); !ok || text != foreign {
			t.Errorf("policy %s = %q, present %v; want the text of the other writer", name, text, ok)
		}
	}
	if got := countRequests(setup.bao.all(), http.MethodDelete, "/v1/sys/policies/acl/"+orphan); got != 0 {
		t.Errorf("deletes of %s = %d, want 0", orphan, got)
	}
	if _, ok := setup.bao.role(acctCluster, "grafana-project-owner"); ok {
		t.Error("the role of the gone project stays")
	}
	if logs := setup.logs.String()[before:]; !strings.Contains(logs, "errors=0") {
		t.Errorf("the run has errors:\n%s", logs)
	}
}

func TestReconcileKeepsAPolicyOfAClusterOutsideTheRun(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", nil)
	setup := newOpenBaoSetup(t, fake)
	setup.syncer.reconcile(context.Background())

	// The name parses as the project x-p-a of c-1, which Rancher does not
	// have, but the text is the policy of p-a in the cluster c-1-x.
	name := "kubernetes-c-1-x-p-a-read-only"
	setup.bao.setPolicy(name, policyTextOf("c-1-x", "p-a", "read-only"))
	setup.bao.reset()
	setup.syncer.reconcile(context.Background())

	if _, ok := setup.bao.policy(name); !ok {
		t.Errorf("the policy %s of a cluster outside the run is deleted", name)
	}
}

func TestReconcileWritesTheConfigOfAMountThatItCreatesAgain(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", nil)
	setup := newOpenBaoSetup(t, fake)
	setup.syncer.reconcile(context.Background())

	setup.bao.removeMount("kubernetes/c-1")
	setup.bao.reset()
	setup.clock.advance(time.Minute)
	setup.syncer.reconcile(context.Background())

	if got := countRequests(setup.bao.all(), http.MethodPost, "/v1/sys/mounts/kubernetes/c-1"); got != 1 {
		t.Fatalf("mount creates = %d, want 1", got)
	}
	if got := setup.bao.writes(acctCluster); len(got) != 1 {
		t.Errorf("OpenBao config writes after the mount create = %d, want 1", len(got))
	}
	assertCredentials(t, setup.bao, "p-alpha")
}

func TestReconcileWritesAMissingOrChangedConfigAfterTheReadInterval(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		config map[string]any
	}{
		{name: "a missing config"},
		{name: "another host", config: map[string]any{
			"kubernetes_host": "https://old.example.com/k8s/clusters/c-1", "kubernetes_ca_cert": "", "disable_local_ca_jwt": true,
		}},
		{name: "another CA", config: map[string]any{
			"kubernetes_host": baoRancher + "/k8s/clusters/c-1", "kubernetes_ca_cert": testCA, "disable_local_ca_jwt": true,
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fake := newAccountsFake(t)
			fake.addProject("p-alpha", nil)
			setup := newOpenBaoSetup(t, fake)
			setup.syncer.reconcile(context.Background())

			setup.bao.setConfig(acctCluster, tc.config)
			setup.bao.reset()
			setup.clock.advance(9 * time.Minute)
			setup.syncer.reconcile(context.Background())
			if got := countRequests(setup.bao.all(), http.MethodGet, "/v1/kubernetes/c-1/config"); got != 0 {
				t.Errorf("config reads inside the read interval = %d, want 0", got)
			}

			setup.clock.advance(time.Minute)
			setup.syncer.reconcile(context.Background())
			if got := countRequests(setup.bao.all(), http.MethodGet, "/v1/kubernetes/c-1/config"); got != 1 {
				t.Errorf("config reads after the read interval = %d, want 1", got)
			}
			if got := setup.bao.writes(acctCluster); len(got) != 1 {
				t.Fatalf("OpenBao config writes after the read interval = %d, want 1", len(got))
			}
			if !strings.Contains(setup.logs.String(), `level=INFO msg="the OpenBao config is missing or differs" cluster=c-1`) {
				t.Errorf("no info line for the config:\n%s", setup.logs.String())
			}

			setup.bao.reset()
			setup.clock.advance(10 * time.Minute)
			setup.syncer.reconcile(context.Background())
			if got := setup.bao.writes(acctCluster); len(got) != 0 {
				t.Errorf("OpenBao config writes for a config without change = %d, want 0", len(got))
			}
		})
	}
}

func TestOpenBaoLogsInAgainAtMostOncePerRun(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", nil)
	setup := newOpenBaoSetup(t, fake)
	for _, role := range []string{"project-owner", "project-member", "read-only"} {
		setup.bao.deny("sys/policies/acl/" + policyNameOf("p-alpha", role))
	}

	setup.syncer.reconcile(context.Background())
	if got := setup.bao.logins(); len(got) != 2 {
		t.Errorf("logins of the first run = %d, want 2: one at the start, one after the first 403", len(got))
	}

	setup.bao.reset()
	setup.clock.advance(time.Minute)
	setup.syncer.reconcile(context.Background())
	if got := setup.bao.logins(); len(got) != 1 {
		t.Errorf("logins of the second run = %d, want 1", len(got))
	}
	if got := countRequests(setup.bao.all(), http.MethodPut, "/v1/sys/policies/acl/"+policyNameOf("p-alpha", "read-only")); got != 1 {
		t.Errorf("writes of a denied policy after the login of the run = %d, want 1", got)
	}
}

// addGoneCluster gives the OpenBao fake the mount, the config, a role, and the
// policies of project p-old in cluster, as the service writes them.
func addGoneCluster(setup *openbaoSetup, cluster string) []string {
	setup.bao.addMount("kubernetes/" + cluster)
	setup.bao.setConfig(cluster, map[string]any{
		"kubernetes_host": baoRancher + "/k8s/clusters/" + cluster, "kubernetes_ca_cert": "", "disable_local_ca_jwt": true,
	})
	setup.bao.setRole(cluster, "p-old-read-only", wantRoleData("p-old", "read-only"))
	var names []string
	for _, role := range []string{"project-owner", "project-member", "read-only"} {
		name := "kubernetes-" + cluster + "-p-old-" + role
		setup.bao.setPolicy(name, policyTextOf(cluster, "p-old", role))
		names = append(names, name)
	}
	return names
}

func TestReconcileDeletesTheOpenBaoStateOfARemovedCluster(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", nil)
	setup := newOpenBaoSetup(t, fake)
	setup.syncer.reconcile(context.Background())

	policies := addGoneCluster(setup, "c-2")
	foreign := "kubernetes-c-2-p-other-read-only"
	setup.bao.setPolicy(foreign, "# test")
	setup.bao.reset()
	setup.syncer.reconcile(context.Background())

	if setup.bao.hasMount("kubernetes/c-2") {
		t.Error("the mount of the removed cluster stays")
	}
	requests := setup.bao.all()
	mountAt := -1
	for i, req := range requests {
		if req.method == http.MethodDelete && req.path == "/v1/sys/mounts/kubernetes/c-2" {
			mountAt = i
		}
	}
	for _, name := range policies {
		if _, ok := setup.bao.policy(name); ok {
			t.Errorf("the policy %s of the removed cluster stays", name)
		}
		for i, req := range requests {
			if req.method == http.MethodDelete && req.path == "/v1/sys/policies/acl/"+name && i > mountAt {
				t.Errorf("the policy %s is deleted after the mount", name)
			}
		}
	}
	if _, ok := setup.bao.policy(foreign); !ok {
		t.Errorf("the policy %s of another writer is deleted", foreign)
	}
	if got := fake.requestsOfPath(clustersPath + "c-2"); len(got) != 1 {
		t.Errorf("cluster requests of c-2 = %d, want 1", len(got))
	}
	assertCredentials(t, setup.bao, "p-alpha")
	if !setup.bao.hasMount("kubernetes/c-1") {
		t.Error("the mount of the cluster of the run is deleted")
	}
	if strings.Count(setup.logs.String(), "errors=0") != 2 {
		t.Errorf("a run has errors:\n%s", setup.logs.String())
	}
}

func TestReconcileKeepsTheMountOfAClusterOutsideTheRunWithoutProof(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		// status is the answer to the read of the Cluster object, zero for
		// 404.
		status int
		config map[string]any
		// reads is the count of the reads of the Cluster object.
		reads  int
		errors int
	}{
		{name: "a cluster that exists", status: http.StatusOK, reads: 1},
		{name: "a denied cluster read", status: http.StatusForbidden, reads: 1, errors: 1},
		{name: "a mount without config", config: map[string]any{}},
		{name: "a config of another writer", config: map[string]any{
			"kubernetes_host": "https://other.example.com", "kubernetes_ca_cert": "", "disable_local_ca_jwt": false,
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fake := newAccountsFake(t)
			fake.addProject("p-alpha", nil)
			setup := newOpenBaoSetup(t, fake)
			setup.syncer.reconcile(context.Background())

			policies := addGoneCluster(setup, "c-2")
			if tc.status != 0 {
				fake.setCluster("c-2", tc.status)
			}
			switch {
			case tc.config == nil:
			case len(tc.config) == 0:
				setup.bao.setConfig("c-2", nil)
			default:
				setup.bao.setConfig("c-2", tc.config)
			}
			setup.bao.reset()
			before := len(setup.logs.String())
			setup.syncer.reconcile(context.Background())

			if !setup.bao.hasMount("kubernetes/c-2") {
				t.Error("the mount is deleted")
			}
			for _, name := range policies {
				if _, ok := setup.bao.policy(name); !ok {
					t.Errorf("the policy %s is deleted", name)
				}
			}
			if got := fake.requestsOfPath(clustersPath + "c-2"); len(got) != tc.reads {
				t.Errorf("reads of the Cluster object = %d, want %d", len(got), tc.reads)
			}
			logs := setup.logs.String()[before:]
			if want := fmt.Sprintf("errors=%d", tc.errors); !strings.Contains(logs, want) {
				t.Errorf("the summary line of the second run does not have %s:\n%s", want, logs)
			}
		})
	}
}

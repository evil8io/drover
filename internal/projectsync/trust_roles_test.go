package projectsync

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

const (
	deployStatement  = `{"name":"deploy","jwt":{"issuer":"github","claims":{"repository_id":"123456789"}},"role":"project-member"}`
	rotatorStatement = `{"name":"rotator","aws":{"arn":"arn:aws:iam::123456789012:role/team/rotator"},"role":"read-only"}`

	oneStatement  = `{"statements":[` + deployStatement + `]}`
	twoStatements = `{"statements":[` + deployStatement + `,` + rotatorStatement + `]}`
)

// loginTokenWant returns the token fields of a login role of the fixture
// rules with the ACL policy of project and role.
func loginTokenWant(project, role string) map[string]any {
	return map[string]any{
		"token_policies":          []any{"kubernetes-c-1-" + project + "-" + role},
		"token_type":              "batch",
		"token_ttl":               "5m",
		"token_max_ttl":           "5m",
		"token_bound_cidrs":       []any{},
		"token_explicit_max_ttl":  "0",
		"token_num_uses":          float64(0),
		"token_period":            "0",
		"token_no_default_policy": true,
	}
}

func withFields(base, more map[string]any) map[string]any {
	out := make(map[string]any, len(base)+len(more))
	for key, value := range base {
		out[key] = value
	}
	for key, value := range more {
		out[key] = value
	}
	return out
}

func projectPatches(fake *accountsFake, name string) []recorded {
	return filterMethod(fake.requestsOfPath(projectPath(name)), http.MethodPatch)
}

func TestReconcileWritesTheLoginRolesOfTheValidStatements(t *testing.T) {
	t.Parallel()
	document := `{"statements":[` + deployStatement + `,` + rotatorStatement +
		`,{"name":"bad","jwt":{"issuer":"github","claims":{"repository_id":"1"}},"role":"admin"}]}`
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", trusted(document))
	setup := newTrustSetup(t, fake)

	setup.syncer.reconcile(context.Background())

	jwtWant := withFields(loginTokenWant("p-alpha", "project-member"), map[string]any{
		"role_type":       "jwt",
		"bound_audiences": []any{"https://openbao.example.com"},
		// The statement does not contain ref, so the service binds the role
		// to every allowed value of it.
		"bound_claims":            map[string]any{"repository_id": "123456789", "ref": []any{"refs/heads/main", "refs/heads/release"}},
		"bound_claims_type":       "string",
		"bound_subject":           "",
		"user_claim":              "repository_id",
		"user_claim_json_pointer": false,
		"groups_claim":            "",
		"claim_mappings":          map[string]any{},
		"expiration_leeway":       float64(0),
		"not_before_leeway":       float64(0),
		"clock_skew_leeway":       float64(0),
	})
	if got, _ := setup.bao.login(githubMount, "c-1_p-alpha_deploy"); !reflect.DeepEqual(got, jwtWant) {
		t.Errorf("JWT role =\n%v\nwant\n%v", got, jwtWant)
	}
	awsWant := withFields(loginTokenWant("p-alpha", "read-only"), map[string]any{
		"auth_type":               "iam",
		"bound_iam_principal_arn": []any{"arn:aws:iam::123456789012:role/rotator"},
		"resolve_aws_unique_ids":  false,
		"inferred_entity_type":    "",
	})
	if got, _ := setup.bao.login(awsAuthPath, "c-1_p-alpha_rotator"); !reflect.DeepEqual(got, awsWant) {
		t.Errorf("AWS role =\n%v\nwant\n%v", got, awsWant)
	}
	if got := setup.bao.loginNames(githubMount); !slices.Equal(got, []string{"c-1_p-alpha_deploy"}) {
		t.Errorf("JWT roles = %v, want only c-1_p-alpha_deploy", got)
	}

	policyAt, roleAt := -1, -1
	for i, req := range setup.bao.all() {
		if req.method == http.MethodPut && req.path == "/v1/sys/policies/acl/kubernetes-c-1-p-alpha-project-member" {
			policyAt = i
		}
		if req.method == http.MethodPost && req.path == "/v1/"+githubMount+"/role/c-1_p-alpha_deploy" {
			roleAt = i
		}
	}
	if policyAt == -1 || roleAt < policyAt {
		t.Errorf("policy write at request %d, login role write at %d; want the policy first", policyAt, roleAt)
	}

	status, _ := fake.projectAnnotation("p-alpha", trustStatusKey)
	want := `{"observedHash":"` + trustHash(document) + `","observedAt":"2026-01-01T00:00:00Z","statements":[` +
		`{"name":"deploy","ready":true,"login":{"path":"auth/jwt/github","role":"c-1_p-alpha_deploy"}},` +
		`{"name":"rotator","ready":true,"login":{"path":"auth/aws","role":"c-1_p-alpha_rotator"}},` +
		`{"name":"bad","ready":false,"reason":"InvalidRole","message":"the role is not project-owner, project-member, or read-only"}]}`
	if status != want {
		t.Errorf("status =\n%s\nwant\n%s", status, want)
	}

	logs := setup.logs.String()
	if !strings.Contains(logs, "errors=0") {
		t.Errorf("the run has errors:\n%s", logs)
	}
	if !strings.Contains(logs, `msg="the trust statement is not ready" cluster=c-1 project=p-alpha index=2 reason=InvalidRole statement=bad`) {
		t.Errorf("no line for the invalid statement:\n%s", logs)
	}
	if strings.Contains(logs, "123456789\"") || strings.Contains(logs, "team/rotator") {
		t.Errorf("the logs have a value of the document:\n%s", logs)
	}
}

func TestReconcileWritesTheTrustStatusOnlyOnADifference(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", trusted(twoStatements))
	setup := newTrustSetup(t, fake)
	setup.syncer.reconcile(context.Background())
	first, _ := fake.projectAnnotation("p-alpha", trustStatusKey)

	fake.resetRequests()
	setup.bao.reset()
	setup.clock.advance(time.Minute)
	setup.syncer.reconcile(context.Background())

	if got := projectPatches(fake, "p-alpha"); len(got) != 0 {
		t.Errorf("status patches of an equal status = %d, want 0", len(got))
	}
	if second, _ := fake.projectAnnotation("p-alpha", trustStatusKey); second != first {
		t.Errorf("status after the second run =\n%s\nwant\n%s", second, first)
	}
	for _, req := range setup.bao.loginRequests() {
		if req.method != http.MethodGet {
			t.Errorf("%s %s inside the write window", req.method, req.path)
		}
	}

	fake.editProject("p-alpha", func(p *storedProject) { p.annotations[trustKey] = oneStatement })
	fake.resetRequests()
	setup.bao.reset()
	setup.clock.advance(time.Minute)
	setup.syncer.reconcile(context.Background())

	if got := projectPatches(fake, "p-alpha"); len(got) != 1 {
		t.Fatalf("status patches of a changed document = %d, want 1", len(got))
	}
	third, _ := fake.projectAnnotation("p-alpha", trustStatusKey)
	want := `{"observedHash":"` + trustHash(oneStatement) + `","observedAt":"2026-01-01T00:02:00Z","statements":[` +
		`{"name":"deploy","ready":true,"login":{"path":"auth/jwt/github","role":"c-1_p-alpha_deploy"}}]}`
	if third != want {
		t.Errorf("status =\n%s\nwant\n%s", third, want)
	}
	if _, ok := setup.bao.login(awsAuthPath, "c-1_p-alpha_rotator"); ok {
		t.Error("the role of the removed statement exists, want it deleted")
	}
	if got := countRequests(setup.bao.all(), http.MethodDelete, "/v1/auth/aws/role/c-1_p-alpha_rotator"); got != 1 {
		t.Errorf("deletes of the role of the removed statement = %d, want 1", got)
	}
	if got := countRequests(setup.bao.all(), http.MethodPost, "/v1/"+githubMount+"/role/c-1_p-alpha_deploy"); got != 0 {
		t.Errorf("writes of an unchanged role inside the window = %d, want 0", got)
	}
}

// loginChanges returns the sum of drover.sync.openbao.changes of the kind
// jwt-role.
func loginChanges(t *testing.T, reader *sdkmetric.ManualReader) int64 {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &data); err != nil {
		t.Fatalf("collect metrics: %v", err)
	}
	var total int64
	for _, point := range findSum(t, data, "drover.sync.openbao.changes").DataPoints {
		if v, _ := point.Attributes.Value(attribute.Key("kind")); v.AsString() == kindJWTRole {
			total += point.Value
		}
	}
	return total
}

func TestReconcileRefreshesAnUnchangedLoginRoleWithoutAChange(t *testing.T) {
	t.Parallel()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", trusted(oneStatement))
	setup := newTrustSetup(t, fake, func(cfg *Config) { cfg.MeterProvider = provider })
	setup.syncer.reconcile(context.Background())
	if got := loginChanges(t, reader); got != 1 {
		t.Fatalf("login role changes after the create = %d, want 1", got)
	}
	rolePath := "/v1/" + githubMount + "/role/c-1_p-alpha_deploy"

	setup.bao.reset()
	setup.clock.advance(openbaoVerifyAfter)
	offset := len(setup.logs.String())
	setup.syncer.reconcile(context.Background())

	if got := countRequests(setup.bao.all(), http.MethodPost, rolePath); got != 1 {
		t.Errorf("writes of the role after the window = %d, want 1", got)
	}
	logs := setup.logs.String()[offset:]
	if !strings.Contains(logs, `level=DEBUG msg="the login role is refreshed" cluster=c-1 project=p-alpha statement=deploy mount=auth/jwt/github`) {
		t.Errorf("no debug line for the refresh:\n%s", logs)
	}
	for _, line := range strings.Split(logs, "\n") {
		if strings.Contains(line, "level=INFO") && strings.Contains(line, "c-1_p-alpha_deploy") {
			t.Errorf("an info line for the refresh: %s", line)
		}
	}
	if got := loginChanges(t, reader); got != 1 {
		t.Errorf("login role changes after the refresh = %d, want 1", got)
	}

	changed := `{"statements":[{"name":"deploy","jwt":{"issuer":"github","claims":{"repository_id":"123456789","ref":"refs/heads/main"}},"role":"project-member"}]}`
	fake.editProject("p-alpha", func(p *storedProject) { p.annotations[trustKey] = changed })
	offset = len(setup.logs.String())
	setup.syncer.reconcile(context.Background())

	if !strings.Contains(setup.logs.String()[offset:], `level=INFO msg="OpenBao object changed" cluster=c-1 kind=jwt-role action=write name=c-1_p-alpha_deploy`) {
		t.Errorf("no change line for a changed body:\n%s", setup.logs.String()[offset:])
	}
	if got := loginChanges(t, reader); got != 2 {
		t.Errorf("login role changes after a changed body = %d, want 2", got)
	}
}

func TestListProjectDeletesTheLoginRoleOfARemovedStatement(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", trusted(twoStatements))
	setup := newTrustSetup(t, fake)
	setup.syncer.reconcile(context.Background())

	fake.editProject("p-alpha", func(p *storedProject) { p.annotations[trustKey] = oneStatement })
	fake.resetRequests()
	setup.bao.reset()
	listTrustProject(t, setup, "p-alpha")

	if _, ok := setup.bao.login(awsAuthPath, "c-1_p-alpha_rotator"); ok {
		t.Error("the role of the removed statement exists, want it deleted")
	}
	if _, ok := setup.bao.login(githubMount, "c-1_p-alpha_deploy"); !ok {
		t.Error("the role of the kept statement is gone")
	}
	for _, req := range setup.bao.loginRequests() {
		if req.query.Get("list") == "true" {
			t.Errorf("LIST %s in the event path", req.path)
		}
	}
	if got := projectPatches(fake, "p-alpha"); len(got) != 1 {
		t.Errorf("status patches = %d, want 1", len(got))
	}
	status, _ := fake.projectAnnotation("p-alpha", trustStatusKey)
	if strings.Contains(status, "rotator") {
		t.Errorf("status has the removed statement:\n%s", status)
	}
}

func TestListProjectWritesNoLoginRoleAfterAFailedPolicyWrite(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", trusted(oneStatement))
	setup := newTrustSetup(t, fake)
	setup.bao.addMount("kubernetes/c-1")
	setup.bao.setPolicy(policyNameOf("p-alpha", "project-member"), "path \"*\" {\n  capabilities = [\"sudo\"]\n}\n")
	setup.bao.fail("sys/policies/acl/"+policyNameOf("p-alpha", "project-member"), http.StatusInternalServerError)
	markedProject(fake, "p-acct")
	var space namespace
	space.Metadata.Name, space.Metadata.UID = openbaoNamespace, "uid-bao"
	space.Metadata.Annotations = map[string]string{projectAnnotation: acctCluster + ":p-acct"}
	fake.addNamespace(space)
	setup.syncer.setAccounts(acctCluster, accountState{projects: []string{"p-acct"}, openbao: "uid-bao"})
	setup.syncer.setClusters(map[string]map[string]project{acctCluster: {}})

	listTrustProject(t, setup, "p-alpha")

	if _, ok := setup.bao.login(githubMount, "c-1_p-alpha_deploy"); ok {
		t.Error("the service wrote the login role after a failed write of its policy")
	}
	status, _ := fake.projectAnnotation("p-alpha", trustStatusKey)
	if want := `{"name":"deploy","ready":false,"reason":"WriteFailed"`; !strings.Contains(status, want) {
		t.Errorf("status = %s, want %s", status, want)
	}
}

// TestReconcileLeavesALoginRoleWhosePolicyHasTheTextOfAnotherWriter checks a
// policy of the service that has the text of another writer after a restart.
// The service keeps that text, writes the reason WriteFailed, and neither
// writes nor deletes the login role that names the policy, because a login
// role of that writer can name the same policy.
func TestReconcileLeavesALoginRoleWhosePolicyHasTheTextOfAnotherWriter(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", trusted(oneStatement))
	setup := newTrustSetup(t, fake)
	setup.syncer.reconcile(context.Background())
	if _, ok := setup.bao.login(githubMount, "c-1_p-alpha_deploy"); !ok {
		t.Fatal("the first run wrote no login role")
	}

	foreign := "path \"secret/*\" {\n  capabilities = [\"read\"]\n}\n"
	setup.bao.setPolicy(policyNameOf("p-alpha", "project-member"), foreign)
	w := setup.syncer.openbao
	w.mu.Lock()
	w.verified = make(map[string]map[string]time.Time)
	w.credentials = make(map[string]map[string]error)
	w.logins = nil
	w.mu.Unlock()
	setup.bao.reset()
	setup.syncer.reconcile(context.Background())

	if got, _ := setup.bao.policy(policyNameOf("p-alpha", "project-member")); got != foreign {
		t.Errorf("policy = %q, want the text of the other writer", got)
	}
	for _, req := range setup.bao.loginRequests() {
		if req.method != http.MethodGet {
			t.Errorf("%s %s, want no write of a login role", req.method, req.path)
		}
	}
	status, _ := fake.projectAnnotation("p-alpha", trustStatusKey)
	if want := `{"name":"deploy","ready":false,"reason":"WriteFailed"`; !strings.Contains(status, want) {
		t.Errorf("status = %s, want %s", status, want)
	}
}

// trustProjectFrame returns the Project object p-alpha of acctCluster with
// annotations, as a project watch event has it.
func trustProjectFrame(t *testing.T, annotations map[string]string) json.RawMessage {
	t.Helper()
	var object projectObject
	object.Metadata.Name = "p-alpha"
	object.Metadata.Namespace = acctCluster
	object.Metadata.ResourceVersion = "2"
	object.Metadata.Annotations = annotations
	object.Spec.ClusterName = acctCluster
	object.Spec.DisplayName = "p-alpha"
	data, err := json.Marshal(object)
	if err != nil {
		t.Fatalf("encode the project: %v", err)
	}
	return data
}

func TestProjectWatchQueuesNoWorkForTheOwnStatusWrite(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", trusted(oneStatement))
	setup := newTrustSetup(t, fake)
	setup.syncer.reconcile(context.Background())
	status, ok := fake.projectAnnotation("p-alpha", trustStatusKey)
	if !ok {
		t.Fatal("the run wrote no status")
	}

	watches := setup.syncer.newWatchSet()
	watch := newClusterWatch(10)
	watches.watchers[acctCluster] = watch
	apply := func(annotations map[string]string) {
		t.Helper()
		item, err := setup.syncer.decodeProject(trustProjectFrame(t, annotations))
		if err != nil {
			t.Fatalf("decode the project: %v", err)
		}
		setup.syncer.applyProject(context.Background(), watches, watchModified, item)
	}

	apply(map[string]string{trustKey: oneStatement, trustStatusKey: status})
	if !watch.projects.idle() {
		t.Error("the event of the own status write queued the project, want no work")
	}
	if got := setup.syncer.projectsOf(acctCluster)["p-alpha"].trustStatus; got != status {
		t.Errorf("status in the snapshot = %q, want the written status", got)
	}
	if strings.Contains(setup.logs.String(), `msg="project changed"`) {
		t.Errorf("the status write is a project change:\n%s", setup.logs.String())
	}

	apply(map[string]string{trustKey: twoStatements, trustStatusKey: status})
	if watch.projects.idle() {
		t.Error("a new trust document queued no work, want the project in the queue")
	}
	if !strings.Contains(setup.logs.String(), "trust_changed=true") {
		t.Errorf("the change line has no trust_changed=true:\n%s", setup.logs.String())
	}
}

func TestReconcileDeletesTheStaleLoginRoles(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	markedProject(fake, "p-acct")
	fake.addProject("p-alpha", trusted(oneStatement))
	fake.addUnlistedProject("p-new", nil)
	setup := newTrustSetup(t, fake)
	policyOf := func(cluster, project, role string) map[string]any {
		return map[string]any{"token_policies": []any{"kubernetes-" + cluster + "-" + project + "-" + role}}
	}
	admin := map[string]any{"token_policies": []any{"admin"}}
	// The project of this role is known, but it has no statement of that name.
	setup.bao.setLogin(githubMount, "c-1_p-alpha_old", policyOf("c-1", "p-alpha", "read-only"))
	// Rancher answers 404 for the project of this role.
	setup.bao.setLogin(githubMount, "c-1_p-gone_ci", policyOf("c-1", "p-gone", "project-owner"))
	// The project of this role exists, but the project list does not have it.
	setup.bao.setLogin(githubMount, "c-1_p-new_ci", policyOf("c-1", "p-new", "read-only"))
	// The project of this role is known, but the run does not check it.
	setup.bao.setLogin(awsAuthPath, "c-1_p-acct_ci", policyOf("c-1", "p-acct", "read-only"))
	// The cluster of this role is not a cluster of the run.
	setup.bao.setLogin(githubMount, "c-9_p-gone_ci", policyOf("c-9", "p-gone", "read-only"))
	// Another writer owns these roles. Their names have the form of the
	// service, but their policies are not policies of the service for the
	// project of the name.
	setup.bao.setLogin(githubMount, "c-1_infra_deploy", admin)
	setup.bao.setLogin(githubMount, "c-1_p-other_ci", policyOf("c-1", "p-gone", "project-owner"))
	setup.bao.setLogin(githubMount, "c-1_p-moved_ci", policyOf("c-9", "p-moved", "project-owner"))
	// These names are not names of the service. The second name has the form
	// of an earlier release, without the cluster id. The project part of the
	// third name is not a DNS label.
	setup.bao.setLogin(awsAuthPath, "admin-deploy", admin)
	setup.bao.setLogin(awsAuthPath, "p-alpha_old", admin)
	setup.bao.setLogin(awsAuthPath, "c-1_ops_team_ci", admin)

	setup.syncer.reconcile(context.Background())

	wantJWT := []string{"c-1_infra_deploy", "c-1_p-alpha_deploy", "c-1_p-moved_ci", "c-1_p-new_ci", "c-1_p-other_ci", "c-9_p-gone_ci"}
	if got := setup.bao.loginNames(githubMount); !slices.Equal(got, wantJWT) {
		t.Errorf("JWT roles = %v, want %v", got, wantJWT)
	}
	if got, want := setup.bao.loginNames(awsAuthPath), []string{"admin-deploy", "c-1_ops_team_ci", "c-1_p-acct_ci", "p-alpha_old"}; !slices.Equal(got, want) {
		t.Errorf("AWS roles = %v, want %v", got, want)
	}
	// The service reads a role before a delete, and before it asks Rancher
	// for a project that neither the run nor the project watch has.
	var reads []string
	for _, req := range setup.bao.loginRequests() {
		if req.method == http.MethodGet && req.query.Get("list") != "true" {
			reads = append(reads, strings.TrimPrefix(req.path, "/v1/"+githubMount+"/role/"))
		}
	}
	slices.Sort(reads)
	if want := []string{"c-1_infra_deploy", "c-1_p-alpha_old", "c-1_p-gone_ci", "c-1_p-moved_ci", "c-1_p-new_ci", "c-1_p-other_ci"}; !slices.Equal(reads, want) {
		t.Errorf("reads of login roles = %v, want %v", reads, want)
	}
	for project, want := range map[string]int{"p-gone": 1, "p-new": 1, "infra": 0, "p-other": 0, "p-moved": 0} {
		if got := fake.requestsOfPath(projectsPath + "/" + acctCluster + ":" + project); len(got) != want {
			t.Errorf("project requests for %s = %d, want %d", project, len(got), want)
		}
	}
	if got := fake.requestsOfPath(projectsPath + "/c-9:p-gone"); len(got) != 0 {
		t.Errorf("project requests for a cluster outside the run = %d, want 0", len(got))
	}
	logs := setup.logs.String()
	for _, line := range []string{
		`level=DEBUG msg="the login role has no policy of the service, so the service keeps it" mount=auth/jwt/github name=c-1_infra_deploy`,
		`level=DEBUG msg="the login role has no policy of the service, so the service keeps it" mount=auth/jwt/github name=c-1_p-other_ci`,
		`level=DEBUG msg="the login role has no policy of the service, so the service keeps it" mount=auth/jwt/github name=c-1_p-moved_ci`,
		`level=DEBUG msg="the login roles have no name of the service, so the service keeps them" count=3`,
	} {
		if !strings.Contains(logs, line) {
			t.Errorf("no line %s:\n%s", line, logs)
		}
	}
	if !strings.Contains(logs, "errors=0") {
		t.Errorf("the run has errors:\n%s", logs)
	}
}

// TestReconcileKeepsALoginRoleOfAnotherWriterWithTheNameOfAProject checks a
// login role of another writer whose name has the form of the service, for a
// project that a cluster member created with that name.
func TestReconcileKeepsALoginRoleOfAnotherWriterWithTheNameOfAProject(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("infra", nil)
	setup := newTrustSetup(t, fake)
	admin := map[string]any{"token_policies": []any{"admin"}}
	setup.bao.setLogin(githubMount, "c-1_infra_deploy", admin)

	setup.syncer.reconcile(context.Background())

	if got, ok := setup.bao.login(githubMount, "c-1_infra_deploy"); !ok || !reflect.DeepEqual(got, admin) {
		t.Errorf("login role c-1_infra_deploy = %v, present %v; want the role of the other writer", got, ok)
	}
	line := `level=DEBUG msg="the login role has no policy of the service, so the service keeps it" mount=auth/jwt/github name=c-1_infra_deploy`
	if !strings.Contains(setup.logs.String(), line) {
		t.Errorf("no line %s:\n%s", line, setup.logs.String())
	}
}

// TestReconcileKeepsALoginRoleWithAPolicyOfAnotherWriter checks a login role
// of another writer whose first policy has the name of a policy of the
// service, and the text of the other writer.
func TestReconcileKeepsALoginRoleWithAPolicyOfAnotherWriter(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("grafana", nil)
	setup := newTrustSetup(t, fake)
	operatorObjects(setup.bao)
	setup.bao.setLogin(githubMount, "c-1_grafana_dashboards", map[string]any{
		"role_type":      "jwt",
		"token_policies": []any{policyNameOf("grafana", "project-member")},
	})

	setup.syncer.reconcile(context.Background())

	if _, ok := setup.bao.login(githubMount, "c-1_grafana_dashboards"); !ok {
		t.Error("the service deleted the login role of the other writer")
	}
}

// TestProjectEventKeepsALoginRoleOfAnotherWriterInTheStatus checks a status
// that names a login role of another writer with the name form of the
// project. A tenant can edit the status when the admission policy is off.
func TestProjectEventKeepsALoginRoleOfAnotherWriterInTheStatus(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", trusted(oneStatement))
	setup := newTrustSetup(t, fake)
	setup.syncer.reconcile(context.Background())

	admin := map[string]any{"token_policies": []any{"admin"}}
	setup.bao.setLogin(githubMount, "c-1_p-alpha_ops", admin)
	status := `{"statements":[{"name":"ops","ready":true,"login":{"path":"auth/jwt/github","role":"c-1_p-alpha_ops"}}]}`
	fake.editProject("p-alpha", func(p *storedProject) { p.annotations[trustStatusKey] = status })
	setup.bao.reset()

	listTrustProject(t, setup, "p-alpha")

	if got, ok := setup.bao.login(githubMount, "c-1_p-alpha_ops"); !ok || !reflect.DeepEqual(got, admin) {
		t.Errorf("login role c-1_p-alpha_ops = %v, present %v; want the role of the other writer", got, ok)
	}
}

func TestReconcileGivesMethodDisabledForAMissingAuthMount(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", trusted(twoStatements))
	setup := newOpenBaoSetup(t, fake, withTrust(trustRulesPath))
	setup.bao.addAuthMount(awsAuthPath)

	setup.syncer.reconcile(context.Background())

	status, _ := fake.projectAnnotation("p-alpha", trustStatusKey)
	want := `{"observedHash":"` + trustHash(twoStatements) + `","observedAt":"2026-01-01T00:00:00Z","statements":[` +
		`{"name":"deploy","ready":false,"reason":"MethodDisabled","message":"the login method is not enabled"},` +
		`{"name":"rotator","ready":true,"login":{"path":"auth/aws","role":"c-1_p-alpha_rotator"}}]}`
	if status != want {
		t.Errorf("status =\n%s\nwant\n%s", status, want)
	}
	if got := countRequests(setup.bao.all(), http.MethodPost, "/v1/"+githubMount+"/role/c-1_p-alpha_deploy"); got != 0 {
		t.Errorf("writes to the missing mount = %d, want 0, because the list found no mount", got)
	}
	if !strings.Contains(setup.logs.String(), "errors=0") {
		t.Errorf("the run has errors:\n%s", setup.logs.String())
	}

	fake.resetRequests()
	setup.bao.reset()
	listTrustProject(t, setup, "p-alpha")

	if got := countRequests(setup.bao.all(), http.MethodPost, "/v1/"+githubMount+"/role/c-1_p-alpha_deploy"); got != 1 {
		t.Errorf("writes of the event path = %d, want 1", got)
	}
	if got := projectPatches(fake, "p-alpha"); len(got) != 0 {
		t.Errorf("status patches = %d, want 0, because the status is the same", len(got))
	}
	if logs := setup.logs.String(); strings.Contains(logs, "level=ERROR") || strings.Contains(logs, "write failed") {
		t.Errorf("a missing mount is an error:\n%s", logs)
	}
}

func TestReconcileRemovesTheTrustStatusWithTheTrustAnnotation(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", trusted(twoStatements))
	setup := newTrustSetup(t, fake)
	setup.syncer.reconcile(context.Background())

	fake.editProject("p-alpha", func(p *storedProject) { delete(p.annotations, trustKey) })
	fake.resetRequests()
	setup.syncer.reconcile(context.Background())

	patches := projectPatches(fake, "p-alpha")
	if len(patches) != 1 {
		t.Fatalf("status patches = %d, want 1", len(patches))
	}
	if want := `{"metadata":{"annotations":{"managed.drover.evil8.io/trust-policy-status":null}}}`; patches[0].body != want {
		t.Errorf("patch body = %s, want %s", patches[0].body, want)
	}
	if got := patches[0].header.Get("Content-Type"); got != mergePatchType {
		t.Errorf("content type = %q, want %q", got, mergePatchType)
	}
	if _, ok := fake.projectAnnotation("p-alpha", trustStatusKey); ok {
		t.Error("the status annotation exists, want it removed")
	}
	if got := append(setup.bao.loginNames(githubMount), setup.bao.loginNames(awsAuthPath)...); len(got) != 0 {
		t.Errorf("login roles = %v, want none", got)
	}

	fake.resetRequests()
	setup.syncer.reconcile(context.Background())
	if got := projectPatches(fake, "p-alpha"); len(got) != 0 {
		t.Errorf("status patches without a status = %d, want 0", len(got))
	}
}

func TestReconcileWritesTheReasonOfAnInvalidDocument(t *testing.T) {
	t.Parallel()
	document := `{"statements": [{"name": "secret-value"`
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", trusted(document))
	setup := newTrustSetup(t, fake)

	setup.syncer.reconcile(context.Background())

	status, _ := fake.projectAnnotation("p-alpha", trustStatusKey)
	want := `{"observedHash":"` + trustHash(document) + `","observedAt":"2026-01-01T00:00:00Z",` +
		`"error":{"reason":"InvalidJSON","message":"the annotation value is not valid JSON"}}`
	if status != want {
		t.Errorf("status =\n%s\nwant\n%s", status, want)
	}
	logs := setup.logs.String()
	if !strings.Contains(logs, `msg="the trust document is not valid" cluster=c-1 project=p-alpha reason=InvalidJSON`) {
		t.Errorf("no line for the invalid document:\n%s", logs)
	}
	if strings.Contains(logs, "secret-value") {
		t.Errorf("the logs have the document:\n%s", logs)
	}
}

func TestReconcileKeepsTheRoleOfAProjectWhoseNameStartsWithAnotherProjectName(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p", trusted(`{"statements":[{"name":"alpha-deploy","jwt":{"issuer":"github","claims":{"repository_id":"1"}},"role":"read-only"}]}`))
	fake.addProject("p-alpha", trusted(oneStatement))
	setup := newTrustSetup(t, fake)

	setup.syncer.reconcile(context.Background())
	setup.clock.advance(openbaoVerifyAfter)
	setup.syncer.reconcile(context.Background())

	if got := setup.bao.loginNames(githubMount); !slices.Equal(got, []string{"c-1_p-alpha_deploy", "c-1_p_alpha-deploy"}) {
		t.Errorf("JWT roles = %v, want c-1_p-alpha_deploy and c-1_p_alpha-deploy", got)
	}
	for _, req := range setup.bao.loginRequests() {
		if req.method == http.MethodDelete {
			t.Errorf("DELETE %s, want no delete", req.path)
		}
	}
	for project, role := range map[string]string{"p": "c-1_p_alpha-deploy", "p-alpha": "c-1_p-alpha_deploy"} {
		status, _ := fake.projectAnnotation(project, trustStatusKey)
		if !strings.Contains(status, `"ready":true,"login":{"path":"auth/jwt/github","role":"`+role+`"}`) {
			t.Errorf("status of %s = %s, want the ready role %s", project, status, role)
		}
	}
	if logs := setup.logs.String(); strings.Contains(logs, "errors=1") {
		t.Errorf("the run has an error:\n%s", logs)
	}
}

func TestReconcileGivesAProjectNameInTwoClustersTheNamesOfItsCluster(t *testing.T) {
	t.Parallel()
	clusters := newTwoClusters(t)
	fakes := map[string]*accountsFake{acctCluster: clusters.first, otherCluster: clusters.second}
	for _, fake := range fakes {
		fake.addProject("p-alpha", trusted(oneStatement))
	}
	setup := newTrustSetup(t, clusters.first, clusters.rancherURL(t))
	clusters.second.mu.Lock()
	clusters.second.tokenClock = setup.clock.Now
	clusters.second.mu.Unlock()

	setup.syncer.reconcile(context.Background())

	for cluster, fake := range fakes {
		nsName := "drover-" + cluster + "-p-alpha"
		if fake.namespaceUID(nsName) == "" {
			t.Errorf("cluster %s has no account namespace %s", cluster, nsName)
		}
		fake.mu.Lock()
		names := sortedKeys(fake.clusterRoleBindings)
		subjects := make(map[string]bool)
		for _, b := range fake.clusterRoleBindings {
			for _, s := range b.Subjects {
				subjects[s.Namespace] = true
			}
		}
		fake.mu.Unlock()
		want := []string{
			nsName + "-project-member-create-ns", nsName + "-project-member-namespaces",
			nsName + "-project-owner-create-ns", nsName + "-project-owner-namespaces",
			nsName + "-read-only-namespaces",
		}
		if !slices.Equal(names, want) || len(subjects) != 1 || !subjects[nsName] {
			t.Errorf("cluster role bindings of %s = %v with subjects in %v, want %v with subjects in %s", cluster, names, subjects, want, nsName)
		}
		role, _ := setup.bao.role(cluster, "p-alpha-project-member")
		if got := role["allowed_kubernetes_namespaces"]; !reflect.DeepEqual(got, []any{nsName}) {
			t.Errorf("namespaces of the OpenBao role of %s = %v, want %s", cluster, got, nsName)
		}
		login, _ := setup.bao.login(githubMount, cluster+"_p-alpha_deploy")
		if got, want := login["token_policies"], []any{"kubernetes-" + cluster + "-p-alpha-project-member"}; !reflect.DeepEqual(got, want) {
			t.Errorf("policies of the login role of %s = %v, want %v", cluster, got, want)
		}
		status, _ := fake.projectAnnotation("p-alpha", trustStatusKey)
		if want := `{"name":"deploy","ready":true,"login":{"path":"auth/jwt/github","role":"` + cluster + `_p-alpha_deploy"}}`; !strings.Contains(status, want) {
			t.Errorf("status of p-alpha in %s = %s, want %s", cluster, status, want)
		}
	}
	if logs := setup.logs.String(); !strings.Contains(logs, "errors=0") {
		t.Errorf("the run has errors:\n%s", logs)
	}

	setup.clock.advance(openbaoVerifyAfter)
	setup.bao.reset()
	setup.syncer.reconcile(context.Background())

	if got := setup.bao.loginNames(githubMount); !slices.Equal(got, []string{"c-1_p-alpha_deploy", "c-2_p-alpha_deploy"}) {
		t.Errorf("JWT roles after the second run = %v, want c-1_p-alpha_deploy and c-2_p-alpha_deploy", got)
	}
	for _, req := range setup.bao.loginRequests() {
		if req.method == http.MethodDelete {
			t.Errorf("DELETE %s, want no delete", req.path)
		}
	}

	// The project of c-2 removes its statement.
	clusters.second.editProject("p-alpha", func(p *storedProject) { delete(p.annotations, trustKey) })
	setup.clock.advance(openbaoVerifyAfter)
	setup.bao.reset()
	setup.syncer.reconcile(context.Background())

	if got := setup.bao.loginNames(githubMount); !slices.Equal(got, []string{"c-1_p-alpha_deploy"}) {
		t.Errorf("JWT roles after the remove in c-2 = %v, want c-1_p-alpha_deploy", got)
	}
	var deletes []string
	for _, req := range setup.bao.loginRequests() {
		if req.method == http.MethodDelete {
			deletes = append(deletes, req.path)
		}
	}
	if want := []string{"/v1/" + githubMount + "/role/c-2_p-alpha_deploy"}; !slices.Equal(deletes, want) {
		t.Errorf("deletes after the remove in c-2 = %v, want %v", deletes, want)
	}
}

func TestRefreshTrustTakesTheProjectFromTheSnapshot(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", trusted(twoStatements))
	setup := newTrustSetup(t, fake)
	setup.syncer.reconcile(context.Background())
	listed := map[string]map[string]project{acctCluster: setup.syncer.projectsOf(acctCluster)}
	ready := map[string]openbaoTarget{acctCluster: {tenants: []string{"p-alpha"}}}
	rotatorPath := "/v1/auth/aws/role/c-1_p-alpha_rotator"

	// A project event after the project list of the run narrows the
	// document.
	fake.editProject("p-alpha", func(p *storedProject) { p.annotations[trustKey] = oneStatement })
	listTrustProject(t, setup, "p-alpha")
	if _, ok := setup.bao.login(awsAuthPath, "c-1_p-alpha_rotator"); ok {
		t.Fatal("the event kept the role of the removed statement")
	}
	// The project watch stores the status that the event wrote.
	watchProject(t, setup, "p-alpha")
	setup.bao.reset()
	fake.resetRequests()

	errs := setup.syncer.refreshTrust(context.Background(), serviceToken, []string{acctCluster}, ready, listed, setup.syncer.trustRules())

	if errs != 0 {
		t.Errorf("errors = %d, want 0", errs)
	}
	if got := countRequests(setup.bao.all(), http.MethodPost, rotatorPath); got != 0 {
		t.Errorf("writes of the removed role = %d, want 0", got)
	}
	if _, ok := setup.bao.login(awsAuthPath, "c-1_p-alpha_rotator"); ok {
		t.Error("the run wrote the role of the removed statement again")
	}
	if got := projectPatches(fake, "p-alpha"); len(got) != 0 {
		t.Errorf("status patches = %d, want 0, because the event wrote the status", len(got))
	}

	// A project event deletes the project from the snapshot.
	if !setup.syncer.deleteProject(acctCluster, "p-alpha") {
		t.Fatalf("the snapshot has no cluster %s", acctCluster)
	}
	setup.bao.reset()
	fake.resetRequests()

	errs = setup.syncer.refreshTrust(context.Background(), serviceToken, []string{acctCluster}, ready, listed, setup.syncer.trustRules())

	if errs != 0 {
		t.Errorf("errors = %d, want 0", errs)
	}
	for _, req := range setup.bao.loginRequests() {
		if req.method != http.MethodGet {
			t.Errorf("%s %s for a project that the snapshot does not have", req.method, req.path)
		}
	}
	if got := projectPatches(fake, "p-alpha"); len(got) != 0 {
		t.Errorf("status patches = %d, want 0", len(got))
	}
}

func TestProjectEventDeletesEachRoleOfALongStatusOnce(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", trusted(oneStatement))
	setup := newTrustSetup(t, fake)
	setup.syncer.reconcile(context.Background())

	entries := make([]string, 0, 3000)
	for i := range 3000 {
		entries = append(entries, fmt.Sprintf(`{"name":"s","ready":true,"login":{"path":"auth/aws","role":"c-1_p-alpha_s%d"}}`, i%10))
	}
	for i := range 10 {
		setup.bao.setLogin(awsAuthPath, fmt.Sprintf("c-1_p-alpha_s%d", i), map[string]any{"token_policies": []any{"kubernetes-c-1-p-alpha-read-only"}})
	}
	// The status is above the size limit of a status from Rancher, so the
	// test puts it into the snapshot directly.
	item := setup.syncer.projectsOf(acctCluster)["p-alpha"]
	item.trustStatus = `{"statements":[` + strings.Join(entries, ",") + `]}`
	if !setup.syncer.setProject(acctCluster, "p-alpha", item) {
		t.Fatalf("the snapshot has no cluster %s", acctCluster)
	}
	setup.bao.reset()
	offset := len(setup.logs.String())

	setup.syncer.keepProjectTrust(context.Background(), serviceToken, acctCluster, "p-alpha")

	limit := setup.syncer.trustRules().maxStatements + 1
	deletes := 0
	for _, req := range setup.bao.loginRequests() {
		if req.method == http.MethodDelete {
			deletes++
		}
	}
	if deletes == 0 || deletes > limit {
		t.Errorf("delete requests = %d, want 1 to %d", deletes, limit)
	}
	if lines := strings.Count(setup.logs.String()[offset:], "kind=aws-role action=delete"); lines != deletes {
		t.Errorf("delete lines = %d, want %d", lines, deletes)
	}
}

func TestProjectEventKeepsTheRolesOfAStatusThatTheProjectDoesNotOwn(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", trusted(oneStatement))
	fake.addProject("p-beta", trusted(oneStatement))
	setup := newTrustSetup(t, fake)
	setup.syncer.reconcile(context.Background())

	keys := []loginKey{
		// The role of another project.
		{mount: githubMount, name: "c-1_p-beta_deploy"},
		// The role of a project with the same name in another cluster.
		{mount: githubMount, name: "c-2_p-alpha_deploy"},
		// A role name of an earlier release, of another project.
		{mount: githubMount, name: "p-beta_deploy"},
		// A mount that the rules file does not have.
		{mount: "auth/jwt/other", name: "c-1_p-alpha_deploy"},
		// A role name with path text.
		{mount: githubMount, name: "c-1_p-alpha_deploy/../../../../sys/policies/acl/admin"},
	}
	run := &trustRun{rules: setup.syncer.trustRules()}
	if !setup.syncer.ownsLogin(run, acctCluster, "p-alpha", loginKey{mount: githubMount, name: "c-1_p-alpha_deploy"}) {
		t.Error("p-alpha does not own its own role, want it to own the role")
	}
	entries := make([]string, 0, len(keys))
	for _, key := range keys {
		if setup.syncer.ownsLogin(run, acctCluster, "p-alpha", key) {
			t.Errorf("p-alpha owns %s %s, want no owner", key.mount, key.name)
		}
		data, err := json.Marshal(statementStatus{Name: "x", Ready: true, Login: &loginRef{Path: key.mount, Role: key.name}})
		if err != nil {
			t.Fatalf("encode the entry: %v", err)
		}
		entries = append(entries, string(data))
	}
	status := `{"statements":[` + strings.Join(entries, ",") + `]}`
	fake.editProject("p-alpha", func(p *storedProject) { p.annotations[trustStatusKey] = status })
	setup.bao.setLogin(githubMount, "p-beta_deploy", map[string]any{"token_policies": []any{"kubernetes-c-1-p-beta-project-member"}})
	setup.bao.reset()

	listTrustProject(t, setup, "p-alpha")

	for _, req := range setup.bao.all() {
		if req.method == http.MethodDelete {
			t.Errorf("DELETE %s, want no delete", req.path)
		}
	}
	for _, name := range []string{"c-1_p-beta_deploy", "p-beta_deploy"} {
		if _, ok := setup.bao.login(githubMount, name); !ok {
			t.Errorf("the role %s of p-beta is gone", name)
		}
	}
}

func TestReconcileDeletesTheOldLoginRoleOfAStatusAfterTheUpgrade(t *testing.T) {
	t.Parallel()
	// The status of an earlier release names the role without the cluster id.
	status := `{"observedHash":"` + trustHash(oneStatement) + `","observedAt":"2026-01-01T00:00:00Z","statements":[` +
		`{"name":"deploy","ready":true,"login":{"path":"auth/jwt/github","role":"p-alpha_deploy"}}]}`
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", func(p *storedProject) {
		p.annotations = map[string]string{trustKey: oneStatement, trustStatusKey: status}
	})
	setup := newTrustSetup(t, fake)
	policy := map[string]any{"token_policies": []any{"kubernetes-c-1-p-alpha-project-member"}}
	setup.bao.setLogin(githubMount, "p-alpha_deploy", policy)
	// No status names this role.
	setup.bao.setLogin(githubMount, "p-alpha_other", policy)

	setup.syncer.reconcile(context.Background())

	if got, want := setup.bao.loginNames(githubMount), []string{"c-1_p-alpha_deploy", "p-alpha_other"}; !slices.Equal(got, want) {
		t.Errorf("JWT roles = %v, want %v", got, want)
	}
	if got := countRequests(setup.bao.all(), http.MethodDelete, "/v1/"+githubMount+"/role/p-alpha_deploy"); got != 1 {
		t.Errorf("deletes of the old role = %d, want 1", got)
	}
	written, _ := fake.projectAnnotation("p-alpha", trustStatusKey)
	if want := `{"name":"deploy","ready":true,"login":{"path":"auth/jwt/github","role":"c-1_p-alpha_deploy"}}`; !strings.Contains(written, want) {
		t.Errorf("status = %s, want %s", written, want)
	}
	if logs := setup.logs.String(); !strings.Contains(logs, "errors=0") {
		t.Errorf("the run has errors:\n%s", logs)
	}
}

func TestOwnsLoginAcceptsTheOldNameFormOnlyForAProjectNameOfOneCluster(t *testing.T) {
	t.Parallel()
	setup := newTrustSetup(t, newAccountsFake(t))
	run := &trustRun{rules: setup.syncer.trustRules()}
	old := loginKey{mount: githubMount, name: "p-alpha_deploy"}

	setup.syncer.setClusters(map[string]map[string]project{acctCluster: {"p-alpha": {}}, otherCluster: {"p-beta": {}}})
	if !setup.syncer.ownsLogin(run, acctCluster, "p-alpha", old) {
		t.Error("p-alpha does not own its old role, want it to own the role")
	}
	if setup.syncer.ownsLogin(run, acctCluster, "p-alpha", loginKey{mount: githubMount, name: "p-beta_deploy"}) {
		t.Error("p-alpha owns the old role of p-beta, want no owner")
	}

	// The old role of a project name in two clusters can belong to either
	// project.
	setup.syncer.setClusters(map[string]map[string]project{acctCluster: {"p-alpha": {}}, otherCluster: {"p-alpha": {}}})
	if setup.syncer.ownsLogin(run, acctCluster, "p-alpha", old) {
		t.Error("p-alpha of c-1 owns the old role of a name of two clusters, want no owner")
	}
}

func TestReconcileKeepsAStaleLoginRoleWhoseReadFails(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", nil)
	setup := newTrustSetup(t, fake)
	setup.bao.setLogin(githubMount, "c-1_p-gone_ci", map[string]any{"token_policies": []any{"kubernetes-c-1-p-gone-project-owner"}})
	setup.bao.fail(githubMount+"/role/c-1_p-gone_ci", http.StatusInternalServerError)

	setup.syncer.reconcile(context.Background())

	if _, ok := setup.bao.login(githubMount, "c-1_p-gone_ci"); !ok {
		t.Error("the role is gone, want it kept")
	}
	if got := fake.requestsOfPath(projectsPath + "/" + acctCluster + ":p-gone"); len(got) != 0 {
		t.Errorf("project requests for p-gone = %d, want 0", len(got))
	}
	logs := setup.logs.String()
	if !strings.Contains(logs, `level=ERROR msg="the OpenBao login role read failed" mount=auth/jwt/github name=c-1_p-gone_ci`) || !strings.Contains(logs, "errors=1") {
		t.Errorf("no error line and no error count for the failed read:\n%s", logs)
	}
}

func TestReconcileKeepsTheRoleOfAFailedWrite(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", trusted(oneStatement))
	setup := newTrustSetup(t, fake)
	setup.syncer.reconcile(context.Background())
	before, ok := setup.bao.login(githubMount, "c-1_p-alpha_deploy")
	if !ok {
		t.Fatal("the first run wrote no role")
	}

	changed := `{"statements":[{"name":"deploy","jwt":{"issuer":"github","claims":{"repository_id":"123456789","ref":"refs/heads/main"}},"role":"project-member"}]}`
	fake.editProject("p-alpha", func(p *storedProject) { p.annotations[trustKey] = changed })
	setup.bao.fail(githubMount+"/role/c-1_p-alpha_deploy", http.StatusInternalServerError)
	setup.bao.reset()
	offset := len(setup.logs.String())
	setup.syncer.reconcile(context.Background())

	status, _ := fake.projectAnnotation("p-alpha", trustStatusKey)
	want := `{"observedHash":"` + trustHash(changed) + `","observedAt":"2026-01-01T00:00:00Z","statements":[` +
		`{"name":"deploy","ready":false,"reason":"WriteFailed","message":"the login role write in OpenBao failed"}]}`
	if status != want {
		t.Errorf("status =\n%s\nwant\n%s", status, want)
	}
	if after, _ := setup.bao.login(githubMount, "c-1_p-alpha_deploy"); !reflect.DeepEqual(after, before) {
		t.Errorf("role after the failed write =\n%v\nwant the role of the first run\n%v", after, before)
	}
	for _, req := range setup.bao.loginRequests() {
		if req.method == http.MethodDelete {
			t.Errorf("DELETE %s, want no delete", req.path)
		}
	}
	logs := setup.logs.String()[offset:]
	if !strings.Contains(logs, `msg="the OpenBao jwt-role write failed" cluster=c-1 name=c-1_p-alpha_deploy`) || !strings.Contains(logs, "errors=1") {
		t.Errorf("no error line and no error count for the failed write:\n%s", logs)
	}
}

func TestReconcileLeavesTheMountOfARemovedIssuer(t *testing.T) {
	t.Parallel()
	data, err := os.ReadFile(trustRulesPath)
	if err != nil {
		t.Fatalf("read the rules: %v", err)
	}
	path := filepath.Join(t.TempDir(), "rules.json")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("write the rules: %v", err)
	}
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", trusted(twoStatements))
	setup := newTrustSetup(t, fake, withTrust(path))
	setup.syncer.reconcile(context.Background())

	var rules map[string]any
	if err := json.Unmarshal(data, &rules); err != nil {
		t.Fatalf("decode the rules: %v", err)
	}
	delete(rules["jwtIssuers"].(map[string]any), "github")
	if err := os.WriteFile(path, must(json.Marshal(rules)), 0o600); err != nil {
		t.Fatalf("write the rules: %v", err)
	}
	setup.bao.reset()
	offset := len(setup.logs.String())
	setup.syncer.reconcile(context.Background())

	status, _ := fake.projectAnnotation("p-alpha", trustStatusKey)
	want := `{"observedHash":"` + trustHash(twoStatements) + `","observedAt":"2026-01-01T00:00:00Z","statements":[` +
		`{"name":"deploy","ready":false,"reason":"UnknownIssuer","message":"the JWT issuer is not configured"},` +
		`{"name":"rotator","ready":true,"login":{"path":"auth/aws","role":"c-1_p-alpha_rotator"}}]}`
	if status != want {
		t.Errorf("status =\n%s\nwant\n%s", status, want)
	}
	for _, req := range setup.bao.all() {
		if strings.HasPrefix(req.path, "/v1/"+githubMount+"/") {
			t.Errorf("%s %s, want no request to the mount of the removed issuer", req.method, req.path)
		}
	}
	if _, ok := setup.bao.login(githubMount, "c-1_p-alpha_deploy"); !ok {
		t.Error("the role of the removed issuer is gone, want it kept")
	}
	if logs := setup.logs.String()[offset:]; !strings.Contains(logs, "errors=0") {
		t.Errorf("the run has errors:\n%s", logs)
	}
}

// newTrustGaugeSetup returns a trust setup whose meter provider has a manual
// reader.
func newTrustGaugeSetup(t *testing.T, fake *accountsFake, opts ...func(*Config)) (*openbaoSetup, *sdkmetric.ManualReader) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	return newTrustSetup(t, fake, append([]func(*Config){withReader(reader)}, opts...)...), reader
}

func withReader(reader *sdkmetric.ManualReader) func(*Config) {
	return func(cfg *Config) { cfg.MeterProvider = sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)) }
}

func withTrustInfo(cfg *Config) { cfg.TrustStatementsInfo = true }

// trustInfo returns the attributes of each data point of
// drover.sync.trust.statements.info of the project name, sorted by statement.
// It reports an error for a data point whose value is not 1.
func trustInfo(t *testing.T, reader *sdkmetric.ManualReader, name string) []map[string]string {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &data); err != nil {
		t.Fatalf("collect metrics: %v", err)
	}
	gauge, _ := findGauge(t, data, "drover.sync.trust.statements.info")
	var out []map[string]string
	for _, point := range gauge.DataPoints {
		if project, _ := point.Attributes.Value("project"); project.AsString() != name {
			continue
		}
		if point.Value != 1 {
			t.Errorf("value of the info point %s = %d, want 1", point.Attributes.Encoded(attribute.DefaultEncoder()), point.Value)
		}
		attrs := make(map[string]string, point.Attributes.Len())
		for _, kv := range point.Attributes.ToSlice() {
			attrs[string(kv.Key)] = kv.Value.AsString()
		}
		out = append(out, attrs)
	}
	slices.SortFunc(out, func(a, b map[string]string) int { return strings.Compare(a["statement"], b["statement"]) })
	return out
}

// infoAttrs returns the attributes of an info point of a statement of p-alpha
// in c-1, with more.
func infoAttrs(statement, role string, more map[string]string) map[string]string {
	out := map[string]string{"drover.cluster": "c-1", "project": "p-alpha", "statement": statement, "role": role}
	for key, value := range more {
		out[key] = value
	}
	return out
}

func TestReconcileExportsNoTrustInfoWithoutTheFlag(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", trusted(twoStatements))
	setup, reader := newTrustGaugeSetup(t, fake)

	setup.syncer.reconcile(context.Background())

	var data metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &data); err != nil {
		t.Fatalf("collect metrics: %v", err)
	}
	if _, ok := findGauge(t, data, "drover.sync.trust.statements.info"); ok {
		t.Error("the info gauge is exported, want no gauge without the flag")
	}
	m := setup.syncer.metrics
	m.trustMu.Lock()
	defer m.trustMu.Unlock()
	if points := m.trust[projectRef{cluster: acctCluster, name: "p-alpha"}]; len(points.ready) != 2 || points.info != nil {
		t.Errorf("stored points = %+v, want 2 ready points and no info points", points)
	}
}

func TestReconcileExportsTheTrustInfoOfEachValidStatement(t *testing.T) {
	t.Parallel()
	deployInfo := infoAttrs("deploy", "project-member", map[string]string{
		"method": "jwt", "issuer": "github", "claims": `{"repository_id":"123456789","ref":["refs/heads/main","refs/heads/release"]}`,
	})
	limited := func(name string) string {
		return `{"name":"` + name + `","jwt":{"issuer":"github","claims":{"repository_id":"1","ref":"refs/heads/main"}},"role":"read-only"}`
	}
	limitedInfo := func(name string) map[string]string {
		return infoAttrs(name, "read-only", map[string]string{"method": "jwt", "issuer": "github", "claims": `{"repository_id":"1","ref":"refs/heads/main"}`})
	}

	tests := []struct {
		name     string
		document string
		info     []map[string]string
		ready    []string
	}{
		{
			"jwt statement with the allowed claims of the issuer", oneStatement,
			[]map[string]string{deployInfo},
			[]string{"drover.cluster=c-1,project=p-alpha,statement=deploy 1"},
		},
		{
			"list claim",
			`{"statements":[{"name":"deploy","jwt":{"issuer":"github","claims":{"repository_id":"2","ref":["refs/heads/release","refs/heads/main"]}},"role":"project-owner"}]}`,
			[]map[string]string{infoAttrs("deploy", "project-owner", map[string]string{
				"method": "jwt", "issuer": "github", "claims": `{"repository_id":"2","ref":["refs/heads/release","refs/heads/main"]}`,
			})},
			[]string{"drover.cluster=c-1,project=p-alpha,statement=deploy 1"},
		},
		{
			"aws statement", `{"statements":[` + rotatorStatement + `]}`,
			[]map[string]string{infoAttrs("rotator", "read-only", map[string]string{"method": "aws", "arn": "arn:aws:iam::123456789012:role/rotator"})},
			[]string{"drover.cluster=c-1,project=p-alpha,statement=rotator 1"},
		},
		{
			"rejected statement",
			`{"statements":[` + deployStatement + `,{"name":"bad","jwt":{"issuer":"github","claims":{"repository_id":"1"}},"role":"admin"}]}`,
			[]map[string]string{deployInfo},
			[]string{
				"drover.cluster=c-1,project=p-alpha,reason=InvalidRole,statement=bad 0",
				"drover.cluster=c-1,project=p-alpha,statement=deploy 1",
			},
		},
		{
			"statement past the limit",
			`{"statements":[` + limited("s1") + `,` + limited("s2") + `,` + limited("s3") + `,` + limited("s4") + `]}`,
			[]map[string]string{limitedInfo("s1"), limitedInfo("s2"), limitedInfo("s3")},
			[]string{
				"drover.cluster=c-1,project=p-alpha,reason=TooManyStatements,statement=s4 0",
				"drover.cluster=c-1,project=p-alpha,statement=s1 1",
				"drover.cluster=c-1,project=p-alpha,statement=s2 1",
				"drover.cluster=c-1,project=p-alpha,statement=s3 1",
			},
		},
		{
			"document error", `{"statements": [{"name": "secret-value"`,
			nil,
			[]string{"drover.cluster=c-1,project=p-alpha,reason=InvalidJSON 0"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			fake := newAccountsFake(t)
			fake.addProject("p-alpha", trusted(tt.document))
			setup, reader := newTrustGaugeSetup(t, fake, withTrustInfo)

			setup.syncer.reconcile(context.Background())

			if got := trustInfo(t, reader, "p-alpha"); !reflect.DeepEqual(got, tt.info) {
				t.Errorf("info points =\n%v\nwant\n%v", got, tt.info)
			}
			if got := trustReadiness(t, reader, "p-alpha"); !slices.Equal(got, tt.ready) {
				t.Errorf("ready points =\n%v\nwant\n%v", got, tt.ready)
			}
			if logs := setup.logs.String(); strings.Contains(logs, "123456789\"") || strings.Contains(logs, "refs/heads") {
				t.Errorf("the logs have a claim value:\n%s", logs)
			}
		})
	}
}

func TestReconcileExportsTheTrustInfoOfAStatementThatOpenBaoDoesNotHave(t *testing.T) {
	t.Parallel()
	deployInfo := []map[string]string{infoAttrs("deploy", "project-member", map[string]string{
		"method": "jwt", "issuer": "github", "claims": `{"repository_id":"123456789","ref":["refs/heads/main","refs/heads/release"]}`,
	})}

	tests := []struct {
		name  string
		setup func(*testing.T, *accountsFake, *sdkmetric.ManualReader) *openbaoSetup
		ready string
	}{
		{"missing auth mount", func(t *testing.T, fake *accountsFake, reader *sdkmetric.ManualReader) *openbaoSetup {
			setup := newOpenBaoSetup(t, fake, withTrust(trustRulesPath), withReader(reader), withTrustInfo)
			setup.bao.addAuthMount(awsAuthPath)
			return setup
		}, "drover.cluster=c-1,project=p-alpha,reason=MethodDisabled,statement=deploy 0"},
		{"failed write", func(t *testing.T, fake *accountsFake, reader *sdkmetric.ManualReader) *openbaoSetup {
			setup := newTrustSetup(t, fake, withReader(reader), withTrustInfo)
			setup.bao.fail(githubMount+"/role/c-1_p-alpha_deploy", http.StatusInternalServerError)
			return setup
		}, "drover.cluster=c-1,project=p-alpha,reason=WriteFailed,statement=deploy 0"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			fake := newAccountsFake(t)
			fake.addProject("p-alpha", trusted(oneStatement))
			reader := sdkmetric.NewManualReader()
			setup := tt.setup(t, fake, reader)

			setup.syncer.reconcile(context.Background())

			if got := trustReadiness(t, reader, "p-alpha"); !slices.Equal(got, []string{tt.ready}) {
				t.Errorf("ready points = %v, want [%s]", got, tt.ready)
			}
			if got := trustInfo(t, reader, "p-alpha"); !reflect.DeepEqual(got, deployInfo) {
				t.Errorf("info points =\n%v\nwant\n%v", got, deployInfo)
			}
		})
	}
}

// trustReadiness returns the data points of drover.sync.trust.statements.ready of
// the project name, each as its encoded attributes and its value, sorted.
func trustReadiness(t *testing.T, reader *sdkmetric.ManualReader, name string) []string {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &data); err != nil {
		t.Fatalf("collect metrics: %v", err)
	}
	gauge, _ := findGauge(t, data, "drover.sync.trust.statements.ready")
	var out []string
	for _, point := range gauge.DataPoints {
		if project, _ := point.Attributes.Value("project"); project.AsString() == name {
			out = append(out, fmt.Sprintf("%s %d", point.Attributes.Encoded(attribute.DefaultEncoder()), point.Value))
		}
	}
	slices.Sort(out)
	return out
}

func TestReconcileExportsOneTrustPointPerStatement(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", trusted(twoStatements))
	setup, reader := newTrustGaugeSetup(t, fake)

	setup.syncer.reconcile(context.Background())

	want := []string{
		"drover.cluster=c-1,project=p-alpha,statement=deploy 1",
		"drover.cluster=c-1,project=p-alpha,statement=rotator 1",
	}
	if got := trustReadiness(t, reader, "p-alpha"); !slices.Equal(got, want) {
		t.Errorf("trust points =\n%v\nwant\n%v", got, want)
	}
}

func TestReconcileExportsTheReasonOfATrustStatementThatIsNotReady(t *testing.T) {
	t.Parallel()
	document := `{"statements":[` + deployStatement +
		`,{"name":"other","jwt":{"issuer":"unknown","claims":{"sub":"1"}},"role":"read-only"}` +
		`,{"name":"Secret Value","aws":{"arn":"arn:aws:iam::123456789012:role/x"},"role":"read-only"}]}`
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", trusted(document))
	setup, reader := newTrustGaugeSetup(t, fake)

	setup.syncer.reconcile(context.Background())

	want := []string{
		"drover.cluster=c-1,project=p-alpha,reason=InvalidName 0",
		"drover.cluster=c-1,project=p-alpha,reason=UnknownIssuer,statement=other 0",
		"drover.cluster=c-1,project=p-alpha,statement=deploy 1",
	}
	if got := trustReadiness(t, reader, "p-alpha"); !slices.Equal(got, want) {
		t.Errorf("trust points =\n%v\nwant\n%v", got, want)
	}
}

func TestReconcileExportsOneTrustPointForADocumentError(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", trusted(`{"statements": [{"name": "secret-value"`))
	setup, reader := newTrustGaugeSetup(t, fake)

	setup.syncer.reconcile(context.Background())

	want := []string{"drover.cluster=c-1,project=p-alpha,reason=InvalidJSON 0"}
	if got := trustReadiness(t, reader, "p-alpha"); !slices.Equal(got, want) {
		t.Errorf("trust points =\n%v\nwant\n%v", got, want)
	}
}

func TestReconcileRemovesTheTrustPointsOfARemovedStatementAndAnnotation(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", trusted(twoStatements))
	setup, reader := newTrustGaugeSetup(t, fake)
	setup.syncer.reconcile(context.Background())
	if got := trustReadiness(t, reader, "p-alpha"); len(got) != 2 {
		t.Fatalf("trust points after the first run = %v, want 2", got)
	}

	fake.editProject("p-alpha", func(p *storedProject) { p.annotations[trustKey] = oneStatement })
	setup.syncer.reconcile(context.Background())

	want := []string{"drover.cluster=c-1,project=p-alpha,statement=deploy 1"}
	if got := trustReadiness(t, reader, "p-alpha"); !slices.Equal(got, want) {
		t.Errorf("trust points after the statement remove =\n%v\nwant\n%v", got, want)
	}

	fake.editProject("p-alpha", func(p *storedProject) { delete(p.annotations, trustKey) })
	setup.syncer.reconcile(context.Background())

	if got := trustReadiness(t, reader, "p-alpha"); len(got) != 0 {
		t.Errorf("trust points without the trust annotation = %v, want none", got)
	}
}

func TestReconcileRemovesTheTrustPointsOfAProjectThatIsGone(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", trusted(oneStatement))
	fake.addProject("p-beta", trusted(oneStatement))
	setup, reader := newTrustGaugeSetup(t, fake)
	setup.syncer.reconcile(context.Background())
	if got := trustReadiness(t, reader, "p-alpha"); len(got) != 1 {
		t.Fatalf("trust points of p-alpha after the first run = %v, want 1", got)
	}

	fake.removeProject("p-alpha")
	setup.syncer.reconcile(context.Background())

	if got := trustReadiness(t, reader, "p-alpha"); len(got) != 0 {
		t.Errorf("trust points of the removed project = %v, want none", got)
	}
	want := []string{"drover.cluster=c-1,project=p-beta,statement=deploy 1"}
	if got := trustReadiness(t, reader, "p-beta"); !slices.Equal(got, want) {
		t.Errorf("trust points of p-beta =\n%v\nwant\n%v", got, want)
	}
}

func TestProjectWatchRemovesTheTrustPointsOfADeletedProject(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", trusted(oneStatement))
	setup, reader := newTrustGaugeSetup(t, fake)
	setup.syncer.reconcile(context.Background())
	if got := trustReadiness(t, reader, "p-alpha"); len(got) != 1 {
		t.Fatalf("trust points after the run = %v, want 1", got)
	}

	item, err := setup.syncer.decodeProject(trustProjectFrame(t, map[string]string{trustKey: oneStatement}))
	if err != nil {
		t.Fatalf("decode the project: %v", err)
	}
	setup.syncer.applyProject(context.Background(), setup.syncer.newWatchSet(), watchDeleted, item)

	if got := trustReadiness(t, reader, "p-alpha"); len(got) != 0 {
		t.Errorf("trust points after the DELETED event = %v, want none", got)
	}
}

func TestReconcileRemovesTheTrustPointsOfAClusterThatIsGone(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", trusted(oneStatement))
	setup, reader := newTrustGaugeSetup(t, fake)
	setup.syncer.reconcile(context.Background())
	if got := trustReadiness(t, reader, "p-alpha"); len(got) != 1 {
		t.Fatalf("trust points after the first run = %v, want 1", got)
	}

	fake.mu.Lock()
	names := sortedKeys(fake.projects)
	fake.mu.Unlock()
	for _, name := range names {
		fake.removeProject(name)
	}
	setup.syncer.reconcile(context.Background())

	if got := trustReadiness(t, reader, "p-alpha"); len(got) != 0 {
		t.Errorf("trust points of a cluster without projects = %v, want none", got)
	}
}

func TestReconcileKeepsTheTrustPointsOfAClusterThatFailed(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", trusted(twoStatements))
	setup, reader := newTrustGaugeSetup(t, fake)
	setup.syncer.reconcile(context.Background())

	fake.fail(http.MethodGet, namespacesPath(acctCluster), http.StatusForbidden)
	setup.syncer.reconcile(context.Background())

	want := []string{
		"drover.cluster=c-1,project=p-alpha,statement=deploy 1",
		"drover.cluster=c-1,project=p-alpha,statement=rotator 1",
	}
	if got := trustReadiness(t, reader, "p-alpha"); !slices.Equal(got, want) {
		t.Errorf("trust points of the failed cluster =\n%v\nwant\n%v", got, want)
	}
}

func TestKeepTrustStoresNoTrustPointsOfAnOldProject(t *testing.T) {
	t.Parallel()
	fake := newAccountsFake(t)
	fake.addProject("p-alpha", trusted(twoStatements))
	setup, reader := newTrustGaugeSetup(t, fake)
	setup.syncer.reconcile(context.Background())
	old := setup.syncer.projectsOf(acctCluster)["p-alpha"]
	run := &trustRun{rules: setup.syncer.trustRules(), token: serviceToken}

	// The project watch stores a narrower document while the run has the old
	// project.
	fake.editProject("p-alpha", func(p *storedProject) { p.annotations[trustKey] = oneStatement })
	listTrustProject(t, setup, "p-alpha")
	setup.syncer.keepTrust(context.Background(), run, acctCluster, "p-alpha", old)

	want := []string{"drover.cluster=c-1,project=p-alpha,statement=deploy 1"}
	if got := trustReadiness(t, reader, "p-alpha"); !slices.Equal(got, want) {
		t.Errorf("trust points after the run with the old document =\n%v\nwant\n%v", got, want)
	}

	// The project watch removes the project while the run has it.
	item, err := setup.syncer.decodeProject(trustProjectFrame(t, map[string]string{trustKey: oneStatement}))
	if err != nil {
		t.Fatalf("decode the project: %v", err)
	}
	setup.syncer.applyProject(context.Background(), setup.syncer.newWatchSet(), watchDeleted, item)
	setup.syncer.keepTrust(context.Background(), run, acctCluster, "p-alpha", old)

	if got := trustReadiness(t, reader, "p-alpha"); len(got) != 0 {
		t.Errorf("trust points after the run with the deleted project = %v, want none", got)
	}
}

// Package projectsync copies labels and annotations of a Rancher project to the
// namespaces of that project.
package projectsync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/evil8io/drover/internal/rancherclient"
)

const (
	defaultInterval  = 60 * time.Second
	maxTimeout       = 30 * time.Second
	defaultPatchRate = 10

	// maxParallelClusters is the count of clusters that one reconcile run
	// syncs at the same time.
	maxParallelClusters = 8
)

// Config configures the syncer that New returns.
type Config struct {
	// RancherURL is the Rancher URL. The scheme is http or https, and the path is empty.
	RancherURL *url.URL
	// CAFile is a PEM bundle that verifies an https URL. An empty value selects the system pool.
	CAFile string
	// InsecureSkipVerify skips the certificate verification of an https Rancher URL.
	InsecureSkipVerify bool
	// TokenFile contains the API token of the Rancher service user.
	TokenFile string
	// Labels are the label keys of a project that the service copies.
	Labels []string
	// Annotations are the annotation keys of a project that the service copies.
	Annotations []string
	// NameLabel is the label key that gets the display name of the project.
	// Empty turns the label off.
	NameLabel string
	// NameAnnotation is the annotation key that gets the display name of the
	// project. Empty turns the annotation off.
	NameAnnotation string
	// ServiceAccounts keeps one ServiceAccount per project role for every
	// project, in an account project of each cluster.
	ServiceAccounts bool
	// BoundRoles are the roles that the service binds to the ServiceAccounts
	// of every project, next to the project roles. It needs ServiceAccounts.
	BoundRoles []BoundRole
	// OpenBao writes the Kubernetes secrets engine config of every cluster
	// into OpenBao. It needs ServiceAccounts. Nil turns it off.
	OpenBao *OpenBaoConfig
	// TrustFile is the JSON file of the trust rules. With it, the service
	// writes an OpenBao login role for each valid statement of the trust
	// annotation of a project. It needs OpenBao. Empty turns it off.
	TrustFile string
	// TrustStatementsInfo exports the gauge drover.sync.trust.statements.info,
	// with the source identity and the project role of each valid statement.
	// It needs TrustFile.
	TrustStatementsInfo bool
	// Interval is the time between two runs. Zero selects 60 s.
	Interval time.Duration
	// PatchRate bounds the requests to Rancher per second that the watches of
	// one cluster send, together. Zero selects 10. The burst is the rate, and
	// at least 1.
	PatchRate float64
	// Logger gets one line per namespace, and one summary line per run. Nil selects slog.Default.
	Logger *slog.Logger
	// Version is the version in the User-Agent header. An empty value selects dev.
	Version string
	// MeterProvider creates the meter of the sync metrics, and the meter that
	// instruments the Rancher requests. Nil selects otel.GetMeterProvider().
	MeterProvider metric.MeterProvider
	// TracerProvider creates the tracer of the reconcile spans. Nil selects
	// otel.GetTracerProvider().
	TracerProvider trace.TracerProvider
}

// Syncer reconciles the namespaces of every project that the service user sees.
type Syncer struct {
	rancher        *url.URL
	tokenFile      string
	labels         []string
	annotations    []string
	nameLabel      string
	nameAnnotation string
	interval       time.Duration
	timeout        time.Duration
	patchRate      float64
	userAgent      string
	logger         *slog.Logger
	client         *http.Client
	metrics        *metrics
	tracer         trace.Tracer

	// serviceAccounts turns the accounts on.
	serviceAccounts bool
	// boundRoles are the roles that every project ServiceAccount gets next
	// to its project role.
	boundRoles []BoundRole
	// openbao writes the config of each cluster into OpenBao. Nil turns it
	// off.
	openbao *openbaoWriter

	// trustFile is the rules file, and "" when the trust feature is off.
	// trust has the last valid rules. trustReserved are the annotation keys
	// that the service copies. A trust key must not be one of them.
	trustFile     string
	trustReserved []string
	trust         atomic.Pointer[trustRules]

	// readLabels and readAnnotations are the namespace keys that the sync
	// reads. A decoded namespace keeps only these keys.
	readLabels      []string
	readAnnotations []string
	// itemCap is the byte limit of one item of a list.
	itemCap int64

	// tokenMissing keeps the last state of the token file, so that the service
	// logs one warning per state change.
	tokenMissing bool

	// watches has the namespace watch of every cluster, and the project watch.
	// Run creates it, and a direct call of reconcile leaves it nil.
	watches *watchSet

	// mu guards clusters, which the reconcile run and the project watch write,
	// and a watcher reads, and accounts, which the reconcile run and the
	// lister write, and the worker reads.
	mu       sync.RWMutex
	clusters map[string]map[string]project
	accounts map[string]accountState

	// counts are the namespace sets of the namespace count annotation, which
	// the reconcile run and the worker write.
	counts namespaceSets

	// listSeq counts the starts of the namespace lists of the reconcile runs.
	// The worker cache compares its entries with it.
	listSeq atomic.Uint64

	// selfMu guards self, the id of the service user.
	selfMu sync.Mutex
	self   string
}

// New returns a syncer for the configuration. It needs at least one label key,
// annotation key, name label key, or name annotation key.
func New(cfg Config) (*Syncer, error) {
	if cfg.RancherURL == nil {
		return nil, errors.New("the Rancher URL is required")
	}
	if cfg.RancherURL.Scheme != "http" && cfg.RancherURL.Scheme != "https" {
		return nil, fmt.Errorf("the Rancher URL scheme %q is not http or https", cfg.RancherURL.Scheme)
	}
	if cfg.RancherURL.Host == "" {
		return nil, errors.New("the Rancher URL has no host")
	}
	if p := cfg.RancherURL.Path; p != "" && p != "/" {
		return nil, fmt.Errorf("the Rancher URL path %q is not empty", p)
	}
	if cfg.TokenFile == "" {
		return nil, errors.New("the token file is required")
	}
	if len(cfg.Labels)+len(cfg.Annotations) == 0 && cfg.NameLabel == "" && cfg.NameAnnotation == "" && !cfg.ServiceAccounts {
		return nil, errors.New("at least one label key, annotation key, name label key, or name annotation key, or the service accounts, is required")
	}
	if len(cfg.BoundRoles) > 0 && !cfg.ServiceAccounts {
		return nil, errors.New("the bound roles need the service accounts")
	}
	if err := checkBoundRoles(cfg.BoundRoles); err != nil {
		return nil, err
	}
	if cfg.OpenBao != nil && !cfg.ServiceAccounts {
		return nil, errors.New("the OpenBao config needs the service accounts")
	}
	if cfg.TrustFile != "" && cfg.OpenBao == nil {
		return nil, errors.New("the trust rules need the OpenBao config")
	}
	if cfg.TrustStatementsInfo && cfg.TrustFile == "" {
		return nil, errors.New("the trust statements info needs the trust rules")
	}
	keys := slices.Concat(cfg.Labels, cfg.Annotations)
	for _, key := range []string{cfg.NameLabel, cfg.NameAnnotation} {
		if key != "" {
			keys = append(keys, key)
		}
	}
	for _, key := range keys {
		if err := checkKey(key); err != nil {
			return nil, err
		}
	}
	if err := checkRecord("label", cfg.Labels, cfg.NameLabel); err != nil {
		return nil, err
	}
	if err := checkRecord("annotation", cfg.Annotations, cfg.NameAnnotation); err != nil {
		return nil, err
	}
	if math.IsNaN(cfg.PatchRate) || math.IsInf(cfg.PatchRate, 0) {
		return nil, fmt.Errorf("the patch rate %v is not a finite number", cfg.PatchRate)
	}

	transport, err := rancherclient.Transport(cfg.CAFile, cfg.InsecureSkipVerify)
	if err != nil {
		return nil, err
	}

	rancher := *cfg.RancherURL
	rancher.Path = ""
	rancher.RawPath = ""

	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	interval := cfg.Interval
	if interval <= 0 {
		interval = defaultInterval
	}
	patchRate := cfg.PatchRate
	if patchRate <= 0 {
		patchRate = defaultPatchRate
	}
	version := cfg.Version
	if version == "" {
		version = "dev"
	}

	meterProvider := cfg.MeterProvider
	if meterProvider == nil {
		meterProvider = otel.GetMeterProvider()
	}
	m, err := newMetrics(meterProvider, cfg.TrustStatementsInfo)
	if err != nil {
		return nil, fmt.Errorf("build the sync metrics: %w", err)
	}
	tracerProvider := cfg.TracerProvider
	if tracerProvider == nil {
		tracerProvider = otel.GetTracerProvider()
	}

	readLabels, readAnnotations := namespaceKeys(cfg)

	timeout := min(interval, maxTimeout)
	userAgent := "drover/" + version
	var openbao *openbaoWriter
	if cfg.OpenBao != nil {
		if openbao, err = newOpenBaoWriter(*cfg.OpenBao, timeout, userAgent, meterProvider, tracerProvider.Tracer(tracerName)); err != nil {
			return nil, err
		}
	}

	syncer := &Syncer{
		rancher:         &rancher,
		tokenFile:       cfg.TokenFile,
		labels:          slices.Clone(cfg.Labels),
		annotations:     slices.Clone(cfg.Annotations),
		nameLabel:       cfg.NameLabel,
		nameAnnotation:  cfg.NameAnnotation,
		serviceAccounts: cfg.ServiceAccounts,
		boundRoles:      slices.Clone(cfg.BoundRoles),
		openbao:         openbao,
		trustFile:       cfg.TrustFile,
		readLabels:      readLabels,
		readAnnotations: readAnnotations,
		itemCap:         maxItem,
		interval:        interval,
		timeout:         timeout,
		patchRate:       patchRate,
		userAgent:       userAgent,
		logger:          logger,
		client:          &http.Client{Transport: rancherclient.WrapTransport(transport, meterProvider)},
		metrics:         m,
		tracer:          tracerProvider.Tracer(tracerName),
	}
	if cfg.TrustFile != "" {
		syncer.trustReserved = slices.Clone(cfg.Annotations)
		if cfg.NameAnnotation != "" {
			syncer.trustReserved = append(syncer.trustReserved, cfg.NameAnnotation)
		}
		rules, err := loadTrustRules(cfg.TrustFile, syncer.trustReserved)
		if err != nil {
			return nil, err
		}
		syncer.trust.Store(rules)
	}
	return syncer, nil
}

// trustRules returns the last valid trust rules, or nil when the trust
// feature is off.
func (s *Syncer) trustRules() *trustRules {
	return s.trust.Load()
}

// reloadTrust reads the trust rules file again. On an error it keeps the last
// valid rules, and counts the error in run.
func (s *Syncer) reloadTrust(ctx context.Context, run *counters) {
	if s.trustFile == "" {
		return
	}
	rules, err := loadTrustRules(s.trustFile, s.trustReserved)
	if err != nil {
		run.errors++
		s.logFailure(ctx, slog.LevelError, "the trust rules are not valid, so the service keeps the last valid rules", err)
		return
	}
	s.trust.Store(rules)
}

// Handler answers GET /healthz with 200 and the body ok.
func (s *Syncer) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = w.Write([]byte("ok"))
	})
	return mux
}

// Run reconciles once, then at every interval. It also keeps one namespace
// watch per cluster open, so that a new namespace gets its keys at once, and
// one project watch, so that a project change reaches its namespaces at once.
// It returns when ctx is done.
func (s *Syncer) Run(ctx context.Context) {
	s.watches = s.newWatchSet()
	defer s.watches.stop()

	s.reconcile(ctx)

	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.reconcile(ctx)
		}
	}
}

// counters are the numbers of one run, for the summary line.
type counters struct {
	clusters   int
	projects   int
	namespaces int
	patched    int
	accounts   int
	errors     int
}

// add merges the numbers of one cluster into the run.
func (c *counters) add(other counters) {
	c.projects += other.projects
	c.namespaces += other.namespaces
	c.patched += other.patched
	c.accounts += other.accounts
	c.errors += other.errors
}

func (s *Syncer) reconcile(ctx context.Context) {
	token, err := rancherclient.ReadToken(s.tokenFile)
	if err != nil {
		if !s.tokenMissing {
			s.tokenMissing = true
			s.logger.WarnContext(ctx, "the token file is not available yet", "path", s.tokenFile, "error", err.Error())
		}
		return
	}
	if s.tokenMissing {
		s.tokenMissing = false
		s.logger.InfoContext(ctx, "the token file has a token", "path", s.tokenFile)
	}

	base := ctx
	ctx, span := s.tracer.Start(ctx, "reconcile")
	defer span.End()
	start := time.Now()

	var run counters
	s.reloadTrust(ctx, &run)
	projects, err := s.projects(ctx, token)
	if err != nil {
		run.errors++
		s.logFailure(ctx, slog.LevelError, "the project list request failed", err)
		s.finishReconcile(ctx, span, run, start)
		return
	}

	clusters := s.byCluster(ctx, projects)
	s.setClusters(clusters)
	s.dropGoneTrustPoints()
	run.clusters = len(clusters)

	names := slices.Sorted(maps.Keys(clusters))
	s.counts.retain(names)
	// A watcher outlives the run, so it gets the base context, not the span.
	s.watches.update(base, names)
	s.watches.startProjects(base)
	s.watches.resetNames()

	var mu sync.Mutex
	ready := make(map[string]openbaoTarget)
	eachCluster(names, func(cluster string) {
		one := counters{projects: len(clusters[cluster])}
		target := s.syncCluster(ctx, token, cluster, clusters[cluster], &one)

		mu.Lock()
		defer mu.Unlock()
		run.add(one)
		if target != nil {
			ready[cluster] = *target
		}
	})
	if s.openbao != nil {
		s.refreshOpenBao(ctx, token, names, ready, clusters, &run)
	}

	s.finishReconcile(ctx, span, run, start)
}

// eachCluster calls fn once per cluster of names, for at most
// maxParallelClusters clusters at the same time. It returns when every call
// returns.
func eachCluster(names []string, fn func(cluster string)) {
	var (
		group sync.WaitGroup
		slots = make(chan struct{}, maxParallelClusters)
	)
	for _, cluster := range names {
		slots <- struct{}{}
		group.Add(1)
		go func() {
			defer group.Done()
			defer func() { <-slots }()
			fn(cluster)
		}()
	}
	group.Wait()
}

// setClusters stores the project map of the run. A watcher reads it, so the
// run replaces the map and never writes into the old one.
func (s *Syncer) setClusters(clusters map[string]map[string]project) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.clusters = clusters
}

// projectsOf returns the projects of a cluster, by project name, from the last
// reconcile run and the project watch.
func (s *Syncer) projectsOf(cluster string) map[string]project {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.clusters[cluster]
}

// setProject stores item under its project name in the snapshot of cluster.
// It returns false when the snapshot has no such cluster. A worker and the
// reconcile run read the maps without the lock, so setProject replaces them
// and never writes into the old ones.
func (s *Syncer) setProject(cluster, name string, item project) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	projects, ok := s.clusters[cluster]
	if !ok {
		return false
	}
	next := maps.Clone(projects)
	next[name] = item
	s.clusters = withCluster(s.clusters, cluster, next)
	return true
}

// setNamespaceCount stores value as the namespace count of the project name
// in the snapshot of cluster, as setProject does. It changes no other field,
// and it stores nothing when the snapshot has no such project.
func (s *Syncer) setNamespaceCount(cluster, name, value string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	item, ok := s.clusters[cluster][name]
	if !ok {
		return
	}
	item.namespaceCount = value
	next := maps.Clone(s.clusters[cluster])
	next[name] = item
	s.clusters = withCluster(s.clusters, cluster, next)
}

// deleteProject removes a project name from the snapshot of cluster, as
// setProject does. It returns false when the snapshot has no such cluster.
func (s *Syncer) deleteProject(cluster, name string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	projects, ok := s.clusters[cluster]
	if !ok {
		return false
	}
	if _, ok := projects[name]; !ok {
		return true
	}
	next := maps.Clone(projects)
	delete(next, name)
	s.clusters = withCluster(s.clusters, cluster, next)
	return true
}

// withCluster returns a copy of clusters with projects at cluster.
func withCluster(clusters map[string]map[string]project, cluster string, projects map[string]project) map[string]map[string]project {
	next := maps.Clone(clusters)
	next[cluster] = projects
	return next
}

// finishReconcile logs the summary line of run, sets the span status when the
// run has an error, and records the reconcile metrics.
func (s *Syncer) finishReconcile(ctx context.Context, span trace.Span, run counters, start time.Time) {
	s.logSummary(ctx, run)

	outcome := outcomeOK
	if run.errors > 0 {
		outcome = outcomeError
		err := fmt.Errorf("the run failed with %d errors", run.errors)
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	s.metrics.reconcileDone(ctx, outcome, time.Since(start))
}

// byCluster groups the projects per cluster, by the project name in the
// namespace label. That name is the part of the project id after the colon.
func (s *Syncer) byCluster(ctx context.Context, projects []project) map[string]map[string]project {
	clusters := make(map[string]map[string]project)
	for _, item := range projects {
		_, name, ok := strings.Cut(item.ID, ":")
		if !ok || name == "" || item.ClusterID == "" {
			s.logger.WarnContext(ctx, "the project has no cluster id or no name", "id", item.ID)
			continue
		}
		if clusters[item.ClusterID] == nil {
			clusters[item.ClusterID] = make(map[string]project)
		}
		clusters[item.ClusterID][name] = item
	}
	return clusters
}

// syncCluster syncs the namespaces, the namespace counts, and the accounts of
// one cluster. It returns the OpenBao target of the cluster when the run
// keeps the OpenBao objects, and nil otherwise.
func (s *Syncer) syncCluster(ctx context.Context, token, cluster string, projects map[string]project, run *counters) *openbaoTarget {
	s.counts.beginList(cluster)
	listedAt := s.listSeq.Add(1)
	items, err := s.namespaces(ctx, token, cluster, "")
	if err != nil {
		s.counts.endList(cluster)
		run.errors++
		s.logListFailure(ctx, err, cluster)
		if s.serviceAccounts {
			s.clearOpenBaoNamespace(cluster, "")
		}
		return nil
	}
	s.counts.replace(cluster, items)
	run.namespaces += len(items)

	nameLabels := make(map[string]string)
	for _, item := range items {
		name := item.Metadata.Name
		projectName := projectOf(item, cluster)
		source, ok := sourceOf(projects, projectName)
		if !ok {
			s.logger.DebugContext(ctx, "namespace skipped",
				"cluster", cluster, "namespace", name, "project", projectName)
			continue
		}

		outcome, err := s.applyNamespace(ctx, token, cluster, source, item, nameLabels, originReconcile)
		if err != nil {
			run.errors++
			s.logFailure(ctx, slog.LevelWarn, "the namespace patch failed", err,
				"cluster", cluster, "namespace", name, "project", projectName)
			continue
		}
		if outcome == resultPatched {
			run.patched++
		}
	}
	s.writeCounts(ctx, token, cluster, projects, run)

	if s.serviceAccounts {
		return s.syncAccounts(ctx, token, cluster, projects, items, listedAt, run)
	}
	return nil
}

// sourceOf returns the project that the keys of a namespace of project name
// come from. A namespace in no project gets an empty project, so the sync
// removes the keys of its records. A project that the snapshot does not have
// returns false.
func sourceOf(projects map[string]project, name string) (project, bool) {
	if name == "" {
		return project{}, true
	}
	source, ok := projects[name]
	return source, ok
}

// result is the outcome of one namespace.
type result int

const (
	resultUnchanged result = iota
	resultPatched
	resultSkipped
)

// applyNamespace patches one namespace when it needs a key of its project.
// origin names the path that found the namespace, for the log line and the
// metric. nameLabels caches the sanitised display name per project id.
func (s *Syncer) applyNamespace(ctx context.Context, token, cluster string, source project, target namespace, nameLabels map[string]string, origin string) (result, error) {
	name := target.Metadata.Name
	projectName := projectOf(target, cluster)

	value := s.nameLabelValue(ctx, cluster, source, nameLabels)
	change := desired(source, target, s.labels, s.annotations, s.nameLabel, s.nameAnnotation, value)
	if change.empty() {
		s.logger.DebugContext(ctx, "namespace unchanged",
			"cluster", cluster, "namespace", name, "project", projectName)
		return resultUnchanged, nil
	}

	ctx, span := s.tracer.Start(ctx, "patch_namespace", trace.WithAttributes(
		attribute.String("drover.cluster", cluster),
		attribute.String("drover.origin", origin),
		attribute.String("k8s.namespace.name", name),
	))
	defer span.End()

	if err := s.patchNamespace(ctx, token, cluster, name, change); err != nil {
		if skippable(err) {
			s.logger.DebugContext(ctx, "namespace patch skipped",
				"cluster", cluster, "namespace", name, "project", projectName, "error", err.Error())
			return resultSkipped, nil
		}
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return resultSkipped, err
	}

	s.metrics.namespacePatched(ctx, origin)
	s.logger.InfoContext(ctx, "namespace patched",
		"cluster", cluster, "namespace", name, "project", projectName, "origin", origin,
		"labels", keysOf(change.labels), "annotations", keysOf(change.annotations),
		"removed_labels", change.removeLabels, "removed_annotations", change.removeAnnotations)
	return resultPatched, nil
}

// nameLabelValue returns the sanitised label value of the project's display
// name, cached in cache by project id. It logs one warning per project id when
// the display name has no valid label value. An off name label, and a
// namespace in no project, return "".
func (s *Syncer) nameLabelValue(ctx context.Context, cluster string, source project, cache map[string]string) string {
	if s.nameLabel == "" || source.ID == "" {
		return ""
	}
	if value, ok := cache[source.ID]; ok {
		return value
	}
	value := sanitizeLabelValue(source.Name)
	cache[source.ID] = value
	if value == "" {
		s.logger.WarnContext(ctx, "the project display name has no valid label value",
			"cluster", cluster, "project", source.ID)
	}
	return value
}

// patch is the metadata that one namespace needs from its project. A key in a
// remove list gets the value null in the merge patch, which deletes it.
type patch struct {
	labels            map[string]string
	annotations       map[string]string
	removeLabels      []string
	removeAnnotations []string
}

func (p patch) empty() bool {
	return len(p.labels)+len(p.annotations)+len(p.removeLabels)+len(p.removeAnnotations) == 0
}

func (p patch) body() ([]byte, error) {
	var document struct {
		Metadata struct {
			Labels      map[string]*string `json:"labels,omitempty"`
			Annotations map[string]*string `json:"annotations,omitempty"`
		} `json:"metadata"`
	}
	document.Metadata.Labels = mergeFields(p.labels, p.removeLabels)
	document.Metadata.Annotations = mergeFields(p.annotations, p.removeAnnotations)
	return json.Marshal(document)
}

// mergeFields returns the merge-patch document of set and remove. A key of
// remove gets a null value, and a JSON merge patch reads a null as a delete.
func mergeFields(set map[string]string, remove []string) map[string]*string {
	if len(set)+len(remove) == 0 {
		return nil
	}
	out := make(map[string]*string, len(set)+len(remove))
	for key, value := range set {
		out[key] = &value
	}
	for _, key := range remove {
		out[key] = nil
	}
	return out
}

// desired returns the change that the namespace needs. nameLabel and
// nameAnnotation are the configured name keys, empty when off. nameLabelValue
// is the sanitised label value; an empty value skips the label.
func desired(source project, target namespace, labels, annotations []string, nameLabel, nameAnnotation, nameLabelValue string) patch {
	wantLabels := wanted(source.Labels, labels, nameLabel, nameLabelValue)
	wantAnnotations := wanted(source.Annotations, annotations, nameAnnotation, source.Name)

	change := patch{
		labels:            changes(wantLabels, target.Metadata.Labels),
		annotations:       changes(wantAnnotations, target.Metadata.Annotations),
		removeLabels:      removals(wantLabels, target.Metadata.Labels, nil, managedKeys(target, managedLabelsKey, labels, nameLabel)),
		removeAnnotations: removals(wantAnnotations, target.Metadata.Annotations, target.oversized, managedKeys(target, managedAnnotationsKey, annotations, nameAnnotation)),
	}
	change.trackOwned(target, managedLabelsKey, wantLabels)
	change.trackOwned(target, managedAnnotationsKey, wantAnnotations)
	return change
}

// wanted returns the metadata that the namespace needs from the project, that
// is every key of source that keys names, plus the name key with nameValue.
// The name path owns the name key, so keys never selects it from source.
func wanted(source map[string]string, keys []string, nameKey, nameValue string) map[string]string {
	want := make(map[string]string, len(keys)+1)
	for _, key := range keys {
		if key == nameKey {
			continue
		}
		if value, ok := source[key]; ok {
			want[key] = value
		}
	}
	if nameKey != "" && nameValue != "" {
		want[nameKey] = nameValue
	}
	return want
}

// changes returns every key of want that target does not have with the same
// value.
func changes(want, target map[string]string) map[string]string {
	var out map[string]string
	for key, value := range want {
		if have, ok := target[key]; ok && have == value {
			continue
		}
		if out == nil {
			out = make(map[string]string, len(want))
		}
		out[key] = value
	}
	return out
}

// removals returns every key that owned names, that want does not have, and
// that target or oversized still has. The service removes only a key that it
// wrote itself, so a key of the tenant stays.
func removals(want, target map[string]string, oversized, owned []string) []string {
	var out []string
	for _, key := range owned {
		if _, ok := want[key]; ok {
			continue
		}
		if _, ok := target[key]; !ok && !slices.Contains(oversized, key) {
			continue
		}
		out = append(out, key)
	}
	slices.Sort(out)
	return out
}

// trackOwned writes the keys of want into the managed annotation at key, when
// that annotation does not have them already. An empty want removes the
// annotation.
func (p *patch) trackOwned(target namespace, key string, want map[string]string) {
	value := strings.Join(slices.Sorted(maps.Keys(want)), ",")
	if value == target.Metadata.Annotations[key] {
		return
	}
	if value == "" {
		p.removeAnnotations = append(p.removeAnnotations, key)
		slices.Sort(p.removeAnnotations)
		return
	}
	if p.annotations == nil {
		p.annotations = make(map[string]string, 2)
	}
	p.annotations[key] = value
}

// managedKeys returns the keys that the service owns on the namespace, from
// the managed annotation at key. A tenant can edit that annotation, so only a
// key that the service can write counts: a key of configured, or nameKey.
func managedKeys(target namespace, key string, configured []string, nameKey string) []string {
	value := target.Metadata.Annotations[key]
	if value == "" {
		return nil
	}
	var keys []string
	for _, part := range strings.Split(value, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if part == nameKey || slices.Contains(configured, part) {
			keys = append(keys, part)
		}
	}
	return keys
}

func keysOf(values map[string]string) []string {
	return slices.Sorted(maps.Keys(values))
}

func (s *Syncer) logSummary(ctx context.Context, run counters) {
	attrs := []any{"clusters", run.clusters, "projects", run.projects, "namespaces", run.namespaces,
		"patched", run.patched, "errors", run.errors}
	if s.serviceAccounts {
		attrs = append(attrs, "accounts_changed", run.accounts)
	}
	s.logger.InfoContext(ctx, "reconcile", attrs...)
}

// logListFailure writes the line of a failed namespace list of cluster. A 403
// means that the service user has no binding on the cluster.
func (s *Syncer) logListFailure(ctx context.Context, err error, cluster string, attrs ...any) {
	message := "the namespace list request failed"
	var status statusError
	if errors.As(err, &status) && status.status == http.StatusForbidden {
		message = "the service user has no binding on the cluster"
	}
	s.logFailure(ctx, slog.LevelWarn, message, err, append([]any{"cluster", cluster}, attrs...)...)
}

// logFailure writes one line for a failure. A canceled context is a shutdown,
// so that line is at the debug level.
func (s *Syncer) logFailure(ctx context.Context, level slog.Level, message string, err error, attrs ...any) {
	if errors.Is(err, context.Canceled) {
		level = slog.LevelDebug
	}
	s.logger.Log(ctx, level, message, append(attrs, "error", err.Error())...)
	s.metrics.syncError(ctx)
}

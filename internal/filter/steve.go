package filter

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/evil8io/drover/internal/rancherclient"
)

const (
	steveTimeout  = 30 * time.Second
	maxStevePages = 100
	// maxStevePage is the largest page of a list that a fetch reads. A fetch
	// decodes a page token by token, so this limit bounds the time of a
	// fetch, not its memory.
	maxStevePage = 32 << 20
	// maxSteveBody is the largest answer, or string or number of a page,
	// that a fetch holds in memory. The API server limits the annotations of
	// a namespace by their size in bytes. The JSON text of a control byte has
	// six bytes, so one annotation can be about 1.5 MiB of JSON.
	maxSteveBody    = 2 << 20
	maxAllowedNames = 20000
	// maxParallelFetches is the count of allowed-set fetches of all callers
	// that run at the same time. With maxSteveBody, it bounds the memory of
	// the fetches.
	maxParallelFetches = 4
	// maxParallelFetchesPerCaller is the part of maxParallelFetches that the
	// fetches of one caller take at the same time.
	maxParallelFetchesPerCaller = 2
	// maxBoundCredentials is the bound of the binds of a credential to its
	// user. One bind holds about 230 bytes, so the binds hold about 2.2 MiB
	// at the bound.
	maxBoundCredentials = 10000

	defaultMaxCacheEntries    = 1000
	defaultFetchRate          = 50
	defaultFetchRatePerCaller = 5
	fetchWaitCap              = 5 * time.Second

	// limitShared and limitCaller name the limit that refuses a fetch or a
	// watch slot: the limit of the service, or the limit of one caller.
	// limitParallel names the limit of the fetches that run at the same
	// time.
	limitShared   = "shared"
	limitCaller   = "caller"
	limitParallel = "parallel"
	noCredential  = "none"

	projectsPath = "/v3/projects"
	// projectLabel is the label of Rancher on a namespace of a project. Its
	// value is the part of the project id after the colon. Rancher also puts
	// an annotation with the same key and the full project id on the
	// namespace.
	projectLabel = "field.cattle.io/projectId"
	// sessionCookie is the cookie that Rancher reads when the first
	// Authorization value is blank or absent.
	sessionCookie = "R_SESS"

	// projectNamespacesPage is the page size of the privileged list that
	// completeProjects reads.
	projectNamespacesPage = 500
	// metadataAccept asks the API server for the metadata of each object
	// only, and falls back to the full object.
	metadataAccept = "application/json;as=PartialObjectMetadataList;v=v1;g=meta.k8s.io,application/json"

	maxKnownClusters = 1024
)

// namespaceItem is the part of an item of a list page that the allowed set
// needs: the id of a Steve item, the name, and the two project values.
type namespaceItem struct {
	id         string
	name       string
	label      string
	annotation string
}

// itemProject returns the project of a namespace of cluster. That project is
// the part of its project annotation after the cluster id. The project label
// must have the same part. In every other case, itemProject returns the empty
// string. A project member can change the project label of its namespace, so
// we do not decide the project by the label alone. The label must still
// agree, because the API server selects the namespaces of the project
// selector of a privileged list or watch by the label.
func itemProject(cluster, label, annotation string) string {
	project := annotatedProject(cluster, annotation)
	if project == "" || label != project {
		return ""
	}
	return project
}

// annotatedProject returns the part of the project annotation after the
// cluster id. It returns the empty string when the annotation is absent or
// has another cluster id.
func annotatedProject(cluster, annotation string) string {
	project, ok := strings.CutPrefix(annotation, cluster+":")
	if !ok {
		return ""
	}
	return project
}

// errPageTooLarge marks a page of a list above maxStevePage.
// errTokenTooLarge marks a string or a number of a page above maxSteveBody.
// errTooManyNames marks an allowed set above maxAllowedNames.
var (
	errPageTooLarge  = fmt.Errorf("a page is larger than %d bytes", maxStevePage)
	errTokenTooLarge = fmt.Errorf("a string or a number is larger than %d bytes", maxSteveBody)
	errTooManyNames  = fmt.Errorf("allowed set has more than %d names", maxAllowedNames)
)

// boundedPage is the body of one list page under a jsontext.Decoder. A read
// fails once the page is larger than maxStevePage, or once the decoder holds
// maxSteveBody bytes after the last token that it returned. The decoder reads
// only when its buffer does not have the rest of the next token, so the second
// limit bounds the buffer of the decoder by the size of one token. The size of
// the labels and the annotations of a namespace thus does not fail a fetch.
type boundedPage struct {
	body    io.Reader
	decoder *jsontext.Decoder
	read    int64
}

// newPageDecoder returns a decoder of one list page from body. The decoder
// does not track the names of an object for duplicates, because the decoder
// then holds every label key of a namespace in memory.
func newPageDecoder(body io.Reader) *jsontext.Decoder {
	page := &boundedPage{body: body}
	page.decoder = jsontext.NewDecoder(page, jsontext.AllowDuplicateNames(true))
	return page.decoder
}

func (p *boundedPage) Read(buf []byte) (int, error) {
	if p.read > maxStevePage {
		return 0, errPageTooLarge
	}
	// InputOffset is the end of the last token, so the bytes after it are
	// the part of the next token that the buffer holds.
	room := maxSteveBody - (p.read - p.decoder.InputOffset())
	if room <= 0 {
		return 0, errTokenTooLarge
	}
	room = min(room, maxStevePage+1-p.read)
	if int64(len(buf)) > room {
		buf = buf[:room]
	}
	n, err := p.body.Read(buf)
	p.read += int64(n)
	if p.read > maxStevePage {
		return n, errPageTooLarge
	}
	return n, err
}

// decodePage walks the JSON object of one list page. It calls item for each
// element of the list array, with the decoder at that element. The list array
// is under data for Steve and the Rancher project API, and under items for
// the Kubernetes API. decodePage returns the continue token of Steve, or the
// continue token in the metadata of a Kubernetes list.
func decodePage(decoder *jsontext.Decoder, item func(*jsontext.Decoder) error) (string, error) {
	next := ""
	err := walkObject(decoder, func(name []byte) (bool, error) {
		switch {
		case string(name) == "data", string(name) == "items":
			return true, walkArray(decoder, item)
		case string(name) == "continue":
			value, err := readString(decoder)
			next = value
			return true, err
		case string(name) == "metadata":
			return true, walkObject(decoder, func(name []byte) (bool, error) {
				if string(name) != "continue" {
					return false, nil
				}
				value, err := readString(decoder)
				next = value
				return true, err
			})
		}
		return false, nil
	})
	for _, limit := range []error{errPageTooLarge, errTokenTooLarge} {
		if errors.Is(err, limit) {
			// The decoder wraps the error of a read in a text of its own.
			return "", limit
		}
	}
	return next, err
}

// readNamespaceItem reads the id, the name, and the project values of one
// item at decoder. It keeps no other string of the item.
func readNamespaceItem(decoder *jsontext.Decoder) (namespaceItem, error) {
	var item namespaceItem
	err := walkObject(decoder, func(name []byte) (bool, error) {
		switch {
		case string(name) == "id":
			value, err := readString(decoder)
			item.id = value
			return true, err
		case string(name) == "metadata":
			return true, walkObject(decoder, func(name []byte) (bool, error) {
				var err error
				switch {
				case string(name) == "name":
					item.name, err = readString(decoder)
				case string(name) == "labels":
					item.label, err = readProjectValue(decoder)
				case string(name) == "annotations":
					item.annotation, err = readProjectValue(decoder)
				default:
					return false, nil
				}
				return true, err
			})
		}
		return false, nil
	})
	return item, err
}

// readProjectValue returns the value of the key projectLabel in the object of
// labels or annotations at decoder. The key must match exactly.
func readProjectValue(decoder *jsontext.Decoder) (string, error) {
	project := ""
	err := walkObject(decoder, func(name []byte) (bool, error) {
		if string(name) != projectLabel {
			return false, nil
		}
		value, err := readString(decoder)
		project = value
		return true, err
	})
	return project, err
}

// maxMemberName is the longest member name, after unquoting, that walkObject
// gives to its callback without a copy into a larger buffer. Every name that
// the fetch reads is shorter.
const maxMemberName = 64

// walkObject reads the JSON object at decoder, or a null value. It calls
// member with the name of each member and with the decoder at its value.
// member reports whether it read the value. walkObject skips every other
// value token by token. The name is valid until member returns. For a name
// that is longer than maxMemberName after unquoting, member gets an empty
// name.
func walkObject(decoder *jsontext.Decoder, member func(name []byte) (bool, error)) error {
	switch kind := decoder.PeekKind(); kind {
	case 'n':
		return decoder.SkipValue()
	case '{':
	default:
		return wrongKind(decoder, kind, "an object")
	}
	if _, err := decoder.ReadToken(); err != nil {
		return err
	}
	var buf [6*maxMemberName + 2]byte
	for {
		switch kind := decoder.PeekKind(); kind {
		case '}':
			_, err := decoder.ReadToken()
			return err
		case '"':
		default:
			return wrongKind(decoder, kind, "a member name")
		}
		raw, err := decoder.ReadValue()
		if err != nil {
			return err
		}
		var name []byte
		if len(raw) <= len(buf) {
			if name, err = jsontext.AppendUnquote(buf[:0], raw); err != nil {
				return err
			}
		}
		if len(name) > maxMemberName {
			name = nil
		}
		read, err := member(name)
		if err != nil {
			return err
		}
		if !read {
			if err := decoder.SkipValue(); err != nil {
				return err
			}
		}
	}
}

// walkArray calls element for each element of the JSON array at decoder,
// with the decoder at that element. A null value has no element.
func walkArray(decoder *jsontext.Decoder, element func(*jsontext.Decoder) error) error {
	switch kind := decoder.PeekKind(); kind {
	case 'n':
		return decoder.SkipValue()
	case '[':
	default:
		return wrongKind(decoder, kind, "an array")
	}
	if _, err := decoder.ReadToken(); err != nil {
		return err
	}
	for {
		switch decoder.PeekKind() {
		case ']':
			_, err := decoder.ReadToken()
			return err
		case 0:
			_, err := decoder.ReadToken()
			return err
		}
		if err := element(decoder); err != nil {
			return err
		}
	}
}

// readString returns the string at decoder, or the empty string after it
// skips a value of another kind.
func readString(decoder *jsontext.Decoder) (string, error) {
	if decoder.PeekKind() != '"' {
		return "", decoder.SkipValue()
	}
	token, err := decoder.ReadToken()
	if err != nil {
		return "", err
	}
	return token.String(), nil
}

// wrongKind returns the error of the decoder when kind is 0, and an error
// that names want for any other kind.
func wrongKind(decoder *jsontext.Decoder, kind jsontext.Kind, want string) error {
	if kind == 0 {
		if _, err := decoder.ReadToken(); err != nil {
			return err
		}
	}
	return fmt.Errorf("the answer has %v in place of %s", kind, want)
}

// allowedSet is the cached view of one caller. It has the namespace names
// the caller may list. It also has the ids of the visible projects whose
// namespaces are all among those names. Rancher grants project visibility
// and namespace access as two separate rights, so a project with a namespace
// outside them is left out. extras is the subset of names whose project, as
// itemProject gives it, is not one of these project ids. mislabeled
// marks a namespace with the project label of one of these projects, whose
// annotation has another project. user is the Rancher user id of the caller,
// from a SelfSubjectReview, or the subject of a ServiceAccount token, or
// empty when the lookup failed. denied marks the set of a ServiceAccount
// caller whose rules name no namespace. The cache keeps it for one TTL, so a
// caller that Kubernetes denies costs one review per TTL, not one per request.
// fetched is the time of the fetch of the set. throttled is the name of the
// limit of a 429 answer, on the empty set of that answer.
type allowedSet struct {
	names      []string
	projects   []string
	extras     []string
	mislabeled bool
	user       string
	denied     bool
	fetched    time.Time
	throttled  string
}

// allowedNamespace reports whether the caller may see the namespace: its name
// is in the cached name set, or its project, as itemProject gives it, is
// one of the cached project ids of the caller. It reports false after a
// cache error or a denial. After a 429 of the shared limit or of the fetch
// slots, it uses last, the set of the last answer. An open stream thus does
// not drop the events of the caller while another caller empties those
// limits. allowedNamespace uses last only while last is at most two cache
// TTLs old. It never uses last on a 429 of the limit of the caller. The
// caller can keep its own limit empty, and it can thus keep a lost namespace.
// allowedNamespace keeps each new set in last. After a denial, it keeps an
// empty set in last.
func (s *Service) allowedNamespace(ctx context.Context, cluster string, header http.Header, last *lastSet, name, label, annotation string) bool {
	set, denied, err := s.allowed(ctx, cluster, header)
	switch {
	case err != nil:
		return false
	case denied != nil:
		_ = denied.Body.Close()
		if denied.StatusCode != http.StatusTooManyRequests {
			last.store(allowedSet{})
			return false
		}
		if set.throttled == limitCaller {
			return false
		}
		set = last.load()
		if s.now().Sub(set.fetched) > 2*s.cache.ttl {
			return false
		}
	default:
		last.store(set)
	}
	if slices.Contains(set.names, name) {
		return true
	}
	project := itemProject(cluster, label, annotation)
	return project != "" && slices.Contains(set.projects, project)
}

// allowed returns the cached allowed set of the caller. A non-nil response is
// a Status for the caller. It can have the 401 or 403 of Steve, of the project
// list, or of the rules review. It can also be a 403 for a ServiceAccount
// caller whose rules name no namespace, or the 429 answer of a fetch limit.
func (s *Service) allowed(ctx context.Context, cluster string, header http.Header) (allowedSet, *http.Response, error) {
	auth := header.Get("Authorization")
	cookie := strings.Join(header.Values("Cookie"), "; ")
	caller := callerHash(header)
	key := cluster + "\n" + caller

	set, resp, err := s.cache.do(ctx, key, func() (allowedSet, *http.Response, error) {
		// A new ServiceAccount token takes the limits of the subject in its
		// payload at once. A tenant can request new tokens of a ServiceAccount
		// without a limit, and each new token otherwise has limits of its own.
		subject, serviceAccount := serviceAccountSubject(auth)
		if serviceAccount && s.callers.key(caller) == caller {
			s.callers.bind(caller, slotCaller(cluster, allowedSet{user: subject}, header))
		}
		callerLimit := s.callers.get(caller)
		// The caller limit runs first, so a throttled caller takes no shared token.
		if throttled, err := s.waitFetch(ctx, callerLimit, limitCaller); throttled != nil || err != nil {
			return allowedSet{throttled: limitCaller}, throttled, err
		}
		shared := sharedFetchLimited(ctx)
		if shared {
			if throttled, err := s.waitFetch(ctx, s.limiter, limitShared); throttled != nil || err != nil {
				return allowedSet{throttled: limitShared}, throttled, err
			}
		}
		// The fetch runs to its end and fills the cache, also when the caller
		// goes away. Otherwise a caller that cancels each request costs one
		// fetch per request. The fetch keeps a deadline of the caller, for
		// example the budget of the deciding re-read of a merged watch. When
		// Rancher does not answer, the fetch thus frees its slots at that time.
		deadline := time.Now().Add(steveTimeout)
		if callerDeadline, ok := ctx.Deadline(); ok && callerDeadline.Before(deadline) {
			deadline = callerDeadline
		}
		fetchCtx, cancel := context.WithDeadline(context.WithoutCancel(ctx), deadline)
		defer cancel()
		// For a credential without a bind, we read the user before the fetch
		// takes a slot. The tokens of one user thus share the slots of that
		// user, also when their fetches fail. For a bound credential, the bind
		// gives the slot, and we read the user after the fetch. A slow lookup
		// then cannot make the fetch miss its deadline.
		lookupFirst := !serviceAccount && s.callers.key(caller) == caller
		user := ""
		if lookupFirst {
			if user = s.fetchCallerName(fetchCtx, cluster, auth, cookie); user != "" {
				s.callers.bind(caller, slotCaller(cluster, allowedSet{user: user}, header))
			}
		}
		slot := s.callers.key(caller)
		if throttled, err := s.takeFetchSlot(ctx, slot); throttled != nil || err != nil {
			callerLimit.giveBack()
			if shared {
				s.limiter.giveBack()
			}
			return allowedSet{throttled: limitParallel}, throttled, err
		}
		defer s.fetchSlots.release(slot)
		set, resp, err := s.fetchAllowed(fetchCtx, cluster, auth, cookie, user)
		if err == nil && resp == nil && !serviceAccount && !lookupFirst {
			set.user = s.fetchCallerName(fetchCtx, cluster, auth, cookie)
		}
		if err == nil && resp == nil && set.user != "" {
			s.callers.bind(caller, slotCaller(cluster, set, header))
		}
		return set, resp, err
	})
	if err == nil && resp == nil && set.denied {
		return allowedSet{}, statusResponse(nil, http.StatusForbidden, reasonForbidden, serviceName+": the rules of the caller name no namespace"), nil
	}
	return set, resp, err
}

// denialResponse picks the answer of a list whose allowed-set fetch answered
// fetch: the buffered native 403 of the list when fetch is a 401 or a 403,
// because a client that gets a 401 for a valid token authenticates again, and
// the native answer has the message of the API server. Every other fetch
// answer, for example a 429, goes to the caller as is.
func denialResponse(native, fetch *http.Response) *http.Response {
	if fetch.StatusCode != http.StatusUnauthorized && fetch.StatusCode != http.StatusForbidden {
		return fetch
	}
	_ = fetch.Body.Close()
	return native
}

// waitFetch takes one token of l, for the fetch rate limit named limit. It
// returns a 429 answer when l has no free token inside fetchWaitCap.
func (s *Service) waitFetch(ctx context.Context, l *limiter, limit string) (*http.Response, error) {
	err := l.wait(ctx, fetchWaitCap)
	if err == nil {
		return nil, nil
	}
	if !errors.Is(err, errFetchThrottled) {
		return nil, err
	}
	s.metrics.fetchThrottled(ctx, limit)
	message := serviceName + ": the fetch rate limit has no free token"
	if limit == limitCaller {
		message = serviceName + ": the fetch rate limit per caller has no free token"
	}
	return statusResponse(nil, http.StatusTooManyRequests, reasonThrottled, message), nil
}

// takeFetchSlot takes a slot of caller, and one of the slots of the fetches
// of all callers that run at the same time. Each fetch can hold a string of
// maxSteveBody bytes. Without the slots, a tenant with many tokens can start
// enough fetches to exceed the memory of the service. Without the slots
// of a caller, one user can take every slot. It returns a 429 answer when it
// does not get both slots inside fetchSlotWait. The caller gives the slots
// back to fetchSlots.
func (s *Service) takeFetchSlot(ctx context.Context, caller string) (*http.Response, error) {
	waitCtx, cancel := context.WithTimeout(ctx, s.fetchSlotWait)
	defer cancel()
	if s.fetchSlots.acquire(waitCtx, caller) {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.metrics.fetchThrottled(ctx, limitParallel)
	message := fmt.Sprintf("%s: the parallel fetches of the allowed set are at the limit of %d, or of %d per caller",
		serviceName, maxParallelFetches, maxParallelFetchesPerCaller)
	return statusResponse(nil, http.StatusTooManyRequests, reasonThrottled, message), nil
}

// callerHash returns the sha256 hex of the credential key of the headers.
func callerHash(header http.Header) string {
	return hashKey(credentialKey(header))
}

func hashKey(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:])
}

// credentialKey returns the key of the token that Rancher reads from the
// headers, so every spelling of one token gives one key. It returns a fixed
// key when Rancher reads no token.
func credentialKey(header http.Header) string {
	if token := tokenValue(header); token != "" {
		return "token\n" + token
	}
	return noCredential
}

// tokenValue returns the token that Rancher 2.14 reads from the headers, as
// its GetTokenAuthFromRequest does. A value with another scheme gives no
// token, and Rancher then reads no cookie.
func tokenValue(header http.Header) string {
	auth := strings.TrimSpace(header.Get("Authorization"))
	if auth == "" {
		if session, err := (&http.Request{Header: header}).Cookie(sessionCookie); err == nil {
			return session.Value
		}
		return ""
	}
	scheme, rest, _ := strings.Cut(auth, " ")
	rest = strings.TrimSpace(rest)
	switch {
	case strings.EqualFold(scheme, "Bearer"):
		return rest
	case strings.EqualFold(scheme, "Basic"):
		decoded, err := base64.URLEncoding.DecodeString(rest)
		if err != nil {
			return ""
		}
		return string(decoded)
	}
	return ""
}

// fetchAllowed reads the namespace names and the project ids of the caller,
// over Steve and the Rancher project API. user is the Rancher user id of the
// caller, from fetchCallerName. A ServiceAccount caller takes the RBAC leg
// instead, because the Steve cluster proxy runs before the ServiceAccount
// authenticator in the Rancher handler chain and answers 401.
func (s *Service) fetchAllowed(ctx context.Context, cluster, auth, cookie, user string) (allowedSet, *http.Response, error) {
	if subject, ok := serviceAccountSubject(auth); ok {
		return s.fetchRules(ctx, cluster, auth, subject)
	}

	names, projectOf, denied, err := s.fetchNamespaceNames(ctx, cluster, auth, cookie)
	if denied != nil || err != nil {
		return allowedSet{}, denied, err
	}
	s.clusters.add(cluster)

	visible, denied, err := s.fetchProjectIDs(ctx, cluster, auth, cookie)
	if denied != nil || err != nil {
		return allowedSet{}, denied, err
	}
	projects, mislabeled, err := s.completeProjects(ctx, cluster, names, allowedProjects(names, projectOf, visible))
	if err != nil {
		return allowedSet{}, nil, err
	}

	return allowedSet{
		names:      names,
		projects:   projects,
		extras:     extraNames(names, projectOf, projects),
		mislabeled: mislabeled,
		user:       user,
	}, nil, nil
}

// allowedProjects returns the projects in visible that contain a namespace
// from names, by the project in projectOf. The result is sorted with no
// duplicates.
func allowedProjects(names []string, projectOf map[string]string, visible []string) []string {
	set := make(map[string]struct{})
	for _, name := range names {
		project := projectOf[name]
		if project != "" && slices.Contains(visible, project) {
			set[project] = struct{}{}
		}
	}
	return slices.Sorted(maps.Keys(set))
}

// completeProjects returns the projects of candidates whose namespaces are
// all in names, which is sorted. It lists the namespaces under the project
// label of the candidates with the service token, because the caller can have
// a right on some namespaces of a visible project only. The project of a
// listed namespace is the project of its annotation. The reason is that a
// project member can set the label of its namespace to another project.
// mislabeled reports a listed namespace whose annotation has another project
// than its label. For a page above a size limit, completeProjects returns no
// complete project. The caller then gets the name selector, not a failed
// fetch.
func (s *Service) completeProjects(ctx context.Context, cluster string, names, candidates []string) (projects []string, mislabeled bool, err error) {
	if len(candidates) == 0 {
		return nil, false, nil
	}
	token, err := rancherclient.ReadToken(s.tokenFile)
	if err != nil {
		return nil, false, err
	}
	partial := make(map[string]struct{})
	next := ""
	for page := 0; page < maxStevePages; page++ {
		target := *s.upstream
		target.Path = "/k8s/clusters/" + cluster + "/api/v1/namespaces"
		query := url.Values{
			"labelSelector": []string{mergeProjectSelector("", candidates)},
			"limit":         []string{strconv.Itoa(projectNamespacesPage)},
		}
		if next != "" {
			query.Set("continue", next)
		}
		target.RawQuery = query.Encode()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
		if err != nil {
			return nil, false, err
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Accept", metadataAccept)

		resp, err := s.base.RoundTrip(req)
		if err != nil {
			return nil, false, fmt.Errorf("project namespace list request failed: %w", err)
		}
		if resp.StatusCode != http.StatusOK {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxDrainBody))
			_ = resp.Body.Close()
			return nil, false, fmt.Errorf("project namespace list request returned %s", resp.Status)
		}
		pageNext, decodeErr := decodePage(newPageDecoder(resp.Body), func(decoder *jsontext.Decoder) error {
			item, err := readNamespaceItem(decoder)
			if err != nil {
				return err
			}
			project := annotatedProject(cluster, item.annotation)
			if project != item.label {
				mislabeled = true
			}
			if _, found := slices.BinarySearch(names, item.name); !found && project != "" {
				partial[project] = struct{}{}
			}
			return nil
		})
		_ = resp.Body.Close()
		switch {
		case errors.Is(decodeErr, errPageTooLarge), errors.Is(decodeErr, errTokenTooLarge):
			s.logger.WarnContext(ctx, "the namespace list of the projects of the caller is too large, so the caller gets the name selector",
				"cluster", cluster, "error", decodeErr.Error())
			return nil, false, nil
		case decodeErr != nil:
			return nil, false, fmt.Errorf("project namespace list response: %w", decodeErr)
		case pageNext == "":
			return slices.DeleteFunc(slices.Clone(candidates), func(project string) bool {
				_, ok := partial[project]
				return ok
			}), mislabeled, nil
		}
		next = pageNext
	}
	return nil, false, fmt.Errorf("project namespace list has more than %d pages", maxStevePages)
}

// extraNames returns the names among names whose project, from projectOf, is
// not one of projects. A name without a project counts as outside.
func extraNames(names []string, projectOf map[string]string, projects []string) []string {
	var extras []string
	for _, name := range names {
		project := projectOf[name]
		if project == "" || !slices.Contains(projects, project) {
			extras = append(extras, name)
		}
	}
	return extras
}

// fetchNamespaceNames reads the namespace names of the caller, and the
// project of each name that has one, as itemProject gives it.
func (s *Service) fetchNamespaceNames(ctx context.Context, cluster, auth, cookie string) ([]string, map[string]string, *http.Response, error) {
	names := make(map[string]struct{})
	projectOf := make(map[string]string)
	token := ""
	for page := 0; page < maxStevePages; page++ {
		target := *s.upstream
		target.Path = "/k8s/clusters/" + cluster + "/v1/namespaces"
		query := url.Values{"exclude": []string{"metadata.managedFields"}}
		if token != "" {
			query.Set("continue", token)
		}
		target.RawQuery = query.Encode()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
		if err != nil {
			return nil, nil, nil, err
		}
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		if cookie != "" {
			req.Header.Set("Cookie", cookie)
		}
		req.Header.Set("Accept", "application/json")

		resp, err := s.base.RoundTrip(req)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("allowed set request failed: %w", err)
		}

		if resp.StatusCode != http.StatusOK {
			body, tooLarge, err := readLimited(resp.Body, maxSteveBody)
			_ = resp.Body.Close()
			if err != nil {
				return nil, nil, nil, fmt.Errorf("allowed set response: %w", err)
			}
			if tooLarge {
				return nil, nil, nil, fmt.Errorf("allowed set response is larger than %d bytes", maxSteveBody)
			}
			switch resp.StatusCode {
			case http.StatusUnauthorized, http.StatusForbidden:
				resp.Body = io.NopCloser(bytes.NewReader(body))
				resp.ContentLength = int64(len(body))
				return nil, nil, resp, nil
			default:
				return nil, nil, nil, fmt.Errorf("allowed set request returned %s", resp.Status)
			}
		}

		next, decodeErr := decodePage(newPageDecoder(resp.Body), func(decoder *jsontext.Decoder) error {
			item, err := readNamespaceItem(decoder)
			if err != nil {
				return err
			}
			name := cmp.Or(item.name, item.id)
			if name == "" {
				return nil
			}
			names[name] = struct{}{}
			if project := itemProject(cluster, item.label, item.annotation); project != "" {
				projectOf[name] = project
			}
			if len(names) > maxAllowedNames {
				return errTooManyNames
			}
			return nil
		})
		_ = resp.Body.Close()
		switch {
		case errors.Is(decodeErr, errTooManyNames):
			return nil, nil, nil, decodeErr
		case decodeErr != nil:
			return nil, nil, nil, fmt.Errorf("allowed set response: %w", decodeErr)
		case next == "":
			return slices.Sorted(maps.Keys(names)), projectOf, nil, nil
		}
		token = next
	}
	return nil, nil, nil, fmt.Errorf("allowed set has more than %d pages", maxStevePages)
}

// fetchProjectIDs reads the projects of the cluster that the caller may see,
// as the part of the project id after the colon. The project label of a
// namespace has that part only, and the part is unique inside one cluster,
// so a project of another cluster must not reach the selector. The result is
// the full visible set. fetchAllowed keeps only the visible projects whose
// namespaces are all allowed, because project visibility alone grants no
// namespace access. A non-nil response is the 401 or 403 answer of Rancher,
// for the caller.
func (s *Service) fetchProjectIDs(ctx context.Context, cluster, auth, cookie string) ([]string, *http.Response, error) {
	target := *s.upstream
	target.Path = projectsPath
	target.RawQuery = url.Values{"clusterId": []string{cluster}}.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return nil, nil, err
	}
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	if cookie != "" {
		req.Header.Set("Cookie", cookie)
	}
	req.Header.Set("Accept", "application/json")

	resp, err := s.base.RoundTrip(req)
	if err != nil {
		return nil, nil, fmt.Errorf("project list request failed: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		body, tooLarge, err := readLimited(resp.Body, maxSteveBody)
		_ = resp.Body.Close()
		if err != nil {
			return nil, nil, fmt.Errorf("project list response: %w", err)
		}
		if tooLarge {
			return nil, nil, fmt.Errorf("project list response is larger than %d bytes", maxSteveBody)
		}
		switch resp.StatusCode {
		case http.StatusUnauthorized, http.StatusForbidden:
			resp.Body = io.NopCloser(bytes.NewReader(body))
			resp.ContentLength = int64(len(body))
			return nil, resp, nil
		default:
			return nil, nil, fmt.Errorf("project list request returned %s", resp.Status)
		}
	}

	ids := make(map[string]struct{})
	_, decodeErr := decodePage(newPageDecoder(resp.Body), func(decoder *jsontext.Decoder) error {
		item, err := readNamespaceItem(decoder)
		if err != nil {
			return err
		}
		if id, ok := strings.CutPrefix(item.id, cluster+":"); ok && id != "" {
			ids[id] = struct{}{}
		}
		return nil
	})
	_ = resp.Body.Close()
	if decodeErr != nil {
		return nil, nil, fmt.Errorf("project list response: %w", decodeErr)
	}
	return slices.Sorted(maps.Keys(ids)), nil, nil
}

// clusterSet is the bounded set of cluster ids that Steve answered a list
// for. A metric attribute takes a cluster id from this set only, because the
// path of a request names any string, also before authentication.
type clusterSet struct {
	mu  sync.Mutex
	ids map[string]struct{}
}

func newClusterSet() *clusterSet {
	return &clusterSet{ids: make(map[string]struct{})}
}

func (c *clusterSet) add(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.ids) < maxKnownClusters {
		c.ids[id] = struct{}{}
	}
}

// attribute returns id when the set has it, and unknown otherwise.
func (c *clusterSet) attribute(id string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.ids[id]; ok {
		return id
	}
	return "unknown"
}

// selfSubjectReviewBody is the fixed SelfSubjectReview request that resolves
// the Rancher user id of the caller. Kubernetes 1.28 and later serve the
// resource. The built-in system:basic-user role lets every authenticated
// caller create it.
const selfSubjectReviewBody = `{"apiVersion":"authentication.k8s.io/v1","kind":"SelfSubjectReview"}`

// fetchCallerName reads the Rancher user id of the caller, through a
// SelfSubjectReview. The lookup never fails the allowed set fetch. Each of
// these leaves the name empty, with one debug line for the reason:
//
//   - a transport error
//   - a status other than 200 or 201
//   - a body that does not parse
//   - an empty username
func (s *Service) fetchCallerName(ctx context.Context, cluster, auth, cookie string) string {
	target := *s.upstream
	target.Path = "/k8s/clusters/" + cluster + "/apis/authentication.k8s.io/v1/selfsubjectreviews"

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), strings.NewReader(selfSubjectReviewBody))
	if err != nil {
		s.logger.DebugContext(ctx, "caller identity lookup", "cluster", cluster, "reason", err.Error())
		return ""
	}
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	if cookie != "" {
		req.Header.Set("Cookie", cookie)
	}
	req.Header.Set("Content-Type", jsonContentType)
	req.Header.Set("Accept", jsonContentType)

	resp, err := s.base.RoundTrip(req)
	if err != nil {
		s.logger.DebugContext(ctx, "caller identity lookup", "cluster", cluster, "reason", err.Error())
		return ""
	}
	body, tooLarge, err := readLimited(resp.Body, maxSteveBody)
	_ = resp.Body.Close()
	if err != nil {
		s.logger.DebugContext(ctx, "caller identity lookup", "cluster", cluster, "reason", err.Error())
		return ""
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		s.logger.DebugContext(ctx, "caller identity lookup", "cluster", cluster, "reason", "status "+resp.Status)
		return ""
	}
	if tooLarge {
		s.logger.DebugContext(ctx, "caller identity lookup", "cluster", cluster, "reason", "the response is larger than the limit")
		return ""
	}

	var review struct {
		Status struct {
			UserInfo struct {
				Username string `json:"username"`
			} `json:"userInfo"`
		} `json:"status"`
	}
	if err := json.Unmarshal(body, &review); err != nil {
		s.logger.DebugContext(ctx, "caller identity lookup", "cluster", cluster, "reason", err.Error())
		return ""
	}
	if review.Status.UserInfo.Username == "" {
		s.logger.DebugContext(ctx, "caller identity lookup", "cluster", cluster, "reason", "the answer has no username")
		return ""
	}
	return review.Status.UserInfo.Username
}

// cacheEntry is one cached answer of a fetch: an allowed set, or the status of
// a denied fetch when status is not zero.
type cacheEntry struct {
	set     allowedSet
	status  int
	expires time.Time
}

// answer returns the set of the entry, or a Status with its denial.
func (e cacheEntry) answer() (allowedSet, *http.Response, error) {
	if e.status == 0 {
		return e.set, nil, nil
	}
	reason := reasonForbidden
	if e.status == http.StatusUnauthorized {
		reason = reasonUnauthorized
	}
	return allowedSet{}, statusResponse(nil, e.status, reason, serviceName+": the allowed-set fetch got the answer "+http.StatusText(e.status)), nil
}

// fetchCall is one running fetch of a cache key. The fetch goroutine sets the
// answer before it closes done.
type fetchCall struct {
	done chan struct{}
	set  allowedSet
	resp *http.Response
	err  error
}

type cache struct {
	ttl        time.Duration
	maxEntries int
	now        func() time.Time
	mu         sync.Mutex
	entries    map[string]cacheEntry
	inflight   map[string]*fetchCall
}

func newCache(ttl time.Duration, maxEntries int, now func() time.Time) *cache {
	return &cache{
		ttl:        ttl,
		maxEntries: maxEntries,
		now:        now,
		entries:    make(map[string]cacheEntry),
		inflight:   make(map[string]*fetchCall),
	}
}

// do returns the cached answer for the key. Concurrent misses of one key do
// one fetch. The fetch runs in a goroutine of its own. The caller that starts
// it waits for it as the other callers do, so a caller that goes away does
// not end the fetch. The cache keeps a set, and a 401 or a 403 of the
// fetch, for one TTL. A denied caller then costs one fetch per TTL, not one
// per request. An error and any other response are not cached.
func (c *cache) do(ctx context.Context, key string, fetch func() (allowedSet, *http.Response, error)) (allowedSet, *http.Response, error) {
	for {
		c.mu.Lock()
		if entry, ok := c.entries[key]; ok && c.now().Before(entry.expires) {
			c.mu.Unlock()
			return entry.answer()
		}
		call, running := c.inflight[key]
		if !running {
			call = &fetchCall{done: make(chan struct{})}
			c.inflight[key] = call
			go c.run(key, call, fetch)
		}
		c.mu.Unlock()

		select {
		case <-call.done:
		case <-ctx.Done():
			return allowedSet{}, nil, ctx.Err()
		}
		if !running {
			return call.set, call.resp, call.err
		}
	}
}

// run does the fetch of call. It puts an answer that the cache keeps into
// the entries.
func (c *cache) run(key string, call *fetchCall, fetch func() (allowedSet, *http.Response, error)) {
	set, resp, err := fetch()
	if err == nil && resp == nil {
		set.fetched = c.now()
	}
	entry, keep := cacheEntry{set: set}, err == nil && resp == nil
	if err == nil && resp != nil && (resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden) {
		_ = resp.Body.Close()
		entry, keep = cacheEntry{status: resp.StatusCode}, true
		set, resp, err = entry.answer()
	}

	c.mu.Lock()
	delete(c.inflight, key)
	if keep {
		c.removeExpired()
		for len(c.entries) > 0 && len(c.entries) >= c.maxEntries {
			c.evictEarliest()
		}
		entry.expires = c.now().Add(c.ttl)
		c.entries[key] = entry
	}
	c.mu.Unlock()

	call.set, call.resp, call.err = set, resp, err
	close(call.done)
}

func (c *cache) removeExpired() {
	now := c.now()
	for key, entry := range c.entries {
		if !now.Before(entry.expires) {
			delete(c.entries, key)
		}
	}
}

// evictEarliest deletes the cache entry with the earliest expires. The
// entries map has at least one entry.
func (c *cache) evictEarliest() {
	var oldestKey string
	var oldest time.Time
	first := true
	for key, entry := range c.entries {
		if first || entry.expires.Before(oldest) {
			oldestKey, oldest = key, entry.expires
			first = false
		}
	}
	delete(c.entries, oldestKey)
}

// errFetchThrottled marks a wait that ends with no free token inside the cap.
var errFetchThrottled = errors.New("fetch rate limit: no free token")

// limiter is a token bucket that bounds the rate of a fetch. It is
// hand-written, because the module has no external rate package.
type limiter struct {
	rate  float64 // tokens added per second
	burst float64 // maximum tokens held
	now   func() time.Time

	mu     sync.Mutex
	tokens float64
	last   time.Time
}

// newLimiter returns a limiter with a full bucket of burst tokens.
func newLimiter(rate, burst float64, now func() time.Time) *limiter {
	return &limiter{rate: rate, burst: burst, now: now, tokens: burst, last: now()}
}

// wait takes one token. When no token is free, it reserves the next token and
// blocks until that token is due, up to waitCap, against ctx. The reservation
// takes the token before the wait, so waits that run at the same time queue
// behind each other. A wait that ctx ends gives its token back. A nil error
// means the wait took a token.
func (l *limiter) wait(ctx context.Context, waitCap time.Duration) error {
	l.mu.Lock()
	l.refill()
	var need time.Duration
	if l.tokens < 1 {
		need = time.Duration((1 - l.tokens) / l.rate * float64(time.Second))
		if err := ctx.Err(); err != nil {
			l.mu.Unlock()
			return err
		}
		if need > waitCap {
			l.mu.Unlock()
			return errFetchThrottled
		}
	}
	l.tokens--
	l.mu.Unlock()
	if need == 0 {
		return nil
	}

	timer := time.NewTimer(need)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		l.giveBack()
		return ctx.Err()
	}
}

// giveBack returns one token that a wait took, up to burst.
func (l *limiter) giveBack() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.refill()
	l.tokens = min(l.burst, l.tokens+1)
}

// refill adds the tokens that the time since the last refill earns, up to
// burst. The caller holds mu.
func (l *limiter) refill() {
	now := l.now()
	if elapsed := now.Sub(l.last); elapsed > 0 {
		l.tokens = min(l.burst, l.tokens+elapsed.Seconds()*l.rate)
		l.last = now
	}
}

// lastRefill returns the time of the last refill.
func (l *limiter) lastRefill() time.Time {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.last
}

// callerLimiters has one fetch limiter per caller. A credential, keyed on the
// callerHash of the headers, has its own limiter until bind records its user.
// From then on, the credential takes the limiter of that user, because a user
// can make more tokens. The set has at most maxEntries limiters and at most
// maxBinds bound credentials. We give the binds a bound of their own, above
// the count of the tokens that one user uses. A credential that loses its
// bind gets a limiter of its own with a full burst again.
type callerLimiters struct {
	rate       float64
	burst      float64
	maxEntries int
	maxBinds   int
	now        func() time.Time

	mu       sync.Mutex
	limiters map[string]*limiter
	users    map[string]boundUser
}

// boundUser is the user key of one credential, and the time of the last use
// of that bind.
type boundUser struct {
	key  string
	used time.Time
}

func newCallerLimiters(rate, burst float64, maxEntries, maxBinds int, now func() time.Time) *callerLimiters {
	return &callerLimiters{
		rate:       rate,
		burst:      burst,
		maxEntries: maxEntries,
		maxBinds:   maxBinds,
		now:        now,
		limiters:   make(map[string]*limiter),
		users:      make(map[string]boundUser),
	}
}

// bind makes user the limiter key of the credential key. When the user has
// no limiter, the limiter of the credential becomes the limiter of the user.
// The tokens that the first fetch took thus stay taken. At the bound, bind
// deletes the bind with the oldest use first.
func (c *callerLimiters) bind(credential, user string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if bound, ok := c.users[credential]; ok && bound.key == user {
		c.users[credential] = boundUser{key: user, used: c.now()}
		return
	}
	if l, ok := c.limiters[credential]; ok {
		if _, taken := c.limiters[user]; !taken {
			c.limiters[user] = l
		}
		delete(c.limiters, credential)
	}
	if _, ok := c.users[credential]; !ok {
		for len(c.users) > 0 && len(c.users) >= c.maxBinds {
			c.evictOldestBind()
		}
	}
	c.users[credential] = boundUser{key: user, used: c.now()}
}

// evictOldestBind deletes the bind with the oldest use. The caller holds mu.
// The users map has at least one entry.
func (c *callerLimiters) evictOldestBind() {
	var oldestKey string
	var oldest time.Time
	first := true
	for key, user := range c.users {
		if first || user.used.Before(oldest) {
			oldestKey, oldest = key, user.used
			first = false
		}
	}
	delete(c.users, oldestKey)
}

// key returns the user key of the credential key after a bind, and the
// credential key before it.
func (c *callerLimiters) key(credential string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if user, ok := c.users[credential]; ok {
		return user.key
	}
	return credential
}

// get returns the limiter of the credential key, or the limiter of its user
// after a bind. It marks that bind as used. A new key gets a full bucket.
// At the bound, the limiter with the oldest refill goes first.
func (c *callerLimiters) get(credential string) *limiter {
	c.mu.Lock()
	defer c.mu.Unlock()
	key := credential
	if user, ok := c.users[credential]; ok {
		key = user.key
		c.users[credential] = boundUser{key: user.key, used: c.now()}
	}
	if l, ok := c.limiters[key]; ok {
		return l
	}
	for len(c.limiters) > 0 && len(c.limiters) >= c.maxEntries {
		c.evictOldest()
	}
	l := newLimiter(c.rate, c.burst, c.now)
	c.limiters[key] = l
	return l
}

// evictOldest deletes the limiter with the oldest refill. The caller holds
// mu, and the limiters map has at least one entry.
func (c *callerLimiters) evictOldest() {
	var oldestKey string
	var oldest time.Time
	first := true
	for key, l := range c.limiters {
		if last := l.lastRefill(); first || last.Before(oldest) {
			oldestKey, oldest = key, last
			first = false
		}
	}
	delete(c.limiters, oldestKey)
}

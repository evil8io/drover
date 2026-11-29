package filter

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	"github.com/evil8io/drover/internal/rancherclient"
)

const (
	outcomeNative      = "native"
	outcomeFiltered    = "filtered"
	outcomePassthrough = "passthrough"
	outcomeDenied      = "denied"
	outcomeFannedOut   = "fanout"
	outcomeEmpty       = "empty"
	outcomeCapped      = "capped"
	outcomeError       = "error"

	// pathNamespaces and pathCollection name the two request shapes that the
	// filter answers. Each is the message of the log line, and the path
	// attribute of the request metrics.
	pathNamespaces = "namespaces"
	pathCollection = "collection"

	impersonatePrefix = "impersonate-"
)

var (
	namespacesPath = regexp.MustCompile(`^/k8s/clusters/([^/]+)/api/v1/namespaces/?$`)
	reviewsPath    = regexp.MustCompile(`^/k8s/clusters/([^/]+)/apis/authorization\.k8s\.io/v1/selfsubjectaccessreviews/?$`)
	// A core collection has one segment after the version, and a group
	// collection has one after the group and the version. A path with more
	// segments names a namespaced collection, a single object, or a
	// subresource, and a path with fewer names discovery. Neither is a
	// cluster-wide collection, so both pass through.
	coreCollectionPath  = regexp.MustCompile(`^/k8s/clusters/([^/]+)/api/v1/([^/]+)/?$`)
	groupCollectionPath = regexp.MustCompile(`^/k8s/clusters/([^/]+)/apis/([^/]+)/([^/]+)/([^/]+)/?$`)
)

// RoundTrip answers one request of the reverse proxy. A websocket answer gets
// a body that closes the connection of the client after the upstream ends the
// stream, also when the service passes the stream through unchanged. At that
// end, the reverse proxy half-closes the connection, and it then waits until
// the client closes it.
func (s *Service) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := s.roundTrip(req)
	if err != nil || resp.StatusCode != http.StatusSwitchingProtocols {
		return resp, err
	}
	if client := clientConnOf(req.Context()); client != nil {
		if body, ok := resp.Body.(io.ReadWriteCloser); ok {
			resp.Body = &endedUpgrade{ReadWriteCloser: body, client: client}
		}
	}
	return resp, nil
}

// endedUpgrade is the body of a websocket answer. The end of its read side
// is the end of the stream from the upstream, so it closes the connection of
// the client after the wait of clientConn. A stream whose upstream is still
// open, for example an exec, does not get that end.
type endedUpgrade struct {
	io.ReadWriteCloser
	client *clientConn
}

func (u *endedUpgrade) Read(p []byte) (int, error) {
	n, err := u.ReadWriteCloser.Read(p)
	if errors.Is(err, io.EOF) {
		u.client.closeAfterEnd()
	}
	return n, err
}

func (s *Service) roundTrip(req *http.Request) (*http.Response, error) {
	if req.Method == http.MethodGet {
		if m := namespacesPath.FindStringSubmatch(req.URL.Path); m != nil {
			return s.roundTripNamespaces(req, m[1])
		}
		if target, ok := s.collectionTarget(req.URL.Path); ok {
			return s.roundTripCollection(req, target)
		}
	}
	if req.Method == http.MethodPost {
		if m := reviewsPath.FindStringSubmatch(req.URL.Path); m != nil {
			return s.roundTripReview(req, m[1])
		}
	}
	return s.base.RoundTrip(req)
}

// collectionTarget reports whether path names a cluster-wide collection that
// the fan-out answers.
func (s *Service) collectionTarget(path string) (collectionTarget, bool) {
	if !s.fanoutEnabled {
		return collectionTarget{}, false
	}
	if m := coreCollectionPath.FindStringSubmatch(path); m != nil {
		return collectionTarget{
			cluster:  m[1],
			apiPath:  "/k8s/clusters/" + m[1] + "/api/v1",
			resource: m[2],
		}, true
	}
	if m := groupCollectionPath.FindStringSubmatch(path); m != nil {
		return collectionTarget{
			cluster:  m[1],
			apiPath:  "/k8s/clusters/" + m[1] + "/apis/" + m[2] + "/" + m[3],
			resource: m[4],
		}, true
	}
	return collectionTarget{}, false
}

// watchRequested reports whether the query asks for a watch, by the rule of
// the API server: the parameter is present, with a value other than 0 or
// false. A parse with strconv.ParseBool reads an empty value, or yes, as a
// list, and the API server then answers a stream that the filter never sees.
func watchRequested(query url.Values) bool {
	return queryBool(query, "watch")
}

// watchListRequested reports whether the query asks for the initial events of
// a watch, that is a watch-list.
func watchListRequested(query url.Values) bool {
	return queryBool(query, "sendInitialEvents")
}

// queryBool reads a boolean parameter as the API server does.
func queryBool(query url.Values, name string) bool {
	if !query.Has(name) {
		return false
	}
	value := query.Get(name)
	return value != "0" && !strings.EqualFold(value, "false")
}

// publicMessage is the text of an error that a client may read. A transport
// error names an internal address or the names of a certificate, and a file
// error names a path, so those go to the log line only.
func publicMessage(err error) string {
	var pathErr *fs.PathError
	var urlErr *url.Error
	var opErr *net.OpError
	var upstreamErr *upstreamError
	switch {
	case errors.Is(err, rancherclient.ErrTokenUnavailable):
		return rancherclient.ErrTokenUnavailable.Error()
	case errors.As(err, &upstreamErr), errors.As(err, &pathErr), errors.As(err, &urlErr), errors.As(err, &opErr):
		return "the upstream request failed"
	}
	return err.Error()
}

// upstreamTransport marks every error of the transport to the upstream as an
// upstreamError.
type upstreamTransport struct {
	next http.RoundTripper
}

func (t upstreamTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.next.RoundTrip(req)
	if err != nil {
		return nil, &upstreamError{err: err}
	}
	return resp, nil
}

// upstreamError is an error of the transport to the upstream.
type upstreamError struct {
	err error
}

func (e *upstreamError) Error() string { return e.err.Error() }

func (e *upstreamError) Unwrap() error { return e.err }

func hasImpersonation(header http.Header) bool {
	for name := range header {
		if len(name) >= len(impersonatePrefix) && strings.EqualFold(name[:len(impersonatePrefix)], impersonatePrefix) {
			return true
		}
	}
	return false
}

// readLimited reads at most limit bytes. It reports whether the reader has more.
func readLimited(r io.Reader, limit int64) (data []byte, tooLarge bool, err error) {
	if r == nil {
		return nil, false, nil
	}
	data, err = io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, false, err
	}
	if int64(len(data)) > limit {
		return data, true, nil
	}
	return data, false, nil
}

func setBody(req *http.Request, body []byte) {
	req.Body = io.NopCloser(bytes.NewReader(body))
	req.ContentLength = int64(len(body))
	req.TransferEncoding = nil
	req.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(body)), nil
	}
}

// setResponseBody replaces the body of resp with data, and makes the length
// headers agree with it.
func setResponseBody(resp *http.Response, data []byte) {
	resp.Body = io.NopCloser(bytes.NewReader(data))
	resp.ContentLength = int64(len(data))
	resp.TransferEncoding = nil
	if resp.Header.Get("Content-Length") != "" {
		resp.Header.Set("Content-Length", strconv.Itoa(len(data)))
	}
}

type joinedBody struct {
	io.Reader
	io.Closer
}

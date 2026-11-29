package filter

import (
	"bufio"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// defaultFanoutMaxWatchNamespaces bounds a merged watch below the bound of
	// a list. A list holds one upstream request per namespace for the length
	// of that request. A watch holds one upstream connection per namespace for
	// the whole life of the stream, and every client of the caller holds its
	// own set.
	defaultFanoutMaxWatchNamespaces = 50

	// defaultFanoutMaxWatchConnections and
	// defaultFanoutMaxWatchConnectionsPerCaller bound the upstream watch
	// connections of all merged watches, for the service and for one caller.
	// Each such connection costs memory without an event: the buffers and the
	// goroutines of the transport and of the merge, and the receive buffer of
	// the socket in the kernel. With a budget of 64 KiB per connection, the
	// connections of the service take at most 64 MiB.
	defaultFanoutMaxWatchConnections          = 1024
	defaultFanoutMaxWatchConnectionsPerCaller = 256

	// watchReceiveBuffer is the receive buffer of the socket of one upstream
	// watch of a merge or of a namespace watch. Linux doubles the value for
	// its own accounting. An upstream watch that waits for an event slot
	// leaves the rest of its event in that buffer, so a small buffer bounds
	// that memory.
	watchReceiveBuffer = 16 << 10

	// watchConnsRetryAfter is the Retry-After of a merged watch above a
	// connection limit. A merged watch returns its connections when it ends.
	watchConnsRetryAfter = 10 * time.Second

	// limitConnections and limitCallerConnections are the two limits of the
	// upstream watch connections that refuse a merged watch.
	limitConnections       = "connections"
	limitCallerConnections = "caller_connections"

	// websocketGUID is the constant of RFC 6455. The accept value of a
	// handshake is the SHA-1 of the key of the client and this value.
	websocketGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

	// binarySubprotocol is a websocket subprotocol that a watch client offers,
	// next to base64Subprotocol.
	binarySubprotocol = "binary.k8s.io"

	watchBookmark = "BOOKMARK"

	// initialEventsEndAnnotation marks the BOOKMARK event that ends the
	// initial events of a watch-list.
	initialEventsEndAnnotation = "k8s.io/initial-events-end"

	// mergedWriteTimeout is the time limit of one write of a merged stream to
	// its client.
	// A merge holds an event slot until its client takes the event. Without
	// this bound, a client that does not read keeps its event slots until
	// the upstream watches end.
	mergedWriteTimeout = 30 * time.Second

	// contendedMergedWriteTimeout is the time limit of an event write while a
	// merge waits for an event slot of the service. Without it, a few callers whose
	// clients do not read hold every event slot of the service. Each event of every other caller
	// then waits for mergedWriteTimeout.
	contendedMergedWriteTimeout = 3 * time.Second

	// maxMergedEventSize is the largest event of an upstream watch that a
	// merge reads. etcd refuses a request above 1.5 MiB by default, and
	// the JSON of a stored object can be larger than its stored form, for
	// example by the base64 text of binary data. The limit is twice the etcd
	// default.
	maxMergedEventSize = 3 << 20

	// mergedEventSlots and mergedEventSlotsPerCaller bound the events of all
	// merges in memory, for the service and for one caller. Each event slot
	// holds at most two copies of one event of maxMergedEventSize, and the
	// spare bytes of its last read block.
	mergedEventSlots          = 8
	mergedEventSlotsPerCaller = 2

	// eventReadBuffer is the read buffer of one upstream watch of a merge.
	// It stays small, because each upstream watch of each merge holds one.
	eventReadBuffer = 512

	// firstEventBlock and eventBlock are the smallest and the largest block
	// in which readEvent reads an event.
	firstEventBlock = 1 << 10
	eventBlock      = 64 << 10

	// frameHeadroom is the largest header of a websocket frame of the
	// server: two bytes and an extended length of eight bytes.
	frameHeadroom = 10
)

var (
	// errStalledClient ends the stream of a merged watch whose client did
	// not take a write within mergedWriteTimeout. The reverse proxy drops the connection on an error, but not on a clean
	// end.
	errStalledClient = errors.New("the client of the merged watch did not read an event in time")

	errEventTooLarge = errors.New("the upstream event is above the size limit")
	errNotAnEvent    = errors.New("the upstream stream has a value that is not a JSON object or array")
)

// upstreamWatch is one open watch of one namespace.
type upstreamWatch struct {
	namespace string
	body      io.ReadCloser
}

// watchMerge is one merged watch stream. The service writes the events of
// every upstream watch into writer, and the client reads the other side of
// that pipe. An upgraded merge writes each event as one text frame with plain
// JSON, as the API server does under every subprotocol, and a chunked merge
// writes it as one line of the newline-delimited stream.
type watchMerge struct {
	svc      *Service
	cluster  string
	resource string
	caller   string

	writer   *io.PipeWriter
	upgraded bool

	stop chan struct{}
	once sync.Once

	// ctx ends when the merge ends, and cancel ends it. turn is held by the
	// one upstream watch that reads and writes an event, so a merge holds at
	// most one event slot.
	ctx    context.Context
	cancel context.CancelFunc
	turn   chan struct{}

	mu       sync.Mutex
	bodies   []io.Closer
	finished bool
	// conns is the count of upstream watch connections that the merge holds
	// in watchConns.
	conns int

	// watchList is true when the caller asked for the initial events. pending
	// counts the upstream watches whose initial events did not end yet,
	// endObject is the object of the first end bookmark, and endVersion is the
	// lowest resourceVersion of the end bookmarks.
	watchList  bool
	pending    int
	endObject  json.RawMessage
	endVersion string
}

// mergedWatch answers a cluster-wide watch of a namespaced kind. The caller
// has the watch permission inside the namespaces of its projects, and none at
// cluster scope, so the native request returns 403. The answer is then one
// upstream watch per allowed namespace, with the credentials of the caller,
// merged into one stream. The caller gets no permission that it does not have
// already, because every upstream watch carries its own credentials.
//
// trackAllowedSet adds a namespace that the caller gains to the running merge,
// and it ends the stream when the caller loses a namespace. An upstream watch
// that ends ends the merged stream too, because a stream that stays open with
// one dead namespace shows stale data without saying so.
func (s *Service) mergedWatch(req *http.Request, target collectionTarget, set allowedSet, denied *http.Response, start time.Time, result listResult) *http.Response {
	ctx := req.Context()
	names := set.names
	result.count = len(names)

	caller := slotCaller(target.cluster, set, req.Header)
	slot, limit := s.watches.reserve(caller)
	if slot == nil {
		_ = denied.Body.Close()
		return s.tooManyWatches(req, start, result, limit)
	}
	handedOver := false
	conns := 0
	defer func() {
		if !handedOver {
			s.watches.release(slot)
			s.watchConns.release(caller, conns)
		}
	}()
	if len(names) > s.fanoutMaxWatchNamespaces {
		_ = denied.Body.Close()
		s.metrics.fanoutCapped(ctx, target.cluster)
		result.outcome, result.status = outcomeCapped, http.StatusForbidden
		s.logList(ctx, start, result)
		return statusResponse(req, http.StatusForbidden, reasonForbidden, s.watchCapMessage(len(names)))
	}
	if limit := s.watchConns.reserve(caller, len(names)); limit != "" {
		_ = denied.Body.Close()
		return s.tooManyWatchConns(req, start, result, limit)
	}
	conns = len(names)

	// A caller that may see no namespace gets a stream without an event, as
	// the list path gives it a collection without an element. A cluster-scoped
	// kind keeps the native answer, because such an object has no namespace.
	var kind, apiVersion string
	discovered := false
	if len(names) == 0 {
		var namespaced, ok bool
		kind, apiVersion, namespaced, ok = s.discoverResource(req, target)
		if !ok || !namespaced {
			result.outcome, result.status = outcomeNative, denied.StatusCode
			s.logList(ctx, start, result)
			return denied
		}
		discovered = true
	}

	streams, clusterScoped, allForbidden := s.openWatches(req, target, names, caller)
	// For a namespaced path of a kind that does not have a namespace scope,
	// for example nodes, the upstream answers 404 in every namespace. A
	// caller gets a stream without an event when the upstream watch of every
	// namespace gets 403. On the list path, the filter gives such a caller a
	// collection without an element. trackAllowedSet tries each namespace
	// without a stream again, and it opens the watch of a namespace whose
	// role binding Rancher creates after the first try. When the filter does
	// not open any upstream watch for another reason, the caller keeps the
	// native answer, so that the client watches again.
	if clusterScoped || (len(names) > 0 && len(streams) == 0 && !allForbidden) {
		closeWatches(streams)
		result.outcome, result.status = outcomeNative, denied.StatusCode
		s.logList(ctx, start, result)
		return denied
	}
	if len(streams) == 0 && !discovered {
		// The API server authorizes a request before it routes it. To a
		// caller without the right, the namespaced path of a cluster-scoped
		// kind thus answers 403, not 404. Discovery gives the scope, as on
		// the list path, and the kind for the end bookmark of a watch-list.
		var namespaced, ok bool
		if kind, apiVersion, namespaced, ok = s.discoverResource(req, target); !ok || !namespaced {
			result.outcome, result.status = outcomeNative, denied.StatusCode
			s.logList(ctx, start, result)
			return denied
		}
	}
	_ = denied.Body.Close()

	merge, resp := s.newMerge(req, target, slot)
	merge.conns = conns
	handedOver = true
	merge.watchList = watchListRequested(req.URL.Query())
	merge.pending = len(streams)
	for _, stream := range streams {
		merge.hold(stream.body)
	}
	for _, stream := range streams {
		go merge.follow(ctx, stream)
	}
	if merge.watchList && len(streams) == 0 {
		// No upstream watch sends an end bookmark, so the merge sends one
		// itself, from the kind that discovery gave.
		go merge.endInitialEventsWithout(kind, apiVersion)
	}
	if len(streams) == 0 {
		go merge.endAfter(ctx, watchTimeout(req.URL.Query()))
	}
	go merge.finishOnEnd(ctx)
	go s.trackAllowedSet(merge.ctx, req.Clone(ctx), target, names, streams, merge)

	result.outcome, result.status = outcomeFannedOut, resp.StatusCode
	if len(streams) == 0 {
		result.outcome = outcomeEmpty
	}
	s.logList(ctx, start, result)
	s.metrics.fanoutNamespaces(ctx, target.cluster, len(names))
	return resp
}

// openWatches opens one upstream watch per namespace, at the same time. Each
// open holds an in-flight slot of caller until its upstream answers. A
// namespace that answers anything but 200 drops out of the merge, because the
// caller may hold the watch permission in some of its namespaces only. It
// reports whether the upstream answered 404 for a namespace. In that case,
// the kind does not have a namespace scope. It also reports whether the
// upstream answered 403 for every namespace.
func (s *Service) openWatches(req *http.Request, target collectionTarget, names []string, caller string) (streams []upstreamWatch, clusterScoped, allForbidden bool) {
	ctx := req.Context()
	var mu sync.Mutex
	var group sync.WaitGroup
	forbidden := 0

	for _, name := range names {
		group.Add(1)
		go func(name string) {
			defer group.Done()
			var body io.ReadCloser
			var status int
			if s.inflight.acquire(ctx, caller) {
				body, status = s.openWatch(ctx, namespacedWatchRequest(req, target, name), target, name)
				s.inflight.release(caller)
			}
			if body == nil {
				s.metrics.fanoutSkipped(ctx, target.cluster)
			}
			mu.Lock()
			defer mu.Unlock()
			if body == nil {
				clusterScoped = clusterScoped || status == http.StatusNotFound
				if status == http.StatusForbidden {
					forbidden++
				}
				return
			}
			streams = append(streams, upstreamWatch{namespace: name, body: body})
		}(name)
	}

	group.Wait()
	return streams, clusterScoped, len(names) > 0 && forbidden == len(names)
}

// openWatch sends one upstream watch request, and returns the body of a 200
// answer. It drains and closes any other answer, and returns its status, or 0
// for a request that failed.
func (s *Service) openWatch(ctx context.Context, out *http.Request, target collectionTarget, name string) (io.ReadCloser, int) {
	resp, err := s.watchBase.RoundTrip(out)
	if err != nil {
		s.logger.DebugContext(ctx, "the namespaced watch failed",
			"cluster", target.cluster, "resource", target.resource, "namespace", name, "error", err.Error())
		return nil, 0
	}
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxDrainBody))
		_ = resp.Body.Close()
		s.logger.DebugContext(ctx, "the namespaced watch returned no stream",
			"cluster", target.cluster, "resource", target.resource, "namespace", name, "status", resp.StatusCode)
		return nil, resp.StatusCode
	}
	return resp.Body, http.StatusOK
}

func closeWatches(streams []upstreamWatch) {
	for _, stream := range streams {
		_ = stream.body.Close()
	}
}

// namespacedWatchRequest returns the upstream watch request of one namespace.
// It keeps the selectors, the resourceVersion and the timeout of the caller,
// so each upstream watch reports the same window of the stream that a native
// watch of that namespace reports.
//
// It drops allowWatchBookmarks. A bookmark names the resourceVersion that one
// stream reached, and the merged stream has one such value per namespace, so a
// bookmark of one namespace is not a resume point of the merge. A watch-list
// keeps it, because the bookmark that ends the initial events needs it.
//
// It drops the websocket handshake of the caller, because each upstream watch
// takes the chunked transport. The merge owns the transport of the client, and
// it encodes the merged stream for it.
func namespacedWatchRequest(req *http.Request, target collectionTarget, name string) *http.Request {
	out := namespacedRequest(req, target, name)
	stripUpgrade(out.Header)

	query := out.URL.Query()
	if watchListRequested(query) {
		query.Set("allowWatchBookmarks", "true")
	} else {
		query.Del("allowWatchBookmarks")
	}
	out.URL.RawQuery = query.Encode()
	return out
}

// stripUpgrade removes the websocket handshake of the caller from an upstream
// request, so the upstream answers a plain body.
func stripUpgrade(header http.Header) {
	for _, name := range []string{
		"Connection",
		"Upgrade",
		"Sec-Websocket-Key",
		"Sec-Websocket-Version",
		"Sec-Websocket-Protocol",
		extensionsHeader,
	} {
		header.Del(name)
	}
}

// newMerge returns the merge and the answer of the client. It registers the
// merge with slot. An upgrade request gets the protocol switch of RFC 6455,
// which the merge answers itself, because it has no single upstream
// connection to relay. Every other request gets a chunked body.
func (s *Service) newMerge(req *http.Request, target collectionTarget, slot *watchSlot) (*watchMerge, *http.Response) {
	ctx := req.Context()
	reader, writer := io.Pipe()
	mergeCtx, cancel := context.WithCancel(ctx)
	merge := &watchMerge{
		svc:      s,
		cluster:  target.cluster,
		resource: target.resource,
		caller:   slot.caller,
		writer:   writer,
		stop:     make(chan struct{}),
		ctx:      mergeCtx,
		cancel:   cancel,
		turn:     make(chan struct{}, 1),
	}

	key := req.Header.Get("Sec-Websocket-Key")
	if !isWebsocketUpgrade(req.Header) || key == "" {
		s.watches.add(writer, false, slot, nil, merge.cancel)
		s.metrics.watchOpened(ctx)
		return merge, &http.Response{
			Status:        "200 OK",
			StatusCode:    http.StatusOK,
			Proto:         "HTTP/1.1",
			ProtoMajor:    1,
			ProtoMinor:    1,
			Header:        http.Header{"Content-Type": []string{jsonContentType}},
			Body:          reader,
			ContentLength: -1,
			Request:       req,
		}
	}

	subprotocol := pickSubprotocol(req.Header.Get("Sec-Websocket-Protocol"))
	merge.upgraded = true
	header := http.Header{
		"Connection":           []string{"Upgrade"},
		"Upgrade":              []string{"websocket"},
		"Sec-Websocket-Accept": []string{websocketAccept(key)},
	}
	if subprotocol != "" {
		header.Set("Sec-Websocket-Protocol", subprotocol)
	}

	s.watches.add(writer, true, slot, &merge.mu, merge.cancel)
	s.metrics.watchOpened(ctx)
	s.logger.DebugContext(ctx, "opened an upgraded merged watch",
		"cluster", target.cluster, "resource", target.resource, "subprotocol", subprotocol)

	frames, clientWriter := io.Pipe()
	go merge.readClientFrames(frames)

	return merge, &http.Response{
		Status:     "101 Switching Protocols",
		StatusCode: http.StatusSwitchingProtocols,
		Proto:      "HTTP/1.1",
		ProtoMajor: 1,
		ProtoMinor: 1,
		Header:     header,
		Body:       &mergedUpgrade{PipeReader: reader, frames: clientWriter},
		// A protocol switch has the content length of a response of the 1xx
		// class, which is zero. A length of -1 makes the response writer add
		// Connection: close, which ends the connection that the switch opens.
		ContentLength: 0,
		Request:       req,
	}
}

// mergedUpgrade is the body of an upgraded merged watch. Read gives the frames
// of the merged stream. Write takes the frames of the client, which carry a
// close or a ping frame only, because a watch client sends no data.
// httputil.ReverseProxy needs this interface for an upgraded connection.
type mergedUpgrade struct {
	*io.PipeReader
	frames *io.PipeWriter
}

func (u *mergedUpgrade) Write(p []byte) (int, error) {
	return u.frames.Write(p)
}

func (u *mergedUpgrade) Close() error {
	_ = u.frames.Close()
	return u.PipeReader.Close()
}

// follow reads the events of one upstream watch, and writes each of them to
// the client. The upstream applies the credentials of the caller and the
// namespace, so every event of it belongs to the client and the merge drops
// none. The end of the upstream ends the merged stream.
//
// An event in memory holds an event slot, from the read of the event until
// its write ends. An idle upstream watch waits for the first byte of its next
// event without a slot, and an upstream watch that waits for a slot leaves
// the rest of its event on the connection. The event data of all merges thus
// depends on the slot limits and on maxMergedEventSize only. Each upstream
// connection also costs memory without an event, in the transport and in
// the receive buffer of its socket, and watchConns bounds the count of these
// connections.
func (m *watchMerge) follow(ctx context.Context, stream upstreamWatch) {
	src := bufio.NewReaderSize(stream.body, eventReadBuffer)
	for {
		if err := skipJSONSpace(src); err != nil {
			m.upstreamFailed(ctx, stream.namespace, err)
			return
		}
		if !m.takeSlot() {
			return
		}
		event, err := readEvent(src, m.svc.maxEventSize)
		if err != nil {
			m.returnSlot()
			m.upstreamFailed(ctx, stream.namespace, err)
			return
		}
		err = m.forward(event)
		m.returnSlot()
		if err != nil {
			return
		}
	}
}

// upstreamFailed ends the merged stream after a failed read of an upstream
// watch. An event above the size limit gets the ERROR event of expire first,
// so that the client lists again. A client that watches again from its last
// resourceVersion would get the same event again.
func (m *watchMerge) upstreamFailed(ctx context.Context, namespace string, err error) {
	if ctx.Err() != nil {
		return
	}
	if errors.Is(err, errEventTooLarge) {
		m.expire(serviceName+": an event of the merged watch is above the size limit of "+strconv.Itoa(m.svc.maxEventSize)+" bytes",
			"ended a merged watch, because an upstream event is above the size limit",
			"namespace", namespace, "limit", m.svc.maxEventSize)
		return
	}
	m.end("ended a merged watch, because an upstream watch ended", "namespace", namespace)
}

// takeSlot waits for the turn of the merge, then for an event slot of the
// caller. It reports false when the merge ends first.
func (m *watchMerge) takeSlot() bool {
	select {
	case m.turn <- struct{}{}:
	case <-m.ctx.Done():
		return false
	}
	contended := m.svc.contendedWriteTimeout
	if m.ctx.Err() != nil || !m.svc.eventSlots.acquireWaiting(m.ctx, m.caller, contended/4, m.svc.eventWrites.stallOlder(contended)) {
		<-m.turn
		return false
	}
	return true
}

// eventWrites is the set of merges with an event write in progress, and the
// start of each such write.
type eventWrites struct {
	mu     sync.Mutex
	starts map[*watchMerge]time.Time
}

func newEventWrites() *eventWrites {
	return &eventWrites{starts: make(map[*watchMerge]time.Time)}
}

func (w *eventWrites) begin(m *watchMerge) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.starts[m] = time.Now()
}

func (w *eventWrites) finish(m *watchMerge) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.starts, m)
}

// stallOlder returns the function that a merge calls while it waits for an
// event slot of the service. The function ends each merge whose event write
// is in progress for timeout or longer, so its slot comes back.
func (w *eventWrites) stallOlder(timeout time.Duration) func() {
	return func() {
		w.mu.Lock()
		var stalled []*watchMerge
		for m, start := range w.starts {
			if time.Since(start) >= timeout {
				stalled = append(stalled, m)
			}
		}
		w.mu.Unlock()
		for _, m := range stalled {
			go m.stall(timeout)
		}
	}
}

// returnSlot returns the event slot and the turn that takeSlot took.
func (m *watchMerge) returnSlot() {
	m.svc.eventSlots.release(m.caller)
	<-m.turn
}

// forward writes one event of an upstream watch to the client. It drops a
// BOOKMARK, and it counts the bookmark that ends the initial events of a
// watch-list.
func (m *watchMerge) forward(event []byte) error {
	raw := json.RawMessage(event[frameHeadroom:])
	if isBookmark(raw) {
		if m.watchList {
			return m.endInitialEvents(raw)
		}
		return nil
	}
	return m.writeEvent(event)
}

// readEvent reads the next JSON object or array of src, which is the next
// event of an upstream watch. It does not depend on a newline between two
// events. It returns errEventTooLarge when the event has more than limit
// bytes, before it reads the rest of the event.
//
// It reads the event in blocks, and it copies the blocks into one buffer of
// the exact size. A buffer that grows by append can hold an earlier copy of
// the event while it grows, and it can keep spare capacity. The buffer has
// frameHeadroom free bytes before the event and room for one byte after it,
// so writeEvent adds the frame header and the newline without a new copy.
func readEvent(src *bufio.Reader, limit int) ([]byte, error) {
	var blocks [][]byte
	size, depth := 0, 0
	started, inString, escaped := false, false, false
	for {
		if _, err := src.Peek(1); err != nil {
			if started && errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			return nil, err
		}
		chunk, _ := src.Peek(src.Buffered())
		start, end := 0, -1
		if !started {
			for start < len(chunk) && isJSONSpace(chunk[start]) {
				start++
			}
			if start == len(chunk) {
				_, _ = src.Discard(start)
				continue
			}
			if c := chunk[start]; c != '{' && c != '[' {
				return nil, errNotAnEvent
			}
			started = true
		}
		for i := start; i < len(chunk) && end < 0; i++ {
			switch c := chunk[i]; {
			case escaped:
				escaped = false
			case inString:
				escaped = c == '\\'
				inString = c != '"'
			case c == '"':
				inString = true
			case c == '{' || c == '[':
				depth++
			case c == '}' || c == ']':
				depth--
				if depth == 0 {
					end = i + 1
				}
			}
		}
		stop := len(chunk)
		if end >= 0 {
			stop = end
		}
		if size += stop - start; size > limit {
			return nil, errEventTooLarge
		}
		blocks = appendBlocks(blocks, chunk[start:stop])
		_, _ = src.Discard(stop)
		if end >= 0 {
			break
		}
	}

	event := make([]byte, frameHeadroom, frameHeadroom+size+1)
	for _, block := range blocks {
		event = append(event, block...)
	}
	if !json.Valid(event[frameHeadroom:]) {
		return nil, errNotAnEvent
	}
	return event, nil
}

// appendBlocks appends part to the last block of blocks. The first block has
// firstEventBlock bytes, and each next block has twice the size of the block
// before it, up to eventBlock bytes. A small event thus takes a small block,
// and the blocks of a large event have at most eventBlock spare bytes.
func appendBlocks(blocks [][]byte, part []byte) [][]byte {
	for len(part) > 0 {
		last := len(blocks) - 1
		if last < 0 || len(blocks[last]) == cap(blocks[last]) {
			size := firstEventBlock
			if last >= 0 {
				size = min(2*cap(blocks[last]), eventBlock)
			}
			blocks = append(blocks, make([]byte, 0, size))
			last++
		}
		n := min(len(part), cap(blocks[last])-len(blocks[last]))
		blocks[last] = append(blocks[last], part[:n]...)
		part = part[n:]
	}
	return blocks
}

// skipJSONSpace discards the white space at the start of src, and waits until
// src has the first byte of the next value. The newline after an event thus
// does not count as the start of the next event.
func skipJSONSpace(src *bufio.Reader) error {
	for {
		if _, err := src.Peek(1); err != nil {
			return err
		}
		chunk, _ := src.Peek(src.Buffered())
		spaces := 0
		for spaces < len(chunk) && isJSONSpace(chunk[spaces]) {
			spaces++
		}
		_, _ = src.Discard(spaces)
		if spaces < len(chunk) {
			return nil
		}
	}
}

// isJSONSpace reports whether c is white space between two JSON values.
func isJSONSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\r' || c == '\n'
}

// isBookmark reports whether the event is a BOOKMARK. The merged stream
// sends none, because the resourceVersion of one namespace is no resume point
// of the merge, and a client that resumes from it loses the events of every
// other namespace. The one exception is the bookmark that ends the initial
// events of a watch-list, which endInitialEvents merges.
func isBookmark(raw json.RawMessage) bool {
	var event struct {
		Type string `json:"type"`
	}
	return json.Unmarshal(raw, &event) == nil && event.Type == watchBookmark
}

// endInitialEvents counts one upstream watch whose initial events ended, when
// the bookmark has the end annotation, and it writes the merged end once every
// upstream watch reached it. The merged bookmark has the object of the first
// end bookmark, with the lowest resourceVersion of them, for the reason that
// the merged list reports the lowest value.
func (m *watchMerge) endInitialEvents(raw json.RawMessage) error {
	var event struct {
		Object json.RawMessage `json:"object"`
	}
	if json.Unmarshal(raw, &event) != nil {
		return nil
	}
	version, ok := initialEventsEndVersion(event.Object)
	if !ok {
		return nil
	}

	m.mu.Lock()
	if m.pending == 0 {
		m.mu.Unlock()
		return nil
	}
	if m.endObject == nil {
		m.endObject = event.Object
	}
	m.endVersion = lowestResourceVersion(m.endVersion, version)
	m.pending--
	done := m.pending == 0
	object, lowest := m.endObject, m.endVersion
	m.mu.Unlock()
	if !done {
		return nil
	}

	bookmark, err := mergedBookmark(object, lowest)
	if err != nil {
		return err
	}
	return m.write(bookmark)
}

// endInitialEventsWithout writes the merged end for a caller with no upstream
// watch, from the kind and the group version of the resource.
func (m *watchMerge) endInitialEventsWithout(kind, apiVersion string) {
	object := []byte(`{"kind":` + strconv.Quote(kind) + `,"apiVersion":` + strconv.Quote(apiVersion) + `,"metadata":{}}`)
	bookmark, err := mergedBookmark(object, "")
	if err != nil {
		return
	}
	_ = m.write(bookmark)
}

// initialEventsEndVersion returns the resourceVersion of a bookmark object
// that has the end annotation, and reports whether the object has it.
func initialEventsEndVersion(object json.RawMessage) (string, bool) {
	var metadata struct {
		Metadata struct {
			ResourceVersion string            `json:"resourceVersion"`
			Annotations     map[string]string `json:"annotations"`
		} `json:"metadata"`
	}
	if json.Unmarshal(object, &metadata) != nil {
		return "", false
	}
	if metadata.Metadata.Annotations[initialEventsEndAnnotation] != "true" {
		return "", false
	}
	return metadata.Metadata.ResourceVersion, true
}

// mergedBookmark returns the BOOKMARK event that ends the initial events of
// the merge: the object, with version as its resourceVersion and with the end
// annotation.
func mergedBookmark(object json.RawMessage, version string) (json.RawMessage, error) {
	var fields map[string]any
	if err := json.Unmarshal(object, &fields); err != nil {
		return nil, err
	}
	metadata, _ := fields["metadata"].(map[string]any)
	if metadata == nil {
		metadata = map[string]any{}
	}
	annotations, _ := metadata["annotations"].(map[string]any)
	if annotations == nil {
		annotations = map[string]any{}
	}
	annotations[initialEventsEndAnnotation] = "true"
	metadata["annotations"] = annotations
	metadata["resourceVersion"] = version
	fields["metadata"] = metadata
	return json.Marshal(map[string]any{"type": watchBookmark, "object": fields})
}

// writeEvent sends one event that readEvent returned to the client, in the
// encoding of its transport. It writes the frame header and the newline into
// the free bytes of the buffer of the event.
func (m *watchMerge) writeEvent(event []byte) error {
	end := len(event) + 1
	event = event[:end]
	event[end-1] = '\n'
	start := frameHeadroom
	if m.upgraded {
		header := dataFrameHeader(opcodeText, end-frameHeadroom)
		start -= len(header)
		copy(event[start:], header)
	}
	m.svc.eventWrites.begin(m)
	defer m.svc.eventWrites.finish(m)
	return m.writeRaw(event[start:end])
}

// write sends one event to the client, in the encoding of its transport.
func (m *watchMerge) write(raw json.RawMessage) error {
	line := make([]byte, 0, len(raw)+1)
	line = append(line, raw...)
	line = append(line, '\n')
	if m.upgraded {
		line = dataFrame(opcodeText, line)
	}
	return m.writeRaw(line)
}

// writeRaw writes bytes that are ready for the transport. Every upstream watch
// writes into the same pipe, so the write takes the lock of the merge. A
// write that the client does not take within the write timeout ends the
// stream through stall.
func (m *watchMerge) writeRaw(p []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	timer := time.AfterFunc(m.svc.mergedWriteTimeout, func() { m.stall(m.svc.mergedWriteTimeout) })
	defer timer.Stop()
	_, err := m.writer.Write(p)
	return err
}

// stall ends a merge whose client did not take a write within timeout. It
// closes the pipe before it ends the merge, so the blocked write returns, and
// so an end that waits for the lock of the merge goes on.
func (m *watchMerge) stall(timeout time.Duration) {
	_ = m.writer.CloseWithError(errStalledClient)
	m.end("ended a merged watch, because its client did not read an event in time",
		"timeout", timeout.String())
}

// hold keeps the body of one upstream watch, so the end of the merge closes it.
// It reports false once finishOnEnd took the bodies, and the caller then
// closes the body itself.
func (m *watchMerge) hold(body io.Closer) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.finished {
		return false
	}
	m.bodies = append(m.bodies, body)
	return true
}

// end ends the merged stream with a clean end of the stream. An upgraded
// stream gets a websocket close frame first. The first caller wins, because
// every upstream watch ends the merge on its own end.
func (m *watchMerge) end(message string, attrs ...any) {
	m.endWith(nil, message, attrs...)
}

// expire ends the merged stream as end does, after an ERROR event with the
// Status 410 Expired and the text status. A watch client takes that event as
// the end of its resourceVersion window, and it lists again before it watches.
func (m *watchMerge) expire(status, message string, attrs ...any) {
	m.endWith(expiredEvent(status), message, attrs...)
}

// endWith ends the merged stream, after event when event is not nil.
func (m *watchMerge) endWith(event json.RawMessage, message string, attrs ...any) {
	m.once.Do(func() {
		if event != nil {
			_ = m.write(event)
		}
		attrs = append([]any{"cluster", m.cluster, "resource", m.resource}, attrs...)
		m.svc.logger.Info(message, attrs...)
		m.svc.watches.end(m.writer)
		close(m.stop)
	})
}

// finishOnEnd releases the merge once the stream ends, once the client
// leaves, or once a drain ends the stream through the registry. It takes the
// merge out of the registry, lowers the open-watch count, and closes every
// upstream watch, which ends the goroutine of each.
func (m *watchMerge) finishOnEnd(ctx context.Context) {
	select {
	case <-ctx.Done():
	case <-m.stop:
	case <-m.ctx.Done():
	}

	m.svc.watches.remove(m.writer)
	m.svc.metrics.watchClosed(context.WithoutCancel(ctx))
	_ = m.writer.Close()
	clientConnOf(ctx).closeAfterEnd()

	m.mu.Lock()
	m.finished = true
	bodies := m.bodies
	m.bodies = nil
	conns := m.conns
	m.conns = 0
	m.mu.Unlock()
	for _, body := range bodies {
		_ = body.Close()
	}
	m.svc.watchConns.release(m.caller, conns)
	m.cancel()
}

// reserveConns takes n more upstream watch connections for the merge. It
// reports false when the merge ended, or when a limit refuses them.
func (m *watchMerge) reserveConns(n int) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.finished || m.svc.watchConns.reserve(m.caller, n) != "" {
		return false
	}
	m.conns += n
	return true
}

// watchConns counts the upstream watch connections of all merged watches,
// in total and per caller.
type watchConns struct {
	max       int
	perCaller int

	mu      sync.Mutex
	total   int
	callers map[string]int
}

func newWatchConns(maxConns, perCaller int) *watchConns {
	return &watchConns{max: maxConns, perCaller: perCaller, callers: make(map[string]int)}
}

// reserve takes n connections for caller. It returns the limit that refuses
// them, limitConnections or limitCallerConnections, or an empty string when
// it took them.
func (c *watchConns) reserve(caller string, n int) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case c.total+n > c.max:
		return limitConnections
	case c.callers[caller]+n > c.perCaller:
		return limitCallerConnections
	}
	c.total += n
	if n > 0 {
		c.callers[caller] += n
	}
	return ""
}

// release returns n connections of caller.
func (c *watchConns) release(caller string, n int) {
	if n == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.total -= n
	if c.callers[caller] -= n; c.callers[caller] <= 0 {
		delete(c.callers, caller)
	}
}

// tooManyWatchConns answers a merged watch that needs more upstream watch
// connections than the service or the caller has left. The answer is 429
// with a Retry-After, and not the 503 of the watch limits. client-go then
// watches again after a delay, and it does not list again: a list of a
// merged watch costs one request per namespace of the caller.
func (s *Service) tooManyWatchConns(req *http.Request, start time.Time, result listResult, limit string) *http.Response {
	result.outcome, result.status = outcomeCapped, http.StatusTooManyRequests
	s.logList(req.Context(), start, result)
	s.metrics.watchCapped(req.Context(), s.clusters.attribute(result.cluster), limit)
	message := serviceName + ": the upstream watch connections of the merged watches are at the limit of " + strconv.Itoa(s.watchConns.max)
	if limit == limitCallerConnections {
		message = serviceName + ": the upstream watch connections of the merged watches of the caller are at the per-caller limit of " + strconv.Itoa(s.watchConns.perCaller)
	}
	return retryResponse(req, message, watchConnsRetryAfter)
}

// readClientFrames reads the frames that the client sends on an upgraded
// merge. A close frame ends the merged stream, and a ping frame gets a pong.
// The merge answers both itself, because it has no upstream connection that
// answers them.
//
// A watch client sends no data, so the merge discards the payload of a data
// frame without a buffer of its length. It ends the stream on a control frame
// above the limit of RFC 6455, before it reads the payload. The client sets
// the length of a frame, so a buffer of that length is memory that the client
// chooses.
func (m *watchMerge) readClientFrames(frames io.ReadCloser) {
	defer func() { _ = frames.Close() }()

	src := bufio.NewReader(frames)
	for {
		header, err := readFrameHeader(src)
		if err != nil {
			// The end of the frames of the client is the end of the
			// connection, and not a fault of the stream.
			if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, io.ErrClosedPipe) {
				m.end("ended a merged watch, because a client frame header is not valid")
			}
			return
		}
		if header.length > maxBuffer {
			m.end("ended a merged watch, because a client frame is above the buffer limit")
			return
		}
		if header.opcode < opcodeClose {
			if _, err := io.CopyN(io.Discard, src, int64(header.length)); err != nil {
				return
			}
			continue
		}
		if header.length > maxControlPayload {
			m.end("ended a merged watch, because a client control frame is above the payload limit")
			return
		}
		payload := make([]byte, header.length)
		if _, err := io.ReadFull(src, payload); err != nil {
			return
		}
		switch header.opcode {
		case opcodeClose:
			m.end("ended a merged watch, because the client closed the connection")
			return
		case opcodePing:
			_ = m.writeRaw(controlFrame(opcodePong, unmask(payload, header)))
		}
	}
}

// controlFrame returns one unmasked control frame with the payload. A
// server-to-client frame has no mask, and a control frame has no continuation.
func controlFrame(opcode byte, payload []byte) []byte {
	frame := []byte{0x80 | opcode, byte(len(payload))}
	return append(frame, payload...)
}

// watchOpenTries is the count of tries to open the upstream watch of one
// namespace of a merged watch.
const watchOpenTries = 3

// defaultWatchTimeout is the time after which the filter ends a merged stream
// that started without an upstream watch, when the caller does not set
// timeoutSeconds. It is the default minimum request timeout of the API
// server, which ends a watch without timeoutSeconds after at least that time.
const defaultWatchTimeout = 1800 * time.Second

// watchTimeout returns the time after which the filter ends a merged stream
// that started without an upstream watch. That time is the timeoutSeconds of
// the caller, or defaultWatchTimeout.
func watchTimeout(query url.Values) time.Duration {
	if seconds, err := strconv.Atoi(query.Get("timeoutSeconds")); err == nil && seconds > 0 {
		return time.Duration(seconds) * time.Second
	}
	return defaultWatchTimeout
}

// endAfter ends the merged stream with a clean end after timeout, when the
// stream is still open. The API server ends a watch at its timeoutSeconds, and
// a stream without an upstream watch does not have such an end of its own. A
// client that watches again after the end gets new tries of each namespace.
func (m *watchMerge) endAfter(ctx context.Context, timeout time.Duration) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-m.stop:
	case <-timer.C:
		m.end("ended a merged watch that started without an upstream watch, at its timeout", "timeout", timeout.String())
	}
}

// openResult is the result of one try to open the upstream watch of a
// namespace.
type openResult struct {
	name   string
	opened bool
}

// trackAllowedSet re-reads the allowed namespaces of the caller once per cache
// TTL, through the cache of a plain list, so it adds no request beyond the one
// fetch per cache TTL. A gained namespace joins the running merge through
// addWatch. A lost namespace ends the stream, and so does a gain above the
// fan-out watch limit. Both ends send the ERROR event of expire first.
//
// An upstream watch goes on with the events of its namespace after the caller
// loses that namespace, so the stream also ends when the re-reads fail for
// staleAfter. A re-read that is still open at that time fails. Each try
// of addWatch runs in a goroutine of its own, because it waits for an
// in-flight slot of the caller, and the clients of the caller can hold every
// such slot.
//
// A namespace whose upstream watch does not open gets a new try on each next
// tick, up to watchOpenTries tries in total. This applies to a name of the
// first set that has no stream in streams, and to a gained name.
func (s *Service) trackAllowedSet(ctx context.Context, req *http.Request, target collectionTarget, names []string, streams []upstreamWatch, merge *watchMerge) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	watched := slices.Clone(names)
	failedOpens := make(map[string]int)
	for _, name := range names {
		if !slices.ContainsFunc(streams, func(stream upstreamWatch) bool { return stream.namespace == name }) {
			failedOpens[name] = 1
		}
	}
	opening := make(map[string]bool)
	opened := make(chan openResult)

	// The value of a tick is the time for which the ticker planned the tick,
	// not the time of the receive. The stream ends after a failed re-read
	// when the next tick is at or past stale. The re-read at the last tick
	// before stale gets a full TTL, so one failed re-read and one slow
	// re-read do not end the stream.
	budget := s.staleAfter + s.cache.ttl
	stale := time.Now().Add(budget)
	ticker := time.NewTicker(s.cache.ttl)
	defer ticker.Stop()

	for {
		var tick time.Time
		select {
		case <-ctx.Done():
			return
		case <-merge.stop:
			return
		case result := <-opened:
			delete(opening, result.name)
			if result.opened || failedOpens[result.name]+1 >= watchOpenTries {
				delete(failedOpens, result.name)
			} else {
				failedOpens[result.name]++
			}
			continue
		case tick = <-ticker.C:
		}

		readCtx, cancelRead := context.WithDeadline(ctx, stale)
		set, ok := s.trackedSet(readCtx, target.cluster, req.Header)
		cancelRead()
		if !ok {
			if ctx.Err() == nil && !tick.Add(s.cache.ttl).Before(stale) {
				merge.expire(serviceName+": the filter could not read the allowed namespaces of the caller",
					"ended a merged watch, because the allowed namespaces of the caller could not be read",
					"timeout", s.staleAfter.String())
				return
			}
			continue
		}
		stale = tick.Add(budget)
		if slices.ContainsFunc(watched, func(name string) bool { return !slices.Contains(set.names, name) }) {
			merge.expire(serviceName+": the caller lost a namespace of the merged watch",
				"ended a merged watch, because the allowed namespaces of the caller changed")
			return
		}
		gained := subtract(set.names, watched)
		if count := len(watched) + len(gained); count > s.fanoutMaxWatchNamespaces {
			merge.expire(s.watchCapMessage(count),
				"ended a merged watch, because the allowed namespaces of the caller are above the fan-out watch limit",
				"count", count, "limit", s.fanoutMaxWatchNamespaces)
			return
		}
		if len(gained) > 0 && !merge.reserveConns(len(gained)) {
			merge.expire(serviceName+": the upstream watch connections of the merged watches are at their limit",
				"ended a merged watch, because the upstream watch connections are at their limit", "gained", len(gained))
			return
		}
		for _, name := range gained {
			watched = append(watched, name)
			failedOpens[name] = 0
		}
		for _, name := range watched {
			if _, pending := failedOpens[name]; !pending || opening[name] {
				continue
			}
			opening[name] = true
			go func() {
				result := openResult{name: name, opened: s.addWatch(ctx, req, target, name, merge)}
				select {
				case opened <- result:
				case <-ctx.Done():
				}
			}()
		}
	}
}

// addWatch opens the upstream watch of a gained namespace, and adds it to the
// running merge. It waits for an in-flight slot of the caller against ctx,
// and the open holds that slot until its upstream answers. The request has no
// resourceVersion, so the upstream sends an ADDED event for every object that
// exists, then the live events. It reports whether the namespace joined the
// merge.
func (s *Service) addWatch(ctx context.Context, req *http.Request, target collectionTarget, name string, merge *watchMerge) bool {
	out := namespacedWatchRequest(req, target, name)
	query := out.URL.Query()
	// Without allowWatchBookmarks and sendInitialEvents the stream sends no
	// BOOKMARK, so it leaves pending of a watch-list as it is.
	for _, key := range []string{"resourceVersion", "resourceVersionMatch", "sendInitialEvents", "allowWatchBookmarks"} {
		query.Del(key)
	}
	out.URL.RawQuery = query.Encode()

	if !s.inflight.acquire(ctx, merge.caller) {
		return false
	}
	body, _ := s.openWatch(ctx, out, target, name)
	s.inflight.release(merge.caller)
	if body == nil {
		return false
	}
	if !merge.hold(body) {
		_ = body.Close()
		return false
	}
	go merge.follow(req.Context(), upstreamWatch{namespace: name, body: body})
	s.logger.InfoContext(ctx, "added a namespace to a merged watch",
		"cluster", target.cluster, "resource", target.resource, "namespace", name)
	return true
}

// watchCapMessage returns the Status message for an allowed set of count
// namespaces above the fan-out watch limit.
func (s *Service) watchCapMessage(count int) string {
	return serviceName + ": the caller may see " + strconv.Itoa(count) +
		" namespaces, above the fan-out watch limit of " + strconv.Itoa(s.fanoutMaxWatchNamespaces)
}

// expiredEvent returns the ERROR event of a watch with the Status 410 Expired
// and message.
func expiredEvent(message string) json.RawMessage {
	return json.RawMessage(`{"type":"ERROR","object":` + string(statusJSON(http.StatusGone, reasonExpired, message)) + `}`)
}

// isWebsocketUpgrade reports whether the caller asks for a websocket.
func isWebsocketUpgrade(header http.Header) bool {
	if !strings.EqualFold(header.Get("Upgrade"), "websocket") {
		return false
	}
	for _, value := range header.Values("Connection") {
		for _, token := range strings.Split(value, ",") {
			if strings.EqualFold(strings.TrimSpace(token), "upgrade") {
				return true
			}
		}
	}
	return false
}

// pickSubprotocol takes the first subprotocol of the offer that is
// binary.k8s.io or base64.binary.k8s.io, in the order of the offer, as the API
// server does. An offer without such a subprotocol gives no subprotocol. The
// subprotocol does not change the frames of the merge.
func pickSubprotocol(offer string) string {
	for _, entry := range strings.Split(offer, ",") {
		switch name := strings.TrimSpace(entry); name {
		case binarySubprotocol, base64Subprotocol:
			return name
		}
	}
	return ""
}

// websocketAccept returns the Sec-WebSocket-Accept value of the handshake.
// RFC 6455 defines that value as the SHA-1 of the key and a constant. The hash
// carries no secret, and it proves no identity.
func websocketAccept(key string) string {
	sum := sha1.Sum([]byte(key + websocketGUID)) //nolint:gosec // RFC 6455 names SHA-1 for the handshake.
	return base64.StdEncoding.EncodeToString(sum[:])
}

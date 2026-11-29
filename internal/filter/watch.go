package filter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"
)

const (
	watchAdded    = "ADDED"
	watchModified = "MODIFIED"
	watchDeleted  = "DELETED"
	watchError    = "ERROR"

	// statusKind is the kind of the object of an ERROR event.
	statusKind = "Status"

	// tableKind is the kind of a server-side table response, for example the
	// response to the Accept that kubectl sends.
	tableKind = "Table"
)

// watchEvent is the part of a watch event that the filter reads. The filter
// re-emits the raw bytes of a passed event, not a re-encoding of this struct.
// A table event has kind Table, and one row per object. Any other event has
// its name, its labels, and its annotations directly under the object.
type watchEvent struct {
	Type   string `json:"type"`
	Object struct {
		Kind     string         `json:"kind"`
		Metadata objectMetadata `json:"metadata"`
		Rows     []struct {
			Object struct {
				Metadata objectMetadata `json:"metadata"`
			} `json:"object"`
		} `json:"rows"`
	} `json:"object"`
}

// objectMetadata is the part of the metadata of an object that the event
// filter reads.
type objectMetadata struct {
	Name        string            `json:"name"`
	Labels      map[string]string `json:"labels"`
	Annotations map[string]string `json:"annotations"`
}

// namespaceFilter reports whether the caller may see the namespace with the
// name, the labels, and the annotations of an event.
type namespaceFilter func(name string, labels, annotations map[string]string) bool

// eventAllowed reports whether allow accepts every row of a table event, or
// the object of any other event. A table event with no row passes, because no
// name reaches the caller.
func eventAllowed(event watchEvent, allow namespaceFilter) bool {
	if event.Object.Kind != tableKind {
		metadata := event.Object.Metadata
		return allow(metadata.Name, metadata.Labels, metadata.Annotations)
	}
	for _, row := range event.Object.Rows {
		metadata := row.Object.Metadata
		if !allow(metadata.Name, metadata.Labels, metadata.Annotations) {
			return false
		}
	}
	return true
}

// filterEvent decodes raw, and reports whether the event filter passes it to
// the client. An ERROR event passes with a Status only, because the client
// needs the Status of the upstream, for example the 410 that asks for a new
// list. An event of an unknown type and a value that does not decode are
// dropped, because the filter cannot check what they contain.
func filterEvent(raw json.RawMessage, allow namespaceFilter) (watchEvent, bool) {
	var event watchEvent
	if json.Unmarshal(raw, &event) != nil {
		return event, false
	}
	switch event.Type {
	case watchAdded, watchModified, watchDeleted:
		return event, eventAllowed(event, allow)
	case watchBookmark:
		return event, eventAllowed(event, func(name string, labels, annotations map[string]string) bool {
			return name == "" || allow(name, labels, annotations)
		})
	case watchError:
		return event, event.Object.Kind == statusKind
	}
	return event, false
}

// watchStream is one open watch stream. upgraded marks a stream of a
// websocket connection, which needs a close frame before the pipe ends. lock,
// when it is not nil, is the lock that the writers of the stream hold for one
// whole frame.
type watchStream struct {
	upgraded bool
	ended    bool
	done     chan struct{}
	slot     *watchSlot
	lock     sync.Locker
	onEnd    func()
}

// watchSlot is one reserved place in the watch limits. It counts from
// reserve until release, or until its stream leaves the registry.
type watchSlot struct {
	caller   string
	released bool
}

// watchRegistry is the set of open watch streams of a Service, and the count
// of the reserved watch slots, in total and per caller. A stream joins when it
// starts, and it leaves when its goroutine ends.
type watchRegistry struct {
	maxWatches          int
	maxWatchesPerCaller int

	mu       sync.Mutex
	streams  map[*io.PipeWriter]*watchStream
	reserved int
	callers  map[string]int
}

func newWatchRegistry(maxWatches, maxWatchesPerCaller int) *watchRegistry {
	return &watchRegistry{
		maxWatches:          maxWatches,
		maxWatchesPerCaller: maxWatchesPerCaller,
		streams:             make(map[*io.PipeWriter]*watchStream),
		callers:             make(map[string]int),
	}
}

// slotCaller returns the key of the slot limits of one caller: the user of
// set, when the name lookup gave one, and else the hash of the credential, so
// the registry has no credential. A user with more than one token is one
// caller. A ServiceAccount subject names a user of one cluster only, so its
// key includes the cluster.
func slotCaller(cluster string, set allowedSet, header http.Header) string {
	switch {
	case set.user == "":
		return callerHash(header)
	case strings.HasPrefix(set.user, serviceAccountPrefix):
		return hashKey("user\n" + cluster + "\n" + set.user)
	}
	return hashKey("user\n" + set.user)
}

// reserve takes one watch slot for caller. It returns nil and the limit that
// refuses the slot, limitShared or limitCaller, when the reserved slots of the
// service or of the caller are at their limit.
func (r *watchRegistry) reserve(caller string) (*watchSlot, string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.reserved >= r.maxWatches {
		return nil, limitShared
	}
	if r.callers[caller] >= r.maxWatchesPerCaller {
		return nil, limitCaller
	}
	r.reserved++
	r.callers[caller]++
	return &watchSlot{caller: caller}, ""
}

// release frees slot. A nil slot, and a slot that is free already, change
// nothing.
func (r *watchRegistry) release(slot *watchSlot) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.releaseLocked(slot)
}

func (r *watchRegistry) releaseLocked(slot *watchSlot) {
	if slot == nil || slot.released {
		return
	}
	slot.released = true
	r.reserved--
	r.callers[slot.caller]--
	if r.callers[slot.caller] <= 0 {
		delete(r.callers, slot.caller)
	}
}

// reservedCount returns the count of reserved slots of the service.
func (r *watchRegistry) reservedCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.reserved
}

// add registers the stream of w, and binds slot to it, so remove frees the
// slot. lock is the lock of the writers of an upgraded stream, or nil. end
// calls onEnd, when it is not nil, after it closes w. onEnd ends the reads of
// the upstream of the stream. A read of an idle upstream otherwise keeps the
// stream, and its client connection, until the upstream sends again.
func (r *watchRegistry) add(w *io.PipeWriter, upgraded bool, slot *watchSlot, lock sync.Locker, onEnd func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.streams[w] = &watchStream{upgraded: upgraded, done: make(chan struct{}), slot: slot, lock: lock, onEnd: onEnd}
}

func (r *watchRegistry) remove(w *io.PipeWriter) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if stream, ok := r.streams[w]; ok {
		close(stream.done)
		delete(r.streams, w)
		r.releaseLocked(stream.slot)
	}
}

// done returns a channel that closes once the stream leaves the registry. A
// writer that is not in the registry gets a channel that is closed already.
func (r *watchRegistry) done(w *io.PipeWriter) <-chan struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	if stream, ok := r.streams[w]; ok {
		return stream.done
	}
	ended := make(chan struct{})
	close(ended)
	return ended
}

func (r *watchRegistry) len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.streams)
}

// end ends one registered stream with a plain EOF, that is writer.Close,
// never CloseWithError. An upgraded stream gets a websocket close frame
// first, because a connection that ends without one gives the client an error
// instead of a clean end of the stream. The write of that frame waits for the
// reader, so a timer ends the stream even when the client reads nothing.
func (r *watchRegistry) end(w *io.PipeWriter) {
	r.mu.Lock()
	stream, ok := r.streams[w]
	if ok && stream.ended {
		ok = false
	}
	if ok {
		stream.ended = true
	}
	r.mu.Unlock()
	if !ok {
		return
	}
	closeStream(w, stream)
	if stream.onEnd != nil {
		stream.onEnd()
	}
}

// closeStream writes the close frame of an upgraded stream, and closes w.
func closeStream(w *io.PipeWriter, stream *watchStream) {
	if stream.upgraded {
		// The timer starts before the wait for the lock, because a writer
		// that holds the lock can wait for a client that reads nothing.
		timer := time.AfterFunc(closeFrameWait, func() { _ = w.Close() })
		defer timer.Stop()
		if stream.lock != nil {
			stream.lock.Lock()
			defer stream.lock.Unlock()
		}
		_, _ = w.Write(closeFrame)
	}
	_ = w.Close()
}

// closeAll ends every registered stream, and returns the count of streams it
// ends. Each stream ends in its own goroutine, because the close frame of an
// upgraded stream waits for the reader, and closeAll waits for all of them.
func (r *watchRegistry) closeAll() int {
	r.mu.Lock()
	writers := make([]*io.PipeWriter, 0, len(r.streams))
	for w := range r.streams {
		writers = append(writers, w)
	}
	r.mu.Unlock()

	var group sync.WaitGroup
	for _, w := range writers {
		group.Add(1)
		go func() {
			defer group.Done()
			r.end(w)
		}()
	}
	group.Wait()
	return len(writers)
}

// upstreamHolder is the upstream body of one namespace watch. The relay
// goroutine reads the current body, and the tracker of the allowed set can
// put a new body in its place while the stream runs. generation counts the
// swaps, so the relay knows whether a failed read was the read of a body that
// a swap closed.
type upstreamHolder[T io.ReadCloser] struct {
	mu         sync.Mutex
	body       T
	generation int
	finished   bool
	closed     bool
}

func newUpstreamHolder[T io.ReadCloser](body T) *upstreamHolder[T] {
	return &upstreamHolder[T]{body: body}
}

func (h *upstreamHolder[T]) current() (T, int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.body, h.generation
}

// swap puts body in place of the current body, and closes the old body, so
// the read of the relay fails and the relay goes on with body. It reports
// false, and closes body, when the stream ended already.
func (h *upstreamHolder[T]) swap(body T) bool {
	h.mu.Lock()
	if h.finished {
		h.mu.Unlock()
		_ = body.Close()
		return false
	}
	old := h.body
	h.body = body
	h.generation++
	h.mu.Unlock()
	_ = old.Close()
	return true
}

// next returns the body that a swap put in place after generation, once a
// read of the body of generation failed. It reports false when no swap
// followed. The stream then ends, and every later swap fails.
func (h *upstreamHolder[T]) next(generation int) (T, int, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.finished || h.generation == generation {
		h.finished = true
		var none T
		return none, generation, false
	}
	return h.body, h.generation, true
}

// finish marks the stream as ended, and closes the current body once. Both
// the end of the relay and the end of the stream in the registry call it.
func (h *upstreamHolder[T]) finish() {
	h.mu.Lock()
	h.finished = true
	body, closed := h.body, h.closed
	h.closed = true
	h.mu.Unlock()
	if !closed {
		_ = body.Close()
	}
}

// errStreamEnded marks a swap of the upstream that came after the end of the
// stream.
var errStreamEnded = errors.New("the watch stream ended")

// watchRelay is one running namespace watch, as the tracker of the allowed set
// of the caller drives it. writer is the write side of the stream of the
// client, and the key of the stream in the registry. Exactly one of chunked
// and upgraded holds the upstream.
type watchRelay struct {
	writer   *io.PipeWriter
	chunked  *upstreamHolder[io.ReadCloser]
	upgraded *upstreamHolder[io.ReadWriteCloser]

	// mu makes each write to writer whole, so a synthesized event never goes
	// into the middle of an event of the upstream.
	mu sync.Mutex
}

// Write writes p to the stream of the client in one piece.
func (r *watchRelay) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.writer.Write(p)
}

// emit writes one event that the service makes itself: one line on a chunked
// stream, and one text frame with plain JSON on an upgraded stream.
func (r *watchRelay) emit(event json.RawMessage) error {
	line := make([]byte, 0, len(event)+1)
	line = append(append(line, event...), '\n')
	if r.upgraded != nil {
		line = dataFrame(opcodeText, line)
	}
	_, err := r.Write(line)
	return err
}

// swap puts the body of resp, the answer of a new privileged watch, in place
// of the upstream of the stream, and closes the old upstream.
func (r *watchRelay) swap(resp *http.Response) error {
	if r.upgraded == nil {
		if !r.chunked.swap(resp.Body) {
			return errStreamEnded
		}
		return nil
	}
	body, ok := resp.Body.(io.ReadWriteCloser)
	if !ok {
		_ = resp.Body.Close()
		return fmt.Errorf("the upgraded watch has a read-only body of type %T", resp.Body)
	}
	if !r.upgraded.swap(body) {
		return errStreamEnded
	}
	return nil
}

// filterWatchBody reads a namespace watch stream from upstream, and returns a
// stream with only the events that filterEvent passes with allow, plus the
// relay of that stream. It registers the write side in registry with slot
// while the goroutine runs, so a drain and the tracker of the allowed set can
// end the stream. A read of upstream that fails after a swap of the relay goes
// on with the new upstream. The goroutine ends, and closes the current
// upstream, in two cases: a read of upstream fails without a swap, for
// example because ctx cancels, or a write to the pipe fails because the
// reader closed it or the registry ended it. It raises
// drover.filter.watches.open while the stream is open, and counts a dropped
// event on cluster in drover.filter.events.dropped.
func filterWatchBody(ctx context.Context, upstream io.ReadCloser, allow namespaceFilter, logger *slog.Logger, registry *watchRegistry, slot *watchSlot, metrics *metrics, cluster string) (io.ReadCloser, *watchRelay) {
	reader, writer := io.Pipe()
	relay := &watchRelay{writer: writer, chunked: newUpstreamHolder(upstream)}
	registry.add(writer, false, slot, nil, relay.chunked.finish)
	metrics.watchOpened(ctx)

	go func() {
		defer func() {
			registry.remove(writer)
			metrics.watchClosed(ctx)
			relay.chunked.finish()
			clientConnOf(ctx).closeAfterEnd()
		}()

		body, generation := relay.chunked.current()
		decoder := json.NewDecoder(body)
		for {
			var raw json.RawMessage
			if err := decoder.Decode(&raw); err != nil {
				next, swapped, ok := relay.chunked.next(generation)
				if !ok {
					_ = writer.CloseWithError(err)
					return
				}
				generation = swapped
				decoder = json.NewDecoder(next)
				continue
			}

			if event, pass := filterEvent(raw, allow); !pass {
				metrics.eventDropped(ctx, cluster)
				logger.DebugContext(ctx, "dropped a watch event", "kind", event.Object.Kind, "namespace", event.Object.Metadata.Name)
				continue
			}

			if _, err := relay.Write(append(raw, '\n')); err != nil {
				return
			}
		}
	}()

	return reader, relay
}

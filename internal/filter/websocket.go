package filter

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

const (
	// base64Subprotocol is the websocket subprotocol under which a message
	// can have base64 text. Under every other subprotocol a message has the
	// bytes of the stream as they are.
	base64Subprotocol = "base64.binary.k8s.io"

	// extensionsHeader names the websocket extensions of a connection. An
	// extension such as permessage-deflate compresses the payload, and the
	// filter reads no compressed payload.
	extensionsHeader = "Sec-WebSocket-Extensions"

	opcodeContinuation = 0x0
	opcodeText         = 0x1
	opcodeBinary       = 0x2

	// opcodeClose is the close opcode of RFC 6455. It is also the lowest
	// control opcode, so an opcode from this value up is a close, a ping, or
	// a pong frame.
	opcodeClose = 0x8
	opcodePing  = 0x9
	opcodePong  = 0xA

	// maxBuffer is the largest payload of a frame of the client of a merged
	// watch that the service reads.
	maxBuffer = 1 << 20
	// maxControlPayload is the payload limit of RFC 6455 for a control frame.
	maxControlPayload = 125

	// closeFrameWait bounds the write of closeFrame into the stream, because
	// that write waits for the reader.
	closeFrameWait = 5 * time.Second
)

// closeFrame is an unmasked close frame of RFC 6455 with status 1000, a
// normal closure. The service writes it when it ends an upgraded stream
// itself, so the client reports a clean end of the stream.
var closeFrame = []byte{0x80 | opcodeClose, 0x02, 0x03, 0xe8}

// upgradedWatch is the body of a namespace watch that Rancher answers with a
// protocol switch. Read returns the events of the upstream that pass the
// filter. Write passes the bytes of the caller to the current upstream
// unchanged.
type upgradedWatch struct {
	*io.PipeReader
	upstream *upstreamHolder[io.ReadWriteCloser]
}

// Write sends p again to the new upstream when a swap closed the upstream
// during the write, because the reverse proxy ends the connection of the
// client on a failed write.
func (u *upgradedWatch) Write(p []byte) (int, error) {
	for {
		upstream, generation := u.upstream.current()
		n, err := upstream.Write(p)
		if err == nil {
			return n, nil
		}
		if _, now := u.upstream.current(); now == generation {
			return n, err
		}
	}
}

// Close ends the read side, and closes the current upstream connection.
func (u *upgradedWatch) Close() error {
	_ = u.PipeReader.Close()
	u.upstream.finish()
	return nil
}

// filterWatchUpgrade replaces the body of an upgraded namespace watch, so
// every watch event gets the filter of a chunked watch. It returns the relay
// of the filtered stream, or nil when no stream follows. It registers the
// write side of the relay in registry with slot while the goroutine runs, so
// a drain and the tracker of the allowed set can end the stream. A read of the
// upstream that fails after a swap of the relay goes on with the frames of the
// new upstream. It raises drover.filter.watches.open while the stream is open.
//
// It returns an error when the body is not an io.ReadWriteCloser, because
// httputil.ReverseProxy needs that interface for an upgraded connection, and
// the stream is privileged, so it must not pass without the filter. The
// registry then has no stream, and slot stays with the caller. The stream
// ends at once, with a close frame and no event, when the answer names a
// websocket extension.
func filterWatchUpgrade(ctx context.Context, resp *http.Response, allow namespaceFilter, logger *slog.Logger, registry *watchRegistry, slot *watchSlot, metrics *metrics, cluster string) (*watchRelay, error) {
	upstream, ok := resp.Body.(io.ReadWriteCloser)
	if !ok {
		return nil, fmt.Errorf("the upgraded watch has a read-only body of type %T", resp.Body)
	}

	subprotocol := resp.Header.Get("Sec-WebSocket-Protocol")
	extensions := resp.Header.Get(extensionsHeader)
	logger.DebugContext(ctx, "opened an upgraded namespace watch",
		"cluster", cluster, "base64", subprotocol == base64Subprotocol)

	reader, writer := io.Pipe()
	relay := &watchRelay{writer: writer, upgraded: newUpstreamHolder(upstream)}
	// The end of the stream also ends a wait of the event filter for an
	// event slot.
	streamCtx, cancel := context.WithCancel(ctx)
	registry.add(writer, true, slot, &relay.mu, func() {
		relay.upgraded.finish()
		cancel()
	})
	metrics.watchOpened(ctx)
	resp.Body = &upgradedWatch{PipeReader: reader, upstream: relay.upgraded}

	end := func() {
		registry.remove(writer)
		metrics.watchClosed(ctx)
		relay.upgraded.finish()
		cancel()
		clientConnOf(ctx).closeAfterEnd()
	}

	if extensions != "" {
		logger.ErrorContext(ctx, "ended an upgraded namespace watch, because the answer names a websocket extension",
			"cluster", cluster, "extension", extensionName(extensions))
		metrics.watchRejected(ctx, cluster)
		go func() {
			defer end()
			registry.end(writer)
		}()
		return nil, nil
	}

	filter := &frameFilter{
		ctx:      ctx,
		src:      bufio.NewReader(upstream),
		dst:      relay,
		base64:   subprotocol == base64Subprotocol,
		logger:   logger,
		metrics:  metrics,
		cluster:  cluster,
		registry: registry,
	}
	filter.events = registry.namespaceEvents(streamCtx, filter, allow, slot)

	go func() {
		defer end()
		_, generation := relay.upgraded.current()
		for {
			err := filter.run()
			if errors.Is(err, errLostEvent) || errors.Is(err, errEventTooLarge) {
				expireOversizedEvent(ctx, relay, registry, logger, cluster, err)
				return
			}
			if err != nil && filter.writeErr == nil {
				if next, swapped, ok := relay.upgraded.next(generation); ok {
					generation = swapped
					filter.restart(next)
					continue
				}
			}
			if filter.upstreamEnded(err) {
				_ = writer.CloseWithError(err)
				return
			}
			logger.WarnContext(ctx, "ended an upgraded namespace watch, because the upstream stream failed",
				"cluster", cluster, "error", err.Error())
			registry.end(writer)
			return
		}
	}()

	return relay, nil
}

// deflateExtension is the websocket extension of RFC 7692.
const deflateExtension = "permessage-deflate"

// extensionName returns the name of the first websocket extension of value
// for a log line: permessage-deflate, or other for every other extension. The
// value is text of the upstream, and a log line gets a name of a fixed set
// only.
func extensionName(value string) string {
	name, _, _ := strings.Cut(value, ",")
	name, _, _ = strings.Cut(name, ";")
	if strings.EqualFold(strings.TrimSpace(name), deflateExtension) {
		return deflateExtension
	}
	return "other"
}

// websocketKey returns a new Sec-WebSocket-Key value, the base64 text of 16
// random bytes, as RFC 6455 defines it.
func websocketKey() string {
	key := make([]byte, 16)
	_, _ = rand.Read(key)
	return base64.StdEncoding.EncodeToString(key)
}

// messageForm is the opcode of a websocket message, and whether its payload
// is base64 text.
type messageForm struct {
	opcode  byte
	encoded bool
}

// formAt is the form of the message whose payload starts at offset of the
// decoded stream.
type formAt struct {
	offset int64
	form   messageForm
}

// errUpstreamClose marks the close frame of the upstream, a clean end of the
// stream.
var errUpstreamClose = errors.New("the upstream sent a close frame")

// frameFilter reads the RFC 6455 frames of a namespace watch, and writes the
// events that pass to dst.
//
// The API server sends one event per text frame, as plain JSON, under every
// subprotocol. A proxy can re-slice the newline-delimited stream, or send it
// as base64 text. The filter therefore reads the payload of each message as a
// stream of bytes. It decodes a base64 message on the way. The event filter
// of a chunked watch reads that stream, so a message does not have a size
// limit. An event of a namespace that the caller cannot see costs only the
// walk of the event filter. The filter writes each event that passes as a new
// message of its own. That message has the form of the upstream message that
// has the end of the event.
type frameFilter struct {
	ctx      context.Context
	src      *bufio.Reader
	dst      *watchRelay
	base64   bool
	logger   *slog.Logger
	metrics  *metrics
	cluster  string
	registry *watchRegistry
	events   *namespaceEvents

	// header is the header of the data frame that the filter reads. left is
	// the count of its payload bytes that the filter did not read. maskAt is
	// the position of the next payload byte for the mask.
	header frameHeader
	left   uint64
	maskAt uint64
	// inMessage is true from the first frame of a message to the end of
	// its last frame. decided is true once the filter knows the form of the
	// message.
	inMessage bool
	decided   bool
	form      messageForm
	// pending is the base64 text of the message that the filter did not
	// decode yet, at most 3 bytes between two reads.
	pending []byte
	// decoded is the count of the bytes that Read returned. forms has the
	// form of each message by the offset of its first byte.
	decoded int64
	forms   []formAt

	// writeErr is the error of a failed write to dst. The stream then ends,
	// also after a swap of the upstream.
	writeErr error
}

// restart makes the filter read the frames of src, the upstream that a swap
// put in place. It drops the bytes of an incomplete message and of an
// incomplete event, because the new upstream does not continue them.
func (f *frameFilter) restart(src io.Reader) {
	f.src = bufio.NewReader(src)
	f.left, f.inMessage, f.decided, f.pending = 0, false, false, nil
	f.decoded, f.forms = 0, nil
	f.events.scan = newEventScanner(f)
}

// run filters the events of the upstream until the upstream ends, the write
// side fails, or the upstream sends a close frame. A close frame gives a nil
// error, so the caller of the stream gets a plain end of the stream.
func (f *frameFilter) run() error {
	for {
		blocks, pass, err := f.events.next()
		switch {
		case errors.Is(err, errUpstreamClose):
			return nil
		case errors.Is(err, errNotAnEvent):
			return fmt.Errorf("decode a websocket watch event: %w", err)
		case err != nil:
			return err
		}
		if !pass {
			f.metrics.eventDropped(f.ctx, f.cluster)
			f.logger.DebugContext(f.ctx, "dropped a watch event",
				"kind", f.events.cur.kind, "namespace", f.events.cur.object.name)
			continue
		}
		form := f.formAt(f.events.scan.consumed - 1)
		err = f.dst.writeEvent(f.registry, f.events.cur.slotted, &form, blocks)
		f.events.release()
		if err != nil {
			f.writeErr = err
			return err
		}
	}
}

// formAt returns the form of the message that has the byte at offset of the
// decoded stream. It forgets the forms of the messages before it.
func (f *frameFilter) formAt(offset int64) messageForm {
	i := len(f.forms) - 1
	for i > 0 && f.forms[i].offset > offset {
		i--
	}
	if i < 0 {
		return messageForm{opcode: opcodeText}
	}
	form := f.forms[i].form
	f.forms = append(f.forms[:0], f.forms[i:]...)
	return form
}

// upstreamEnded reports whether err of run is a normal end of the stream: a
// close frame or the end of the upstream connection, the end of the request,
// or a pipe that the client or the registry closed.
func (f *frameFilter) upstreamEnded(err error) bool {
	return err == nil ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, io.ErrClosedPipe) ||
		errors.Is(err, net.ErrClosed) ||
		f.ctx.Err() != nil
}

// Read returns the next bytes of the payloads of the data messages of the
// upstream, after the base64 decode of a base64 message. It passes a close,
// a ping, or a pong frame to the caller at once, also while a message is
// still incomplete. It returns errUpstreamClose after a close frame.
func (f *frameFilter) Read(p []byte) (int, error) {
	for {
		if f.left > 0 || len(f.pending) > 0 && f.messageEnded() {
			n, err := f.readPayload(p)
			if n > 0 || err != nil {
				f.decoded += int64(n)
				return n, err
			}
			continue
		}
		if f.messageEnded() {
			f.inMessage = false
		}
		header, err := readFrameHeader(f.src)
		if err != nil {
			return 0, err
		}
		if header.opcode >= opcodeClose {
			if err := f.forwardControl(header); err != nil {
				return 0, err
			}
			if header.opcode == opcodeClose {
				return 0, errUpstreamClose
			}
			continue
		}
		switch header.opcode {
		case opcodeText, opcodeBinary:
			if f.inMessage {
				return 0, errors.New("websocket message starts before the end of the message before it")
			}
			f.inMessage, f.decided, f.form = true, false, messageForm{opcode: header.opcode}
		case opcodeContinuation:
			if !f.inMessage {
				return 0, errors.New("websocket message starts with a continuation frame")
			}
		default:
			return 0, fmt.Errorf("websocket frame has the reserved opcode %#x", header.opcode)
		}
		f.header, f.left, f.maskAt = header, header.length, 0
	}
}

// messageEnded reports whether the filter read every payload byte of the
// last frame of the message.
func (f *frameFilter) messageEnded() bool {
	return f.inMessage && f.left == 0 && f.header.fin
}

// readPayload reads payload bytes of the current message into p. It decides
// the form of the message at its first byte after white space. A message
// that starts with { is plain JSON. Under the base64 subprotocol, every other
// message is base64 text. A message that does not decode ends the
// stream, because the position in the stream is then lost.
func (f *frameFilter) readPayload(p []byte) (int, error) {
	if !f.decided {
		c, err := f.readByte()
		if err != nil {
			return 0, err
		}
		if isJSONSpace(c) {
			p[0] = c
			return 1, nil
		}
		f.decided = true
		f.form.encoded = f.base64 && c != '{'
		f.forms = append(f.forms, formAt{offset: f.decoded, form: f.form})
		if !f.form.encoded {
			p[0] = c
			return 1, nil
		}
		f.pending = append(f.pending, c)
		return 0, nil
	}
	if !f.form.encoded {
		n := int(min(uint64(len(p)), f.left))
		if err := f.readMasked(p[:n]); err != nil {
			return 0, err
		}
		return n, nil
	}
	// Each four bytes of base64 text decode to three bytes, so the text of
	// the pending bytes and of the new bytes decodes into p.
	raw := make([]byte, min(f.left, uint64(max(len(p)/3*4-len(f.pending), 0))))
	if err := f.readMasked(raw); err != nil {
		return 0, err
	}
	f.pending = append(f.pending, raw...)
	whole := len(f.pending) / 4 * 4
	if f.messageEnded() {
		whole = len(f.pending)
	}
	n, err := base64.StdEncoding.Decode(p, f.pending[:whole])
	if err != nil {
		return 0, fmt.Errorf("decode a websocket message that is neither JSON nor base64: %w", err)
	}
	f.pending = append(f.pending[:0], f.pending[whole:]...)
	return n, nil
}

// readByte reads one payload byte of the current frame.
func (f *frameFilter) readByte() (byte, error) {
	var one [1]byte
	if err := f.readMasked(one[:]); err != nil {
		return 0, err
	}
	return one[0], nil
}

// readMasked reads len(p) payload bytes of the current frame. It removes
// their mask. A server sends no masked frame, so the mask is a tolerance
// only.
func (f *frameFilter) readMasked(p []byte) error {
	if _, err := io.ReadFull(f.src, p); err != nil {
		return err
	}
	if f.header.masked {
		for i := range p {
			p[i] ^= f.header.mask[(f.maskAt+uint64(i))%4]
		}
	}
	f.maskAt += uint64(len(p))
	f.left -= uint64(len(p))
	return nil
}

// forwardControl passes a close, a ping, or a pong frame to the caller at
// once, also while a message is still incomplete.
func (f *frameFilter) forwardControl(header frameHeader) error {
	if header.length > maxControlPayload {
		return fmt.Errorf("websocket control frame has %d payload bytes, above the limit of %d", header.length, maxControlPayload)
	}
	payload := make([]byte, header.length)
	if _, err := io.ReadFull(f.src, payload); err != nil {
		return err
	}
	return f.write(append(header.raw, payload...))
}

// startsWithObject reports whether the first byte of message after JSON white
// space is {. No base64 text has that byte.
func startsWithObject(message []byte) bool {
	trimmed := bytes.TrimLeft(message, " \t\r\n")
	return len(trimmed) > 0 && trimmed[0] == '{'
}

// dataFrame returns one final unmasked frame with opcode and payload. A
// server-to-client frame has no mask.
func dataFrame(opcode byte, payload []byte) []byte {
	return append(dataFrameHeader(opcode, len(payload)), payload...)
}

// dataFrameHeader returns the header of one final unmasked frame with opcode
// and a payload of length bytes.
func dataFrameHeader(opcode byte, length int) []byte {
	frame := []byte{0x80 | opcode}
	switch {
	case length < 126:
		frame = append(frame, byte(length))
	case length <= math.MaxUint16:
		frame = append(frame, 126)
		frame = binary.BigEndian.AppendUint16(frame, uint16(length))
	default:
		frame = append(frame, 127)
		frame = binary.BigEndian.AppendUint64(frame, uint64(length))
	}
	return frame
}

func (f *frameFilter) write(p []byte) error {
	if len(p) == 0 {
		return nil
	}
	_, err := f.dst.Write(p)
	if err != nil {
		f.writeErr = err
	}
	return err
}

// frameHeader is the header of one RFC 6455 frame.
type frameHeader struct {
	// raw is the header as it arrived, so the filter can forward a control
	// frame unchanged.
	raw    []byte
	opcode byte
	fin    bool
	masked bool
	mask   [4]byte
	length uint64
}

// readFrameHeader reads the FIN bit, the opcode, the mask, and the payload
// length of the next frame.
func readFrameHeader(r *bufio.Reader) (frameHeader, error) {
	first := make([]byte, 2)
	if _, err := io.ReadFull(r, first); err != nil {
		return frameHeader{}, err
	}
	header := frameHeader{
		raw:    first,
		opcode: first[0] & 0x0f,
		fin:    first[0]&0x80 != 0,
		masked: first[1]&0x80 != 0,
		length: uint64(first[1] & 0x7f),
	}

	switch header.length {
	case 126:
		extended := make([]byte, 2)
		if _, err := io.ReadFull(r, extended); err != nil {
			return frameHeader{}, err
		}
		header.raw = append(header.raw, extended...)
		header.length = uint64(binary.BigEndian.Uint16(extended))
	case 127:
		extended := make([]byte, 8)
		if _, err := io.ReadFull(r, extended); err != nil {
			return frameHeader{}, err
		}
		header.raw = append(header.raw, extended...)
		header.length = binary.BigEndian.Uint64(extended)
	}
	if header.length > math.MaxInt64 {
		return frameHeader{}, fmt.Errorf("websocket frame length %d is not valid", header.length)
	}

	if header.masked {
		if _, err := io.ReadFull(r, header.mask[:]); err != nil {
			return frameHeader{}, err
		}
		header.raw = append(header.raw, header.mask[:]...)
	}
	return header, nil
}

// unmask returns the payload of the frame after the XOR with its mask key. A
// server sends no masked frame, so this is a tolerance only.
func unmask(payload []byte, header frameHeader) []byte {
	if !header.masked {
		return payload
	}
	out := make([]byte, len(payload))
	for i := range payload {
		out[i] = payload[i] ^ header.mask[i%4]
	}
	return out
}

// clientConnKey is the context key of the clientConn of a request.
type clientConnKey struct{}

// clientConn is the response writer of a watch request. It contains the
// connection that the reverse proxy takes over for a protocol switch, so the
// service can close that connection after the end of the stream. At that end,
// the reverse proxy half-closes the connection, and it then waits until the
// client closes it. The registry frees the watch slot at the end, so a client
// that keeps the connection open would hold a connection and its goroutines
// outside the watch limits.
//
// A chunked stream of a client that does not read has the same problem: the
// reverse proxy waits in a write to the connection after the end of the
// stream, and the send buffer of the connection stays in the memory of the
// service. A write deadline then ends that write, and the server closes the
// connection.
type clientConn struct {
	http.ResponseWriter
	wait time.Duration

	mu    sync.Mutex
	conn  net.Conn
	ended bool
	// done is true once the handler of the request returned. The response
	// writer is not valid after that.
	done bool
}

// withClientConn returns the request and the response writer that the
// reverse proxy gets for r. A watch request and a websocket upgrade request
// get a clientConn in both.
func withClientConn(w http.ResponseWriter, r *http.Request, wait time.Duration) (http.ResponseWriter, *http.Request) {
	if !isWebsocketUpgrade(r.Header) && !watchRequested(r.URL.Query()) {
		return w, r
	}
	client := &clientConn{ResponseWriter: w, wait: wait}
	return client, r.WithContext(context.WithValue(r.Context(), clientConnKey{}, client))
}

// clientConnOf returns the clientConn of the request of ctx, or nil.
func clientConnOf(ctx context.Context) *clientConn {
	client, _ := ctx.Value(clientConnKey{}).(*clientConn)
	return client
}

// Hijack takes over the connection for the reverse proxy. When the stream
// ended already, it closes the connection after the wait.
func (c *clientConn) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := http.NewResponseController(c.ResponseWriter).Hijack()
	if err != nil {
		return conn, rw, err
	}
	c.mu.Lock()
	c.conn = conn
	ended := c.ended
	c.mu.Unlock()
	if ended {
		c.closeLater(conn)
	}
	return conn, rw, nil
}

// Unwrap gives http.ResponseController the response writer below.
func (c *clientConn) Unwrap() http.ResponseWriter {
	return c.ResponseWriter
}

// handlerDone marks the end of the handler of the request. A nil clientConn
// changes nothing.
func (c *clientConn) handlerDone() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.done = true
}

// closeAfterEnd closes the connection of the client after the wait, once the
// stream ended. The client gets that time to read the close frame and to
// close the connection itself. A chunked stream whose handler still writes
// after the wait gets a write deadline instead. A nil clientConn changes
// nothing.
func (c *clientConn) closeAfterEnd() {
	if c == nil {
		return
	}
	c.mu.Lock()
	if c.ended {
		c.mu.Unlock()
		return
	}
	c.ended = true
	conn := c.conn
	c.mu.Unlock()
	if conn != nil {
		c.closeLater(conn)
		return
	}
	time.AfterFunc(c.wait, c.abortWrite)
}

func (c *clientConn) closeLater(conn net.Conn) {
	time.AfterFunc(c.wait, func() { _ = conn.Close() })
}

// abortWrite ends a write of the handler that still waits for the client.
// It holds the lock, so the handler cannot return between the check and the
// deadline. The connection of a protocol switch closes in closeLater instead.
func (c *clientConn) abortWrite() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.done || c.conn != nil {
		return
	}
	_ = http.NewResponseController(c.ResponseWriter).SetWriteDeadline(time.Now())
}

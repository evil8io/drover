package filter

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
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

	// maxBuffer is the largest number of bytes that the filter holds for one
	// stream, in the message it assembles and in the stream buffer.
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
	registry.add(writer, true, slot, &relay.mu, relay.upgraded.finish)
	metrics.watchOpened(ctx)
	resp.Body = &upgradedWatch{PipeReader: reader, upstream: relay.upgraded}

	end := func() {
		registry.remove(writer)
		metrics.watchClosed(ctx)
		relay.upgraded.finish()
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
		ctx:     ctx,
		src:     bufio.NewReader(upstream),
		dst:     relay,
		base64:  subprotocol == base64Subprotocol,
		allow:   allow,
		logger:  logger,
		metrics: metrics,
		cluster: cluster,
	}

	go func() {
		defer end()
		_, generation := relay.upgraded.current()
		for {
			err := filter.run()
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

// frameFilter reads the RFC 6455 frames of a namespace watch, and writes the
// events that pass to dst.
//
// The API server sends one event per text frame, as plain JSON, under every
// subprotocol. A proxy can re-slice the newline-delimited stream, or send it
// as base64 text. The filter therefore assembles a message from its frames,
// decides its form, and appends the bytes to a stream buffer. It then takes
// one complete event at a time from that buffer, and it writes each event
// that passes as a new message of its own, in the form of the last message.
type frameFilter struct {
	ctx     context.Context
	src     *bufio.Reader
	dst     io.Writer
	base64  bool
	allow   namespaceFilter
	logger  *slog.Logger
	metrics *metrics
	cluster string

	message []byte
	buffer  []byte

	// messageOpcode is the opcode of the first frame of the message that
	// the filter assembles. opcode and encoded are the form of the last
	// complete message.
	messageOpcode byte
	opcode        byte
	encoded       bool

	// writeErr is the error of a failed write to dst. The stream then ends,
	// also after a swap of the upstream.
	writeErr error
}

// restart makes the filter read the frames of src, the upstream that a swap
// put in place. It drops the bytes of an incomplete message and of an
// incomplete event, because the new upstream does not continue them.
func (f *frameFilter) restart(src io.Reader) {
	f.src = bufio.NewReader(src)
	f.message, f.messageOpcode, f.buffer = nil, opcodeContinuation, nil
}

// run reads frames until the upstream ends, the write side fails, or the
// upstream sends a close frame. A close frame gives a nil error, so the
// caller of the stream gets a plain end of the stream.
func (f *frameFilter) run() error {
	for {
		header, err := readFrameHeader(f.src)
		if err != nil {
			return err
		}
		if header.opcode >= opcodeClose {
			if err := f.forwardControl(header); err != nil {
				return err
			}
			if header.opcode == opcodeClose {
				return nil
			}
			continue
		}
		if err := f.readData(header); err != nil {
			return err
		}
	}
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

// readData buffers one text, binary, or continuation frame. It reads the
// message once the frame has the FIN bit.
func (f *frameFilter) readData(header frameHeader) error {
	switch header.opcode {
	case opcodeText, opcodeBinary:
		f.messageOpcode = header.opcode
	case opcodeContinuation:
	default:
		return fmt.Errorf("websocket frame has the reserved opcode %#x", header.opcode)
	}
	if uint64(len(f.message))+header.length > maxBuffer {
		return fmt.Errorf("websocket message is above the limit of %d bytes", maxBuffer)
	}
	payload := make([]byte, header.length)
	if _, err := io.ReadFull(f.src, payload); err != nil {
		return err
	}
	f.message = append(f.message, unmask(payload, header)...)
	if !header.fin {
		return nil
	}
	message, opcode := f.message, f.messageOpcode
	f.message, f.messageOpcode = nil, opcodeContinuation
	if opcode == opcodeContinuation {
		return errors.New("websocket message starts with a continuation frame")
	}
	return f.consume(opcode, message)
}

// consume decodes one complete message, appends its bytes to the stream
// buffer, and writes every complete event that the buffer now holds. A
// message that starts with { is plain JSON. Under the base64 subprotocol,
// every other message is base64 text. A message that does not decode ends
// the stream, because the position in the stream is then lost.
func (f *frameFilter) consume(opcode byte, message []byte) error {
	chunk := message
	encoded := f.base64 && !startsWithObject(message)
	if encoded {
		decoded, err := base64.StdEncoding.AppendDecode(nil, message)
		if err != nil {
			return fmt.Errorf("decode a websocket message that is neither JSON nor base64: %w", err)
		}
		chunk = decoded
	}
	f.opcode, f.encoded = opcode, encoded
	if len(f.buffer)+len(chunk) > maxBuffer {
		return fmt.Errorf("websocket watch stream buffered more than %d bytes without a complete event", maxBuffer)
	}
	f.buffer = append(f.buffer, chunk...)
	return f.drain()
}

// startsWithObject reports whether the first byte of message after JSON white
// space is {. No base64 text has that byte.
func startsWithObject(message []byte) bool {
	trimmed := bytes.TrimLeft(message, " \t\r\n")
	return len(trimmed) > 0 && trimmed[0] == '{'
}

// drain takes every complete JSON value from the stream buffer, and keeps the
// bytes that the decoder does not consume. Those bytes are the head of the
// next event, and the next message completes them. A value that is not JSON
// ends the stream, as it does on the chunked path.
func (f *frameFilter) drain() error {
	decoder := json.NewDecoder(bytes.NewReader(f.buffer))
	var consumed int64
	for {
		var raw json.RawMessage
		if err := decoder.Decode(&raw); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				break
			}
			return fmt.Errorf("decode a websocket watch event: %w", err)
		}
		consumed = decoder.InputOffset()
		if err := f.emit(raw); err != nil {
			return err
		}
	}
	if consumed > 0 {
		f.buffer = append(f.buffer[:0], f.buffer[consumed:]...)
	}
	return nil
}

// emit applies the event filter of a namespace watch to one event, and
// writes the event when it passes, in the form of the last message. The
// event is in memory already, so the filter keeps no copy of it.
func (f *frameFilter) emit(raw json.RawMessage) error {
	events := &namespaceEvents{scan: newEventScanner(bytes.NewReader(raw)), allow: f.allow, keepOff: true}
	if _, pass, err := events.next(); err != nil || !pass {
		f.metrics.eventDropped(f.ctx, f.cluster)
		f.logger.DebugContext(f.ctx, "dropped a watch event",
			"kind", events.cur.kind, "namespace", events.cur.object.name)
		return nil
	}

	line := make([]byte, 0, len(raw)+1)
	line = append(line, raw...)
	line = append(line, '\n')
	if f.encoded {
		line = []byte(base64.StdEncoding.EncodeToString(line))
	}
	return f.write(dataFrame(f.opcode, line))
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

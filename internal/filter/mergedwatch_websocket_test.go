package filter

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	// handshakeKey and handshakeAccept are the handshake example of RFC 6455,
	// section 1.3. The accept value is the base64 text of the SHA-1 of the key
	// and the constant of the protocol.
	handshakeKey    = "dGhlIHNhbXBsZSBub25jZQ=="
	handshakeAccept = "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
)

// dialMergedWatch opens a cluster-wide watch over a raw connection, with the
// websocket handshake of the caller. It returns the answer of the filter, a
// reader of the frames that follow it, and the connection, so a test writes
// the frames of the client on it.
func dialMergedWatch(t *testing.T, h *harness, target, offer string) (*http.Response, *bufio.Reader, net.Conn) {
	t.Helper()
	return dialMergedWatchAt(t, h, h.proxy.URL, target, offer)
}

// dialMergedWatchAt is dialMergedWatch through the server at serverURL.
func dialMergedWatchAt(t *testing.T, h *harness, serverURL, target, offer string) (*http.Response, *bufio.Reader, net.Conn) {
	t.Helper()
	conn, err := net.Dial("tcp", strings.TrimPrefix(serverURL, "http://"))
	if err != nil {
		t.Fatalf("dial the proxy: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := conn.SetDeadline(time.Now().Add(20 * time.Second)); err != nil {
		t.Fatalf("set the deadline: %v", err)
	}

	header := http.Header{
		"Authorization":            []string{callerToken},
		"Connection":               []string{"Upgrade"},
		"Upgrade":                  []string{"websocket"},
		"Sec-WebSocket-Key":        []string{handshakeKey},
		"Sec-WebSocket-Version":    []string{"13"},
		"Sec-WebSocket-Extensions": []string{"permessage-deflate"},
	}
	if offer != "" {
		header.Set("Sec-WebSocket-Protocol", offer)
	}

	req := h.request(t, http.MethodGet, target, nil, header)
	if err := req.Write(conn); err != nil {
		t.Fatalf("write the request: %v", err)
	}
	reader := bufio.NewReader(conn)
	resp, err := http.ReadResponse(reader, req)
	if err != nil {
		t.Fatalf("read the response: %v", err)
	}
	return resp, reader, conn
}

// nextFrame returns the next frame that reaches the client.
func nextFrame(t *testing.T, reader *bufio.Reader) wsTestFrame {
	t.Helper()
	frame, err := readWSFrame(reader)
	if err != nil {
		t.Fatalf("read a frame: %v", err)
	}
	return frame
}

// frameEvent checks that frame is one final text frame, and returns its
// payload, the event as plain JSON.
func frameEvent(t *testing.T, frame wsTestFrame) string {
	t.Helper()
	if !frame.fin {
		t.Fatalf("frame = %+v, want a final frame", frame)
	}
	if frame.opcode != opcodeText {
		t.Fatalf("opcode = %#x, want the text opcode %#x", frame.opcode, opcodeText)
	}
	return string(frame.payload)
}

// upgradedMergeHarness answers the watch of one namespace with one event, and
// it keeps that upstream watch open until release closes.
func upgradedMergeHarness(t *testing.T, release <-chan struct{}) *harness {
	t.Helper()
	return newHarnessOpt(t, collectionUpstream(
		steveHandler("a"),
		namespaceWatches(release, map[string][]string{"a": {podEvent("a")}}),
	), withFanout)
}

// TestMergedWatchUpgradeSwitchesProtocols checks the handshake that the merge
// answers itself, and that every subprotocol gets a text frame with plain
// JSON, as the API server sends it. The merge has no single upstream
// connection, so it has no 101 answer to relay.
func TestMergedWatchUpgradeSwitchesProtocols(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		offer    string
		protocol string
	}{
		{"binary", binarySubprotocol, binarySubprotocol},
		{"base64", base64Subprotocol, base64Subprotocol},
		{"binary first of the offer", binarySubprotocol + ", " + base64Subprotocol, binarySubprotocol},
		{"base64 first of the offer", base64Subprotocol + ", " + binarySubprotocol, base64Subprotocol},
		{"an offer that the merge does not name", "v4.channel.k8s.io", ""},
		{"no offer", "", ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			release := make(chan struct{})
			defer close(release)

			h := upgradedMergeHarness(t, release)
			resp, reader, _ := dialMergedWatch(t, h, podsPath+"?watch=true", test.offer)
			if resp.StatusCode != http.StatusSwitchingProtocols {
				t.Fatalf("status = %d, want 101", resp.StatusCode)
			}
			if got := resp.Header.Get("Upgrade"); !strings.EqualFold(got, "websocket") {
				t.Errorf("Upgrade = %q, want websocket", got)
			}
			if got := resp.Header.Get("Connection"); !strings.EqualFold(got, "Upgrade") {
				t.Errorf("Connection = %q, want Upgrade", got)
			}
			if got := resp.Header.Get("Sec-Websocket-Accept"); got != handshakeAccept {
				t.Errorf("Sec-Websocket-Accept = %q, want %q", got, handshakeAccept)
			}
			if got := resp.Header.Get("Sec-Websocket-Protocol"); got != test.protocol {
				t.Errorf("Sec-Websocket-Protocol = %q, want %q", got, test.protocol)
			}
			if got := resp.Header.Get(extensionsHeader); got != "" {
				t.Errorf("%s = %q, want no extension", extensionsHeader, got)
			}

			if got := frameEvent(t, nextFrame(t, reader)); got != podEvent("a") {
				t.Errorf("event = %q, want %q", got, podEvent("a"))
			}
		})
	}
}

// TestMergedWatchUpgradeDropsTheHandshakeHeaders checks that each upstream
// watch takes the chunked transport, and that it keeps the query of the
// caller.
func TestMergedWatchUpgradeDropsTheHandshakeHeaders(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	h := upgradedMergeHarness(t, release)
	resp, reader, _ := dialMergedWatch(t, h, podsPath+"?watch=true&resourceVersion=42", binarySubprotocol)
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("status = %d, want 101", resp.StatusCode)
	}
	if got := frameEvent(t, nextFrame(t, reader)); got != podEvent("a") {
		t.Fatalf("event = %q, want %q", got, podEvent("a"))
	}

	records := namespacedRecords(h.upstream)
	if len(records) != 1 {
		t.Fatalf("namespaced requests = %d, want 1", len(records))
	}
	request := records[0]
	for _, name := range []string{
		"Connection",
		"Upgrade",
		"Sec-Websocket-Key",
		"Sec-Websocket-Version",
		"Sec-Websocket-Protocol",
		extensionsHeader,
	} {
		if got := request.header.Get(name); got != "" {
			t.Errorf("%s = %q, want no handshake header on the upstream watch", name, got)
		}
	}
	if got := request.query.Get("watch"); got != "true" {
		t.Errorf("watch = %q, want true", got)
	}
	if got := request.query.Get("resourceVersion"); got != "42" {
		t.Errorf("resourceVersion = %q, want 42", got)
	}
}

// TestMergedWatchUpgradeEndsOnClientCloseFrame checks that a close frame of
// the client ends the merged stream, and that the client reads a close frame
// before the end.
func TestMergedWatchUpgradeEndsOnClientCloseFrame(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	h := upgradedMergeHarness(t, release)
	resp, reader, conn := dialMergedWatch(t, h, podsPath+"?watch=true", binarySubprotocol)
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("status = %d, want 101", resp.StatusCode)
	}
	if got := frameEvent(t, nextFrame(t, reader)); got != podEvent("a") {
		t.Fatalf("event = %q, want %q", got, podEvent("a"))
	}

	if _, err := conn.Write(wsMaskedFrame(opcodeClose, [4]byte{1, 2, 3, 4}, []byte{0x03, 0xe8})); err != nil {
		t.Fatalf("write the close frame: %v", err)
	}

	frame := nextFrame(t, reader)
	if frame.opcode != opcodeClose || !bytes.Equal(frame.payload, []byte{0x03, 0xe8}) {
		t.Errorf("frame = %+v, want the close frame with status 1000", frame)
	}
	if _, err := reader.ReadByte(); !errors.Is(err, io.EOF) {
		t.Errorf("read after the close frame = %v, want io.EOF", err)
	}
}

// TestMergedWatchUpgradeAnswersPingWithPong checks that the merge answers a
// ping of the client itself. It has no upstream connection that answers it.
func TestMergedWatchUpgradeAnswersPingWithPong(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	h := upgradedMergeHarness(t, release)
	resp, reader, conn := dialMergedWatch(t, h, podsPath+"?watch=true", binarySubprotocol)
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("status = %d, want 101", resp.StatusCode)
	}
	if got := frameEvent(t, nextFrame(t, reader)); got != podEvent("a") {
		t.Fatalf("event = %q, want %q", got, podEvent("a"))
	}

	if _, err := conn.Write(wsMaskedFrame(opcodePing, [4]byte{5, 6, 7, 8}, []byte("keepalive"))); err != nil {
		t.Fatalf("write the ping frame: %v", err)
	}

	frame := nextFrame(t, reader)
	if frame.opcode != opcodePong || string(frame.payload) != "keepalive" {
		t.Errorf("frame = %+v, want the pong frame with the payload of the ping", frame)
	}
}

// closingListener accepts the connections of a server, and it reports on
// closed each time that the server closes one of them.
type closingListener struct {
	net.Listener
	closed chan struct{}
}

func (l *closingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &closingConn{TCPConn: conn.(*net.TCPConn), closed: l.closed}, nil
}

// closingConn embeds *net.TCPConn, so the reverse proxy finds CloseWrite on
// it, as it does on the connection of a real server.
type closingConn struct {
	*net.TCPConn
	closed chan struct{}
}

func (c *closingConn) Close() error {
	select {
	case c.closed <- struct{}{}:
	default:
	}
	return c.TCPConn.Close()
}

// closingServer serves h.svc, and returns its URL and the channel that gets a
// value when the server closes a connection.
func closingServer(t *testing.T, h *harness) (string, <-chan struct{}) {
	t.Helper()
	closed := make(chan struct{}, 16)
	server := httptest.NewUnstartedServer(h.svc)
	server.Listener = &closingListener{Listener: server.Listener, closed: closed}
	server.Start()
	t.Cleanup(server.Close)
	return server.URL, closed
}

// wantConnectionClosed checks that the server closes the connection of the
// client, while the client keeps it open.
func wantConnectionClosed(t *testing.T, closed <-chan struct{}) {
	t.Helper()
	select {
	case <-closed:
	case <-time.After(10 * time.Second):
		t.Fatal("the service kept the connection of the client open after the end of the stream")
	}
}

// TestMergedWatchUpgradeClosesTheConnectionAfterTheEnd checks that the
// service closes the connection of a websocket client after the end of the
// merged stream, also when the client does not close it. The reverse proxy
// otherwise keeps the connection and its goroutines, and the watch slot of
// the stream is free already.
func TestMergedWatchUpgradeClosesTheConnectionAfterTheEnd(t *testing.T) {
	t.Parallel()
	end := make(chan struct{})
	endOnce := sync.OnceFunc(func() { close(end) })
	defer endOnce()

	h := newHarnessOpt(t, collectionUpstream(
		steveHandler("a"),
		namespaceWatches(end, map[string][]string{"a": {podEvent("a")}}),
	), withFanout, func(cfg *Config) { cfg.closeWait = 50 * time.Millisecond })
	serverURL, closed := closingServer(t, h)

	resp, reader, _ := dialMergedWatchAt(t, h, serverURL, podsPath+"?watch=true", binarySubprotocol)
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("status = %d, want 101", resp.StatusCode)
	}
	if got := frameEvent(t, nextFrame(t, reader)); got != podEvent("a") {
		t.Fatalf("event = %q, want %q", got, podEvent("a"))
	}

	endOnce()
	if frame := nextFrame(t, reader); frame.opcode != opcodeClose {
		t.Fatalf("frame = %+v, want the close frame", frame)
	}
	if _, err := reader.ReadByte(); !errors.Is(err, io.EOF) {
		t.Fatalf("read after the close frame = %v, want io.EOF", err)
	}
	wantConnectionClosed(t, closed)
}

// TestWatchRegistryEndHoldsTheLockOfTheStream checks that the end of an
// upgraded stream writes the close frame and closes the pipe under the lock
// of the writers of the stream. A frame of a writer then cannot come between
// the close frame and the end of the pipe.
func TestWatchRegistryEndHoldsTheLockOfTheStream(t *testing.T) {
	t.Parallel()
	reader, writer := io.Pipe()
	registry, slot := newTestRegistry(t)
	var lock sync.Mutex
	registry.add(writer, true, slot, &lock, nil)

	lock.Lock()
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		registry.end(writer)
	}()
	frames := make(chan []byte, 1)
	go func() {
		frame := make([]byte, len(closeFrame))
		n, _ := io.ReadFull(reader, frame)
		frames <- frame[:n]
	}()
	select {
	case frame := <-frames:
		t.Fatalf("the end wrote %x while a writer held the lock of the stream", frame)
	case <-time.After(100 * time.Millisecond):
	}

	lock.Unlock()
	select {
	case frame := <-frames:
		if !bytes.Equal(frame, closeFrame) {
			t.Errorf("frame = %x, want the close frame %x", frame, closeFrame)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the end did not write the close frame after the lock was free")
	}
	<-ended
	if _, err := reader.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Errorf("read after the close frame = %v, want io.EOF", err)
	}
}

// TestPassthroughWebsocketClosesTheConnectionAfterTheUpstreamEnds checks that
// the service closes the connection of a websocket client after the end of a
// stream that it passes through unchanged, when the upstream ends the stream.
// A stream whose upstream stays open, for example an exec, keeps its
// connection.
func TestPassthroughWebsocketClosesTheConnectionAfterTheUpstreamEnds(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name         string
		upstreamEnds bool
	}{
		{"upstream ends", true},
		{"upstream stays open", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			release := make(chan struct{})
			defer close(release)

			h := newHarnessOpt(t, func(w http.ResponseWriter, r *http.Request) {
				conn, buffered, err := http.NewResponseController(w).Hijack()
				if err != nil {
					t.Errorf("hijack: %v", err)
					return
				}
				defer func() { _ = conn.Close() }()
				_, _ = buffered.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n")
				_, _ = buffered.Write(wsFrame(true, opcodeText, []byte("hello")))
				if test.upstreamEnds {
					_, _ = buffered.Write(wsFrame(true, opcodeClose, []byte{0x03, 0xe8}))
				}
				_ = buffered.Flush()
				if !test.upstreamEnds {
					<-release
				}
			}, withFanout, func(cfg *Config) { cfg.closeWait = 50 * time.Millisecond })
			serverURL, closed := closingServer(t, h)

			resp, reader, _ := dialMergedWatchAt(t, h, serverURL, "/k8s/clusters/c-1/apis/apps/v1/namespaces/a/deployments?watch=true", binarySubprotocol)
			if resp.StatusCode != http.StatusSwitchingProtocols {
				t.Fatalf("status = %d, want 101", resp.StatusCode)
			}
			if frame := nextFrame(t, reader); string(frame.payload) != "hello" {
				t.Fatalf("frame = %+v, want the frame of the upstream", frame)
			}
			if !test.upstreamEnds {
				select {
				case <-closed:
					t.Error("the service closed the connection of a stream whose upstream is open")
				case <-time.After(300 * time.Millisecond):
				}
				return
			}
			if frame := nextFrame(t, reader); frame.opcode != opcodeClose {
				t.Fatalf("frame = %+v, want the close frame", frame)
			}
			if _, err := reader.ReadByte(); !errors.Is(err, io.EOF) {
				t.Fatalf("read after the close frame = %v, want io.EOF", err)
			}
			wantConnectionClosed(t, closed)
		})
	}
}

// TestChunkedMergedWatchClosesTheConnectionOfAClientThatDoesNotRead checks
// that the service closes the connection of a chunked merged watch after the
// write limit ends the stream of a client that does not read. The reverse
// proxy otherwise waits in its write to that connection, and the send buffer
// of the connection stays in the memory of the service.
func TestChunkedMergedWatchClosesTheConnectionOfAClientThatDoesNotRead(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	large := sizedEvent("a", 1, 2<<20) + "\n"
	h := newHarnessOpt(t, collectionUpstream(
		steveHandler("a"),
		namespaceWatches(release, map[string][]string{"a": {large, large, large, large}}),
	), withFanout, func(cfg *Config) {
		cfg.writeTimeout = 100 * time.Millisecond
		cfg.closeWait = 50 * time.Millisecond
	})
	serverURL, closed := closingServer(t, h)

	conn, err := net.Dial("tcp", strings.TrimPrefix(serverURL, "http://"))
	if err != nil {
		t.Fatalf("dial the service: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := h.request(t, http.MethodGet, podsPath+"?watch=true", nil, callerHeader()).Write(conn); err != nil {
		t.Fatalf("write the request: %v", err)
	}
	wantLog(t, h, "ended a merged watch, because its client did not read an event in time")
	wantConnectionClosed(t, closed)
}

// largestRead is the frames of a client, and the largest buffer that a read
// of them gets.
type largestRead struct {
	frames io.Reader
	most   int
}

func (l *largestRead) Read(p []byte) (int, error) {
	l.most = max(l.most, len(p))
	return l.frames.Read(p)
}

func (l *largestRead) Close() error { return nil }

// newFrameMerge returns an upgraded merge that is not registered, and a
// reader of the frames that the merge writes to its client.
func newFrameMerge(t *testing.T) (*watchMerge, *bufio.Reader) {
	t.Helper()
	h := newHarnessOpt(t, namespaceListHandler, withFanout)
	reader, writer := io.Pipe()
	t.Cleanup(func() { _ = reader.Close() })
	merge := &watchMerge{svc: h.svc, cluster: "c-1", resource: "pods", writer: writer, upgraded: true, stop: make(chan struct{})}
	return merge, bufio.NewReader(reader)
}

// TestMergedWatchUpgradeDiscardsADataFrameOfTheClient checks that the merge
// reads the payload of a data frame of the client in small parts, not into a
// buffer of the length that the client gives, and that the stream goes on.
func TestMergedWatchUpgradeDiscardsADataFrameOfTheClient(t *testing.T) {
	t.Parallel()
	merge, reader := newFrameMerge(t)
	frames := &largestRead{frames: bytes.NewReader(append(
		wsMaskedFrame(opcodeText, [4]byte{1, 2, 3, 4}, bytes.Repeat([]byte("x"), maxBuffer)),
		wsMaskedFrame(opcodePing, [4]byte{5, 6, 7, 8}, []byte("keepalive"))...,
	))}

	done := make(chan struct{})
	go func() {
		defer close(done)
		merge.readClientFrames(frames)
	}()

	frame := nextFrame(t, reader)
	if frame.opcode != opcodePong || string(frame.payload) != "keepalive" {
		t.Errorf("frame = %+v, want the pong frame after the data frame", frame)
	}
	<-done
	if limit := 64 << 10; frames.most > limit {
		t.Errorf("largest read of the client frames = %d bytes, want at most %d", frames.most, limit)
	}
}

// TestMergedWatchUpgradeEndsOnAFrameLengthThatIsNotValid checks that the
// merge ends the stream on a client frame with a 64-bit length that has the
// top bit set. RFC 6455 does not permit such a length.
func TestMergedWatchUpgradeEndsOnAFrameLengthThatIsNotValid(t *testing.T) {
	t.Parallel()
	merge, _ := newFrameMerge(t)
	frame := []byte{0x80 | opcodeText, 0x80 | 127, 0x80, 0, 0, 0, 0, 0, 0, 0, 1, 2, 3, 4}

	merge.readClientFrames(&largestRead{frames: bytes.NewReader(frame)})
	select {
	case <-merge.stop:
	default:
		t.Error("the stream stayed open after a client frame with a length that is not valid")
	}
}

// TestMergedWatchUpgradeEndsOnALargeControlFrameOfTheClient checks that the
// merge ends the stream on a control frame above the payload limit of RFC
// 6455, before it reads the payload.
func TestMergedWatchUpgradeEndsOnALargeControlFrameOfTheClient(t *testing.T) {
	t.Parallel()
	merge, _ := newFrameMerge(t)
	frames := &largestRead{frames: bytes.NewReader(
		wsMaskedFrame(opcodePing, [4]byte{5, 6, 7, 8}, bytes.Repeat([]byte("x"), maxBuffer)),
	)}

	merge.readClientFrames(frames)
	select {
	case <-merge.stop:
	default:
		t.Error("the stream stayed open after a control frame above the limit")
	}
	if limit := 64 << 10; frames.most > limit {
		t.Errorf("largest read of the client frames = %d bytes, want at most %d", frames.most, limit)
	}
}

// TestMaxWatchesPerCallerCapsAnUpgradedMergedWatch checks that an upgraded
// merged watch holds a slot of its caller while it runs, and that the end of
// the stream frees the slot.
func TestMaxWatchesPerCallerCapsAnUpgradedMergedWatch(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	h := newHarnessOpt(t, collectionUpstream(
		steveHandler("a"),
		namespaceWatches(release, map[string][]string{"a": {podEvent("a")}}),
	), withFanout, func(cfg *Config) { cfg.MaxWatchesPerCaller = 1 })

	resp, reader, conn := dialMergedWatch(t, h, podsPath+"?watch=true", binarySubprotocol)
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("status = %d, want 101", resp.StatusCode)
	}
	if got := frameEvent(t, nextFrame(t, reader)); got != podEvent("a") {
		t.Fatalf("event = %q, want %q", got, podEvent("a"))
	}

	capped, _, _ := dialMergedWatch(t, h, podsPath+"?watch=true", binarySubprotocol)
	body, err := io.ReadAll(capped.Body)
	if err != nil {
		t.Fatalf("read the capped answer: %v", err)
	}
	wantWatchCapped(t, capped, body, "per-caller limit of 1")

	if _, err := conn.Write(wsMaskedFrame(opcodeClose, [4]byte{1, 2, 3, 4}, []byte{0x03, 0xe8})); err != nil {
		t.Fatalf("write the close frame: %v", err)
	}
	if !waitFor(func() bool { return h.svc.watches.reservedCount() == 0 }) {
		t.Fatalf("reserved slots after the end of the stream = %d, want 0", h.svc.watches.reservedCount())
	}
	again, _, _ := dialMergedWatch(t, h, podsPath+"?watch=true", binarySubprotocol)
	if again.StatusCode != http.StatusSwitchingProtocols {
		t.Errorf("status after the end of the stream = %d, want 101", again.StatusCode)
	}
}

// TestMergedWatchUpgradeAddsAGainedNamespace checks that a namespace that the
// caller gains joins a running upgraded merge, with the ADDED event of its
// existing object and then its live event, each as one text frame, and that
// the stream stays open.
func TestMergedWatchUpgradeAddsAGainedNamespace(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)
	live := make(chan struct{})

	namespaces := newNamespaceSet(steveNamespace{name: "a"})
	h := newHarnessOpt(t, collectionUpstream(
		namespaces.handler(), gainedNamespaceWatches(release, live),
	), withFanout, shortTTL)

	resp, reader, conn := dialMergedWatch(t, h, podsPath+"?watch=true&resourceVersion=42", binarySubprotocol)
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("status = %d, want 101", resp.StatusCode)
	}
	if got := frameEvent(t, nextFrame(t, reader)); got != podEvent("a") {
		t.Fatalf("event = %q, want %q", got, podEvent("a"))
	}

	namespaces.set(steveNamespace{name: "a"}, steveNamespace{name: "b"})
	h.clock.advance(time.Minute)
	if got := frameEvent(t, nextFrame(t, reader)); got != podEvent("b") {
		t.Fatalf("event = %q, want the ADDED event %q of the gained namespace", got, podEvent("b"))
	}
	close(live)
	if got := frameEvent(t, nextFrame(t, reader)); got != modifiedEvent("b") {
		t.Fatalf("event = %q, want the live event %q", got, modifiedEvent("b"))
	}
	if records := namespaceRecords(h.upstream, "b"); len(records) != 1 || records[0].query.Has("resourceVersion") {
		t.Errorf("watch requests of namespace b = %+v, want one without a resourceVersion", records)
	}

	before := h.upstream.countPath(stevePath)
	h.clock.advance(time.Minute)
	if !waitFor(func() bool { return h.upstream.countPath(stevePath) > before }) {
		t.Fatal("the ticker did not re-read the allowed set of the caller")
	}
	if err := conn.SetReadDeadline(time.Now().Add(100 * time.Millisecond)); err != nil {
		t.Fatalf("set the read deadline: %v", err)
	}
	var timeout net.Error
	if _, err := reader.ReadByte(); !errors.As(err, &timeout) || !timeout.Timeout() {
		t.Errorf("read after the tick = %v, want a timeout of an open stream", err)
	}
}

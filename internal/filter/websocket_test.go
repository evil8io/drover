package filter

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// testLogger discards the log lines of a test that reads no log output.
func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// wsFrame builds one RFC 6455 frame with no mask, like a frame of a server.
func wsFrame(fin bool, opcode byte, payload []byte) []byte {
	first := opcode
	if fin {
		first |= 0x80
	}
	frame := []byte{first}
	switch {
	case len(payload) < 126:
		frame = append(frame, byte(len(payload)))
	case len(payload) <= 0xffff:
		frame = append(frame, 126, byte(len(payload)>>8), byte(len(payload)))
	default:
		extended := make([]byte, 8)
		binary.BigEndian.PutUint64(extended, uint64(len(payload)))
		frame = append(append(frame, 127), extended...)
	}
	return append(frame, payload...)
}

// wsMaskedFrame builds one frame with the mask bit and the mask key. A client
// sends this form, and a server does not.
func wsMaskedFrame(opcode byte, mask [4]byte, payload []byte) []byte {
	masked := make([]byte, len(payload))
	for i := range payload {
		masked[i] = payload[i] ^ mask[i%4]
	}
	frame := wsFrame(true, opcode, masked)
	header := len(frame) - len(payload)
	frame[1] |= 0x80
	return append(append(frame[:header:header], mask[:]...), masked...)
}

// wsMessage builds the frame of one message that has slice, a part of the
// watch stream, as a proxy that re-slices the stream sends it: base64 text in
// a text frame for the base64 subprotocol, and the bytes in a binary frame for
// every other subprotocol.
func wsMessage(subprotocol string, slice []byte) []byte {
	if subprotocol == base64Subprotocol {
		return wsFrame(true, opcodeText, []byte(base64.StdEncoding.EncodeToString(slice)))
	}
	return wsFrame(true, opcodeBinary, slice)
}

// wsTextMessage builds one text frame with payload as it is. The API server
// sends each watch event in this form, under every subprotocol.
func wsTextMessage(payload []byte) []byte {
	return wsFrame(true, opcodeText, payload)
}

// wsStream builds the frames of one message per slice.
func wsStream(subprotocol string, slices ...[]byte) []byte {
	var out []byte
	for _, slice := range slices {
		out = append(out, wsMessage(subprotocol, slice)...)
	}
	return out
}

// wsTestFrame is one unmasked frame that a test reads from the filter.
type wsTestFrame struct {
	fin     bool
	opcode  byte
	payload []byte
}

func readWSFrame(r *bufio.Reader) (wsTestFrame, error) {
	header := make([]byte, 2)
	if _, err := io.ReadFull(r, header); err != nil {
		return wsTestFrame{}, err
	}
	frame := wsTestFrame{fin: header[0]&0x80 != 0, opcode: header[0] & 0x0f}
	length := uint64(header[1] & 0x7f)
	switch length {
	case 126:
		extended := make([]byte, 2)
		if _, err := io.ReadFull(r, extended); err != nil {
			return wsTestFrame{}, err
		}
		length = uint64(binary.BigEndian.Uint16(extended))
	case 127:
		extended := make([]byte, 8)
		if _, err := io.ReadFull(r, extended); err != nil {
			return wsTestFrame{}, err
		}
		length = binary.BigEndian.Uint64(extended)
	}
	frame.payload = make([]byte, length)
	if _, err := io.ReadFull(r, frame.payload); err != nil {
		return wsTestFrame{}, err
	}
	return frame, nil
}

// addedEvent returns the ADDED watch event of the namespace.
func addedEvent(name string) []byte {
	return []byte(`{"type":"ADDED","object":{"metadata":{"name":"` + name + `"}}}`)
}

// eventLine returns the ADDED event of the namespace, with the newline that
// separates two events in the watch stream.
func eventLine(name string) []byte {
	return append(addedEvent(name), '\n')
}

// allowNames returns an allow function that accepts the given names only.
func allowNames(names ...string) namespaceFilter {
	return func(name string, _, _ string) bool {
		for _, allowed := range names {
			if name == allowed {
				return true
			}
		}
		return false
	}
}

// subprotocols are the two payload encodings of a watch upgrade. An empty
// value is the binary case, where the message has the stream bytes as they
// are.
var subprotocols = []string{"", base64Subprotocol}

// subprotocolName names a subprotocol for a subtest.
func subprotocolName(subprotocol string) string {
	if subprotocol == "" {
		return "binary"
	}
	return "base64"
}

// recordingMetrics returns the filter metrics on a manual reader, so a test
// can assert on a counter.
func recordingMetrics(t *testing.T) (*metrics, *sdkmetric.ManualReader) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	m, err := newMetrics(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	if err != nil {
		t.Fatalf("new metrics: %v", err)
	}
	return m, reader
}

// fakeUpgrade is the body of an upgraded response in a test. Read returns the
// bytes of the source, Write collects the bytes of the caller, and Close
// closes done once.
type fakeUpgrade struct {
	source io.Reader
	once   sync.Once
	done   chan struct{}

	mu     sync.Mutex
	writes bytes.Buffer
}

func (c *fakeUpgrade) Read(p []byte) (int, error) { return c.source.Read(p) }

func (c *fakeUpgrade) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.writes.Write(p)
}

func (c *fakeUpgrade) Close() error {
	c.once.Do(func() { close(c.done) })
	return nil
}

func (c *fakeUpgrade) written() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.writes.String()
}

// upgradeHarness runs filterWatchUpgrade over the frames of source.
type upgradeHarness struct {
	body     io.ReadWriteCloser
	reader   *bufio.Reader
	upstream *fakeUpgrade
	registry *watchRegistry
}

func newUpgradeHarness(t *testing.T, source io.Reader, allow namespaceFilter, m *metrics, subprotocol string) *upgradeHarness {
	t.Helper()
	return newUpgradeHarnessWith(t, source, allow, m, subprotocol, "")
}

// newUpgradeHarnessWith is newUpgradeHarness with the websocket extensions of
// the 101 answer.
func newUpgradeHarnessWith(t *testing.T, source io.Reader, allow namespaceFilter, m *metrics, subprotocol, extensions string) *upgradeHarness {
	t.Helper()
	return startUpgradeHarness(t, source, allow, m, subprotocol, extensions, testLogger())
}

// newLoggedUpgradeHarness is newUpgradeHarness with a logger that writes to
// the returned buffer at the debug level.
func newLoggedUpgradeHarness(t *testing.T, source io.Reader, allow namespaceFilter, subprotocol string) (*upgradeHarness, *syncBuffer) {
	t.Helper()
	logs := &syncBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	return startUpgradeHarness(t, source, allow, testMetrics(t), subprotocol, "", logger), logs
}

func startUpgradeHarness(t *testing.T, source io.Reader, allow namespaceFilter, m *metrics, subprotocol, extensions string, logger *slog.Logger) *upgradeHarness {
	t.Helper()
	upstream := &fakeUpgrade{source: source, done: make(chan struct{})}
	resp := &http.Response{
		StatusCode: http.StatusSwitchingProtocols,
		Header:     http.Header{},
		Body:       upstream,
	}
	if subprotocol != "" {
		resp.Header.Set("Sec-WebSocket-Protocol", subprotocol)
	}
	if extensions != "" {
		resp.Header.Set(extensionsHeader, extensions)
	}
	registry, slot := newTestRegistry(t)
	if _, err := filterWatchUpgrade(context.Background(), resp, allow, logger, registry, slot, m, "c-1"); err != nil {
		t.Fatalf("filterWatchUpgrade: %v", err)
	}

	body, ok := resp.Body.(io.ReadWriteCloser)
	if !ok {
		t.Fatalf("the filtered body has type %T, want an io.ReadWriteCloser", resp.Body)
	}
	t.Cleanup(func() { _ = body.Close() })
	return &upgradeHarness{body: body, reader: bufio.NewReader(body), upstream: upstream, registry: registry}
}

// next reads the next frame that reaches the caller.
func (h *upgradeHarness) next(t *testing.T) wsTestFrame {
	t.Helper()
	frame, err := readWSFrame(h.reader)
	if err != nil {
		t.Fatalf("read a frame: %v", err)
	}
	return frame
}

// nextMessage reads the next message that reaches the caller, and returns the
// event in it. The filter sends one final frame per event.
func (h *upgradeHarness) nextMessage(t *testing.T, subprotocol string) string {
	t.Helper()
	frame := h.next(t)
	if !frame.fin {
		t.Fatalf("frame = %+v, want a final frame", frame)
	}
	if subprotocol != base64Subprotocol {
		if frame.opcode != opcodeBinary {
			t.Fatalf("opcode = %#x, want the binary opcode %#x", frame.opcode, opcodeBinary)
		}
		return string(frame.payload)
	}
	if frame.opcode != opcodeText {
		t.Fatalf("opcode = %#x, want the text opcode %#x", frame.opcode, opcodeText)
	}
	decoded, err := base64.StdEncoding.DecodeString(string(frame.payload))
	if err != nil {
		t.Fatalf("decode the message: %v", err)
	}
	return string(decoded)
}

// nextPlainEvent reads the next message that reaches the caller, checks that
// it is one final frame with opcode, and returns its payload, which is plain
// JSON.
func (h *upgradeHarness) nextPlainEvent(t *testing.T, opcode byte) string {
	t.Helper()
	frame := h.next(t)
	if !frame.fin || frame.opcode != opcode {
		t.Fatalf("frame = %+v, want a final frame with the opcode %#x", frame, opcode)
	}
	return string(frame.payload)
}

// wantClosed checks that the caller gets a close frame with status 1000 and
// then the end of the stream, and that the stream leaves the registry.
func (h *upgradeHarness) wantClosed(t *testing.T) {
	t.Helper()
	frame := h.next(t)
	if frame.opcode != opcodeClose || !bytes.Equal(frame.payload, []byte{0x03, 0xe8}) {
		t.Fatalf("frame = %+v, want the close frame with status 1000", frame)
	}
	h.wantEnd(t)
	select {
	case <-h.upstream.done:
	case <-time.After(5 * time.Second):
		t.Fatal("the goroutine did not end after the close frame")
	}
	if !waitFor(func() bool { return h.registry.len() == 0 }) {
		t.Errorf("registry length after the close frame = %d, want 0", h.registry.len())
	}
}

// wantEnd checks that no further frame reaches the caller.
func (h *upgradeHarness) wantEnd(t *testing.T) {
	t.Helper()
	if _, err := h.reader.ReadByte(); err != io.EOF {
		t.Fatalf("read after the last frame = %v, want io.EOF", err)
	}
}

// TestUpgradeSplitsOneMessageWithTwoEvents checks that the filter decides per
// event when one message has two events.
func TestUpgradeSplitsOneMessageWithTwoEvents(t *testing.T) {
	t.Parallel()
	for _, subprotocol := range subprotocols {
		t.Run(subprotocolName(subprotocol), func(t *testing.T) {
			t.Parallel()
			allowed := eventLine("a")
			message := append(eventLine("z"), allowed...)
			h := newUpgradeHarness(t, bytes.NewReader(wsStream(subprotocol, message)), allowNames("a"), testMetrics(t), subprotocol)

			if got := h.nextMessage(t, subprotocol); got != string(allowed) {
				t.Errorf("message = %q, want the allowed event %q", got, allowed)
			}
			h.wantEnd(t)
		})
	}
}

// TestUpgradeJoinsEventAcrossThreeMessages checks that the filter keeps the
// bytes of an event that three messages carry.
func TestUpgradeJoinsEventAcrossThreeMessages(t *testing.T) {
	t.Parallel()
	for _, subprotocol := range subprotocols {
		t.Run(subprotocolName(subprotocol), func(t *testing.T) {
			t.Parallel()
			allowed := eventLine("a")
			source := wsStream(subprotocol, allowed[:10], allowed[10:30], allowed[30:])
			h := newUpgradeHarness(t, bytes.NewReader(source), allowNames("a"), testMetrics(t), subprotocol)

			if got := h.nextMessage(t, subprotocol); got != string(allowed) {
				t.Errorf("message = %q, want the whole event %q", got, allowed)
			}
			h.wantEnd(t)
		})
	}
}

// TestUpgradeDropsEventAcrossMessages checks that the filter drops an event
// whose name a message boundary splits.
func TestUpgradeDropsEventAcrossMessages(t *testing.T) {
	t.Parallel()
	for _, subprotocol := range subprotocols {
		t.Run(subprotocolName(subprotocol), func(t *testing.T) {
			t.Parallel()
			denied, allowed := eventLine("z"), eventLine("a")
			stream := append(denied, allowed...)
			cut := bytes.Index(stream, []byte(`"z"`)) + 1
			h := newUpgradeHarness(t, bytes.NewReader(wsStream(subprotocol, stream[:cut], stream[cut:])), allowNames("a"), testMetrics(t), subprotocol)

			if got := h.nextMessage(t, subprotocol); got != string(allowed) {
				t.Errorf("message = %q, want the allowed event %q", got, allowed)
			}
			h.wantEnd(t)
		})
	}
}

// TestUpgradeForwardsPingWhileBuffering checks that a ping frame reaches the
// caller while the filter still waits for the rest of an event.
func TestUpgradeForwardsPingWhileBuffering(t *testing.T) {
	t.Parallel()
	allowed := eventLine("a")
	source := wsMessage("", allowed[:12])
	source = append(source, wsFrame(true, opcodePing, []byte("keepalive"))...)
	source = append(source, wsMessage("", allowed[12:])...)
	h := newUpgradeHarness(t, bytes.NewReader(source), allowNames("a"), testMetrics(t), "")

	frame := h.next(t)
	if frame.opcode != opcodePing || string(frame.payload) != "keepalive" {
		t.Errorf("frame = %+v, want the ping frame", frame)
	}
	if got := h.nextMessage(t, ""); got != string(allowed) {
		t.Errorf("message = %q, want the whole event %q", got, allowed)
	}
	h.wantEnd(t)
}

// TestUpgradeAssemblesContinuationFrame checks that the filter reads a
// message that arrives as a first frame plus a continuation frame.
func TestUpgradeAssemblesContinuationFrame(t *testing.T) {
	t.Parallel()
	allowed := eventLine("a")
	source := wsFrame(false, opcodeBinary, allowed[:10])
	source = append(source, wsFrame(true, opcodeContinuation, allowed[10:])...)
	h := newUpgradeHarness(t, bytes.NewReader(source), allowNames("a"), testMetrics(t), "")

	if got := h.nextMessage(t, ""); got != string(allowed) {
		t.Errorf("message = %q, want the whole event %q", got, allowed)
	}
	h.wantEnd(t)
}

// TestUpgradeUnmasksFrame checks that the filter reads the payload of a
// masked frame. A server sends no masked frame, so this is a tolerance.
func TestUpgradeUnmasksFrame(t *testing.T) {
	t.Parallel()
	allowed := eventLine("a")
	frame := wsMaskedFrame(opcodeBinary, [4]byte{0x11, 0x22, 0x33, 0x44}, allowed)
	h := newUpgradeHarness(t, bytes.NewReader(frame), allowNames("a"), testMetrics(t), "")

	if got := h.nextMessage(t, ""); got != string(allowed) {
		t.Errorf("message = %q, want the event %q", got, allowed)
	}
	h.wantEnd(t)
}

// TestUpgradeReadsSlicesOfTheStream checks a long stream that a proxy
// re-slices into 2048-byte messages. The events that pass reach the caller in
// the form of those messages.
func TestUpgradeReadsSlicesOfTheStream(t *testing.T) {
	t.Parallel()
	var stream []byte
	var names, want []string
	for i := range 200 {
		name := fmt.Sprintf("z-%03d", i)
		if i%2 == 0 {
			name = fmt.Sprintf("a-%03d", i)
			names = append(names, name)
			want = append(want, string(eventLine(name)))
		}
		stream = append(stream, eventLine(name)...)
	}

	for _, subprotocol := range subprotocols {
		t.Run(subprotocolName(subprotocol), func(t *testing.T) {
			t.Parallel()
			var source []byte
			for start := 0; start < len(stream); start += 2048 {
				source = append(source, wsMessage(subprotocol, stream[start:min(start+2048, len(stream))])...)
			}
			h := newUpgradeHarness(t, bytes.NewReader(source), allowNames(names...), testMetrics(t), subprotocol)

			for _, event := range want {
				if got := h.nextMessage(t, subprotocol); got != event {
					t.Fatalf("message = %q, want %q", got, event)
				}
			}
			h.wantEnd(t)
		})
	}
}

// TestUpgradeRelaysPlainJSONUnderBase64 checks the form of the API server
// under the base64 subprotocol, one plain JSON event per text frame. The
// allowed event reaches the caller as a text frame with plain JSON, and the
// other event does not.
func TestUpgradeRelaysPlainJSONUnderBase64(t *testing.T) {
	t.Parallel()
	source := append(wsTextMessage(eventLine("z")), wsTextMessage(eventLine("a"))...)
	h := newUpgradeHarness(t, bytes.NewReader(source), allowNames("a"), testMetrics(t), base64Subprotocol)

	if got := h.nextPlainEvent(t, opcodeText); got != string(eventLine("a")) {
		t.Errorf("message = %q, want the allowed event %q", got, eventLine("a"))
	}
	h.wantEnd(t)
}

// TestUpgradeAnswersInTheOpcodeOfTheUpstream checks that an event reaches a
// caller without a subprotocol in the opcode of its upstream message.
func TestUpgradeAnswersInTheOpcodeOfTheUpstream(t *testing.T) {
	t.Parallel()
	for name, opcode := range map[string]byte{"text": opcodeText, "binary": opcodeBinary} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			source := append(wsFrame(true, opcode, eventLine("z")), wsFrame(true, opcode, eventLine("a"))...)
			h := newUpgradeHarness(t, bytes.NewReader(source), allowNames("a"), testMetrics(t), "")

			if got := h.nextPlainEvent(t, opcode); got != string(eventLine("a")) {
				t.Errorf("message = %q, want the allowed event %q", got, eventLine("a"))
			}
			h.wantEnd(t)
		})
	}
}

// TestUpgradeEndsOnMessageThatIsNeitherJSONNorBase64 checks that such a
// message under the base64 subprotocol ends the stream with a close frame and
// a warn line.
func TestUpgradeEndsOnMessageThatIsNeitherJSONNorBase64(t *testing.T) {
	t.Parallel()
	source := append(wsTextMessage(eventLine("a")), wsTextMessage([]byte("!!! not base64"))...)
	h, logs := newLoggedUpgradeHarness(t, bytes.NewReader(source), allowNames("a"), base64Subprotocol)

	if got := h.nextPlainEvent(t, opcodeText); got != string(eventLine("a")) {
		t.Errorf("message = %q, want the allowed event %q", got, eventLine("a"))
	}
	h.wantClosed(t)

	line := logs.String()
	for _, want := range []string{"level=WARN", "cluster=c-1", "neither JSON nor base64"} {
		if !strings.Contains(line, want) {
			t.Errorf("logs = %q, want %q", line, want)
		}
	}
}

// TestUpgradeEndsOnWebsocketExtension checks that an answer with an extension
// ends the stream with a close frame, that no event reaches the caller, and
// that the filter counts the stream.
func TestUpgradeEndsOnWebsocketExtension(t *testing.T) {
	t.Parallel()
	m, reader := recordingMetrics(t)
	source := bytes.NewReader(wsStream("", eventLine("z")))
	h := newUpgradeHarnessWith(t, source, allowNames("a"), m, "", "permessage-deflate")

	frame := h.next(t)
	if frame.opcode != opcodeClose || !bytes.Equal(frame.payload, []byte{0x03, 0xe8}) {
		t.Errorf("frame = %+v, want the close frame with status 1000", frame)
	}
	h.wantEnd(t)

	wantRejected(t, reader, "", 1)
}

// TestUpgradeLogsNoHeaderValueOfTheAnswer checks that the log lines of an
// upgraded namespace watch do not contain the subprotocol or the extensions
// of the 101 answer. A subprotocol can contain a bearer token. The log gets
// whether the subprotocol is the base64 one, and the name of an extension
// from a fixed set.
func TestUpgradeLogsNoHeaderValueOfTheAnswer(t *testing.T) {
	t.Parallel()
	const secret = "c2VjcmV0LXRva2Vu"
	for _, test := range []struct {
		name        string
		subprotocol string
		extensions  string
		want        string
	}{
		{"bearer subprotocol", "base64url.bearer.authorization.k8s.io." + secret, "", "base64=false"},
		{"base64 subprotocol", base64Subprotocol, "", "base64=true"},
		{"unknown extension", "", "x-" + secret + "; key=" + secret, "extension=other"},
		{"deflate extension", "", "permessage-deflate; server_max_window_bits=" + secret, "extension=permessage-deflate"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			logs := &syncBuffer{}
			logger := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
			startUpgradeHarness(t, bytes.NewReader(wsStream("", eventLine("a"))), allowNames("a"), testMetrics(t),
				test.subprotocol, test.extensions, logger)

			if line := logs.String(); strings.Contains(line, secret) {
				t.Errorf("logs = %q, want no header value of the answer", line)
			}
			if line := logs.String(); !strings.Contains(line, test.want) {
				t.Errorf("logs = %q, want %s", line, test.want)
			}
		})
	}
}

// TestUpgradedWatchSwapLogsNoExtensionValue checks that the log line of a
// swap whose new upstream answers with a websocket extension does not contain
// the value of the extension header.
func TestUpgradedWatchSwapLogsNoExtensionValue(t *testing.T) {
	t.Parallel()
	const secret = "c2VjcmV0LXRva2Vu"

	namespaces := newNamespaceSet()
	h := newHarnessOpt(t, listUpstreamWithProjects(
		namespaces.handler(),
		newProjectSet("p-1").handler(),
		func(w http.ResponseWriter, r *http.Request) {
			conn, buffered, err := http.NewResponseController(w).Hijack()
			if err != nil {
				t.Errorf("hijack: %v", err)
				return
			}
			defer func() { _ = conn.Close() }()
			extension := ""
			if r.URL.Query().Get("labelSelector") != matchNothing {
				extension = extensionsHeader + ": x-" + secret + "; key=" + secret + "\r\n"
			}
			_, _ = buffered.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" + extension + "\r\n")
			_, _ = buffered.Write(wsTextMessage([]byte(bookmarkEvent)))
			if err := buffered.Flush(); err != nil {
				t.Errorf("write the upgrade response: %v", err)
				return
			}
			_, _ = io.Copy(io.Discard, buffered)
		},
	), shortTTL)

	resp, reader, _ := dialMergedWatch(t, h, listPath+"?watch=true", base64Subprotocol)
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("status = %d, want 101", resp.StatusCode)
	}
	if got := frameEvent(t, nextFrame(t, reader)); got != bookmarkEvent {
		t.Fatalf("event = %q, want the BOOKMARK event", got)
	}

	namespaces.set(steveNamespace{name: "a", project: "p-1"})
	h.clock.advance(time.Minute)
	wantExpiredEvent(t, frameEvent(t, nextFrame(t, reader)), "changed")
	wantLog(t, h, "the swap of its upstream failed", "websocket extension other")
	if logs := h.logs.String(); strings.Contains(logs, secret) {
		t.Errorf("logs = %q, want no value of the extension header", logs)
	}
}

// TestUpgradeDropsALargeEventOfANamespaceThatTheCallerCannotSee checks that a
// message with an event above 1 MiB of a namespace of another project, with
// the project label of the caller, does not end the stream. The filter drops
// that event, and the stream goes on with the next event, as plain JSON in a
// text frame or as base64 text.
func TestUpgradeDropsALargeEventOfANamespaceThatTheCallerCannotSee(t *testing.T) {
	// We run this test alone. Under the race detector, the filter uses most of
	// the CPU to read its large event, and the timers of the parallel tests
	// then fire late.
	large := []byte(largeEvent("other", "p-1", "c-1:p-2", 1100<<10) + "\n")
	for _, subprotocol := range subprotocols {
		t.Run(subprotocolName(subprotocol), func(t *testing.T) {
			t.Parallel()
			source := wsStream(subprotocol, eventLine("a"), large, eventLine("a"))
			h, logs := newLoggedUpgradeHarness(t, bytes.NewReader(source), projectFilter("a"), subprotocol)

			for range 2 {
				if got := h.nextMessage(t, subprotocol); got != string(eventLine("a")) {
					t.Fatalf("message = %.80q, want the event of a; log: %s", got, logs.String())
				}
			}
		})
	}
}

// TestUpgradeDropsATableRowWithoutAnObject checks that a websocket namespace
// watch drops a table row without an object. The watch goes on with the next
// event.
func TestUpgradeDropsATableRowWithoutAnObject(t *testing.T) {
	t.Parallel()
	for _, subprotocol := range subprotocols {
		t.Run(subprotocolName(subprotocol), func(t *testing.T) {
			t.Parallel()
			source := wsStream(subprotocol, []byte(tableEventWithoutObject), eventLine("a"))
			h := newUpgradeHarness(t, bytes.NewReader(source), allowNames("a"), testMetrics(t), subprotocol)
			if got := h.nextMessage(t, subprotocol); got != string(eventLine("a")) {
				t.Errorf("message = %q, want only the event of a", got)
			}
		})
	}
}

// TestUpgradePassesALargeEventOfTheCaller checks that an event above 1 MiB of
// an allowed namespace reaches the caller as one message, with the event and
// a newline.
func TestUpgradePassesALargeEventOfTheCaller(t *testing.T) {
	// We run this test alone. Under the race detector, the filter uses most of
	// the CPU to read its large event, and the timers of the parallel tests
	// then fire late.
	large := []byte(largeEvent("a", "", "", 1100<<10) + "\n")
	for _, subprotocol := range subprotocols {
		t.Run(subprotocolName(subprotocol), func(t *testing.T) {
			t.Parallel()
			h := newUpgradeHarness(t, bytes.NewReader(wsStream(subprotocol, large)), projectFilter("a"), testMetrics(t), subprotocol)
			if got := h.nextMessage(t, subprotocol); got != string(large) {
				t.Errorf("message has %d bytes, want the %d bytes of the event", len(got), len(large))
			}
		})
	}
}

// TestUpgradeEndsOnCloseFrame checks that the close frame reaches the caller,
// and that the stream ends there.
func TestUpgradeEndsOnCloseFrame(t *testing.T) {
	t.Parallel()
	source := append(wsFrame(true, opcodeClose, []byte{0x03, 0xe8}), wsStream("", eventLine("a"))...)
	h := newUpgradeHarness(t, bytes.NewReader(source), allowNames("a"), testMetrics(t), "")

	frame := h.next(t)
	if frame.opcode != opcodeClose || !bytes.Equal(frame.payload, []byte{0x03, 0xe8}) {
		t.Errorf("frame = %+v, want the close frame", frame)
	}
	h.wantEnd(t)
}

// TestUpgradeWritesToUpstream checks that the bytes of the caller reach the
// upstream unchanged.
func TestUpgradeWritesToUpstream(t *testing.T) {
	t.Parallel()
	source, sourceWriter := io.Pipe()
	t.Cleanup(func() { _ = sourceWriter.Close() })
	h := newUpgradeHarness(t, source, allowNames("a"), testMetrics(t), "")

	frame := wsMaskedFrame(opcodePing, [4]byte{1, 2, 3, 4}, []byte("hello"))
	if _, err := h.body.Write(frame); err != nil {
		t.Fatalf("write to the upstream: %v", err)
	}
	if got := h.upstream.written(); got != string(frame) {
		t.Errorf("upstream got %x, want %x", got, frame)
	}
}

// TestDrainEndsUpgradedWatch checks that a drain writes a close frame, that
// the stream then ends with io.EOF, and that the goroutine leaves the
// registry.
func TestDrainEndsUpgradedWatch(t *testing.T) {
	t.Parallel()
	source, sourceWriter := io.Pipe()
	h := newUpgradeHarness(t, source, allowNames("a"), testMetrics(t), "")

	if got := h.registry.len(); got != 1 {
		t.Fatalf("registry length = %d, want 1", got)
	}
	// closeAll waits for the close frame, so the read runs next to it.
	frames := make(chan wsTestFrame, 1)
	go func() { frames <- h.next(t) }()
	if got := h.registry.closeAll(); got != 1 {
		t.Errorf("closeAll = %d, want 1", got)
	}

	frame := <-frames
	if frame.opcode != opcodeClose || !bytes.Equal(frame.payload, []byte{0x03, 0xe8}) {
		t.Errorf("frame = %+v, want the close frame with status 1000", frame)
	}
	h.wantEnd(t)

	// The drain closes the upstream. The fake upstream reads from a pipe,
	// so the test closes that pipe too, and the goroutine removes itself.
	_ = sourceWriter.Close()
	select {
	case <-h.upstream.done:
	case <-time.After(5 * time.Second):
		t.Fatal("the drain did not close the upstream")
	}
	if !waitFor(func() bool { return h.registry.len() == 0 }) {
		t.Errorf("registry length after the goroutine ends = %d, want 0", h.registry.len())
	}
}

// wantRejected checks the value and the limit attribute of
// drover.filter.watches.rejected. An empty limit wants no limit attribute.
func wantRejected(t *testing.T, reader *sdkmetric.ManualReader, limit string, want int64) {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &data); err != nil {
		t.Fatalf("collect metrics: %v", err)
	}
	sum := findSum(t, data, "drover.filter.watches.rejected")
	if len(sum.DataPoints) != 1 {
		t.Fatalf("data points = %d, want 1", len(sum.DataPoints))
	}
	point := sum.DataPoints[0]
	if got := point.Value; got != want {
		t.Errorf("drover.filter.watches.rejected = %d, want %d", got, want)
	}
	got, ok := point.Attributes.Value(attribute.Key("limit"))
	switch {
	case limit == "" && ok:
		t.Errorf("limit attribute = %q, want no limit attribute", got.AsString())
	case limit != "" && got.AsString() != limit:
		t.Errorf("limit attribute = %q, want %q", got.AsString(), limit)
	}
}

// TestUpgradeEndsOnUndecodableTrailingBytes checks that a message with a
// valid event followed by bytes that are not JSON ends the stream with a
// close frame, instead of leaving it open.
func TestUpgradeEndsOnUndecodableTrailingBytes(t *testing.T) {
	t.Parallel()
	message := append(eventLine("a"), []byte("not json\n")...)
	h, logs := newLoggedUpgradeHarness(t, bytes.NewReader(wsStream("", message)), allowNames("a"), "")

	if got := h.nextMessage(t, ""); got != string(eventLine("a")) {
		t.Fatalf("message = %q, want the ADDED event %q", got, eventLine("a"))
	}
	h.wantClosed(t)
	if line := logs.String(); !strings.Contains(line, "decode a websocket watch event") {
		t.Errorf("logs = %q, want the decode failure", line)
	}
}

// TestFilterWatchUpgradeRejectsReadOnlyBody checks that a body without a
// Write method, which httputil.ReverseProxy never gives on a real upgrade,
// fails instead of leaving the caller's stream unfiltered.
func TestFilterWatchUpgradeRejectsReadOnlyBody(t *testing.T) {
	t.Parallel()
	resp := &http.Response{
		StatusCode: http.StatusSwitchingProtocols,
		Header:     http.Header{},
		Body:       io.NopCloser(strings.NewReader("")),
	}
	registry, slot := newTestRegistry(t)
	writer, err := filterWatchUpgrade(context.Background(), resp, allowNames(), testLogger(), registry, slot, testMetrics(t), "c-1")
	if err == nil {
		t.Fatal("err = nil, want an error for a read-only body")
	}
	if writer != nil {
		t.Errorf("writer = %v, want nil", writer)
	}
}

// TestWatchRegistryEndIsIdempotentForAnUpgradedStream checks that a second
// end call on the same upgraded stream writes no second close frame.
func TestWatchRegistryEndIsIdempotentForAnUpgradedStream(t *testing.T) {
	t.Parallel()
	reader, writer := io.Pipe()
	registry, slot := newTestRegistry(t)
	registry.add(writer, true, slot, nil, nil)

	var frames []wsTestFrame
	done := make(chan struct{})
	go func() {
		defer close(done)
		br := bufio.NewReader(reader)
		for {
			frame, err := readWSFrame(br)
			if err != nil {
				return
			}
			frames = append(frames, frame)
		}
	}()

	registry.end(writer)
	registry.end(writer)

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the reader did not end after end closed the writer")
	}

	if len(frames) != 1 {
		t.Fatalf("frames = %d, want 1 close frame", len(frames))
	}
	if frames[0].opcode != opcodeClose {
		t.Errorf("opcode = %#x, want the close opcode %#x", frames[0].opcode, opcodeClose)
	}
}

// upgradedWatches answers a privileged namespace watch with a protocol switch,
// by its labelSelector. The watch with the selector first sends the BOOKMARK
// event as one text frame, and it closes closed once the service closes the
// connection. A watch with another selector sends the events that events
// holds for that selector, one text frame each, and it stays open until
// release closes.
func upgradedWatches(t *testing.T, first string, closed chan<- struct{}, release <-chan struct{}, events map[string][]string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		selector := r.URL.Query().Get("labelSelector")
		hijacker, ok := w.(http.Hijacker)
		if !ok {
			t.Error("the upstream response writer has no hijacker")
			return
		}
		conn, buffered, err := hijacker.Hijack()
		if err != nil {
			t.Errorf("hijack: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()
		_, _ = buffered.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n")
		if selector == first {
			_, _ = buffered.Write(wsTextMessage([]byte(bookmarkEvent)))
			if err := buffered.Flush(); err != nil {
				t.Errorf("write the upgrade response: %v", err)
				return
			}
			_, _ = io.Copy(io.Discard, buffered)
			close(closed)
			return
		}
		for _, event := range events[selector] {
			_, _ = buffered.Write(wsTextMessage([]byte(event)))
		}
		if err := buffered.Flush(); err != nil {
			t.Errorf("write the upgrade response: %v", err)
			return
		}
		<-release
	}
}

// TestUpgradedWatchSwapsTheUpstreamOnTheFirstNamespace is
// TestWatchSwapsTheUpstreamOnTheFirstNamespace for a websocket watch. The
// service opens the second upstream with a handshake of its own, with a new
// key, and the client gets the ADDED event of that upstream as one text frame
// on the same connection.
func TestUpgradedWatchSwapsTheUpstreamOnTheFirstNamespace(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)
	closed := make(chan struct{})

	const projectSelector = projectLabel + " in (p-1)"
	added := namespaceLine(watchAdded, "a", "p-1")
	namespaces := newNamespaceSet()
	h := newHarnessOpt(t, listUpstreamWithProjects(
		namespaces.handler(),
		newProjectSet("p-1").handler(),
		upgradedWatches(t, matchNothing, closed, release, map[string][]string{projectSelector: {added}}),
	), shortTTL)

	resp, reader, conn := dialMergedWatch(t, h, listPath+"?watch=true&resourceVersion=42", base64Subprotocol)
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("status = %d, want 101", resp.StatusCode)
	}
	if got := frameEvent(t, nextFrame(t, reader)); got != bookmarkEvent {
		t.Fatalf("event = %q, want the BOOKMARK event", got)
	}

	namespaces.set(steveNamespace{name: "a", project: "p-1"})
	h.clock.advance(time.Minute)
	if got := frameEvent(t, nextFrame(t, reader)); got != added {
		t.Fatalf("event = %q, want the ADDED event %q of the swapped upstream", got, added)
	}

	watches := privilegedWatches(h.upstream)
	if len(watches) != 2 {
		t.Fatalf("privileged watches = %d, want 2", len(watches))
	}
	wantSwappedQuery(t, watches[1], projectSelector)
	header := watches[1].header
	if got := header.Get("Upgrade"); got != "websocket" {
		t.Errorf("Upgrade of the swap = %q, want websocket", got)
	}
	if got := header.Get("Sec-WebSocket-Protocol"); got != base64Subprotocol {
		t.Errorf("Sec-WebSocket-Protocol of the swap = %q, want %q", got, base64Subprotocol)
	}
	if got := header.Get("Sec-WebSocket-Version"); got != "13" {
		t.Errorf("Sec-WebSocket-Version of the swap = %q, want 13", got)
	}
	if key := header.Get("Sec-WebSocket-Key"); key == "" || key == handshakeKey || key == watches[0].header.Get("Sec-WebSocket-Key") {
		t.Errorf("Sec-WebSocket-Key of the swap = %q, want a new key", key)
	}
	if got := header.Get(extensionsHeader); got != "" {
		t.Errorf("%s of the swap = %q, want no extension", extensionsHeader, got)
	}
	wantClosed(t, closed, "the service did not close the first upstream connection")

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

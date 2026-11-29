package filter

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"
)

// largeEvent returns a MODIFIED event of the namespace name with about size
// bytes of labels before the project label and the project annotation.
func largeEvent(name, label, annotation string, size int) string {
	var labels strings.Builder
	for i := 0; labels.Len() < size; i++ {
		fmt.Fprintf(&labels, `"l%d":"x",`, i)
	}
	return `{"type":"MODIFIED","object":{"kind":"Namespace","apiVersion":"v1","metadata":{"name":"` + name + `","labels":{` +
		labels.String() + `"` + projectLabel + `":"` + label + `"},"annotations":{"` + projectLabel + `":"` + annotation + `"}}}}`
}

// countingEvents returns an event reader of source with allow, and the count
// of the event slots that it takes and frees.
func countingEvents(source string, allow namespaceFilter) (*namespaceEvents, *int, *int) {
	taken, freed := new(int), new(int)
	return &namespaceEvents{
		scan:     newEventScanner(strings.NewReader(source)),
		allow:    allow,
		takeSlot: func() bool { *taken++; return true },
		freeSlot: func() { *freed++ },
		limit:    maxMergedEventSize,
	}, taken, freed
}

// projectFilter passes the names in names, and the namespaces of p-1 in the
// test cluster c-1.
func projectFilter(names ...string) namespaceFilter {
	return func(name, label, annotation string) bool {
		for _, allowed := range names {
			if name == allowed {
				return true
			}
		}
		return itemProject("c-1", label, annotation) == "p-1"
	}
}

// TestEventFilterTakesASlotForALargeEventThatPasses checks that an event of
// an allowed name above maxUndecidedEvent holds one event slot, and that the
// filter keeps its exact bytes.
func TestEventFilterTakesASlotForALargeEventThatPasses(t *testing.T) {
	t.Parallel()
	event := largeEvent("a", "p-9", "c-1:p-9", 4*maxUndecidedEvent)
	events, taken, freed := countingEvents("\n"+event+"\n", projectFilter("a"))

	blocks, pass, err := events.next()
	if err != nil || !pass {
		t.Fatalf("next = %v, %v, want the event", pass, err)
	}
	if got := string(bytes.Join(blocks, nil)); got != event {
		t.Errorf("the kept event has %d bytes, want the %d bytes of the event", len(got), len(event))
	}
	if *taken != 1 {
		t.Errorf("event slots taken = %d, want 1", *taken)
	}
	events.release()
	if *freed != 1 {
		t.Errorf("event slots freed = %d, want 1", *freed)
	}
}

// TestEventFilterFreesTheSlotOfALargeEventThatItDrops checks that a large
// event of a namespace of another project holds one event slot until the end
// of its metadata. The namespace has the project label of the caller and
// large labels. The filter then drops the event and frees the slot. It goes
// on with the next event.
func TestEventFilterFreesTheSlotOfALargeEventThatItDrops(t *testing.T) {
	t.Parallel()
	small := `{"type":"ADDED","object":{"kind":"Namespace","metadata":{"name":"a"}}}`
	events, taken, freed := countingEvents(largeEvent("other", "p-1", "c-1:p-2", 4*maxUndecidedEvent)+small, projectFilter("a"))

	if _, pass, err := events.next(); err != nil || pass {
		t.Fatalf("first next = %v, %v, want the dropped event", pass, err)
	}
	if *taken != 1 || *freed != 1 {
		t.Errorf("event slots taken = %d, freed = %d, want 1 and 1", *taken, *freed)
	}
	blocks, pass, err := events.next()
	if err != nil || !pass || string(bytes.Join(blocks, nil)) != small {
		t.Fatalf("second next = %q, %v, %v, want the event of a", bytes.Join(blocks, nil), pass, err)
	}
}

// TestEventFilterKeepsALargeEventOfANewNamespaceOfAProjectOfTheCaller checks
// that the event of a new namespace of a complete project of the caller
// passes with its exact bytes. Its labels are above maxUndecidedEvent. The
// name of the namespace is not in the allowed set yet, so the filter decides
// at the project annotation after the labels.
func TestEventFilterKeepsALargeEventOfANewNamespaceOfAProjectOfTheCaller(t *testing.T) {
	t.Parallel()
	event := largeEvent("new", "p-1", "c-1:p-1", 4*maxUndecidedEvent)
	events, taken, freed := countingEvents(event, projectFilter("a"))

	blocks, pass, err := events.next()
	if err != nil || !pass {
		t.Fatalf("next = %v, %v, want the event", pass, err)
	}
	if got := string(bytes.Join(blocks, nil)); got != event {
		t.Errorf("the kept event has %d bytes, want the %d bytes of the event", len(got), len(event))
	}
	events.release()
	if *taken != 1 || *freed != 1 {
		t.Errorf("event slots taken = %d, freed = %d, want 1 and 1", *taken, *freed)
	}
}

// TestEventFilterReportsALostEventThatPasses checks that an event of a new
// namespace of a project of the caller, whose start is above the size limit
// of an event before its project annotation, gives errLostEvent. The filter
// frees the slot of the event when it loses the start.
func TestEventFilterReportsALostEventThatPasses(t *testing.T) {
	t.Parallel()
	events, taken, freed := countingEvents(largeEvent("new", "p-1", "c-1:p-1", 4*maxUndecidedEvent), projectFilter("a"))
	events.limit = maxUndecidedEvent + 1024
	if _, _, err := events.next(); !errors.Is(err, errLostEvent) {
		t.Errorf("next = %v, want errLostEvent", err)
	}
	if *taken != 1 || *freed != 1 {
		t.Errorf("event slots taken = %d, freed = %d, want 1 and 1", *taken, *freed)
	}
}

// TestEventFilterReportsAnEventAboveTheLimit checks that an event of an
// allowed name above the limit gives errEventTooLarge.
func TestEventFilterReportsAnEventAboveTheLimit(t *testing.T) {
	t.Parallel()
	events, _, freed := countingEvents(largeEvent("a", "", "", 2*maxUndecidedEvent), projectFilter("a"))
	events.limit = maxUndecidedEvent + 1024
	if _, _, err := events.next(); !errors.Is(err, errEventTooLarge) {
		t.Errorf("next = %v, want errEventTooLarge", err)
	}
	if *freed != 1 {
		t.Errorf("event slots freed = %d, want 1", *freed)
	}
}

// jsonEscape returns the JSON escape of r: a backslash, the letter u, and the
// code of r in four hex digits.
func jsonEscape(r rune) string {
	return fmt.Sprintf(`\u%04x`, r)
}

// TestEventFilterReadsEscapedKeys checks that the filter compares a key after
// it decodes its escapes, and that it compares the key exactly.
func TestEventFilterReadsEscapedKeys(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name  string
		event string
		pass  bool
	}{
		{"an escaped slash", `{"type":"ADDED","object":{"metadata":{"name":"x","labels":{"field.cattle.io\/projectId":"p-1"},` +
			`"annotations":{"field.cattle.io\/projectId":"c-1:p-1"}}}}`, true},
		{"a unicode escape", `{"type":"ADDED","object":{"met` + jsonEscape('a') + `data":{"n` + jsonEscape('a') + `me":"` +
			jsonEscape('a') + `"}}}`, true},
		{"a unicode escape of a slash", `{"type":"ADDED","object":{"metadata":{"name":"x","labels":{"field.cattle.io` + jsonEscape('/') +
			`projectId":"p-1"},"annotations":{"field.cattle.io` + jsonEscape('/') + `projectId":"c-1:p-1"}}}}`, true},
		{"a unicode escape of a hidden name", `{"type":"ADDED","object":{"metadata":{"name":"s` + jsonEscape('e') + `cret"}}}`, false},
		{"a key in another case", `{"type":"ADDED","object":{"metadata":{"name":"x","labels":{"field.cattle.io/projectid":"p-1"},` +
			`"annotations":{"field.cattle.io/projectid":"c-1:p-1"}}}}`, false},
		{"values of other kinds", `{"type":"ADDED","extra":[1,-2.5e3,true,false,null,{"a":["}"]}],"object":{"spec":{"finalizers":["\"x\\\\"]},` +
			`"metadata":{"name":"a","uid":"u","generation":3}}}`, true},
		{"a value that is not an event", `["ADDED"]`, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			events, _, _ := countingEvents(test.event, projectFilter("a"))
			blocks, pass, err := events.next()
			if err != nil {
				t.Fatalf("next: %v", err)
			}
			if pass != test.pass {
				t.Errorf("pass = %v, want %v", pass, test.pass)
			}
			if pass && string(bytes.Join(blocks, nil)) != test.event {
				t.Errorf("the kept event = %q, want %q", bytes.Join(blocks, nil), test.event)
			}
		})
	}
}

// TestEventFilterDecidesEachEventForm checks the decision of the event filter
// for each form of a watch event. The filter decides as a struct decode of the
// type, the kind, the metadata, and the rows of the event. An object or a row
// without a name passes only in a BOOKMARK. A value of another JSON kind
// drops the event. A second metadata also drops the event.
func TestEventFilterDecidesEachEventForm(t *testing.T) {
	t.Parallel()
	row := func(name string) string {
		return `{"cells":["` + name + `"],"object":{"kind":"PartialObjectMetadata","metadata":{"name":"` + name + `"}}}`
	}
	table := func(rows string) string {
		return `{"type":"ADDED","object":{"kind":"Table","apiVersion":"meta.k8s.io/v1","metadata":{"resourceVersion":"1"},` +
			`"columnDefinitions":[],"rows":` + rows + `}}`
	}
	for _, test := range []struct {
		name  string
		event string
		pass  bool
	}{
		{"an event without an object", `{"type":"ADDED"}`, false},
		{"a null object", `{"type":"ADDED","object":null}`, false},
		{"an object that is a number", `{"type":"ADDED","object":7}`, false},
		{"an object that is a string", `{"type":"ADDED","object":"a"}`, false},
		{"metadata that is a number", `{"type":"ADDED","object":{"metadata":7}}`, false},
		{"a kind that is a number", `{"type":"ADDED","object":{"kind":7,"metadata":{"name":"a"}}}`, false},
		{"metadata twice", `{"type":"ADDED","object":{"metadata":{"name":"secret"},"metadata":{"name":"a"}}}`, false},
		{"a table without rows", table(`[]`), true},
		{"a table with null rows", table(`null`), true},
		{"a table whose rows are not an array", table(`{}`), false},
		{"a table with allowed rows", table(`[` + row("a") + `,` + row("b") + `]`), true},
		{"a table with a hidden row", table(`[` + row("a") + `,` + row("secret") + `]`), false},
		{"a table row with a null object", table(`[{"cells":["secret"],"object":null}]`), false},
		{"a table row without an object", table(`[{"cells":["secret"]}]`), false},
		{"a table row with an empty object", table(`[{"cells":["secret"],"object":{}}]`), false},
		{"a table row that is not an object", table(`["secret"]`), false},
		{"a table row with metadata twice", table(`[{"object":{"metadata":{"name":"secret"},"metadata":{"name":"a"}}}]`), false},
		{"a PartialObjectMetadata of an allowed name", `{"type":"MODIFIED","object":{"kind":"PartialObjectMetadata",` +
			`"apiVersion":"meta.k8s.io/v1","metadata":{"name":"a"}}}`, true},
		{"a PartialObjectMetadata of a hidden name", `{"type":"MODIFIED","object":{"kind":"PartialObjectMetadata",` +
			`"apiVersion":"meta.k8s.io/v1","metadata":{"name":"secret"}}}`, false},
		{"a PartialObjectMetadataList", `{"type":"ADDED","object":{"kind":"PartialObjectMetadataList","apiVersion":"meta.k8s.io/v1",` +
			`"metadata":{"resourceVersion":"1"},"items":[{"metadata":{"name":"secret"}}]}}`, false},
		{"a BOOKMARK without a name", `{"type":"BOOKMARK","object":{"kind":"Namespace","apiVersion":"v1","metadata":{"resourceVersion":"5"}}}`, true},
		{"a BOOKMARK with a null object", `{"type":"BOOKMARK","object":null}`, true},
		{"a BOOKMARK of a hidden name", `{"type":"BOOKMARK","object":{"kind":"Namespace","metadata":{"name":"secret"}}}`, false},
		{"a BOOKMARK whose object is a number", `{"type":"BOOKMARK","object":7}`, false},
		{"an ERROR with a Status", `{"type":"ERROR","object":{"kind":"Status","apiVersion":"v1","status":"Failure","code":410}}`, true},
		{"an ERROR with a Namespace", `{"type":"ERROR","object":{"kind":"Namespace","metadata":{"name":"a"}}}`, false},
		{"an event of an unknown type", `{"type":"SYNC","object":{"metadata":{"name":"a"}}}`, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			events, _, _ := countingEvents(test.event, projectFilter("a", "b"))
			blocks, pass, err := events.next()
			if err != nil {
				t.Fatalf("next: %v", err)
			}
			if pass != test.pass {
				t.Errorf("pass = %v, want %v", pass, test.pass)
			}
			if pass && string(bytes.Join(blocks, nil)) != test.event {
				t.Errorf("the kept event = %q, want %q", bytes.Join(blocks, nil), test.event)
			}
		})
	}
}

// TestNamespaceWatchEndsOnALostEventThatPasses checks that a chunked
// namespace watch ends after the ERROR event with the Status 410 Expired,
// when an event of a project of the caller is above the size limit of an
// event before its project annotation.
func TestNamespaceWatchEndsOnALostEventThatPasses(t *testing.T) {
	t.Parallel()
	registry, slot := newTestRegistry(t)
	registry.maxEventSize = maxUndecidedEvent + 1024
	logs := &syncBuffer{}
	source := largeEvent("new", "p-1", "c-1:p-1", 2*maxUndecidedEvent) + "\n"
	body, _ := filterWatchBody(context.Background(), io.NopCloser(strings.NewReader(source)), projectFilter("a"),
		slog.New(slog.NewTextHandler(logs, nil)), registry, slot, testMetrics(t), "c-1")
	reader := bufio.NewReader(body)

	wantExpiredEvent(t, nextEvent(t, reader), "above the size limit")
	wantCleanEnd(t, reader, "the stream stayed open after the event above the size limit")
	if !strings.Contains(logs.String(), "ended a namespace watch, because an event of a namespace of the caller is above the size limit") {
		t.Errorf("log = %s, want the line of the end", logs.String())
	}
}

// TestNamespaceWatchEventsOfOneCallerHoldAtMostItsEventSlots checks that the
// large events of the namespace watches of one caller hold at most
// mergedEventSlotsPerCaller event slots while their clients do not read, and
// that every event reaches its client once the clients read.
func TestNamespaceWatchEventsOfOneCallerHoldAtMostItsEventSlots(t *testing.T) {
	t.Parallel()
	const streams = mergedEventSlotsPerCaller + 2
	registry := newWatchRegistry(defaultMaxWatches, defaultMaxWatchesPerCaller)
	event := largeEvent("a", "", "", 2*maxUndecidedEvent)
	bodies := make([]io.ReadCloser, 0, streams)
	for range streams {
		slot, limit := registry.reserve(callerHash(callerHeader()))
		if slot == nil {
			t.Fatalf("reserve a watch slot: the %s limit refused it", limit)
		}
		body, _ := filterWatchBody(context.Background(), io.NopCloser(strings.NewReader(event+"\n")), projectFilter("a"),
			testLogger(), registry, slot, testMetrics(t), "c-1")
		bodies = append(bodies, body)
	}

	if !waitFor(func() bool { return len(registry.eventSlots.global) == mergedEventSlotsPerCaller }) {
		t.Fatalf("event slots in use = %d, want %d", len(registry.eventSlots.global), mergedEventSlotsPerCaller)
	}
	time.Sleep(100 * time.Millisecond)
	if got := len(registry.eventSlots.global); got != mergedEventSlotsPerCaller {
		t.Errorf("event slots in use = %d, want %d", got, mergedEventSlotsPerCaller)
	}
	type read struct {
		data []byte
		err  error
	}
	reads := make(chan read, streams)
	for _, body := range bodies {
		go func() {
			data, err := io.ReadAll(body)
			reads <- read{data, err}
		}()
	}
	for range streams {
		if got := <-reads; got.err != nil || string(got.data) != event+"\n" {
			t.Errorf("a stream got %d bytes, %v, want the event", len(got.data), got.err)
		}
	}
	if got := len(registry.eventSlots.global); got != 0 {
		t.Errorf("event slots in use after the reads = %d, want 0", got)
	}
}

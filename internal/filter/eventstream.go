package filter

import (
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
)

const (
	// eventScanBuffer is the read buffer of the event filter of one namespace
	// watch.
	eventScanBuffer = 4 << 10
	// maxUndecidedEvent is the most bytes of an event that the event filter
	// of a namespace watch keeps without an event slot. The filter decides at
	// the end of the metadata of the namespace, so a larger event holds a
	// slot until that decision.
	maxUndecidedEvent = 32 << 10
	// maxEventString is the longest string that the event filter reads as
	// text: a key, the type, the kind, the name, or a project value. A longer
	// string does not match.
	maxEventString = 512
)

// errLostEvent marks an event that passes after the filter dropped its start,
// because the start was above the size limit of an event before the decision.
var errLostEvent = errors.New("an event of a namespace of the caller is above the size limit before its project annotation")

// eventScanner reads a stream of watch events with a fixed read buffer. It
// skips a value byte by byte, so a long string does not need memory. keep,
// when it is not nil, gets each byte that the scanner consumes. consumed is
// the count of the bytes that it consumed.
type eventScanner struct {
	src      io.Reader
	buf      []byte
	r, w     int
	err      error
	keep     func([]byte) error
	consumed int64
}

func newEventScanner(src io.Reader) *eventScanner {
	return &eventScanner{src: src, buf: make([]byte, eventScanBuffer)}
}

// fill reads more bytes when the buffer has no unread byte.
func (s *eventScanner) fill() error {
	for s.r == s.w {
		if s.err != nil {
			return s.err
		}
		n, err := s.src.Read(s.buf)
		s.r, s.w, s.err = 0, n, err
	}
	return nil
}

// consume takes the next n unread bytes of the buffer.
func (s *eventScanner) consume(n int) error {
	part := s.buf[s.r : s.r+n]
	s.r += n
	s.consumed += int64(n)
	if s.keep != nil && n > 0 {
		return s.keep(part)
	}
	return nil
}

// skipSpace consumes white space, and waits for the next byte after it.
func (s *eventScanner) skipSpace() error {
	for {
		if err := s.fill(); err != nil {
			return err
		}
		i := s.r
		for i < s.w && isJSONSpace(s.buf[i]) {
			i++
		}
		if err := s.consume(i - s.r); err != nil {
			return err
		}
		if s.r < s.w {
			return nil
		}
	}
}

// peek returns the next byte after white space, without a consume.
func (s *eventScanner) peek() (byte, error) {
	if err := s.skipSpace(); err != nil {
		return 0, err
	}
	return s.buf[s.r], nil
}

// expect consumes the byte c after white space.
func (s *eventScanner) expect(c byte) error {
	got, err := s.peek()
	if err != nil {
		return err
	}
	if got != c {
		return fmt.Errorf("%w: %q in place of %q", errNotAnEvent, got, c)
	}
	return s.consume(1)
}

// scanString consumes the JSON string at the scanner. It appends the text of
// the string, with its quotes, to text, up to limit bytes. It reports whether
// the whole text fits.
func (s *eventScanner) scanString(text []byte, limit int) ([]byte, bool, error) {
	if err := s.expectString(); err != nil {
		return nil, false, err
	}
	fits := true
	escaped, first := false, true
	for {
		if err := s.fill(); err != nil {
			if errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			return nil, false, err
		}
		start, end := s.r, -1
		for i := s.r; i < s.w; i++ {
			c := s.buf[i]
			switch {
			case first:
				first = false
			case escaped:
				escaped = false
			case c == '\\':
				escaped = true
			case c == '"':
				end = i + 1
			}
			if end >= 0 {
				break
			}
		}
		stop := s.w
		if end >= 0 {
			stop = end
		}
		if fits && len(text)+stop-start <= limit {
			text = append(text, s.buf[start:stop]...)
		} else {
			fits = false
		}
		if err := s.consume(stop - start); err != nil {
			return nil, false, err
		}
		if end >= 0 {
			return text, fits, nil
		}
	}
}

// expectString fails when the next value is not a string.
func (s *eventScanner) expectString() error {
	c, err := s.peek()
	if err != nil {
		return err
	}
	if c != '"' {
		return fmt.Errorf("%w: %q in place of a string", errNotAnEvent, c)
	}
	return nil
}

// readString reads the string at the scanner. It reports false, and skips
// the string, when its value has more than maxEventString bytes.
func (s *eventScanner) readString() (string, bool, error) {
	var text [6*maxEventString + 2]byte
	raw, fits, err := s.scanString(text[:0], len(text))
	if err != nil || !fits {
		return "", false, err
	}
	value, err := jsontext.AppendUnquote(nil, raw)
	if err != nil {
		return "", false, fmt.Errorf("%w: %w", errNotAnEvent, err)
	}
	if len(value) > maxEventString {
		return "", false, nil
	}
	return string(value), true, nil
}

// stringValue reads the value at the scanner when it is a string, and skips
// every other value. It reports false for another value and for a string
// above maxEventString bytes.
func (s *eventScanner) stringValue() (string, bool, error) {
	c, err := s.peek()
	if err != nil {
		return "", false, err
	}
	if c != '"' {
		return "", false, s.skipValue()
	}
	return s.readString()
}

// skipValue consumes the value at the scanner.
func (s *eventScanner) skipValue() error {
	c, err := s.peek()
	if err != nil {
		return err
	}
	switch c {
	case '"':
		_, _, err := s.scanString(nil, 0)
		return err
	case '{', '[':
		return s.skipComposite()
	}
	return s.skipScalar()
}

// skipComposite consumes the object or the array at the scanner.
func (s *eventScanner) skipComposite() error {
	depth, inString, escaped := 0, false, false
	for {
		if err := s.fill(); err != nil {
			if errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			return err
		}
		end := -1
		for i := s.r; i < s.w && end < 0; i++ {
			switch c := s.buf[i]; {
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
		stop := s.w
		if end >= 0 {
			stop = end
		}
		if err := s.consume(stop - s.r); err != nil {
			return err
		}
		if end >= 0 {
			return nil
		}
	}
}

// skipScalar consumes a number, true, false, or null. A JSON number has at
// most a few hundred bytes in a watch event. A longer scalar is not JSON.
func (s *eventScanner) skipScalar() error {
	var text []byte
	for {
		if err := s.fill(); err != nil {
			if len(text) == 0 || !errors.Is(err, io.EOF) {
				return err
			}
			break
		}
		i := s.r
		for i < s.w && isScalarByte(s.buf[i]) {
			i++
		}
		if len(text)+i-s.r > maxEventString {
			return fmt.Errorf("%w: a scalar above %d bytes", errNotAnEvent, maxEventString)
		}
		text = append(text, s.buf[s.r:i]...)
		if err := s.consume(i - s.r); err != nil {
			return err
		}
		if s.r < s.w {
			break
		}
	}
	if !jsontext.Value(text).IsValid() {
		return fmt.Errorf("%w: %q", errNotAnEvent, text)
	}
	return nil
}

// isScalarByte reports whether c can be a byte of a JSON number or literal.
func isScalarByte(c byte) bool {
	return c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '-' || c == '+' || c == '.'
}

// walkObject reads the JSON object at the scanner. It calls member with the
// key of each member. member reads or skips the value. walkObject gives the
// empty key for a key above maxEventString bytes.
func (s *eventScanner) walkObject(member func(key string) error) error {
	if err := s.expect('{'); err != nil {
		return err
	}
	for first := true; ; first = false {
		c, err := s.peek()
		if err != nil {
			return err
		}
		if c == '}' {
			return s.consume(1)
		}
		if !first {
			if err := s.expect(','); err != nil {
				return err
			}
		}
		key, _, err := s.readString()
		if err != nil {
			return err
		}
		if err := s.expect(':'); err != nil {
			return err
		}
		if err := member(key); err != nil {
			return err
		}
	}
}

// objectValue walks the value at the scanner when it is an object, and skips
// every other value.
func (s *eventScanner) objectValue(member func(key string) error) error {
	c, err := s.peek()
	if err != nil {
		return err
	}
	if c != '{' {
		return s.skipValue()
	}
	return s.walkObject(member)
}

// arrayValue calls element for each element of the value at the scanner when
// it is an array, and skips every other value.
func (s *eventScanner) arrayValue(element func() error) error {
	c, err := s.peek()
	if err != nil {
		return err
	}
	if c != '[' {
		return s.skipValue()
	}
	if err := s.consume(1); err != nil {
		return err
	}
	for first := true; ; first = false {
		c, err := s.peek()
		if err != nil {
			return err
		}
		if c == ']' {
			return s.consume(1)
		}
		if !first {
			if err := s.expect(','); err != nil {
				return err
			}
		}
		if err := element(); err != nil {
			return err
		}
	}
}

// eventMetadata is what the event filter reads of the metadata of one
// object: its name and its two project values.
type eventMetadata struct {
	name        string
	nameTooLong bool
	label       string
	annotation  string
	// nameAllowed is true once the name alone passes allow. done is true at
	// the end of the metadata. allowed is the decision of allow then. invalid
	// is true for metadata that is neither an object nor null.
	nameAllowed bool
	done        bool
	allowed     bool
	invalid     bool
}

// eventState is what the event filter knows of the event that it reads.
type eventState struct {
	typ, kind           string
	typKnown, kindKnown bool
	object              eventMetadata
	row                 eventMetadata
	rowsFailed          bool
	// objectInvalid marks an event that a struct decode of the event rejects,
	// or that has a second metadata. metadataRead and rowRead mark the read of
	// the metadata of the object and of the current row.
	objectInvalid bool
	metadataRead  bool
	rowRead       bool

	blocks  [][]byte
	size    int
	dropped bool
	lost    bool
	slotted bool
}

// namespaceEvents reads the events of one namespace watch, and decides for
// each event whether it passes allow. It keeps the bytes of an event only
// while the event can pass. For an event above maxUndecidedEvent, it holds an
// event slot from takeSlot until the drop or until release. The bytes of an
// event are at most limit.
type namespaceEvents struct {
	scan     *eventScanner
	allow    namespaceFilter
	takeSlot func() bool
	freeSlot func()
	limit    int
	keepOff  bool

	cur eventState
}

// next reads the next event. It reports true with the bytes of an event that
// passes. The caller writes the bytes, and then calls release. It returns
// errLostEvent for an event that passes but whose start it did not keep. It
// returns errEventTooLarge for an event that passes and is above limit.
func (e *namespaceEvents) next() ([][]byte, bool, error) {
	e.scan.keep = nil
	c, err := e.scan.peek()
	if err != nil {
		return nil, false, err
	}
	e.cur = eventState{}
	if !e.keepOff {
		e.scan.keep = e.keep
	}
	if c == '{' {
		err = e.readEvent()
	} else {
		e.drop()
		err = e.scan.skipValue()
	}
	e.scan.keep = nil
	switch {
	case err != nil:
		e.release()
		return nil, false, err
	case e.cur.dropped || !e.passes():
		e.release()
		return nil, false, nil
	case e.cur.lost:
		e.release()
		return nil, false, errLostEvent
	}
	return e.cur.blocks, true, nil
}

// release frees the bytes and the event slot of the current event.
func (e *namespaceEvents) release() {
	if e.cur.slotted {
		e.cur.slotted = false
		e.freeSlot()
	}
	e.cur.blocks, e.cur.size = nil, 0
}

// drop marks the current event as dropped, and frees its bytes.
func (e *namespaceEvents) drop() {
	e.cur.dropped = true
	e.release()
}

// keep is the keep function of the scanner for the current event. An event
// above maxUndecidedEvent holds an event slot, also before the filter knows
// that it passes. Otherwise a namespace of a project with large labels ends
// the watches of the project members, because the filter reads the project
// annotation after the labels. An undecided event above limit is lost.
func (e *namespaceEvents) keep(part []byte) error {
	c := &e.cur
	if c.dropped || c.lost {
		return nil
	}
	if c.size+len(part) > maxUndecidedEvent && !c.slotted && e.takeSlot != nil {
		if !e.takeSlot() {
			return errStreamEnded
		}
		c.slotted = true
	}
	if c.size+len(part) > e.limit {
		if e.likelyPasses() {
			return errEventTooLarge
		}
		c.lost = true
		e.release()
		return nil
	}
	c.blocks = appendBlocks(c.blocks, part)
	c.size += len(part)
	return nil
}

// readEvent walks the event object at the scanner.
func (e *namespaceEvents) readEvent() error {
	return e.scan.walkObject(func(key string) error {
		switch key {
		case "type":
			typ, _, err := e.scan.stringValue()
			e.cur.typ, e.cur.typKnown = typ, true
			e.update()
			return err
		case "object":
			ok, err := e.valueOrNull('{', func() error { return e.scan.walkObject(e.readObject) })
			if !ok {
				e.invalidate()
			}
			return err
		}
		return e.scan.skipValue()
	})
}

// readObject reads one member of the object of the event.
func (e *namespaceEvents) readObject(key string) error {
	switch key {
	case "kind":
		kind, ok, err := e.scan.stringValue()
		e.cur.kind, e.cur.kindKnown = kind, true
		e.cur.objectInvalid = e.cur.objectInvalid || !ok
		e.update()
		return err
	case "metadata":
		if e.cur.metadataRead {
			e.invalidate()
			return e.scan.skipValue()
		}
		e.cur.metadataRead = true
		return e.readMetadata(&e.cur.object)
	case "rows":
		ok, err := e.valueOrNull('[', func() error { return e.scan.arrayValue(e.readRow) })
		if !ok {
			e.failRows()
		}
		return err
	}
	return e.scan.skipValue()
}

// readRow reads one row of a table event. The row passes only when its object
// has one metadata that passes allow. A row without such metadata fails, for
// example a row of a watch with includeObject=None, because the filter cannot
// check its cells.
func (e *namespaceEvents) readRow() error {
	e.cur.row, e.cur.rowRead = eventMetadata{}, false
	ok, err := e.valueOrNull('{', func() error { return e.scan.walkObject(e.readRowMember) })
	if err != nil {
		return err
	}
	if !ok || !e.cur.rowRead || e.cur.row.invalid || !e.cur.row.allowed {
		e.failRows()
	}
	return nil
}

// readRowMember reads one member of a row of a table event.
func (e *namespaceEvents) readRowMember(key string) error {
	if key != "object" {
		return e.scan.skipValue()
	}
	ok, err := e.valueOrNull('{', func() error { return e.scan.walkObject(e.readRowObject) })
	if !ok {
		e.failRows()
	}
	return err
}

// readRowObject reads one member of the object of a row. A second metadata
// fails the row.
func (e *namespaceEvents) readRowObject(key string) error {
	if key != "metadata" {
		return e.scan.skipValue()
	}
	if e.cur.rowRead {
		e.failRows()
		return e.scan.skipValue()
	}
	e.cur.rowRead = true
	return e.readMetadata(&e.cur.row)
}

// valueOrNull reads the value at the scanner with read when the value starts
// with open, and skips a null. It reports false for any other value, because
// a struct decode of the event rejects such a value.
func (e *namespaceEvents) valueOrNull(open byte, read func() error) (bool, error) {
	c, err := e.scan.peek()
	if err != nil {
		return false, err
	}
	switch c {
	case open:
		return true, read()
	case 'n':
		return true, e.scan.skipValue()
	}
	return false, e.scan.skipValue()
}

// invalidate marks the current event as an event that does not pass.
func (e *namespaceEvents) invalidate() {
	e.cur.objectInvalid = true
	e.update()
}

// failRows marks the current table event as an event with a row that does
// not pass.
func (e *namespaceEvents) failRows() {
	e.cur.rowsFailed = true
	e.update()
}

// readMetadata reads the metadata object at the scanner into meta. It asks
// allow about the name at once, so the filter keeps the bytes of an event of
// an allowed name. It asks about the project values at the end of the
// metadata.
func (e *namespaceEvents) readMetadata(meta *eventMetadata) error {
	ok, err := e.valueOrNull('{', func() error { return e.scan.walkObject(e.metadataMember(meta)) })
	if err != nil {
		return err
	}
	meta.done, meta.invalid = true, !ok
	meta.allowed = ok && !meta.nameTooLong && (meta.nameAllowed || e.allow(meta.name, meta.label, meta.annotation))
	e.update()
	return nil
}

// metadataMember returns the member function that reads one member of the
// metadata into meta.
func (e *namespaceEvents) metadataMember(meta *eventMetadata) func(key string) error {
	return func(key string) error {
		switch key {
		case "name":
			name, ok, err := e.scan.stringValue()
			meta.name, meta.nameTooLong = name, !ok
			meta.nameAllowed = ok && e.allow(name, "", "")
			return err
		case "labels":
			return e.scan.objectValue(e.projectValue(&meta.label))
		case "annotations":
			return e.scan.objectValue(e.projectValue(&meta.annotation))
		}
		return e.scan.skipValue()
	}
}

// projectValue returns the member function that reads the value of the key
// projectLabel into value. The key must match exactly.
func (e *namespaceEvents) projectValue(value *string) func(key string) error {
	return func(key string) error {
		if key != projectLabel {
			return e.scan.skipValue()
		}
		project, _, err := e.scan.stringValue()
		*value = project
		return err
	}
}

// update drops the current event once the filter knows that it does not
// pass.
func (e *namespaceEvents) update() {
	if !e.cur.dropped && e.dropsNow() {
		e.drop()
	}
}

// dropsNow reports whether the current event cannot pass, from what the
// filter read so far.
func (e *namespaceEvents) dropsNow() bool {
	c := &e.cur
	if c.objectInvalid || c.object.invalid {
		return true
	}
	if !c.typKnown {
		return false
	}
	switch c.typ {
	case watchAdded, watchModified, watchDeleted, watchBookmark:
	case watchError:
		return c.kindKnown && c.kind != statusKind
	default:
		return true
	}
	if !c.kindKnown {
		return false
	}
	if c.kind == tableKind {
		return c.rowsFailed
	}
	if !c.object.done {
		return false
	}
	if c.typ == watchBookmark && c.object.name == "" && !c.object.nameTooLong {
		return false
	}
	return !c.object.allowed
}

// likelyPasses reports whether the current event passes from what the
// filter read so far: the event has a name that passes allow. Such an event
// above limit ends the stream at once.
func (e *namespaceEvents) likelyPasses() bool {
	c := &e.cur
	if !c.typKnown {
		return false
	}
	switch c.typ {
	case watchAdded, watchModified, watchDeleted, watchBookmark:
	default:
		return false
	}
	if c.kindKnown && c.kind == tableKind {
		return !c.rowsFailed && c.row.nameAllowed
	}
	return c.object.nameAllowed || c.object.allowed
}

// passes reports whether the current event passes, at its end. An event of
// type ADDED, MODIFIED, or DELETED passes when allow accepts its object, or
// each row of a table event. A table event with no row passes, because no
// name reaches the caller. A BOOKMARK passes without a name too. An ERROR
// event passes with a Status only. The client needs the Status of the
// upstream, for example the 410 that asks for a new list. The filter drops
// an event of an unknown type, because it cannot check what it contains.
func (e *namespaceEvents) passes() bool {
	c := &e.cur
	if c.objectInvalid || c.object.invalid {
		return false
	}
	switch c.typ {
	case watchAdded, watchModified, watchDeleted, watchBookmark:
		if c.kind == tableKind {
			return !c.rowsFailed
		}
		if c.typ == watchBookmark && c.object.name == "" && !c.object.nameTooLong {
			return true
		}
		return c.object.allowed
	case watchError:
		return c.kind == statusKind
	}
	return false
}

package http3

import (
	"errors"
	"strings"
	"sync"

	"github.com/oarkflow/fh/internal/quic"
	"github.com/oarkflow/fh/pkg/hpack"
)

const MaxQPACKDynamicCapacity = 1 << 20

// Pending QPACK references retain encoder entries until peer feedback arrives.
// Bound both per-section bookkeeping and total references on a connection.
const maxQPACKPendingSections = 4096
const maxQPACKPendingReferences = 1 << 20

var ErrQPACKDynamicTable = errors.New("http3: invalid QPACK dynamic table state")

type qpackDynamicEntry struct {
	absolute uint64
	field    Field
	size     uint64
}

// QPACKDecoder owns the bounded dynamic table and incrementally consumes the
// peer's encoder stream. Capacity stays zero unless the HTTP/3 connection
// advertises a nonzero SETTINGS_QPACK_MAX_TABLE_CAPACITY.
type QPACKDecoder struct {
	mu sync.Mutex

	maxCapacity uint64
	capacity    uint64
	size        uint64
	insertCount uint64
	entries     []qpackDynamicEntry // insertion order, oldest first
	head        int
	buffer      []byte
}

type qpackPendingSection struct {
	required uint64
	refs     []uint64
}

type qpackEncodedFieldLine struct {
	wire     []byte
	absolute uint64
	dynamic  bool
}

// QPACKEncoder keeps only a bounded dynamic table. It references an entry in
// a field section only after the decoder has acknowledged receiving it, so it
// never creates a blocked stream.
type QPACKEncoder struct {
	mu sync.Mutex

	maxCapacity       uint64
	capacity          uint64
	size              uint64
	insertCount       uint64
	knownCount        uint64
	capacitySet       bool
	localInit         uint64
	entries           []qpackDynamicEntry
	head              int
	refCounts         map[uint64]int
	pending           map[uint64][]qpackPendingSection
	pendingSections   int
	pendingReferences int
	decoderBuf        []byte
}

func NewQPACKEncoder(maxCapacity uint64, localInitiator ...uint64) (*QPACKEncoder, error) {
	if maxCapacity > MaxQPACKDynamicCapacity || len(localInitiator) > 1 || len(localInitiator) == 1 && localInitiator[0] > 1 {
		return nil, ErrQPACKDynamicTable
	}
	localInit := uint64(0)
	if len(localInitiator) == 1 {
		localInit = localInitiator[0]
	}
	return &QPACKEncoder{
		maxCapacity: maxCapacity,
		capacity:    maxCapacity,
		localInit:   localInit,
		refCounts:   make(map[uint64]int),
		pending:     make(map[uint64][]qpackPendingSection),
	}, nil
}

// Encode returns encoder-stream instructions and a field section. The caller
// must write instructions to its QPACK encoder stream before making the
// returned field section visible to the peer. New entries are inserted for
// later requests; this section only references entries already acknowledged
// by the decoder.
func (e *QPACKEncoder) Encode(streamID uint64, fields []Field, maxBytes int) ([]byte, []byte, error) {
	if e == nil || streamID > quic.MaxVarint || streamID&0x03 != e.localInit {
		return nil, nil, ErrQPACK
	}
	if maxBytes <= 0 {
		maxBytes = 64 << 10
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	activeEntries := len(e.entries) - e.head
	allowDynamicReferences := e.pendingSections < maxQPACKPendingSections &&
		e.pendingReferences+activeEntries <= maxQPACKPendingReferences

	var lines []qpackEncodedFieldLine
	var refs []uint64
	var required uint64
	fieldListSize := 0
	insertAfter := make([]Field, 0, len(fields))
	for _, raw := range fields {
		field := Field{Name: strings.ToLower(raw.Name), Value: raw.Value}
		if !validQPACKName(field.Name) || !validFieldValue(field.Value) {
			return nil, nil, ErrQPACK
		}
		var ok bool
		fieldListSize, ok = addFieldSectionSize(fieldListSize, maxBytes, len(field.Name), len(field.Value))
		if !ok {
			return nil, nil, ErrFrameTooLarge
		}
		staticExact, staticName := qpackStaticIndexes(field)
		if staticExact >= 0 {
			line, _ := appendPrefixInt(nil, 0xc0, 6, uint64(staticExact))
			lines = append(lines, qpackEncodedFieldLine{wire: line})
			continue
		}
		if allowDynamicReferences && !sensitiveQPACKField(field.Name) {
			if entry, ok := e.findAcknowledgedLocked(field); ok {
				lines = append(lines, qpackEncodedFieldLine{absolute: entry.absolute, dynamic: true})
				refs = append(refs, entry.absolute)
				if entry.absolute+1 > required {
					required = entry.absolute + 1
				}
				continue
			}
		}
		if staticName >= 0 {
			prefix := byte(0x50) // Literal with static name reference.
			if sensitiveQPACKField(field.Name) {
				prefix |= 0x20
			}
			line, _ := appendPrefixInt(nil, prefix, 4, uint64(staticName))
			line = appendString(line, field.Value, 7)
			lines = append(lines, qpackEncodedFieldLine{wire: line})
		} else {
			prefix := byte(0x20) // Literal with literal name.
			if sensitiveQPACKField(field.Name) {
				prefix |= 0x10
			}
			line, _ := appendPrefixInt(nil, prefix, 3, uint64(len(field.Name)))
			line = append(line, field.Name...)
			line = appendString(line, field.Value, 7)
			lines = append(lines, qpackEncodedFieldLine{wire: line})
		}
		if !sensitiveQPACKField(field.Name) {
			insertAfter = append(insertAfter, field)
		}
	}

	// Use Required Insert Count as Base. This makes every dynamic reference a
	// relative index and keeps the encoded prefix compact and unambiguous.
	var section []byte
	if required != 0 {
		maxEntries := e.maxCapacity / 32
		fullRange := 2 * maxEntries
		if fullRange == 0 {
			return nil, nil, ErrQPACK
		}
		encodedRIC := required%fullRange + 1
		section, _ = appendPrefixInt(section, 0, 8, encodedRIC)
		section, _ = appendPrefixInt(section, 0, 7, 0)
	} else {
		section = []byte{0, 0}
	}
	for _, line := range lines {
		if line.dynamic {
			if _, ok := e.entryByAbsoluteLocked(line.absolute); !ok || line.absolute >= e.knownCount || line.absolute >= required {
				return nil, nil, ErrQPACKDynamicTable
			}
			encoded, _ := appendPrefixInt(nil, 0x80, 6, required-line.absolute-1)
			section = append(section, encoded...)
		} else {
			section = append(section, line.wire...)
		}
	}
	if len(section) > maxBytes {
		return nil, nil, ErrFrameTooLarge
	}

	// Record references before attempting insertions: entries referenced by an
	// outstanding field section cannot be evicted to make room for new entries.
	if required != 0 {
		unique := make(map[uint64]struct{}, len(refs))
		sectionRefs := make([]uint64, 0, len(refs))
		for _, absolute := range refs {
			if _, exists := unique[absolute]; exists {
				continue
			}
			unique[absolute] = struct{}{}
			sectionRefs = append(sectionRefs, absolute)
			e.refCounts[absolute]++
		}
		e.pending[streamID] = append(e.pending[streamID], qpackPendingSection{required: required, refs: sectionRefs})
		e.pendingSections++
		e.pendingReferences += len(sectionRefs)
	}

	var instructions []byte
	if e.maxCapacity > 0 && !e.capacitySet {
		instructions, _ = appendPrefixInt(instructions, 0x20, 5, e.capacity)
		e.capacitySet = true
	}
	for _, field := range insertAfter {
		if e.entryExistsLocked(field) {
			continue
		}
		instruction, ok := e.insertInstructionLocked(field)
		if !ok {
			continue
		}
		instructions = append(instructions, instruction...)
	}
	return instructions, section, nil
}

func (e *QPACKEncoder) FeedDecoderStream(data []byte) error {
	if e == nil {
		return ErrQPACKDecoderStream
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(data) > (64<<10)-len(e.decoderBuf) {
		return ErrQPACKDecoderStream
	}
	e.decoderBuf = append(e.decoderBuf, data...)
	for len(e.decoderBuf) > 0 {
		first := e.decoderBuf[0]
		prefix := uint8(6)
		kind := byte(0)
		if first&0x80 != 0 {
			prefix, kind = 7, 1 // Section Acknowledgment.
		} else if first&0xc0 == 0x40 {
			kind = 2 // Stream Cancellation.
		}
		value, rest, complete, err := qpackReadPrefixedInt(e.decoderBuf, prefix)
		if err != nil {
			return errors.Join(ErrQPACKDecoderStream, err)
		}
		if !complete {
			break
		}
		switch kind {
		case 0: // Insert Count Increment.
			if e.knownCount > e.insertCount || value == 0 || value > e.insertCount-e.knownCount {
				return ErrQPACKDecoderStream
			}
			e.knownCount += value
		case 1:
			if value&0x03 != e.localInit {
				return ErrQPACKDecoderStream
			}
			sections := e.pending[value]
			if len(sections) == 0 {
				return ErrQPACKDecoderStream
			}
			section := sections[0]
			if section.required == 0 || section.required > e.insertCount {
				return ErrQPACKDecoderStream
			}
			e.pending[value] = sections[1:]
			if len(e.pending[value]) == 0 {
				delete(e.pending, value)
			}
			e.releasePendingSectionLocked(section)
			if section.required > e.knownCount {
				e.knownCount = section.required
			}
		case 2:
			if value&0x03 != e.localInit {
				return ErrQPACKDecoderStream
			}
			for _, section := range e.pending[value] {
				e.releasePendingSectionLocked(section)
			}
			delete(e.pending, value)
		}
		e.decoderBuf = e.decoderBuf[len(e.decoderBuf)-len(rest):]
	}
	if len(e.decoderBuf) == 0 {
		e.decoderBuf = e.decoderBuf[:0]
	}
	return nil
}

// DiscardPendingSection removes the newest locally encoded field section for a
// stream when the caller knows it never exposed that section to the peer.
func (e *QPACKEncoder) DiscardPendingSection(streamID uint64) {
	if e == nil {
		return
	}
	e.mu.Lock()
	sections := e.pending[streamID]
	if len(sections) != 0 {
		section := sections[len(sections)-1]
		sections = sections[:len(sections)-1]
		if len(sections) == 0 {
			delete(e.pending, streamID)
		} else {
			e.pending[streamID] = sections
		}
		e.releasePendingSectionLocked(section)
	}
	e.mu.Unlock()
}

func (e *QPACKEncoder) releasePendingSectionLocked(section qpackPendingSection) {
	if e.pendingSections > 0 {
		e.pendingSections--
	}
	if len(section.refs) <= e.pendingReferences {
		e.pendingReferences -= len(section.refs)
	} else {
		e.pendingReferences = 0
	}
	for _, absolute := range section.refs {
		e.refCounts[absolute]--
		if e.refCounts[absolute] == 0 {
			delete(e.refCounts, absolute)
		}
	}
}

func (e *QPACKEncoder) findAcknowledgedLocked(field Field) (qpackDynamicEntry, bool) {
	for i := len(e.entries) - 1; i >= e.head; i-- {
		entry := e.entries[i]
		if entry.absolute < e.knownCount && entry.field == field {
			return entry, true
		}
	}
	return qpackDynamicEntry{}, false
}

func (e *QPACKEncoder) entryExistsLocked(field Field) bool {
	for i := e.head; i < len(e.entries); i++ {
		if e.entries[i].field == field {
			return true
		}
	}
	return false
}

func (e *QPACKEncoder) entryByAbsoluteLocked(absolute uint64) (qpackDynamicEntry, bool) {
	if e.head >= len(e.entries) {
		return qpackDynamicEntry{}, false
	}
	oldest := e.entries[e.head].absolute
	if absolute < oldest || absolute > e.entries[len(e.entries)-1].absolute {
		return qpackDynamicEntry{}, false
	}
	index := e.head + int(absolute-oldest)
	if index >= len(e.entries) || e.entries[index].absolute != absolute {
		return qpackDynamicEntry{}, false
	}
	return e.entries[index], true
}

func (e *QPACKEncoder) insertInstructionLocked(field Field) ([]byte, bool) {
	if e.capacity < 32 || e.insertCount >= quic.MaxVarint {
		return nil, false
	}
	size := uint64(len(field.Name)) + uint64(len(field.Value)) + 32
	if size > e.capacity || !e.evictToLocked(e.capacity-size) {
		return nil, false
	}
	var instruction []byte
	_, staticName := qpackStaticIndexes(field)
	if staticName >= 0 {
		instruction, _ = appendPrefixInt(instruction, 0xc0, 6, uint64(staticName))
	} else {
		instruction = appendQPACKString(instruction, 0x40, 5, field.Name)
	}
	instruction = appendString(instruction, field.Value, 7)
	if e.head > 0 && (e.head >= len(e.entries)-e.head || len(e.entries) == cap(e.entries)) {
		active := copy(e.entries, e.entries[e.head:])
		clear(e.entries[active:])
		e.entries = e.entries[:active]
		e.head = 0
	}
	e.entries = append(e.entries, qpackDynamicEntry{absolute: e.insertCount, field: field, size: size})
	e.insertCount++
	e.size += size
	return instruction, true
}

func (e *QPACKEncoder) evictToLocked(size uint64) bool {
	for e.size > size && e.head < len(e.entries) {
		entry := e.entries[e.head]
		if entry.absolute >= e.knownCount || e.refCounts[entry.absolute] != 0 {
			return false
		}
		e.size -= entry.size
		e.entries[e.head] = qpackDynamicEntry{}
		e.head++
	}
	if e.head == len(e.entries) {
		e.entries = e.entries[:0]
		e.head = 0
	}
	return e.size <= size
}

func qpackStaticIndexes(field Field) (exact, name int) {
	exact, name = -1, -1
	if index, ok := qpackStaticNameIndex[field.Name]; ok {
		name = index
	}
	if !sensitiveQPACKField(field.Name) {
		if index, ok := qpackStaticExactIndex[field]; ok {
			exact = index
		}
	}
	return exact, name
}

func NewQPACKDecoder(maxCapacity uint64) (*QPACKDecoder, error) {
	if maxCapacity > MaxQPACKDynamicCapacity {
		return nil, ErrQPACKDynamicTable
	}
	return &QPACKDecoder{maxCapacity: maxCapacity}, nil
}

// FeedEncoderStream applies all complete encoder instructions in data and
// retains at most one bounded partial instruction for the next call.
func (d *QPACKDecoder) FeedEncoderStream(data []byte) (uint64, error) {
	if d == nil {
		return 0, ErrQPACKEncoderStream
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(data) != 0 && d.maxCapacity == 0 {
		return 0, ErrQPACKEncoderStream
	}
	// A valid Huffman string can use up to 30 encoded bits per decoded byte.
	// Four times the dynamic capacity plus instruction overhead bounds one
	// complete insertion while still accepting the full QPACK string grammar.
	maxBuffered := int(d.maxCapacity)*4 + (64 << 10)
	var inserted uint64
	for len(data) != 0 {
		room := maxBuffered - len(d.buffer)
		if room <= 0 {
			return inserted, ErrQPACKEncoderStream
		}
		chunk := len(data)
		if chunk > room {
			chunk = room
		}
		d.buffer = append(d.buffer, data[:chunk]...)
		data = data[chunk:]
		for len(d.buffer) != 0 {
			consumed, didInsert, complete, err := d.applyEncoderInstructionLocked(d.buffer)
			if err != nil {
				return inserted, errors.Join(ErrQPACKEncoderStream, err)
			}
			if !complete {
				break
			}
			d.buffer = d.buffer[consumed:]
			if didInsert {
				inserted++
			}
		}
	}
	if len(d.buffer) == 0 {
		d.buffer = nil
	} else if cap(d.buffer)-len(d.buffer) > 64<<10 {
		// A large consumed prefix can otherwise remain reachable through a small
		// partial instruction at the tail of the buffer.
		d.buffer = append([]byte(nil), d.buffer...)
	}
	return inserted, nil
}

func (d *QPACKDecoder) applyEncoderInstructionLocked(src []byte) (int, bool, bool, error) {
	if len(src) == 0 {
		return 0, false, false, nil
	}
	first := src[0]
	switch {
	case first&0xe0 == 0x20: // Set Dynamic Table Capacity
		capacity, rest, complete, err := qpackReadPrefixedInt(src, 5)
		if err != nil || !complete {
			return 0, false, complete, err
		}
		if capacity > d.maxCapacity {
			return 0, false, true, ErrQPACK
		}
		d.capacity = capacity
		d.evictToLocked(capacity)
		return len(src) - len(rest), false, true, nil

	case first&0x80 != 0: // Insert With Name Reference
		index, rest, complete, err := qpackReadPrefixedInt(src, 6)
		if err != nil || !complete {
			return 0, false, complete, err
		}
		var name string
		if first&0x40 != 0 {
			if index >= uint64(len(qpackStaticTable)) {
				return 0, false, true, ErrQPACK
			}
			name = qpackStaticTable[index].Name
		} else {
			entry, ok := d.relativeEntryLocked(index)
			if !ok {
				return 0, false, true, ErrQPACK
			}
			name = entry.field.Name
		}
		maxValue, ok := d.valueLimitLocked(len(name))
		if !ok {
			return 0, false, true, ErrQPACK
		}
		value, tail, complete, err := qpackReadString(rest, 7, maxValue)
		if err != nil || !complete {
			return 0, false, complete, err
		}
		if !validQPACKName(name) {
			return 0, false, true, ErrQPACK
		}
		if err := d.insertLocked(Field{Name: name, Value: value}); err != nil {
			return 0, false, true, err
		}
		return len(src) - len(tail), true, true, nil

	case first&0xc0 == 0x40: // Insert With Literal Name
		maxName := int(d.capacity)
		if maxName < 32 {
			return 0, false, true, ErrQPACK
		}
		name, rest, complete, err := qpackReadString(src, 5, maxName-32)
		if err != nil || !complete {
			return 0, false, complete, err
		}
		if !validQPACKName(name) {
			return 0, false, true, ErrQPACK
		}
		maxValue, ok := d.valueLimitLocked(len(name))
		if !ok {
			return 0, false, true, ErrQPACK
		}
		value, tail, complete, err := qpackReadString(rest, 7, maxValue)
		if err != nil || !complete {
			return 0, false, complete, err
		}
		if err := d.insertLocked(Field{Name: name, Value: value}); err != nil {
			return 0, false, true, err
		}
		return len(src) - len(tail), true, true, nil

	default: // Duplicate
		index, rest, complete, err := qpackReadPrefixedInt(src, 5)
		if err != nil || !complete {
			return 0, false, complete, err
		}
		entry, ok := d.relativeEntryLocked(index)
		if !ok {
			return 0, false, true, ErrQPACK
		}
		if err := d.insertLocked(entry.field); err != nil {
			return 0, false, true, err
		}
		return len(src) - len(rest), true, true, nil
	}
}

func (d *QPACKDecoder) valueLimitLocked(nameLength int) (int, bool) {
	if nameLength < 0 || d.capacity < 32 || uint64(nameLength) > d.capacity-32 {
		return 0, false
	}
	return int(d.capacity - 32 - uint64(nameLength)), true
}

func (d *QPACKDecoder) insertLocked(field Field) error {
	if d.insertCount >= (uint64(1)<<62)-1 {
		return ErrQPACK
	}
	size := uint64(len(field.Name)) + uint64(len(field.Value)) + 32
	if size > d.capacity {
		return ErrQPACK
	}
	d.evictToLocked(d.capacity - size)
	if d.head > 0 && (d.head >= len(d.entries)-d.head || len(d.entries) == cap(d.entries)) {
		active := copy(d.entries, d.entries[d.head:])
		clear(d.entries[active:])
		d.entries = d.entries[:active]
		d.head = 0
	}
	d.entries = append(d.entries, qpackDynamicEntry{absolute: d.insertCount, field: field, size: size})
	d.insertCount++
	d.size += size
	return nil
}

func (d *QPACKDecoder) evictToLocked(size uint64) {
	for d.size > size && d.head < len(d.entries) {
		d.size -= d.entries[d.head].size
		d.entries[d.head] = qpackDynamicEntry{}
		d.head++
	}
	if d.head == len(d.entries) {
		d.entries = d.entries[:0]
		d.head = 0
	}
}

func (d *QPACKDecoder) relativeEntryLocked(index uint64) (qpackDynamicEntry, bool) {
	active := len(d.entries) - d.head
	if index >= uint64(active) {
		return qpackDynamicEntry{}, false
	}
	physical := len(d.entries) - 1 - int(index)
	return d.entries[physical], true
}

func (d *QPACKDecoder) Entry(absoluteIndex uint64) (Field, bool) {
	if d == nil {
		return Field{}, false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.entryByAbsoluteLocked(absoluteIndex)
}

func (d *QPACKDecoder) InsertCount() uint64 {
	if d == nil {
		return 0
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.insertCount
}

func (d *QPACKDecoder) entryByAbsoluteLocked(absolute uint64) (Field, bool) {
	if d == nil || d.head >= len(d.entries) {
		return Field{}, false
	}
	oldest := d.entries[d.head].absolute
	if absolute < oldest || absolute > d.entries[len(d.entries)-1].absolute {
		return Field{}, false
	}
	index := d.head + int(absolute-oldest)
	entry := d.entries[index]
	if entry.absolute != absolute {
		return Field{}, false
	}
	return entry.field, true
}

func qpackReadPrefixedInt(src []byte, prefixBits uint8) (uint64, []byte, bool, error) {
	if len(src) == 0 || prefixBits == 0 || prefixBits > 8 {
		return 0, src, false, nil
	}
	mask := uint64((1 << prefixBits) - 1)
	value := uint64(src[0]) & mask
	if value < mask {
		return value, src[1:], true, nil
	}
	shift := uint(0)
	for i := 1; ; i++ {
		if i >= len(src) {
			return 0, src, false, nil
		}
		b := src[i]
		part := uint64(b & 0x7f)
		if shift >= 62 || part > (((uint64(1)<<62)-1)-value)>>shift {
			return 0, src, true, ErrQPACK
		}
		value += part << shift
		if b&0x80 == 0 {
			return value, src[i+1:], true, nil
		}
		shift += 7
	}
}

func appendQPACKInsertCountIncrement(dst []byte, increment uint64) ([]byte, error) {
	if increment == 0 || increment > quic.MaxVarint {
		return dst, ErrQPACKDecoderStream
	}
	return appendPrefixInt(dst, 0x00, 6, increment)
}

func appendQPACKSectionAcknowledgment(dst []byte, streamID uint64) ([]byte, error) {
	if streamID > quic.MaxVarint {
		return dst, ErrQPACKDecoderStream
	}
	return appendPrefixInt(dst, 0x80, 7, streamID)
}

func appendQPACKStreamCancellation(dst []byte, streamID uint64) ([]byte, error) {
	if streamID > quic.MaxVarint {
		return dst, ErrQPACKDecoderStream
	}
	return appendPrefixInt(dst, 0x40, 6, streamID)
}

func qpackReadString(src []byte, prefixBits uint8, maxDecoded int) (string, []byte, bool, error) {
	if len(src) == 0 {
		return "", src, false, nil
	}
	huffman := src[0]&(1<<prefixBits) != 0
	length, rest, complete, err := qpackReadPrefixedInt(src, prefixBits)
	if err != nil || !complete {
		return "", src, complete, err
	}
	if maxDecoded < 0 || length > uint64(len(rest)) && length > maxHuffmanEncodedStringLength(maxDecoded) {
		return "", src, true, ErrQPACK
	}
	if length > uint64(len(rest)) {
		return "", src, false, nil
	}
	encoded := rest[:int(length)]
	tail := rest[int(length):]
	if !huffman {
		if len(encoded) > maxDecoded {
			return "", src, true, ErrQPACK
		}
		return string(encoded), tail, true, nil
	}
	decoded, err := hpack.HuffmanDecodeToString(encoded)
	if err != nil || len(decoded) > maxDecoded {
		return "", src, true, ErrQPACK
	}
	return decoded, tail, true, nil
}

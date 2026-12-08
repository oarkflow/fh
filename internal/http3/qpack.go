package http3

import (
	"errors"
	"strings"

	"github.com/oarkflow/fh/internal/quic"
	"github.com/oarkflow/fh/pkg/hpack"
)

var (
	ErrQPACK        = errors.New("http3: QPACK decoding failed")
	ErrQPACKBlocked = errors.New("http3: QPACK field section is waiting for inserts")
)

type Field struct{ Name, Value string }

var qpackStaticTable = [...]Field{
	{":authority", ""}, {":path", "/"}, {"age", "0"}, {"content-disposition", ""},
	{"content-length", "0"}, {"cookie", ""}, {"date", ""}, {"etag", ""},
	{"if-modified-since", ""}, {"if-none-match", ""}, {"last-modified", ""}, {"link", ""},
	{"location", ""}, {"referer", ""}, {"set-cookie", ""}, {":method", "CONNECT"},
	{":method", "DELETE"}, {":method", "GET"}, {":method", "HEAD"}, {":method", "OPTIONS"},
	{":method", "POST"}, {":method", "PUT"}, {":scheme", "http"}, {":scheme", "https"},
	{":status", "103"}, {":status", "200"}, {":status", "304"}, {":status", "404"},
	{":status", "503"}, {"accept", "*/*"}, {"accept", "application/dns-message"},
	{"accept-encoding", "gzip, deflate, br"}, {"accept-ranges", "bytes"},
	{"access-control-allow-headers", "cache-control"}, {"access-control-allow-headers", "content-type"},
	{"access-control-allow-origin", "*"}, {"cache-control", "max-age=0"},
	{"cache-control", "max-age=2592000"}, {"cache-control", "max-age=604800"},
	{"cache-control", "no-cache"}, {"cache-control", "no-store"},
	{"cache-control", "public, max-age=31536000"}, {"content-encoding", "br"},
	{"content-encoding", "gzip"}, {"content-type", "application/dns-message"},
	{"content-type", "application/javascript"}, {"content-type", "application/json"},
	{"content-type", "application/x-www-form-urlencoded"}, {"content-type", "image/gif"},
	{"content-type", "image/jpeg"}, {"content-type", "image/png"}, {"content-type", "text/css"},
	{"content-type", "text/html; charset=utf-8"}, {"content-type", "text/plain"},
	{"content-type", "text/plain;charset=utf-8"}, {"range", "bytes=0-"},
	{"strict-transport-security", "max-age=31536000"},
	{"strict-transport-security", "max-age=31536000; includesubdomains"},
	{"strict-transport-security", "max-age=31536000; includesubdomains; preload"},
	{"vary", "accept-encoding"}, {"vary", "origin"}, {"x-content-type-options", "nosniff"},
	{"x-xss-protection", "1; mode=block"}, {":status", "100"}, {":status", "204"},
	{":status", "206"}, {":status", "302"}, {":status", "400"}, {":status", "403"},
	{":status", "421"}, {":status", "425"}, {":status", "500"}, {"accept-language", ""},
	{"access-control-allow-credentials", "FALSE"}, {"access-control-allow-credentials", "TRUE"},
	{"access-control-allow-headers", "*"}, {"access-control-allow-methods", "get"},
	{"access-control-allow-methods", "get, post, options"}, {"access-control-allow-methods", "options"},
	{"access-control-expose-headers", "content-length"},
	{"access-control-request-headers", "content-type"},
	{"access-control-request-method", "get"}, {"access-control-request-method", "post"},
	{"alt-svc", "clear"}, {"authorization", ""},
	{"content-security-policy", "script-src 'none'; object-src 'none'; base-uri 'none'"},
	{"early-data", "1"}, {"expect-ct", ""}, {"forwarded", ""}, {"if-range", ""},
	{"origin", ""}, {"purpose", "prefetch"}, {"server", ""},
	{"timing-allow-origin", "*"}, {"upgrade-insecure-requests", "1"}, {"user-agent", ""},
	{"x-forwarded-for", ""}, {"x-frame-options", "deny"}, {"x-frame-options", "sameorigin"},
}

var qpackStaticNameIndex, qpackStaticExactIndex = buildQPACKStaticIndexes()

func buildQPACKStaticIndexes() (map[string]int, map[Field]int) {
	nameIndex := make(map[string]int, len(qpackStaticTable))
	exactIndex := make(map[Field]int, len(qpackStaticTable))
	for i, field := range qpackStaticTable {
		if _, exists := nameIndex[field.Name]; !exists {
			nameIndex[field.Name] = i
		}
		if _, exists := exactIndex[field]; !exists {
			exactIndex[field] = i
		}
	}
	return nameIndex, exactIndex
}

func DecodeFieldSection(src []byte, maxBytes, maxFields int) ([]Field, error) {
	return DecodeFieldSectionWithDecoder(src, maxBytes, maxFields, nil)
}

// DecodeFieldSectionWithDecoder decodes a field section against a connection's
// QPACK dynamic table. A nil decoder permits static and literal representations
// only. It returns ErrQPACKBlocked when the field section references inserts
// that have not arrived; a connection that advertises blocked streams must
// retain and retry that section after the encoder stream advances.
func DecodeFieldSectionWithDecoder(src []byte, maxBytes, maxFields int, decoder *QPACKDecoder) ([]Field, error) {
	if maxBytes <= 0 {
		maxBytes = 64 << 10
	}
	if maxFields <= 0 {
		maxFields = 256
	}
	encodedRIC, rest, err := readPrefixInt(src, 8)
	if err != nil {
		return nil, ErrQPACK
	}
	if len(rest) == 0 {
		return nil, ErrQPACK
	}
	var requiredInsertCount uint64
	var maxCapacity uint64
	var totalInserts uint64
	if decoder != nil {
		decoder.mu.Lock()
		defer decoder.mu.Unlock()
		maxCapacity, totalInserts = decoder.maxCapacity, decoder.insertCount
	}
	requiredInsertCount, err = decodeRequiredInsertCount(encodedRIC, maxCapacity, totalInserts)
	if err != nil {
		return nil, ErrQPACK
	}
	if requiredInsertCount > totalInserts {
		return nil, ErrQPACKBlocked
	}
	negativeBase := rest[0]&0x80 != 0
	deltaBase, rest, err := readPrefixInt(rest, 7)
	if err != nil {
		return nil, ErrQPACK
	}
	var base uint64
	if negativeBase {
		if requiredInsertCount <= deltaBase {
			return nil, ErrQPACK
		}
		base = requiredInsertCount - deltaBase - 1
	} else {
		if deltaBase > quic.MaxVarint-requiredInsertCount {
			return nil, ErrQPACK
		}
		base = requiredInsertCount + deltaBase
	}
	fields := make([]Field, 0, 16)
	total := 0
	var largestReference uint64
	hasDynamicReference := false
	dynamicEntry := func(absolute uint64) (Field, error) {
		if decoder == nil || absolute >= requiredInsertCount {
			return Field{}, ErrQPACK
		}
		field, ok := decoder.entryByAbsoluteLocked(absolute)
		if !ok {
			return Field{}, ErrQPACK
		}
		hasDynamicReference = true
		if absolute > largestReference {
			largestReference = absolute
		}
		return field, nil
	}
	for len(rest) > 0 {
		if len(fields) >= maxFields {
			return nil, ErrFrameTooLarge
		}
		first := rest[0]
		var field Field
		switch {
		case first&0x80 != 0: // Indexed Field Line
			index, tail, e := readPrefixInt(rest, 6)
			if e != nil {
				return nil, ErrQPACK
			}
			if first&0x40 != 0 {
				if index >= uint64(len(qpackStaticTable)) {
					return nil, ErrQPACK
				}
				field = qpackStaticTable[index]
			} else {
				if index >= base {
					return nil, ErrQPACK
				}
				field, e = dynamicEntry(base - index - 1)
				if e != nil {
					return nil, ErrQPACK
				}
			}
			rest = tail
		case first&0xc0 == 0x40: // Literal Field Line With Name Reference
			index, tail, e := readPrefixInt(rest, 4)
			if e != nil {
				return nil, ErrQPACK
			}
			var name string
			if first&0x10 != 0 {
				if index >= uint64(len(qpackStaticTable)) {
					return nil, ErrQPACK
				}
				name = qpackStaticTable[index].Name
			} else {
				if index >= base {
					return nil, ErrQPACK
				}
				referenced, refErr := dynamicEntry(base - index - 1)
				if refErr != nil {
					return nil, ErrQPACK
				}
				name = referenced.Name
			}
			value, tail, e := readString(tail, 7, maxBytes-total)
			if e != nil {
				return nil, ErrQPACK
			}
			field = Field{Name: name, Value: value}
			rest = tail
		case first&0xe0 == 0x20: // Literal Field Line With Literal Name
			name, tail, e := readString(rest, 3, maxBytes-total)
			if e != nil || !validQPACKName(name) {
				return nil, ErrQPACK
			}
			value, tail, e := readString(tail, 7, maxBytes-total-len(name))
			if e != nil {
				return nil, ErrQPACK
			}
			field, rest = Field{Name: name, Value: value}, tail
		case first&0xf0 == 0x10: // Indexed Field Line With Post-Base Index
			index, tail, e := readPrefixInt(rest, 4)
			if e != nil || index > quic.MaxVarint-base {
				return nil, ErrQPACK
			}
			field, e = dynamicEntry(base + index)
			if e != nil {
				return nil, ErrQPACK
			}
			rest = tail
		default: // Literal Field Line With Post-Base Name Reference
			index, tail, e := readPrefixInt(rest, 3)
			if e != nil || index > quic.MaxVarint-base {
				return nil, ErrQPACK
			}
			referenced, refErr := dynamicEntry(base + index)
			if refErr != nil {
				return nil, ErrQPACK
			}
			value, tail, e := readString(tail, 7, maxBytes-total)
			if e != nil {
				return nil, ErrQPACK
			}
			field, rest = Field{Name: referenced.Name, Value: value}, tail
		}
		total += len(field.Name) + len(field.Value) + 32
		if total > maxBytes {
			return nil, ErrFrameTooLarge
		}
		fields = append(fields, field)
	}
	if hasDynamicReference {
		if largestReference+1 != requiredInsertCount {
			return nil, ErrQPACK
		}
	} else if requiredInsertCount != 0 {
		return nil, ErrQPACK
	}
	return fields, nil
}

func decodeRequiredInsertCount(encoded, maxCapacity, totalInserts uint64) (uint64, error) {
	if encoded == 0 {
		return 0, nil
	}
	maxEntries := maxCapacity / 32
	fullRange := 2 * maxEntries
	if fullRange == 0 || encoded > fullRange {
		return 0, ErrQPACK
	}
	maxVarint := quic.MaxVarint
	if totalInserts > maxVarint-maxEntries {
		return 0, ErrQPACK
	}
	maxValue := totalInserts + maxEntries
	maxWrapped := maxValue / fullRange * fullRange
	if encoded-1 > maxVarint-maxWrapped {
		return 0, ErrQPACK
	}
	required := maxWrapped + encoded - 1
	if required > maxValue {
		if required <= fullRange {
			return 0, ErrQPACK
		}
		required -= fullRange
	}
	if required == 0 {
		return 0, ErrQPACK
	}
	return required, nil
}

func EncodeFieldSection(fields []Field, maxBytes int) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = 64 << 10
	}
	out := []byte{0, 0} // Required Insert Count = 0, Delta Base = 0.
	fieldListSize := 0
	for _, field := range fields {
		name := strings.ToLower(field.Name)
		if !validQPACKName(name) || !validFieldValue(field.Value) {
			return nil, ErrQPACK
		}
		var ok bool
		fieldListSize, ok = addFieldSectionSize(fieldListSize, maxBytes, len(name), len(field.Value))
		if !ok {
			return nil, ErrFrameTooLarge
		}
		staticExact, staticName := qpackStaticIndexes(Field{Name: name, Value: field.Value})
		if staticExact >= 0 {
			out, _ = appendPrefixInt(out, 0xc0, 6, uint64(staticExact))
		} else if staticName >= 0 {
			n := sensitiveQPACKField(name)
			prefix := byte(0x50) // 01, N=0, T=1
			if n {
				prefix |= 0x20
			}
			out, _ = appendPrefixInt(out, prefix, 4, uint64(staticName))
			out = appendString(out, field.Value, 7)
		} else {
			prefix := byte(0x20) // 001, literal name
			if sensitiveQPACKField(name) {
				prefix |= 0x10
			}
			out = appendQPACKString(out, prefix, 3, name)
			out = appendString(out, field.Value, 7)
		}
		if len(out) > maxBytes {
			return nil, ErrFrameTooLarge
		}
	}
	return out, nil
}

func addFieldSectionSize(total, maximum, nameLength, valueLength int) (int, bool) {
	if total < 0 || maximum < 0 || nameLength < 0 || valueLength < 0 || total > maximum {
		return total, false
	}
	remaining := maximum - total
	if nameLength > remaining {
		return total, false
	}
	remaining -= nameLength
	if valueLength > remaining {
		return total, false
	}
	remaining -= valueLength
	if remaining < 32 {
		return total, false
	}
	return total + nameLength + valueLength + 32, true
}

func validateFieldSectionFields(fields []Field, maxBytes int) error {
	if maxBytes <= 0 {
		maxBytes = 64 << 10
	}
	total := 0
	for _, field := range fields {
		name := strings.ToLower(field.Name)
		if !validQPACKName(name) || !validFieldValue(field.Value) {
			return ErrQPACK
		}
		var ok bool
		total, ok = addFieldSectionSize(total, maxBytes, len(name), len(field.Value))
		if !ok {
			return ErrFrameTooLarge
		}
	}
	return nil
}

func readPrefixInt(src []byte, prefixBits uint8) (uint64, []byte, error) {
	if len(src) == 0 || prefixBits == 0 || prefixBits > 8 {
		return 0, src, ErrQPACK
	}
	mask := byte(0xff >> (8 - prefixBits))
	value := uint64(src[0] & mask)
	if value < uint64(mask) {
		return value, src[1:], nil
	}
	shift := uint(0)
	for i, b := 1, byte(0); ; i++ {
		if i >= len(src) || shift >= 63 {
			return 0, src, ErrQPACK
		}
		b = src[i]
		part := uint64(b & 0x7f)
		if part > (quic.MaxVarint-value)>>shift {
			return 0, src, ErrQPACK
		}
		value += part << shift
		if b&0x80 == 0 {
			return value, src[i+1:], nil
		}
		shift += 7
	}
}

func appendPrefixInt(dst []byte, first byte, prefixBits uint8, value uint64) ([]byte, error) {
	if prefixBits == 0 || prefixBits > 8 || value > quic.MaxVarint {
		return dst, ErrQPACK
	}
	mask := uint64(0xff >> (8 - prefixBits))
	if value < mask {
		return append(dst, first|byte(value)), nil
	}
	dst = append(dst, first|byte(mask))
	value -= mask
	for value >= 0x80 {
		dst = append(dst, byte(value)|0x80)
		value >>= 7
	}
	return append(dst, byte(value)), nil
}

func readString(src []byte, prefixBits uint8, maxLen int) (string, []byte, error) {
	if len(src) == 0 {
		return "", src, ErrQPACK
	}
	huffman := src[0]&(1<<prefixBits) != 0
	length, rest, err := readPrefixInt(src, prefixBits)
	if err != nil || length > uint64(len(rest)) || maxLen < 0 {
		return "", src, ErrQPACK
	}
	encoded := rest[:int(length)]
	rest = rest[int(length):]
	if !huffman {
		if len(encoded) > maxLen {
			return "", src, ErrQPACK
		}
		return string(encoded), rest, nil
	}
	if length > maxHuffmanEncodedStringLength(maxLen) {
		return "", src, ErrQPACK
	}
	decoded, err := hpack.HuffmanDecodeToString(encoded)
	if err != nil || len(decoded) > maxLen {
		return "", src, ErrQPACK
	}
	return decoded, rest, nil
}

func maxHuffmanEncodedStringLength(maxDecoded int) uint64 {
	if maxDecoded < 0 {
		return 0
	}
	decoded := uint64(maxDecoded)
	if decoded > (quic.MaxVarint-32)/4 {
		return quic.MaxVarint
	}
	return decoded*4 + 32
}

func appendString(dst []byte, value string, prefixBits uint8) []byte {
	return appendQPACKString(dst, 0, prefixBits, value)
}

func appendQPACKString(dst []byte, first byte, prefixBits uint8, value string) []byte {
	huffmanLen := hpack.HuffmanEncodeLength(value)
	if huffmanLen < uint64(len(value)) {
		var err error
		dst, err = appendPrefixInt(dst, first|1<<prefixBits, prefixBits, huffmanLen)
		if err != nil {
			return dst
		}
		return hpack.AppendHuffmanString(dst, value)
	}
	dst, err := appendPrefixInt(dst, first, prefixBits, uint64(len(value)))
	if err != nil {
		return dst
	}
	return append(dst, value...)
}

func validQPACKName(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if c >= 'A' && c <= 'Z' {
			return false
		}
		if c == ':' && i == 0 {
			if len(name) == 1 {
				return false
			}
			continue
		}
		if !isQPACKToken(c) {
			return false
		}
	}
	return true
}

func isQPACKToken(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= '0' && c <= '9' ||
		c == '!' || c == '#' || c == '$' || c == '%' || c == '&' || c == '\'' ||
		c == '*' || c == '+' || c == '-' || c == '.' || c == '^' || c == '_' ||
		c == '`' || c == '|' || c == '~'
}

func sensitiveQPACKField(name string) bool {
	return name == "authorization" || name == "cookie" || name == "set-cookie" || name == "proxy-authorization"
}

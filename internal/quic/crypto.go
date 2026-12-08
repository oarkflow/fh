package quic

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"hash"
	"time"

	"golang.org/x/crypto/chacha20"
	"golang.org/x/crypto/chacha20poly1305"
)

var ErrUnsupportedCipherSuite = errors.New("quic: unsupported TLS cipher suite")
var ErrPacketProtection = errors.New("quic: packet protection failure")

type CipherSuite uint16

const (
	TLSAES128GCM_SHA256        CipherSuite = 0x1301
	TLSAES256GCM_SHA384        CipherSuite = 0x1302
	TLSChaCha20Poly1305_SHA256 CipherSuite = 0x1303
)

type PacketKey struct {
	aead    cipher.AEAD
	hp      func([]byte) ([5]byte, error)
	iv      []byte
	version uint32
	suite   CipherSuite
	secret  []byte
}

// InitialKeys derives both endpoint Initial packet keys from the destination
// connection ID. Initial packets are integrity protected, not confidential;
// they must not carry application data or credentials.
func InitialKeys(version uint32, destinationConnectionID []byte) (client, server *PacketKey, err error) {
	if len(destinationConnectionID) > MaxConnectionIDLength {
		return nil, nil, ErrMalformedPacket
	}
	var salt []byte
	switch version {
	case Version1:
		salt = []byte{0x38, 0x76, 0x2c, 0xf7, 0xf5, 0x59, 0x34, 0xb3, 0x4d, 0x17, 0x9a, 0xe6, 0xa4, 0xc8, 0x0c, 0xad, 0xcc, 0xbb, 0x7f, 0x0a}
	case Version2:
		salt = []byte{0x0d, 0xed, 0xe3, 0xde, 0xf7, 0x00, 0xa6, 0xdb, 0x81, 0x93, 0x81, 0xbe, 0x6e, 0x26, 0x9d, 0xcb, 0xf9, 0xbd, 0x2e, 0xd9}
	default:
		return nil, nil, ErrUnsupportedVersion
	}
	initial := hkdfExtract(sha256.New, salt, destinationConnectionID)
	clientSecret := hkdfExpandLabel(sha256.New, initial, "client in", nil, 32)
	serverSecret := hkdfExpandLabel(sha256.New, initial, "server in", nil, 32)
	client, err = newPacketKey(TLSAES128GCM_SHA256, clientSecret, version)
	if err != nil {
		return nil, nil, err
	}
	server, err = newPacketKey(TLSAES128GCM_SHA256, serverSecret, version)
	return client, server, err
}

// NewPacketKey derives QUIC packet protection keys from a TLS traffic secret
// emitted by crypto/tls.
func NewPacketKey(suite CipherSuite, trafficSecret []byte, version uint32) (*PacketKey, error) {
	if version != Version1 && version != Version2 {
		return nil, ErrUnsupportedVersion
	}
	return newPacketKey(suite, trafficSecret, version)
}

func newPacketKey(suite CipherSuite, secret []byte, version uint32) (*PacketKey, error) {
	newHash := sha256.New
	keyLen := 16
	keyLabel, ivLabel, hpLabel := "quic key", "quic iv", "quic hp"
	if version == Version2 {
		keyLabel, ivLabel, hpLabel = "quicv2 key", "quicv2 iv", "quicv2 hp"
	}
	switch suite {
	case TLSAES128GCM_SHA256:
		if len(secret) != sha256.Size {
			return nil, ErrPacketProtection
		}
	case TLSAES256GCM_SHA384:
		newHash = sha512.New384
		keyLen = 32
		if len(secret) != sha512.Size384 {
			return nil, ErrPacketProtection
		}
	case TLSChaCha20Poly1305_SHA256:
		keyLen = chacha20poly1305.KeySize
		if len(secret) != sha256.Size {
			return nil, ErrPacketProtection
		}
	default:
		return nil, ErrUnsupportedCipherSuite
	}
	keyBytes := hkdfExpandLabel(newHash, secret, keyLabel, nil, keyLen)
	iv := hkdfExpandLabel(newHash, secret, ivLabel, nil, 12)
	hpBytes := hkdfExpandLabel(newHash, secret, hpLabel, nil, keyLen)
	var aead cipher.AEAD
	var headerProtection func([]byte) ([5]byte, error)
	var err error
	if suite == TLSChaCha20Poly1305_SHA256 {
		aead, err = chacha20poly1305.New(keyBytes)
		if err != nil {
			return nil, err
		}
		hpKey := append([]byte(nil), hpBytes...)
		headerProtection = func(sample []byte) ([5]byte, error) {
			var mask [5]byte
			if len(sample) < 16 {
				return mask, ErrMalformedPacket
			}
			stream, e := chacha20.NewUnauthenticatedCipher(hpKey, sample[4:16])
			if e != nil {
				return mask, e
			}
			stream.SetCounter(binary.LittleEndian.Uint32(sample[:4]))
			var block [5]byte
			stream.XORKeyStream(block[:], block[:])
			copy(mask[:], block[:])
			return mask, nil
		}
	} else {
		block, e := aes.NewCipher(keyBytes)
		if e != nil {
			return nil, e
		}
		aead, err = cipher.NewGCM(block)
		if err != nil {
			return nil, err
		}
		hpBlock, e := aes.NewCipher(hpBytes)
		if e != nil {
			return nil, e
		}
		headerProtection = func(sample []byte) ([5]byte, error) {
			var mask [5]byte
			if len(sample) < aes.BlockSize {
				return mask, ErrMalformedPacket
			}
			var full [aes.BlockSize]byte
			hpBlock.Encrypt(full[:], sample[:aes.BlockSize])
			copy(mask[:], full[:5])
			return mask, nil
		}
	}
	return &PacketKey{
		aead:    aead,
		hp:      headerProtection,
		iv:      iv,
		version: version,
		suite:   suite,
		secret:  append([]byte(nil), secret...),
	}, nil
}

// NextKey derives the next 1-RTT traffic key per RFC 9001 §6.
func (k *PacketKey) NextKey() (*PacketKey, error) {
	if k == nil || len(k.secret) == 0 {
		return nil, ErrPacketProtection
	}
	newHash := sha256.New
	if k.suite == TLSAES256GCM_SHA384 {
		newHash = sha512.New384
	}
	label := "quic ku"
	if k.version == Version2 {
		label = "quicv2 ku"
	}
	nextSecret := hkdfExpandLabel(newHash, k.secret, label, nil, len(k.secret))
	return newPacketKey(k.suite, nextSecret, k.version)
}

// StatelessResetToken derives a deterministic 16-byte stateless reset token
// for cid using the server's secret key.
func StatelessResetToken(secret, cid []byte) ([]byte, error) {
	if len(secret) < 16 || len(cid) == 0 || len(cid) > MaxConnectionIDLength {
		return nil, ErrMalformedPacket
	}
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write([]byte("quic-stateless-reset"))
	_, _ = mac.Write(cid)
	sum := mac.Sum(nil)
	return append([]byte(nil), sum[:16]...), nil
}

// IsStatelessReset checks whether datagram is a short-header packet ending
// with expectedToken (RFC 9000 §10.3).
func IsStatelessReset(datagram, expectedToken []byte) bool {
	if len(expectedToken) != 16 || len(datagram) < 21 || datagram[0]&0xc0 != 0x40 {
		return false
	}
	return subtle.ConstantTimeCompare(datagram[len(datagram)-16:], expectedToken) == 1
}

// AppendStatelessReset appends a valid RFC 9000 §10.3 stateless reset packet
// of minLen bytes (at least 21 bytes) ending with token.
func AppendStatelessReset(dst, token []byte, minLen int) ([]byte, error) {
	if len(token) != 16 {
		return dst, ErrMalformedPacket
	}
	if minLen < 21 {
		minLen = 21
	}
	padLen := minLen - 16
	buf := make([]byte, padLen)
	if _, err := rand.Read(buf); err != nil {
		return dst, err
	}
	buf[0] = (buf[0] & 0x3f) | 0x40 // Short header, fixed bit 1.
	dst = append(dst, buf...)
	dst = append(dst, token...)
	return dst, nil
}

// SealRetryToken creates an authenticated, encrypted Retry address-validation
// token binding the client IP, original DCID, Retry SCID, and issuance time.
func SealRetryToken(secret []byte, clientIP, originalDCID, retrySCID []byte, now time.Time) ([]byte, error) {
	if len(secret) != 16 && len(secret) != 32 {
		return nil, ErrPacketProtection
	}
	if len(originalDCID) > MaxConnectionIDLength || len(retrySCID) > MaxConnectionIDLength {
		return nil, ErrMalformedPacket
	}
	block, err := aes.NewCipher(secret)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	plain := make([]byte, 0, 8+1+len(originalDCID)+1+len(retrySCID))
	plain = binary.BigEndian.AppendUint64(plain, uint64(now.UnixNano()))
	plain = append(plain, byte(len(originalDCID)))
	plain = append(plain, originalDCID...)
	plain = append(plain, byte(len(retrySCID)))
	plain = append(plain, retrySCID...)
	sealed := aead.Seal(nonce, nonce, plain, clientIP)
	return sealed, nil
}

// OpenRetryToken decrypts and validates a Retry token against clientIP,
// retryDCID (which must match the Retry SCID), and maxAge. It returns the
// original destination connection ID on success.
func OpenRetryToken(secret, token, clientIP, retryDCID []byte, now time.Time, maxAge time.Duration) ([]byte, error) {
	if len(secret) != 16 && len(secret) != 32 {
		return nil, ErrPacketProtection
	}
	block, err := aes.NewCipher(secret)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	ns := aead.NonceSize()
	if len(token) < ns+aead.Overhead()+10 {
		return nil, ErrPacketProtection
	}
	plain, err := aead.Open(nil, token[:ns], token[ns:], clientIP)
	if err != nil {
		return nil, ErrPacketProtection
	}
	if len(plain) < 10 {
		return nil, ErrMalformedPacket
	}
	issued := time.Unix(0, int64(binary.BigEndian.Uint64(plain[:8])))
	if maxAge > 0 && (now.Sub(issued) > maxAge || issued.Sub(now) > time.Minute) {
		return nil, ErrPacketProtection
	}
	p := 8
	origLen := int(plain[p])
	p++
	if origLen > MaxConnectionIDLength || p+origLen >= len(plain) {
		return nil, ErrMalformedPacket
	}
	origDCID := append([]byte(nil), plain[p:p+origLen]...)
	p += origLen
	retryLen := int(plain[p])
	p++
	if retryLen > MaxConnectionIDLength || p+retryLen != len(plain) {
		return nil, ErrMalformedPacket
	}
	if subtle.ConstantTimeCompare(plain[p:p+retryLen], retryDCID) != 1 {
		return nil, ErrPacketProtection
	}
	return origDCID, nil
}

// Seal appends a protected packet payload to headerAndPacketNumber and then
// applies QUIC header protection. headerAndPacketNumber must contain the full
// unprotected header, including the encoded packet number.
func (k *PacketKey) Seal(headerAndPacketNumber []byte, packetNumberOffset int, packetNumber uint64, plaintext []byte) ([]byte, error) {
	if packetNumberOffset < 0 || packetNumberOffset >= len(headerAndPacketNumber) || len(headerAndPacketNumber)-packetNumberOffset < 1 || len(headerAndPacketNumber)-packetNumberOffset > 4 || packetNumber > MaxVarint {
		return nil, ErrMalformedPacket
	}
	if len(headerAndPacketNumber)-packetNumberOffset != int(headerAndPacketNumber[0]&0x03)+1 {
		return nil, ErrMalformedPacket
	}
	packet := make([]byte, len(headerAndPacketNumber), len(headerAndPacketNumber)+len(plaintext)+k.aead.Overhead())
	copy(packet, headerAndPacketNumber)
	nonce := k.nonce(packetNumber)
	packet = k.aead.Seal(packet, nonce[:], plaintext, packet)
	if err := k.applyHeaderProtection(packet, packetNumberOffset, true); err != nil {
		return nil, err
	}
	return packet, nil
}

// Open removes packet protection and returns plaintext plus the reconstructed
// packet number. largestPacketNumber is ignored when hasLargest is false.
func (k *PacketKey) Open(packet []byte, packetNumberOffset int, largestPacketNumber uint64, hasLargest bool) (header []byte, packetNumber uint64, plaintext []byte, err error) {
	if packetNumberOffset < 0 || len(packet)-packetNumberOffset < 4+16 {
		return nil, 0, nil, ErrMalformedPacket
	}
	copyPacket := append([]byte(nil), packet...)
	if err := k.applyHeaderProtection(copyPacket, packetNumberOffset, false); err != nil {
		return nil, 0, nil, err
	}
	first := copyPacket[0]
	pnLen := int(first&0x03) + 1
	if len(copyPacket)-packetNumberOffset < pnLen+k.aead.Overhead() {
		return nil, 0, nil, ErrMalformedPacket
	}
	truncated := uint64(0)
	for _, b := range copyPacket[packetNumberOffset : packetNumberOffset+pnLen] {
		truncated = (truncated << 8) | uint64(b)
	}
	packetNumber = truncated
	if hasLargest {
		packetNumber = reconstructPacketNumber(largestPacketNumber, truncated, pnLen)
	}
	headLen := packetNumberOffset + pnLen
	nonce := k.nonce(packetNumber)
	plaintext, err = k.aead.Open(nil, nonce[:], copyPacket[headLen:], copyPacket[:headLen])
	if err != nil {
		return nil, 0, nil, ErrPacketProtection
	}
	return copyPacket[:headLen], packetNumber, plaintext, nil
}

func (k *PacketKey) applyHeaderProtection(packet []byte, packetNumberOffset int, protect bool) error {
	const sampleSize = 16
	sampleOffset := packetNumberOffset + 4
	if sampleOffset < 0 || len(packet)-sampleOffset < sampleSize {
		return ErrMalformedPacket
	}
	mask, err := k.hp(packet[sampleOffset : sampleOffset+sampleSize])
	if err != nil {
		return err
	}
	if protect {
		pnLen := int(packet[0]&0x03) + 1
		if len(packet)-packetNumberOffset < pnLen {
			return ErrMalformedPacket
		}
		if packet[0]&0x80 != 0 {
			packet[0] ^= mask[0] & 0x0f
		} else {
			packet[0] ^= mask[0] & 0x1f
		}
		for i := 0; i < pnLen; i++ {
			packet[packetNumberOffset+i] ^= mask[i+1]
		}
	} else {
		if packet[0]&0x80 != 0 {
			packet[0] ^= mask[0] & 0x0f
		} else {
			packet[0] ^= mask[0] & 0x1f
		}
		pnLen := int(packet[0]&0x03) + 1
		if len(packet)-packetNumberOffset < pnLen {
			return ErrMalformedPacket
		}
		for i := 0; i < pnLen; i++ {
			packet[packetNumberOffset+i] ^= mask[i+1]
		}
	}
	return nil
}

func (k *PacketKey) nonce(packetNumber uint64) [12]byte {
	var nonce [12]byte
	copy(nonce[:], k.iv)
	for i := 0; i < 8; i++ {
		nonce[len(nonce)-1-i] ^= byte(packetNumber >> (8 * i))
	}
	return nonce
}

func reconstructPacketNumber(largest, truncated uint64, pnLen int) uint64 {
	window := uint64(1) << (uint(pnLen) * 8)
	half := window / 2
	mask := window - 1
	expected := largest + 1
	packetNumber := (expected & ^mask) | truncated
	if packetNumber+half <= expected && packetNumber <= MaxVarint-window {
		packetNumber += window
	} else if packetNumber > expected+half && packetNumber >= window {
		packetNumber -= window
	}
	return packetNumber
}

func hkdfExtract(newHash func() hash.Hash, salt, input []byte) []byte {
	if salt == nil {
		salt = make([]byte, newHash().Size())
	}
	h := hmac.New(newHash, salt)
	_, _ = h.Write(input)
	return h.Sum(nil)
}

func hkdfExpandLabel(newHash func() hash.Hash, secret []byte, label string, context []byte, length int) []byte {
	fullLabel := "tls13 " + label
	info := make([]byte, 0, 2+1+len(fullLabel)+1+len(context))
	info = append(info, byte(length>>8), byte(length), byte(len(fullLabel)))
	info = append(info, fullLabel...)
	info = append(info, byte(len(context)))
	info = append(info, context...)
	return hkdfExpand(newHash, secret, info, length)
}

func hkdfExpand(newHash func() hash.Hash, secret, info []byte, length int) []byte {
	hashSize := newHash().Size()
	if length < 0 || length > 255*hashSize {
		return nil
	}
	output := make([]byte, 0, length)
	var previous []byte
	for counter := byte(1); len(output) < length; counter++ {
		h := hmac.New(newHash, secret)
		_, _ = h.Write(previous)
		_, _ = h.Write(info)
		_, _ = h.Write([]byte{counter})
		previous = h.Sum(nil)
		remaining := length - len(output)
		if remaining > len(previous) {
			remaining = len(previous)
		}
		output = append(output, previous[:remaining]...)
	}
	return output
}

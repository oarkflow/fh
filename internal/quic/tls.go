package quic

import (
	"context"
	"crypto/tls"
	"errors"
)

type TLSActionKind uint8

const (
	TLSWriteCrypto TLSActionKind = iota + 1
	TLSReadKey
	TLSWriteKey
	TLSPeerTransportParameters
	TLSHandshakeComplete
)

type TLSAction struct {
	Kind           TLSActionKind
	Level          tls.QUICEncryptionLevel
	Offset         uint64
	Data           []byte
	Key            *PacketKey
	PeerParameters []byte
	State          tls.ConnectionState
}

// TLSHandshake adapts Go's standard-library QUIC TLS event API to QUIC CRYPTO
// streams. Packet parsing, loss recovery, flow control, and HTTP/3 remain fh's
// implementation; this type delegates only the TLS 1.3 handshake and crypto.
type TLSHandshake struct {
	conn        *tls.QUICConn
	version     uint32
	isClient    bool
	sendOffsets [4]uint64
	recvStreams [4]*CryptoStream
	started     bool
	done        bool
}

func NewServerTLSHandshake(config *tls.Config, version uint32, transportParameters []byte) (*TLSHandshake, error) {
	if config == nil {
		return nil, errors.New("quic: nil TLS config")
	}
	if version != Version1 && version != Version2 {
		return nil, ErrUnsupportedVersion
	}
	if len(transportParameters) == 0 {
		return nil, errors.New("quic: server transport parameters are required")
	}
	cfg := config.Clone()
	if cfg.MinVersion == 0 {
		cfg.MinVersion = tls.VersionTLS13
	}
	if cfg.MinVersion < tls.VersionTLS13 || (cfg.MaxVersion != 0 && cfg.MaxVersion < tls.VersionTLS13) {
		return nil, errors.New("quic: TLS 1.3 is required")
	}
	cfg.NextProtos = []string{"h3"}
	if getConfig := cfg.GetConfigForClient; getConfig != nil {
		cfg.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			selected, err := getConfig(hello)
			if err != nil || selected == nil {
				return selected, err
			}
			selected = selected.Clone()
			if selected.MinVersion == 0 {
				selected.MinVersion = tls.VersionTLS13
			}
			if selected.MinVersion < tls.VersionTLS13 || (selected.MaxVersion != 0 && selected.MaxVersion < tls.VersionTLS13) {
				return nil, errors.New("quic: TLS 1.3 is required")
			}
			selected.NextProtos = []string{"h3"}
			return selected, nil
		}
	}
	q := tls.QUICServer(&tls.QUICConfig{TLSConfig: cfg})
	q.SetTransportParameters(append([]byte(nil), transportParameters...))
	return &TLSHandshake{conn: q, version: version}, nil
}

// NewClientTLSHandshake creates a client-side QUIC TLS 1.3 handshake adapter.
func NewClientTLSHandshake(config *tls.Config, version uint32, transportParameters []byte) (*TLSHandshake, error) {
	if config == nil {
		return nil, errors.New("quic: nil TLS config")
	}
	if version != Version1 && version != Version2 {
		return nil, ErrUnsupportedVersion
	}
	if len(transportParameters) == 0 {
		return nil, errors.New("quic: client transport parameters are required")
	}
	cfg := config.Clone()
	if cfg.MinVersion == 0 {
		cfg.MinVersion = tls.VersionTLS13
	}
	if cfg.MinVersion < tls.VersionTLS13 || (cfg.MaxVersion != 0 && cfg.MaxVersion < tls.VersionTLS13) {
		return nil, errors.New("quic: TLS 1.3 is required")
	}
	if len(cfg.NextProtos) == 0 {
		cfg.NextProtos = []string{"h3"}
	}
	q := tls.QUICClient(&tls.QUICConfig{TLSConfig: cfg})
	q.SetTransportParameters(append([]byte(nil), transportParameters...))
	return &TLSHandshake{conn: q, version: version, isClient: true}, nil
}

func (h *TLSHandshake) Start(ctx context.Context) ([]TLSAction, error) {
	if h == nil || h.conn == nil || h.started {
		return nil, errors.New("quic: invalid TLS handshake state")
	}
	h.started = true
	if err := h.conn.Start(ctx); err != nil {
		return nil, err
	}
	return h.collect()
}

// HandleCrypto inserts one CRYPTO frame. TLS receives data only after all
// preceding offsets have arrived, while duplicate bytes are checked for
// consistency by the reassembler.
func (h *TLSHandshake) HandleCrypto(level tls.QUICEncryptionLevel, offset uint64, data []byte) ([]TLSAction, error) {
	if h == nil || h.conn == nil || !h.started {
		return nil, errors.New("quic: invalid TLS handshake state")
	}
	if h.done {
		return nil, nil
	}
	idx := int(level)
	if idx < 0 || idx >= len(h.recvStreams) {
		return nil, errors.New("quic: invalid TLS encryption level")
	}
	if h.recvStreams[idx] == nil {
		h.recvStreams[idx] = NewCryptoStream(DefaultMaxCryptoStreamBytes)
	}
	ready, err := h.recvStreams[idx].Insert(offset, data)
	if err != nil {
		return nil, err
	}
	if len(ready) == 0 {
		return nil, nil
	}
	if err := h.conn.HandleData(level, ready); err != nil {
		return nil, err
	}
	return h.collect()
}

func (h *TLSHandshake) collect() ([]TLSAction, error) {
	actions := make([]TLSAction, 0, 4)
	for {
		event := h.conn.NextEvent()
		switch event.Kind {
		case tls.QUICNoEvent:
			return actions, nil
		case tls.QUICSetReadSecret, tls.QUICSetWriteSecret:
			key, err := NewPacketKey(CipherSuite(event.Suite), append([]byte(nil), event.Data...), h.version)
			if err != nil {
				return nil, err
			}
			kind := TLSReadKey
			if event.Kind == tls.QUICSetWriteSecret {
				kind = TLSWriteKey
			}
			actions = append(actions, TLSAction{Kind: kind, Level: event.Level, Key: key})
		case tls.QUICWriteData:
			idx := int(event.Level)
			if idx < 0 || idx >= len(h.sendOffsets) {
				return nil, errors.New("quic: invalid TLS encryption level")
			}
			data := append([]byte(nil), event.Data...)
			actions = append(actions, TLSAction{Kind: TLSWriteCrypto, Level: event.Level, Offset: h.sendOffsets[idx], Data: data})
			h.sendOffsets[idx] += uint64(len(data))
		case tls.QUICTransportParameters:
			actions = append(actions, TLSAction{Kind: TLSPeerTransportParameters, PeerParameters: append([]byte(nil), event.Data...)})
		case tls.QUICResumeSession:
			// 0-RTT is disabled until the transport implements replay-safe early
			// data handling and anti-replay policy.
			if event.SessionState != nil {
				event.SessionState.EarlyData = false
			}
		case tls.QUICHandshakeDone:
			state := h.conn.ConnectionState()
			if state.NegotiatedProtocol != "h3" {
				return nil, errors.New("quic: TLS ALPN did not negotiate h3")
			}
			h.done = true
			actions = append(actions, TLSAction{Kind: TLSHandshakeComplete, State: state})
		case tls.QUICErrorEvent:
			if event.Err != nil {
				return nil, event.Err
			}
			return nil, errors.New("quic: TLS handshake failed")
		case tls.QUICTransportParametersRequired:
			return nil, errors.New("quic: TLS requested transport parameters after handshake start")
		default:
			return nil, errors.New("quic: unsupported TLS event")
		}
	}
}

func (h *TLSHandshake) Close() error {
	if h == nil || h.conn == nil {
		return nil
	}
	return h.conn.Close()
}

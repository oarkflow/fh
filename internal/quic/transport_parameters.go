package quic

import (
	"bytes"
	"errors"
	"sort"
)

const (
	TPOriginalDestinationConnectionID uint64 = 0x00
	TPMaxIdleTimeout                  uint64 = 0x01
	TPStatelessResetToken             uint64 = 0x02
	TPMaxUDPPayloadSize               uint64 = 0x03
	TPInitialMaxData                  uint64 = 0x04
	TPInitialMaxStreamDataBidiLocal   uint64 = 0x05
	TPInitialMaxStreamDataBidiRemote  uint64 = 0x06
	TPInitialMaxStreamDataUni         uint64 = 0x07
	TPInitialMaxStreamsBidi           uint64 = 0x08
	TPInitialMaxStreamsUni            uint64 = 0x09
	TPAckDelayExponent                uint64 = 0x0a
	TPMaxAckDelay                     uint64 = 0x0b
	TPDisableActiveMigration          uint64 = 0x0c
	TPPreferredAddress                uint64 = 0x0d
	TPActiveConnectionIDLimit         uint64 = 0x0e
	TPInitialSourceConnectionID       uint64 = 0x0f
	TPRetrySourceConnectionID         uint64 = 0x10
	TPMaxDatagramFrameSize            uint64 = 0x20
)

var (
	ErrTransportParameter          = errors.New("quic: invalid transport parameter")
	ErrDuplicateTransportParameter = errors.New("quic: duplicate transport parameter")
	ErrMissingTransportParameter   = errors.New("quic: missing required transport parameter")
)

type TransportParameters struct {
	OriginalDestinationConnectionID []byte
	MaxIdleTimeout                  uint64
	StatelessResetToken             []byte
	MaxUDPPayloadSize               uint64
	InitialMaxData                  uint64
	InitialMaxStreamDataBidiLocal   uint64
	InitialMaxStreamDataBidiRemote  uint64
	InitialMaxStreamDataUni         uint64
	InitialMaxStreamsBidi           uint64
	InitialMaxStreamsUni            uint64
	AckDelayExponent                uint64
	// AckDelayExponentSet preserves an explicitly encoded zero value.
	AckDelayExponentSet             bool
	MaxAckDelay                     uint64
	// MaxAckDelaySet preserves an explicitly encoded zero value.
	MaxAckDelaySet                  bool
	DisableActiveMigration          bool
	PreferredAddress                []byte
	ActiveConnectionIDLimit         uint64
	InitialSourceConnectionID       []byte
	RetrySourceConnectionID         []byte
	MaxDatagramFrameSize            uint64
	Other                           map[uint64][]byte
}

func DefaultServerTransportParameters() TransportParameters {
	return TransportParameters{
		MaxUDPPayloadSize:              1200,
		InitialMaxData:                 1 << 20,
		InitialMaxStreamDataBidiLocal:  256 << 10,
		InitialMaxStreamDataBidiRemote: 256 << 10,
		InitialMaxStreamDataUni:        256 << 10,
		InitialMaxStreamsBidi:          128,
		InitialMaxStreamsUni:           8,
		AckDelayExponent:               3,
		MaxAckDelay:                    25,
		DisableActiveMigration:         true,
		ActiveConnectionIDLimit:        2,
	}
}

func AppendTransportParameters(p TransportParameters) ([]byte, error) {
	if p.MaxUDPPayloadSize != 0 && (p.MaxUDPPayloadSize < 1200 || p.MaxUDPPayloadSize > 65527) {
		return nil, ErrTransportParameter
	}
	if p.InitialMaxStreamsBidi > 1<<60 || p.InitialMaxStreamsUni > 1<<60 || p.AckDelayExponent > 20 || p.MaxAckDelay >= 1<<14 || p.ActiveConnectionIDLimit != 0 && p.ActiveConnectionIDLimit < 2 {
		return nil, ErrTransportParameter
	}
	if p.PreferredAddress != nil && !validPreferredAddress(p.PreferredAddress) {
		return nil, ErrTransportParameter
	}
	values := make(map[uint64][]byte, 18+len(p.Other))
	addScalar := func(id, value uint64) error {
		b, err := AppendVarint(nil, value)
		if err == nil {
			values[id] = b
		}
		return err
	}
	if p.OriginalDestinationConnectionID != nil {
		values[TPOriginalDestinationConnectionID] = append([]byte(nil), p.OriginalDestinationConnectionID...)
	}
	if p.MaxIdleTimeout != 0 {
		if err := addScalar(TPMaxIdleTimeout, p.MaxIdleTimeout); err != nil {
			return nil, err
		}
	}
	if p.StatelessResetToken != nil {
		values[TPStatelessResetToken] = append([]byte(nil), p.StatelessResetToken...)
	}
	if p.MaxUDPPayloadSize != 0 {
		if err := addScalar(TPMaxUDPPayloadSize, p.MaxUDPPayloadSize); err != nil {
			return nil, err
		}
	}
	if p.InitialMaxData != 0 {
		if err := addScalar(TPInitialMaxData, p.InitialMaxData); err != nil {
			return nil, err
		}
	}
	if p.InitialMaxStreamDataBidiLocal != 0 {
		if err := addScalar(TPInitialMaxStreamDataBidiLocal, p.InitialMaxStreamDataBidiLocal); err != nil {
			return nil, err
		}
	}
	if p.InitialMaxStreamDataBidiRemote != 0 {
		if err := addScalar(TPInitialMaxStreamDataBidiRemote, p.InitialMaxStreamDataBidiRemote); err != nil {
			return nil, err
		}
	}
	if p.InitialMaxStreamDataUni != 0 {
		if err := addScalar(TPInitialMaxStreamDataUni, p.InitialMaxStreamDataUni); err != nil {
			return nil, err
		}
	}
	if p.InitialMaxStreamsBidi != 0 {
		if err := addScalar(TPInitialMaxStreamsBidi, p.InitialMaxStreamsBidi); err != nil {
			return nil, err
		}
	}
	if p.InitialMaxStreamsUni != 0 {
		if err := addScalar(TPInitialMaxStreamsUni, p.InitialMaxStreamsUni); err != nil {
			return nil, err
		}
	}
	if p.AckDelayExponent != 0 || p.AckDelayExponentSet {
		if err := addScalar(TPAckDelayExponent, p.AckDelayExponent); err != nil {
			return nil, err
		}
	}
	if p.MaxAckDelay != 0 || p.MaxAckDelaySet {
		if err := addScalar(TPMaxAckDelay, p.MaxAckDelay); err != nil {
			return nil, err
		}
	}
	if p.DisableActiveMigration {
		values[TPDisableActiveMigration] = nil
	}
	if p.PreferredAddress != nil {
		values[TPPreferredAddress] = append([]byte(nil), p.PreferredAddress...)
	}
	if p.ActiveConnectionIDLimit != 0 {
		if err := addScalar(TPActiveConnectionIDLimit, p.ActiveConnectionIDLimit); err != nil {
			return nil, err
		}
	}
	if p.InitialSourceConnectionID != nil {
		values[TPInitialSourceConnectionID] = append([]byte(nil), p.InitialSourceConnectionID...)
	}
	if p.RetrySourceConnectionID != nil {
		values[TPRetrySourceConnectionID] = append([]byte(nil), p.RetrySourceConnectionID...)
	}
	if p.MaxDatagramFrameSize != 0 {
		if err := addScalar(TPMaxDatagramFrameSize, p.MaxDatagramFrameSize); err != nil {
			return nil, err
		}
	}
	for id, value := range p.Other {
		if isKnownTransportParameter(id) {
			return nil, ErrDuplicateTransportParameter
		}
		values[id] = append([]byte(nil), value...)
	}
	ids := make([]uint64, 0, len(values))
	for id, value := range values {
		if len(value) > 0 && (id == TPOriginalDestinationConnectionID || id == TPInitialSourceConnectionID || id == TPRetrySourceConnectionID) && len(value) > MaxConnectionIDLength {
			return nil, ErrTransportParameter
		}
		if id == TPStatelessResetToken && len(value) != 16 {
			return nil, ErrTransportParameter
		}
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	out := make([]byte, 0, len(ids)*5)
	for _, id := range ids {
		var err error
		out, err = AppendVarint(out, id)
		if err != nil {
			return nil, err
		}
		out, err = AppendVarint(out, uint64(len(values[id])))
		if err != nil {
			return nil, err
		}
		out = append(out, values[id]...)
	}
	return out, nil
}

func ParseTransportParameters(data []byte) (TransportParameters, error) {
	p := TransportParameters{Other: make(map[uint64][]byte)}
	seen := make(map[uint64]struct{}, 16)
	for len(data) > 0 {
		id, rest, err := ReadVarint(data)
		if err != nil {
			return TransportParameters{}, ErrTransportParameter
		}
		length, value, err := ReadVarint(rest)
		if err != nil || length > uint64(len(value)) {
			return TransportParameters{}, ErrTransportParameter
		}
		n := int(length)
		value, data = value[:n], value[n:]
		if _, ok := seen[id]; ok {
			return TransportParameters{}, ErrDuplicateTransportParameter
		}
		seen[id] = struct{}{}
		readScalar := func(dst *uint64) bool {
			v, tail, e := ReadVarint(value)
			if e != nil || len(tail) != 0 {
				return false
			}
			*dst = v
			return true
		}
		switch id {
		case TPOriginalDestinationConnectionID:
			if len(value) > MaxConnectionIDLength {
				return TransportParameters{}, ErrTransportParameter
			}
			p.OriginalDestinationConnectionID = append([]byte{}, value...)
		case TPMaxIdleTimeout:
			if !readScalar(&p.MaxIdleTimeout) {
				return TransportParameters{}, ErrTransportParameter
			}
		case TPStatelessResetToken:
			if len(value) != 16 {
				return TransportParameters{}, ErrTransportParameter
			}
			p.StatelessResetToken = append([]byte(nil), value...)
		case TPMaxUDPPayloadSize:
			if !readScalar(&p.MaxUDPPayloadSize) || p.MaxUDPPayloadSize < 1200 || p.MaxUDPPayloadSize > 65527 {
				return TransportParameters{}, ErrTransportParameter
			}
		case TPInitialMaxData:
			if !readScalar(&p.InitialMaxData) {
				return TransportParameters{}, ErrTransportParameter
			}
		case TPInitialMaxStreamDataBidiLocal:
			if !readScalar(&p.InitialMaxStreamDataBidiLocal) {
				return TransportParameters{}, ErrTransportParameter
			}
		case TPInitialMaxStreamDataBidiRemote:
			if !readScalar(&p.InitialMaxStreamDataBidiRemote) {
				return TransportParameters{}, ErrTransportParameter
			}
		case TPInitialMaxStreamDataUni:
			if !readScalar(&p.InitialMaxStreamDataUni) {
				return TransportParameters{}, ErrTransportParameter
			}
		case TPInitialMaxStreamsBidi:
			if !readScalar(&p.InitialMaxStreamsBidi) || p.InitialMaxStreamsBidi > 1<<60 {
				return TransportParameters{}, ErrTransportParameter
			}
		case TPInitialMaxStreamsUni:
			if !readScalar(&p.InitialMaxStreamsUni) || p.InitialMaxStreamsUni > 1<<60 {
				return TransportParameters{}, ErrTransportParameter
			}
		case TPAckDelayExponent:
			if !readScalar(&p.AckDelayExponent) || p.AckDelayExponent > 20 {
				return TransportParameters{}, ErrTransportParameter
			}
			p.AckDelayExponentSet = true
		case TPMaxAckDelay:
			if !readScalar(&p.MaxAckDelay) || p.MaxAckDelay >= 1<<14 {
				return TransportParameters{}, ErrTransportParameter
			}
			p.MaxAckDelaySet = true
		case TPDisableActiveMigration:
			if len(value) != 0 {
				return TransportParameters{}, ErrTransportParameter
			}
			p.DisableActiveMigration = true
		case TPPreferredAddress:
			if !validPreferredAddress(value) {
				return TransportParameters{}, ErrTransportParameter
			}
			p.PreferredAddress = append([]byte(nil), value...)
		case TPActiveConnectionIDLimit:
			if !readScalar(&p.ActiveConnectionIDLimit) || p.ActiveConnectionIDLimit < 2 {
				return TransportParameters{}, ErrTransportParameter
			}
		case TPInitialSourceConnectionID:
			if len(value) > MaxConnectionIDLength {
				return TransportParameters{}, ErrTransportParameter
			}
			p.InitialSourceConnectionID = append([]byte{}, value...)
		case TPRetrySourceConnectionID:
			if len(value) > MaxConnectionIDLength {
				return TransportParameters{}, ErrTransportParameter
			}
			p.RetrySourceConnectionID = append([]byte{}, value...)
		case TPMaxDatagramFrameSize:
			if !readScalar(&p.MaxDatagramFrameSize) {
				return TransportParameters{}, ErrTransportParameter
			}
		default:
			p.Other[id] = append([]byte(nil), value...)
		}
	}
	if _, ok := seen[TPInitialSourceConnectionID]; !ok {
		return TransportParameters{}, ErrMissingTransportParameter
	}
	if p.MaxUDPPayloadSize == 0 {
		p.MaxUDPPayloadSize = 65527
	}
	if _, ok := seen[TPAckDelayExponent]; !ok {
		p.AckDelayExponent = 3
	}
	if _, ok := seen[TPMaxAckDelay]; !ok {
		p.MaxAckDelay = 25
	}
	if p.ActiveConnectionIDLimit == 0 {
		p.ActiveConnectionIDLimit = 2
	}
	return p, nil
}

func (p TransportParameters) ValidateServer(originalDestinationCID, retrySourceCID, initialSourceCID []byte) error {
	if p.InitialSourceConnectionID == nil {
		return ErrMissingTransportParameter
	}
	if !bytes.Equal(p.InitialSourceConnectionID, initialSourceCID) {
		return ErrTransportParameter
	}
	if !bytes.Equal(p.OriginalDestinationConnectionID, originalDestinationCID) {
		return ErrTransportParameter
	}
	if retrySourceCID == nil && p.RetrySourceConnectionID != nil ||
		retrySourceCID != nil && !bytes.Equal(p.RetrySourceConnectionID, retrySourceCID) {
		return ErrTransportParameter
	}
	return nil
}

// ValidateClient checks the server-only transport parameters and binds the
// client's initial_source_connection_id to its first Initial packet.
func (p TransportParameters) ValidateClient(initialSourceCID []byte) error {
	if p.InitialSourceConnectionID == nil || !bytes.Equal(p.InitialSourceConnectionID, initialSourceCID) ||
		p.OriginalDestinationConnectionID != nil || p.RetrySourceConnectionID != nil ||
		p.StatelessResetToken != nil || p.PreferredAddress != nil {
		return ErrTransportParameter
	}
	return nil
}

func isKnownTransportParameter(id uint64) bool {
	switch id {
	case TPOriginalDestinationConnectionID, TPMaxIdleTimeout, TPStatelessResetToken,
		TPMaxUDPPayloadSize, TPInitialMaxData, TPInitialMaxStreamDataBidiLocal,
		TPInitialMaxStreamDataBidiRemote, TPInitialMaxStreamDataUni,
		TPInitialMaxStreamsBidi, TPInitialMaxStreamsUni, TPAckDelayExponent,
		TPMaxAckDelay, TPDisableActiveMigration, TPPreferredAddress,
		TPActiveConnectionIDLimit, TPInitialSourceConnectionID,
		TPRetrySourceConnectionID, TPMaxDatagramFrameSize:
		return true
	default:
		return false
	}
}

func validPreferredAddress(value []byte) bool {
	// IPv4 address + port, IPv6 address + port, connection ID length + CID,
	// and stateless reset token.
	if len(value) < 4+2+16+2+1+16 {
		return false
	}
	cidLen := int(value[24])
	return cidLen <= MaxConnectionIDLength && len(value) == 25+cidLen+16
}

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
	AckDelayExponentSet bool
	MaxAckDelay         uint64
	// MaxAckDelaySet preserves an explicitly encoded zero value.
	MaxAckDelaySet            bool
	DisableActiveMigration    bool
	PreferredAddress          []byte
	ActiveConnectionIDLimit   uint64
	InitialSourceConnectionID []byte
	RetrySourceConnectionID   []byte
	MaxDatagramFrameSize      uint64
	Other                     map[uint64][]byte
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
	type parameterValue struct {
		id       uint64
		scalar   uint64
		bytes    []byte
		isScalar bool
	}
	values := make([]parameterValue, 0, 18+len(p.Other))
	addScalar := func(id, value uint64) {
		values = append(values, parameterValue{id: id, scalar: value, isScalar: true})
	}
	if p.OriginalDestinationConnectionID != nil {
		values = append(values, parameterValue{id: TPOriginalDestinationConnectionID, bytes: p.OriginalDestinationConnectionID})
	}
	if p.MaxIdleTimeout != 0 {
		addScalar(TPMaxIdleTimeout, p.MaxIdleTimeout)
	}
	if p.StatelessResetToken != nil {
		values = append(values, parameterValue{id: TPStatelessResetToken, bytes: p.StatelessResetToken})
	}
	if p.MaxUDPPayloadSize != 0 {
		addScalar(TPMaxUDPPayloadSize, p.MaxUDPPayloadSize)
	}
	if p.InitialMaxData != 0 {
		addScalar(TPInitialMaxData, p.InitialMaxData)
	}
	if p.InitialMaxStreamDataBidiLocal != 0 {
		addScalar(TPInitialMaxStreamDataBidiLocal, p.InitialMaxStreamDataBidiLocal)
	}
	if p.InitialMaxStreamDataBidiRemote != 0 {
		addScalar(TPInitialMaxStreamDataBidiRemote, p.InitialMaxStreamDataBidiRemote)
	}
	if p.InitialMaxStreamDataUni != 0 {
		addScalar(TPInitialMaxStreamDataUni, p.InitialMaxStreamDataUni)
	}
	if p.InitialMaxStreamsBidi != 0 {
		addScalar(TPInitialMaxStreamsBidi, p.InitialMaxStreamsBidi)
	}
	if p.InitialMaxStreamsUni != 0 {
		addScalar(TPInitialMaxStreamsUni, p.InitialMaxStreamsUni)
	}
	if p.AckDelayExponent != 0 || p.AckDelayExponentSet {
		addScalar(TPAckDelayExponent, p.AckDelayExponent)
	}
	if p.MaxAckDelay != 0 || p.MaxAckDelaySet {
		addScalar(TPMaxAckDelay, p.MaxAckDelay)
	}
	if p.DisableActiveMigration {
		values = append(values, parameterValue{id: TPDisableActiveMigration})
	}
	if p.PreferredAddress != nil {
		values = append(values, parameterValue{id: TPPreferredAddress, bytes: p.PreferredAddress})
	}
	if p.ActiveConnectionIDLimit != 0 {
		addScalar(TPActiveConnectionIDLimit, p.ActiveConnectionIDLimit)
	}
	if p.InitialSourceConnectionID != nil {
		values = append(values, parameterValue{id: TPInitialSourceConnectionID, bytes: p.InitialSourceConnectionID})
	}
	if p.RetrySourceConnectionID != nil {
		values = append(values, parameterValue{id: TPRetrySourceConnectionID, bytes: p.RetrySourceConnectionID})
	}
	if p.MaxDatagramFrameSize != 0 {
		addScalar(TPMaxDatagramFrameSize, p.MaxDatagramFrameSize)
	}
	for id, value := range p.Other {
		if isKnownTransportParameter(id) {
			return nil, ErrDuplicateTransportParameter
		}
		values = append(values, parameterValue{id: id, bytes: value})
	}
	for _, parameter := range values {
		if !parameter.isScalar && len(parameter.bytes) > MaxConnectionIDLength &&
			(parameter.id == TPOriginalDestinationConnectionID || parameter.id == TPInitialSourceConnectionID || parameter.id == TPRetrySourceConnectionID) {
			return nil, ErrTransportParameter
		}
		if parameter.id == TPStatelessResetToken && len(parameter.bytes) != 16 {
			return nil, ErrTransportParameter
		}
	}
	sort.Slice(values, func(i, j int) bool { return values[i].id < values[j].id })
	out := make([]byte, 0, len(values)*5)
	for _, parameter := range values {
		var err error
		out, err = AppendVarint(out, parameter.id)
		if err != nil {
			return nil, err
		}
		if parameter.isScalar {
			var scalar [8]byte
			encoded, encodeErr := AppendVarint(scalar[:0], parameter.scalar)
			if encodeErr != nil {
				return nil, encodeErr
			}
			out, err = AppendVarint(out, uint64(len(encoded)))
			if err == nil {
				out = append(out, encoded...)
			}
		} else {
			out, err = AppendVarint(out, uint64(len(parameter.bytes)))
			if err == nil {
				out = append(out, parameter.bytes...)
			}
		}
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func ParseTransportParameters(data []byte) (TransportParameters, error) {
	var p TransportParameters
	var seenLow uint64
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
		if id < 64 {
			bit := uint64(1) << id
			if seenLow&bit != 0 {
				return TransportParameters{}, ErrDuplicateTransportParameter
			}
			seenLow |= bit
		} else if _, ok := p.Other[id]; ok {
			return TransportParameters{}, ErrDuplicateTransportParameter
		}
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
			if p.Other == nil {
				p.Other = make(map[uint64][]byte)
			}
			p.Other[id] = append([]byte(nil), value...)
		}
	}
	if seenLow&(uint64(1)<<TPInitialSourceConnectionID) == 0 {
		return TransportParameters{}, ErrMissingTransportParameter
	}
	if p.MaxUDPPayloadSize == 0 {
		p.MaxUDPPayloadSize = 65527
	}
	if seenLow&(uint64(1)<<TPAckDelayExponent) == 0 {
		p.AckDelayExponent = 3
	}
	if seenLow&(uint64(1)<<TPMaxAckDelay) == 0 {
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
	if p.OriginalDestinationConnectionID == nil {
		return ErrMissingTransportParameter
	}
	if !bytes.Equal(p.InitialSourceConnectionID, initialSourceCID) {
		return ErrTransportParameter
	}
	if !bytes.Equal(p.OriginalDestinationConnectionID, originalDestinationCID) {
		return ErrTransportParameter
	}
	if retrySourceCID == nil {
		if p.RetrySourceConnectionID != nil {
			return ErrTransportParameter
		}
	} else if p.RetrySourceConnectionID == nil || !bytes.Equal(p.RetrySourceConnectionID, retrySourceCID) {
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
	// A preferred address must provide a usable connection ID; zero-length
	// connection IDs are not valid in this transport parameter.
	return cidLen > 0 && cidLen <= MaxConnectionIDLength && len(value) == 25+cidLen+16
}

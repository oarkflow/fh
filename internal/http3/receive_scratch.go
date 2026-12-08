package http3

import "github.com/oarkflow/fh/internal/quic"

func reusableDatagramResult(current, previous quic.DatagramResult) quic.DatagramResult {
	current.AuthenticatedPackets = 0
	current.AckElicitingPackets = 0
	current.SkippedWithoutKey = 0
	current.DiscardedPackets = 0
	current.Duplicates = 0
	current.TooOld = 0
	current.AuthenticatedTypes = reusableResultTypes(current.AuthenticatedTypes, previous.AuthenticatedTypes)
	current.Unprotected = reusableResultHeaders(current.Unprotected, previous.Unprotected)
	return current
}

func reusableResultTypes(current, previous []quic.PacketType) []quic.PacketType {
	if cap(current) <= maxReusableDatagramResultItems {
		clear(current[:cap(current)])
		return current[:0]
	}
	clear(current[:cap(current)])
	if cap(previous) <= maxReusableDatagramResultItems {
		clear(previous[:cap(previous)])
		return previous[:0]
	}
	return nil
}

func reusableResultHeaders(current, previous []quic.PacketHeader) []quic.PacketHeader {
	if cap(current) <= maxReusableDatagramResultItems {
		clear(current[:cap(current)])
		return current[:0]
	}
	clear(current[:cap(current)])
	if cap(previous) <= maxReusableDatagramResultItems {
		clear(previous[:cap(previous)])
		return previous[:0]
	}
	return nil
}

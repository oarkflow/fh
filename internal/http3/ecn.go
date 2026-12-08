package http3

import (
	"net"
	"sync"
)

// ECNPacketConn is an optional interface that custom net.PacketConn
// implementations may implement to send and receive IP ECN codepoints.
type ECNPacketConn interface {
	net.PacketConn
	ReadFromECN(p []byte) (n int, addr net.Addr, ecn uint8, err error)
	WriteToECN(p []byte, addr net.Addr, ecn uint8) (n int, writtenECN uint8, err error)
}

// ecnSocket adds per-datagram ECT(0) marking where supported and reads incoming
// IP ECN codepoints when backed by a *net.UDPConn or ECNPacketConn, using
// standard-library socket calls.
type ecnSocket struct {
	raw     net.PacketConn
	epc     ECNPacketConn
	udp     *net.UDPConn
	writeMu sync.Mutex
	oob     []byte
	ipv4ECN []byte
	ipv6ECN []byte
}

func newECNSocket(conn net.PacketConn) *ecnSocket {
	s := &ecnSocket{raw: conn}
	if epc, ok := conn.(ECNPacketConn); ok {
		s.epc = epc
		return s
	}
	uc, ok := conn.(*net.UDPConn)
	if !ok || uc == nil {
		return s
	}
	s.udp = uc
	s.oob = make([]byte, 128)
	s.ipv4ECN, s.ipv6ECN = ecnControlMessages()
	if rawConn, err := uc.SyscallConn(); err == nil {
		_ = rawConn.Control(configureECNSocket)
	}
	return s
}

func (s *ecnSocket) ReadFrom(buf []byte) (int, net.Addr, uint8, error) {
	if s.epc != nil {
		return s.epc.ReadFromECN(buf)
	}
	if s.udp != nil {
		return readUDPWithECN(s.udp, buf, s.oob)
	}
	n, addr, err := s.raw.ReadFrom(buf)
	return n, addr, 0, err
}

// WriteToECN sends one UDP datagram with the requested ECN codepoint when the
// platform supports per-datagram marking. The returned codepoint is the mark
// requested on the socket write; custom PacketConn implementations remain
// unmarked unless they implement ECNPacketConn.
func (s *ecnSocket) WriteToECN(buf []byte, addr net.Addr, codepoint uint8) (int, uint8, error) {
	if s == nil || s.raw == nil {
		return 0, 0, net.ErrClosed
	}
	if s.epc != nil {
		return s.epc.WriteToECN(buf, addr, codepoint)
	}
	if s.udp == nil {
		n, err := s.raw.WriteTo(buf, addr)
		return n, 0, err
	}
	lockECNWrite(&s.writeMu)
	defer unlockECNWrite(&s.writeMu)
	return writeUDPWithECN(s.udp, buf, addr, codepoint, s.ipv4ECN, s.ipv6ECN)
}

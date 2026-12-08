//go:build unix && !darwin && !linux

package http3

import "net"

const (
	sockIPRecvTOS      = 0
	sockIPv6RecvTClass = 0
)

func ecnControlMessages() (ipv4, ipv6 []byte) { return nil, nil }

func writeUDPWithECN(udp *net.UDPConn, buf []byte, addr net.Addr, _ uint8, _, _ []byte) (int, uint8, error) {
	n, err := udp.WriteTo(buf, addr)
	return n, 0, err
}

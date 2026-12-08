//go:build !unix && !windows

package http3

import "net"

func configureECNSocket(uintptr) {}

func readUDPWithECN(udp *net.UDPConn, buf, _ []byte) (int, net.Addr, uint8, error) {
	n, addr, err := udp.ReadFrom(buf)
	return n, addr, 0, err
}

func ecnControlMessages() (ipv4, ipv6 []byte) { return nil, nil }

func writeUDPWithECN(udp *net.UDPConn, buf []byte, addr net.Addr, _ uint8, _, _ []byte) (int, uint8, error) {
	n, err := udp.WriteTo(buf, addr)
	return n, 0, err
}

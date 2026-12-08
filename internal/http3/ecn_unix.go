//go:build unix

package http3

import (
	"encoding/binary"
	"net"
	"syscall"
)

func configureECNSocket(fd uintptr) {
	if sockIPRecvTOS != 0 {
		_ = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_IP, sockIPRecvTOS, 1)
	}
	if sockIPv6RecvTClass != 0 {
		_ = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_IPV6, sockIPv6RecvTClass, 1)
	}
}

func readUDPWithECN(udp *net.UDPConn, buf, oob []byte) (int, net.Addr, uint8, error) {
	n, oobn, flags, addr, err := udp.ReadMsgUDP(buf, oob)
	var ecn uint8
	if err == nil && flags&syscall.MSG_CTRUNC == 0 && oobn > 0 {
		if msgs, perr := syscall.ParseSocketControlMessage(oob[:oobn]); perr == nil {
			for _, m := range msgs {
				if m.Header.Level == syscall.IPPROTO_IP && m.Header.Type == syscall.IP_TOS {
					ecn = socketECN(m.Data)
				} else if m.Header.Level == syscall.IPPROTO_IPV6 && m.Header.Type == syscall.IPV6_TCLASS {
					ecn = socketECN(m.Data)
				}
			}
		}
	}
	return n, addr, ecn, err
}

func socketECN(data []byte) uint8 {
	switch len(data) {
	case 0:
		return 0
	case 1:
		return data[0] & 0x03
	case 2:
		return uint8(binary.NativeEndian.Uint16(data[:2]) & 0x03)
	default:
		if len(data) < 4 {
			return data[0] & 0x03
		}
		return uint8(binary.NativeEndian.Uint32(data[:4]) & 0x03)
	}
}

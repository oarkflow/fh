//go:build linux

package http3

import (
	"encoding/binary"
	"errors"
	"net"
	"syscall"
	"unsafe"
)

const (
	sockIPRecvTOS      = syscall.IP_RECVTOS
	sockIPv6RecvTClass = syscall.IPV6_RECVTCLASS
)

func ecnControlMessages() (ipv4, ipv6 []byte) {
	ipv4 = makeECNControlMessage(syscall.IPPROTO_IP, syscall.IP_TOS, 1)
	ipv6 = makeECNControlMessage(syscall.IPPROTO_IPV6, syscall.IPV6_TCLASS, 4)
	if len(ipv6) != 0 {
		binary.NativeEndian.PutUint32(ipv6[syscall.CmsgLen(0):], 0x02)
	}
	return ipv4, ipv6
}

func makeECNControlMessage(level, typ, payloadLen int) []byte {
	oob := make([]byte, syscall.CmsgSpace(payloadLen))
	if len(oob) == 0 {
		return nil
	}
	h := (*syscall.Cmsghdr)(unsafe.Pointer(&oob[0]))
	h.Level = int32(level)
	h.Type = int32(typ)
	h.SetLen(syscall.CmsgLen(payloadLen))
	if payloadLen == 1 {
		oob[syscall.CmsgLen(0)] = 0x02
	}
	return oob
}

func writeUDPWithECN(udp *net.UDPConn, buf []byte, addr net.Addr, codepoint uint8, ipv4, ipv6 []byte) (int, uint8, error) {
	if codepoint != 0x02 {
		n, err := udp.WriteTo(buf, addr)
		return n, 0, err
	}
	udpAddr, ok := addr.(*net.UDPAddr)
	if !ok || udpAddr == nil {
		n, err := udp.WriteTo(buf, addr)
		return n, 0, err
	}
	local, _ := udp.LocalAddr().(*net.UDPAddr)
	useIPv6 := local != nil && local.IP.To4() == nil && local.IP.To16() != nil
	oob := ipv4
	if useIPv6 {
		oob = ipv6
	}
	if len(oob) == 0 {
		n, err := udp.WriteTo(buf, addr)
		return n, 0, err
	}
	n, oobn, err := udp.WriteMsgUDP(buf, oob, udpAddr)
	if err != nil {
		if errors.Is(err, syscall.EINVAL) || errors.Is(err, syscall.ENOPROTOOPT) || errors.Is(err, syscall.EOPNOTSUPP) {
			n, fallbackErr := udp.WriteTo(buf, addr)
			return n, 0, fallbackErr
		}
		return n, codepoint, err
	}
	if oobn != len(oob) {
		return n, 0, nil
	}
	return n, codepoint, nil
}

//go:build windows

package http3

import (
	"encoding/binary"
	"errors"
	"net"
	"syscall"
	"unsafe"
)

const (
	windowsIPECN     = 50
	windowsIPRecvECN = 50
)

func configureECNSocket(fd uintptr) {
	_ = syscall.SetsockoptInt(syscall.Handle(fd), syscall.IPPROTO_IP, windowsIPRecvECN, 1)
	_ = syscall.SetsockoptInt(syscall.Handle(fd), syscall.IPPROTO_IPV6, windowsIPRecvECN, 1)
}

func readUDPWithECN(udp *net.UDPConn, buf, oob []byte) (int, net.Addr, uint8, error) {
	n, oobn, _, addr, err := udp.ReadMsgUDP(buf, oob)
	if err != nil {
		return n, addr, 0, err
	}
	return n, addr, parseWindowsECNControlMessage(oob[:oobn]), nil
}

func ecnControlMessages() (ipv4, ipv6 []byte) {
	return makeWindowsECNControlMessage(syscall.IPPROTO_IP, 0x02),
		makeWindowsECNControlMessage(syscall.IPPROTO_IPV6, 0x02)
}

func makeWindowsECNControlMessage(level int, codepoint uint8) []byte {
	word := int(unsafe.Sizeof(uintptr(0)))
	dataOffset := (word + 8 + word - 1) &^ (word - 1)
	cmsgLen := dataOffset + 4 // WSACMSGHDR plus the native INT payload.
	totalLen := (cmsgLen + word - 1) &^ (word - 1)
	oob := make([]byte, totalLen)
	if word == 8 {
		binary.NativeEndian.PutUint64(oob, uint64(cmsgLen))
	} else {
		binary.NativeEndian.PutUint32(oob, uint32(cmsgLen))
	}
	binary.NativeEndian.PutUint32(oob[word:], uint32(int32(level)))
	binary.NativeEndian.PutUint32(oob[word+4:], windowsIPECN)
	binary.NativeEndian.PutUint32(oob[dataOffset:], uint32(codepoint))
	return oob
}

func parseWindowsECNControlMessage(oob []byte) uint8 {
	word := int(unsafe.Sizeof(uintptr(0)))
	headerLen := word + 8
	dataOffset := (headerLen + word - 1) &^ (word - 1)
	for len(oob) >= headerLen {
		cmsgLen := int(binary.NativeEndian.Uint32(oob))
		if word == 8 {
			cmsgLen = int(binary.NativeEndian.Uint64(oob))
		}
		if cmsgLen < dataOffset+4 || cmsgLen > len(oob) {
			return 0
		}
		level := int32(binary.NativeEndian.Uint32(oob[word:]))
		typ := binary.NativeEndian.Uint32(oob[word+4:])
		if typ == windowsIPECN && (level == syscall.IPPROTO_IP || level == syscall.IPPROTO_IPV6) {
			return uint8(binary.NativeEndian.Uint32(oob[dataOffset:]) & 0x03)
		}
		step := (cmsgLen + word - 1) &^ (word - 1)
		if step > len(oob) {
			return 0
		}
		oob = oob[step:]
	}
	return 0
}

func writeUDPWithECN(udp *net.UDPConn, buf []byte, addr net.Addr, codepoint uint8, ipv4, ipv6 []byte) (int, uint8, error) {
	if codepoint == 0 {
		n, err := udp.WriteTo(buf, addr)
		return n, 0, err
	}
	udpAddr, ok := addr.(*net.UDPAddr)
	if !ok || udpAddr == nil || codepoint > 3 {
		n, err := udp.WriteTo(buf, addr)
		return n, 0, err
	}
	oob := ipv4
	if udpAddr.IP.To4() == nil && udpAddr.IP.To16() != nil {
		oob = ipv6
	}
	if len(oob) == 0 {
		n, err := udp.WriteTo(buf, addr)
		return n, 0, err
	}
	// The common ECT(0) path reuses its immutable template without allocation.
	// Other codepoints need a private control message for this datagram.
	if codepoint != 0x02 {
		oob = append([]byte(nil), oob...)
		word := int(unsafe.Sizeof(uintptr(0)))
		payloadOffset := (word + 8 + word - 1) &^ (word - 1)
		binary.NativeEndian.PutUint32(oob[payloadOffset:], uint32(codepoint))
	}
	n, oobn, err := udp.WriteMsgUDP(buf, oob, udpAddr)
	if errors.Is(err, syscall.WSAENOPROTOOPT) {
		n, fallbackErr := udp.WriteTo(buf, addr)
		return n, 0, fallbackErr
	}
	if err != nil {
		return n, codepoint, err
	}
	if oobn != len(oob) {
		return n, 0, nil
	}
	return n, codepoint, nil
}

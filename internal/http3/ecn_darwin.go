//go:build darwin

package http3

import (
	"errors"
	"net"
	"sync"
	"syscall"
)

const (
	sockIPRecvTOS      = 0x1b
	sockIPv6RecvTClass = syscall.IPV6_RECVTCLASS
)

func ecnControlMessages() (ipv4, ipv6 []byte) { return nil, nil }

func lockECNWrite(mu *sync.Mutex)   { mu.Lock() }
func unlockECNWrite(mu *sync.Mutex) { mu.Unlock() }

func writeUDPWithECN(udp *net.UDPConn, buf []byte, addr net.Addr, codepoint uint8, _, _ []byte) (int, uint8, error) {
	if codepoint > 3 {
		codepoint = 0
	}
	level, option := syscall.IPPROTO_IP, syscall.IP_TOS
	if udpAddr, ok := addr.(*net.UDPAddr); ok && udpAddr != nil && udpAddr.IP.To4() == nil && udpAddr.IP.To16() != nil {
		level, option = syscall.IPPROTO_IPV6, syscall.IPV6_TCLASS
	}
	rawConn, err := udp.SyscallConn()
	if err != nil {
		return 0, 0, err
	}
	var getErr, setErr, resetErr error
	controlErr := rawConn.Control(func(fd uintptr) {
		var trafficClass int
		trafficClass, getErr = syscall.GetsockoptInt(int(fd), level, option)
		if getErr != nil {
			return
		}
		trafficClass = trafficClass&^0x03 | int(codepoint)
		setErr = syscall.SetsockoptInt(int(fd), level, option, trafficClass)
		if setErr != nil {
			// Traffic class is socket-wide on Darwin. A failed update must not
			// let the next datagram inherit a previous packet's ECN marking.
			resetErr = syscall.SetsockoptInt(int(fd), level, option, trafficClass&^0x03)
		}
	})
	if controlErr != nil {
		return 0, 0, controlErr
	}
	if getErr != nil {
		return 0, 0, getErr
	}
	if setErr != nil {
		if resetErr != nil {
			return 0, 0, errors.Join(setErr, resetErr)
		}
		n, writeErr := udp.WriteTo(buf, addr)
		return n, 0, writeErr
	}
	n, writeErr := udp.WriteTo(buf, addr)
	return n, codepoint, writeErr
}

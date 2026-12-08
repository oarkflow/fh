//go:build !darwin

package http3

import "sync"

// Other platforms apply ECN per datagram or do not support native ECN. They
// do not need serialization around the socket-wide Darwin traffic-class API.
func lockECNWrite(*sync.Mutex)   {}
func unlockECNWrite(*sync.Mutex) {}

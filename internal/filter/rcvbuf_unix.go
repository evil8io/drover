//go:build unix

package filter

import "syscall"

// setReceiveBuffer sets the receive buffer of a socket before it connects.
// The window that the socket offers in its first segment then also has the
// small size.
func setReceiveBuffer(size int) func(network, address string, conn syscall.RawConn) error {
	return func(_, _ string, conn syscall.RawConn) error {
		var setErr error
		if err := conn.Control(func(fd uintptr) {
			setErr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF, size)
		}); err != nil {
			return err
		}
		return setErr
	}
}

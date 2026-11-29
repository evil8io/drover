//go:build !unix

package filter

import "syscall"

// setReceiveBuffer keeps the receive buffer of the system on a system that is
// not Unix.
func setReceiveBuffer(int) func(network, address string, conn syscall.RawConn) error {
	return nil
}

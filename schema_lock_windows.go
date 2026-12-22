//go:build windows

package miracledb

import (
	"os"
	"syscall"
	"unsafe"
)

var (
	kernel32         = syscall.NewLazyDLL("kernel32.dll")
	procLockFileEx   = kernel32.NewProc("LockFileEx")
	procUnlockFileEx = kernel32.NewProc("UnlockFileEx")
)

const lockfileExclusiveLock = 0x2

// lockSchemaFile holds an exclusive LockFileEx lock on path until the
// returned function is called. path is created if missing.
func lockSchemaFile(path string) (func(), error) {
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, newError("opening schema lock "+path, err)
	}
	handle := file.Fd()
	var overlapped syscall.Overlapped
	r, _, callErr := procLockFileEx.Call(handle, lockfileExclusiveLock, 0, 1, 0, uintptr(unsafe.Pointer(&overlapped)))
	if r == 0 {
		_ = file.Close()
		return nil, newError("acquiring schema lock "+path, callErr)
	}
	return func() {
		var unlock syscall.Overlapped
		_, _, _ = procUnlockFileEx.Call(handle, 0, 1, 0, uintptr(unsafe.Pointer(&unlock)))
		_ = file.Close()
	}, nil
}

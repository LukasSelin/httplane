package httplane

import (
	"errors"
	"io/fs"
	"syscall"
)

// errSharingViolation is what CreateFile returns while another handle is open.
const errSharingViolation = syscall.Errno(32)

// lockShared takes the lock file at path if nobody has it, and else returns
// errSharedBusy. The lock is the open handle: with share mode 0 there can be only
// one, and the system closes it when the process dies.
func lockShared(path string) (release func(), err error) {
	name, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		return nil, &fs.PathError{Op: "lock", Path: path, Err: err}
	}
	handle, err := syscall.CreateFile(name, syscall.GENERIC_READ|syscall.GENERIC_WRITE, 0, nil,
		syscall.OPEN_ALWAYS, syscall.FILE_ATTRIBUTE_NORMAL, 0)
	if errors.Is(err, errSharingViolation) {
		return nil, errSharedBusy
	}
	if err != nil {
		return nil, &fs.PathError{Op: "lock", Path: path, Err: err}
	}
	return func() { _ = syscall.CloseHandle(handle) }, nil
}

//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package httplane

import (
	"errors"
	"io/fs"
	"os"
	"syscall"
)

// lockShared takes the lock file at path if nobody has it, and else returns
// errSharedBusy. The system releases it when the process dies. Unlike a lock of
// fcntl it also holds between two clients in one process.
func lockShared(path string) (release func(), err error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if errors.Is(err, fs.ErrNotExist) {
		f, err = createShared(path)
	}
	if err != nil {
		return nil, err
	}
	for {
		err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if !errors.Is(err, syscall.EINTR) {
			break
		}
	}
	if err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, errSharedBusy
		}
		return nil, &fs.PathError{Op: "flock", Path: path, Err: err}
	}
	return func() {
		// Closing is not enough while a child process that is just being started
		// still has a copy of the descriptor.
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
	}, nil
}

//go:build !(darwin || dragonfly || freebsd || linux || netbsd || openbsd || windows)

package httplane

import (
	"errors"
	"io/fs"
)

// lockShared fails: the standard library has no lock for this system that is
// released when a process dies. The client reports it and keeps its own count.
func lockShared(path string) (release func(), err error) {
	return nil, &fs.PathError{Op: "lock", Path: path, Err: errors.ErrUnsupported}
}

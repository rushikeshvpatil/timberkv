//go:build windows

package timberkv

import (
	"errors"
	"fmt"
	"path/filepath"
	"syscall"
)

const (
	errSharingViolation syscall.Errno = 32
	errLockViolation    syscall.Errno = 33
)

type dirLock struct {
	handle syscall.Handle
}

func acquireDirLock(dir string) (*dirLock, error) {
	lockPath := filepath.Join(dir, dirLockFile)
	p, err := syscall.UTF16PtrFromString(lockPath)
	if err != nil {
		return nil, err
	}

	// Request exclusive access (shareMode = 0); concurrent opens fail with ERROR_SHARING_VIOLATION.
	h, err := syscall.CreateFile(
		p,
		syscall.GENERIC_READ|syscall.GENERIC_WRITE,
		0,
		nil,
		syscall.OPEN_ALWAYS,
		syscall.FILE_ATTRIBUTE_NORMAL,
		0,
	)
	if err != nil {
		if errors.Is(err, errSharingViolation) || errors.Is(err, errLockViolation) {
			return nil, fmt.Errorf("%w: %w", ErrDirLocked, err)
		}
		return nil, err
	}
	return &dirLock{handle: h}, nil
}

func (l *dirLock) release() error {
	if l == nil || l.handle == syscall.InvalidHandle {
		return nil
	}
	h := l.handle
	l.handle = syscall.InvalidHandle
	return syscall.CloseHandle(h)
}

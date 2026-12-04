// SPDX-License-Identifier: Apache-2.0

//go:build windows

package history

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"golang.org/x/sys/windows"
)

func defaultScratchParentDir() (string, error) {
	base, err := os.UserCacheDir()
	if err != nil || base == "" {
		base = os.TempDir()
	}
	if base == "" {
		return "", errors.New("empty user cache and temporary directory")
	}
	return filepath.Join(base, "cardiscope"), nil
}

func ensureDefaultScratchParent(parentPath string) error {
	cleanPath := filepath.Clean(parentPath)
	if err := os.MkdirAll(cleanPath, 0o700); err != nil {
		return err
	}
	return verifyLeafDirWindows(cleanPath)
}

func verifyLeafDirWindows(dirPath string) error {
	cleanPath := filepath.Clean(dirPath)
	fi, err := os.Lstat(cleanPath)
	if err != nil {
		return err
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: leaf path is a symlink", errUnsafeScratchDir)
	}
	if !fi.IsDir() {
		return fmt.Errorf("%w: leaf path is not a directory", errUnsafeScratchDir)
	}
	p16, err := windows.UTF16PtrFromString(cleanPath)
	if err != nil {
		return err
	}
	attrs, err := windows.GetFileAttributes(p16)
	if err != nil {
		return err
	}
	if attrs&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 {
		return fmt.Errorf("%w: leaf path is a reparse point", errUnsafeScratchDir)
	}
	if attrs&windows.FILE_ATTRIBUTE_DIRECTORY == 0 {
		return fmt.Errorf("%w: leaf path is not a directory", errUnsafeScratchDir)
	}
	return nil
}

func openVerifiedRoot(dirPath string) (*os.Root, error) {
	cleanPath := filepath.Clean(dirPath)
	if err := verifyLeafDirWindows(cleanPath); err != nil {
		return nil, err
	}
	return os.OpenRoot(cleanPath)
}

func isDirOwnedByCurrentUser(dirPath string) (bool, error) {
	if err := verifyLeafDirWindows(dirPath); err != nil {
		return false, err
	}
	return true, nil
}

func lockFileExclusiveNB(f *os.File) error {
	raw, err := f.SyscallConn()
	if err != nil {
		return err
	}
	var lockErr error
	ctrlErr := raw.Control(func(fd uintptr) {
		var ol windows.Overlapped
		lockErr = windows.LockFileEx(
			windows.Handle(fd),
			windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY,
			0,
			1,
			0,
			&ol,
		)
	})
	if ctrlErr != nil {
		return ctrlErr
	}
	if errors.Is(lockErr, windows.ERROR_LOCK_VIOLATION) {
		return fmt.Errorf("%w: %w", errLockContended, lockErr)
	}
	return lockErr
}

func unlockFile(f *os.File) error {
	raw, err := f.SyscallConn()
	if err != nil {
		return err
	}
	var unlockErr error
	ctrlErr := raw.Control(func(fd uintptr) {
		var ol windows.Overlapped
		unlockErr = windows.UnlockFileEx(
			windows.Handle(fd),
			0,
			1,
			0,
			&ol,
		)
	})
	if ctrlErr != nil {
		return ctrlErr
	}
	return unlockErr
}

func statFS(path string) (fsStats, error) {
	p16, err := windows.UTF16PtrFromString(filepath.Clean(path))
	if err != nil {
		return fsStats{}, err
	}
	var freeBytesAvailable, totalBytes, totalFreeBytes uint64
	if err := windows.GetDiskFreeSpaceEx(p16, &freeBytesAvailable, &totalBytes, &totalFreeBytes); err != nil {
		return fsStats{}, err
	}
	return fsStats{
		freeBytes: freeBytesAvailable,
		isTmpfs:   false,
	}, nil
}

func isUnwritableErr(err error) bool {
	return errors.Is(err, windows.ERROR_ACCESS_DENIED) ||
		errors.Is(err, windows.ERROR_WRITE_PROTECT) ||
		errors.Is(err, os.ErrPermission)
}

func isDiskFullErr(err error) bool {
	return errors.Is(err, windows.ERROR_DISK_FULL)
}

func isIOErr(err error) bool {
	return errors.Is(err, windows.ERROR_IO_DEVICE) ||
		errors.Is(err, windows.ERROR_CRC) ||
		errors.Is(err, windows.ERROR_WRITE_FAULT) ||
		errors.Is(err, windows.ERROR_READ_FAULT)
}

// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package history

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"syscall"

	"golang.org/x/sys/unix"
)

func currentEUID() int {
	return os.Geteuid()
}

func defaultScratchParentDir() (string, error) {
	tmp := os.TempDir()
	if tmp == "" {
		return "", errors.New("empty system temporary directory")
	}
	return filepath.Join(tmp, fmt.Sprintf("cardiscope-uid-%d", currentEUID())), nil
}

// ensureDefaultScratchParent creates the per-user scratch parent directory if
// missing and verifies that it is a real directory (non-symlink leaf) owned by
// the current effective UID with mode 0700 (no group or world bits).
func ensureDefaultScratchParent(parentPath string) error {
	cleanPath := filepath.Clean(parentPath)
	if err := os.Mkdir(cleanPath, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}

	st, err := verifyLeafDir(cleanPath)
	if err != nil {
		return err
	}
	euid := currentEUID()
	if euid < 0 || int64(st.Uid) != int64(euid) {
		return fmt.Errorf("%w: scratch parent directory has unexpected owner", errUnsafeScratchDir)
	}
	if st.Mode&0o077 != 0 {
		return fmt.Errorf("%w: scratch parent directory permissions must not allow group or world access", errUnsafeScratchDir)
	}
	return nil
}

// openVerifiedLeafDirFD opens dirPath with O_RDONLY|O_DIRECTORY|O_NOFOLLOW and
// verifies via fstat that the leaf is a real directory (not a symlink). The
// caller is responsible for closing the returned file descriptor. OS-managed
// parent symlinks such as macOS /tmp -> /private/tmp remain permitted.
func openVerifiedLeafDirFD(dirPath string) (int, unix.Stat_t, error) {
	cleanPath := filepath.Clean(dirPath)
	fd, err := unix.Open(cleanPath, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		if errors.Is(err, unix.ELOOP) || errors.Is(err, unix.ENOTDIR) {
			return -1, unix.Stat_t{}, fmt.Errorf("%w: leaf path is a symlink or not a directory", errUnsafeScratchDir)
		}
		return -1, unix.Stat_t{}, err
	}

	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		_ = unix.Close(fd)
		return -1, unix.Stat_t{}, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFDIR {
		_ = unix.Close(fd)
		return -1, unix.Stat_t{}, fmt.Errorf("%w: leaf path is not a directory", errUnsafeScratchDir)
	}
	return fd, st, nil
}

// verifyLeafDir opens dirPath with O_RDONLY|O_DIRECTORY|O_NOFOLLOW and verifies
// via fstat that the leaf is a real directory (not a symlink).
func verifyLeafDir(dirPath string) (unix.Stat_t, error) {
	fd, st, err := openVerifiedLeafDirFD(dirPath)
	if err != nil {
		return unix.Stat_t{}, err
	}
	_ = unix.Close(fd)
	return st, nil
}

// openVerifiedRoot verifies the leaf directory with O_NOFOLLOW + fstat, keeps
// the verified file descriptor open across os.OpenRoot and root.Stat(".") to
// prevent inode reuse, and confirms both refer to the exact same (dev, ino).
func openVerifiedRoot(dirPath string) (*os.Root, error) {
	cleanPath := filepath.Clean(dirPath)
	fd, st, err := openVerifiedLeafDirFD(cleanPath)
	if err != nil {
		return nil, err
	}
	defer func() { _ = unix.Close(fd) }()

	root, err := os.OpenRoot(cleanPath)
	if err != nil {
		return nil, err
	}
	fi, err := root.Stat(".")
	if err != nil {
		_ = root.Close()
		return nil, err
	}
	st2, ok := fi.Sys().(*syscall.Stat_t)
	if !ok || st2.Dev != st.Dev || st2.Ino != st.Ino {
		_ = root.Close()
		return nil, fmt.Errorf("%w: directory changed during verification", errUnsafeScratchDir)
	}
	return root, nil
}

// isDirOwnedByCurrentUser reports whether dirPath is a non-symlink directory
// leaf owned by the current effective UID.
func isDirOwnedByCurrentUser(dirPath string) (bool, error) {
	st, err := verifyLeafDir(dirPath)
	if err != nil {
		return false, err
	}
	euid := currentEUID()
	if euid < 0 {
		return false, nil
	}
	return int64(st.Uid) == int64(euid), nil
}

func fdToInt(fd uintptr) (int, error) {
	if fd > math.MaxInt {
		return 0, errors.New("file descriptor out of range")
	}
	return int(fd), nil
}

func lockFileExclusiveNB(f *os.File) error {
	raw, err := f.SyscallConn()
	if err != nil {
		return err
	}
	var lockErr error
	ctrlErr := raw.Control(func(fd uintptr) {
		ifd, convErr := fdToInt(fd)
		if convErr != nil {
			lockErr = convErr
			return
		}
		for {
			err := unix.Flock(ifd, unix.LOCK_EX|unix.LOCK_NB)
			if errors.Is(err, unix.EINTR) {
				continue
			}
			lockErr = err
			return
		}
	})
	if ctrlErr != nil {
		return ctrlErr
	}
	if errors.Is(lockErr, unix.EWOULDBLOCK) || errors.Is(lockErr, unix.EAGAIN) {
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
		ifd, convErr := fdToInt(fd)
		if convErr != nil {
			unlockErr = convErr
			return
		}
		for {
			err := unix.Flock(ifd, unix.LOCK_UN)
			if errors.Is(err, unix.EINTR) {
				continue
			}
			unlockErr = err
			return
		}
	})
	if ctrlErr != nil {
		return ctrlErr
	}
	return unlockErr
}

func isUnwritableErr(err error) bool {
	return errors.Is(err, unix.EROFS) ||
		errors.Is(err, unix.EACCES) ||
		errors.Is(err, unix.EPERM) ||
		errors.Is(err, os.ErrPermission)
}

func isDiskFullErr(err error) bool {
	return errors.Is(err, unix.ENOSPC) || errors.Is(err, unix.EDQUOT)
}

func isIOErr(err error) bool {
	return errors.Is(err, unix.EIO)
}

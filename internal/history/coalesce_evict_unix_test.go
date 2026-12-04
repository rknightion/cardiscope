// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package history

import "golang.org/x/sys/unix"

var (
	errTestDiskFull = unix.ENOSPC
	errTestQuota    = unix.EDQUOT
	errTestIO       = unix.EIO
)

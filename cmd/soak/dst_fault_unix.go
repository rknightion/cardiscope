// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package main

import "golang.org/x/sys/unix"

var (
	errDSTDiskFull = unix.ENOSPC
	errDSTQuota    = unix.EDQUOT
	errDSTIO       = unix.EIO
)

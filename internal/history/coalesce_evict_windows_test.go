// SPDX-License-Identifier: Apache-2.0

//go:build windows

package history

import "golang.org/x/sys/windows"

var (
	errTestDiskFull = windows.ERROR_DISK_FULL
	errTestQuota    = windows.ERROR_DISK_FULL
	errTestIO       = windows.ERROR_IO_DEVICE
)

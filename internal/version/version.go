// SPDX-License-Identifier: Apache-2.0

// Package version holds build-time version metadata stamped via ldflags.
package version

import "fmt"

var (
	// Version is the semantic version or git description stamped at build time.
	Version = "dev"
	// Commit is the git commit SHA stamped at build time.
	Commit = "none"
	// Date is the UTC build timestamp stamped at build time.
	Date = "unknown"
)

// String returns a concise human-readable build identifier.
func String() string {
	if Commit == "none" && Date == "unknown" {
		return Version
	}
	return fmt.Sprintf("%s (commit %s, built %s)", Version, Commit, Date)
}

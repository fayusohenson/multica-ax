// Package version carries the build-time version and commit identity of the
// bridge binary, injected via -ldflags.
package version

// Version is the released version, overridden at build time.
var Version = "dev"

// Commit is the source revision, overridden at build time.
var Commit = "none"

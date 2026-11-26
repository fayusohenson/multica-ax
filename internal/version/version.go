// Package version carries the build-time version and commit identity of the
// bridge binary, injected via -ldflags.
package version

// Version is the released version, overridden at build time.
var Version = "dev"

// Commit is the source revision, overridden at build time.
var Commit = "none"

// MulticaCLI is the multica CLI version baked into the actor images (the
// MULTICA_CLI_VERSION ARG of images/base/Dockerfile). The bridge reports it as
// cli_version, which Multica gates quick-create on, and doc discussions need
// its `doc comment add`.
const MulticaCLI = "0.13.0"

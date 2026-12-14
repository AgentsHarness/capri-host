package buildinfo

import "runtime/debug"

// Version is stamped at build time via
// go build -ldflags "-X github.com/AgentsHarness/capri-host/internal/buildinfo.Version=<tag>".
// Plain `go build` / `go run` leaves it "dev"; EffectiveVersion reports a
// git-derived dev-<shortsha> label for those builds. It feeds both the
// initialize `clientInfo.version` and the `_meta` clientVersion, so the
// released binary's version always equals its git tag.
var Version = "dev"

// EffectiveVersion returns the version this host should report externally.
// Version is stamped at build time via -ldflags; plain local builds leave it
// "dev", so fall back to the VCS metadata Go embeds and report the exact
// revision instead (dev-<shortsha>). Builds without VCS metadata (module zip,
// -buildvcs=false) keep the plain "dev" fallback.
func EffectiveVersion() string {
	info, _ := debug.ReadBuildInfo()
	return resolveVersion(Version, info)
}

func resolveVersion(stamped string, info *debug.BuildInfo) string {
	if stamped != "dev" || info == nil {
		return stamped
	}
	var rev string
	for _, s := range info.Settings {
		if s.Key == "vcs.revision" {
			rev = s.Value
		}
	}
	if rev == "" {
		return stamped
	}
	if len(rev) > 7 {
		rev = rev[:7]
	}
	return "dev-" + rev
}

package acp

import "github.com/AgentsHarness/capri-host/internal/buildinfo"

func EffectiveVersion() string { return buildinfo.EffectiveVersion() }

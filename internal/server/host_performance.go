package server

import (
	"context"
	"maps"
	"net/http"
	"os"
	"runtime"
	"slices"
	"time"

	"github.com/shirou/gopsutil/v4/cpu"
	"github.com/shirou/gopsutil/v4/mem"
	"github.com/shirou/gopsutil/v4/process"
)

type hostPerformance struct {
	HostID      string               `json:"hostId"`
	LogicalCPUs int                  `json:"logicalCpus"`
	CPUPercent  *float64             `json:"cpuPercent"`
	MemoryUsed  uint64               `json:"memoryUsed"`
	MemoryTotal uint64               `json:"memoryTotal"`
	Capri       processPerformance   `json:"capri"`
	Agents      []processPerformance `json:"agents"`
}

type processPerformance struct {
	PID        int      `json:"pid"`
	Name       string   `json:"name"`
	CPUPercent *float64 `json:"cpuPercent"`
	RSS        *uint64  `json:"rss"`
}

// Prime each process counter before the single system-wide sample interval.
// Percent(0) compares against the last call on this request's Process instance.
func startProcessSample(ctx context.Context, pid int, name string) func() processPerformance {
	p := &process.Process{Pid: int32(pid)}
	_, firstErr := p.PercentWithContext(ctx, 0)
	return func() processPerformance {
		row := processPerformance{PID: pid, Name: name}
		if value, err := p.PercentWithContext(ctx, 0); firstErr == nil && err == nil {
			row.CPUPercent = &value
		}
		if info, err := p.MemoryInfoWithContext(ctx); err == nil {
			row.RSS = &info.RSS
		}
		return row
	}
}

func (s *Server) handleHostPerformance(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	agents := s.bridge.AgentProcesses()
	capri := startProcessSample(ctx, os.Getpid(), "Capri Host")
	pids := slices.Sorted(maps.Keys(agents))
	samples := make([]func() processPerformance, len(pids))
	for i, pid := range pids {
		samples[i] = startProcessSample(ctx, pid, agents[pid])
	}
	usage, err := cpu.PercentWithContext(ctx, 400*time.Millisecond, false)
	if ctx.Err() != nil {
		return
	}
	out := hostPerformance{HostID: s.cfg.HostID, LogicalCPUs: runtime.NumCPU(), Capri: capri(), Agents: make([]processPerformance, 0, len(pids))}
	if err == nil && len(usage) > 0 {
		out.CPUPercent = &usage[0]
	}
	if memory, err := mem.VirtualMemoryWithContext(ctx); err == nil {
		out.MemoryUsed, out.MemoryTotal = memory.Used, memory.Total
	}
	// A session can close or restart while we sample. Drop retired PIDs.
	live := s.bridge.AgentProcesses()
	for i, pid := range pids {
		if name, ok := live[pid]; ok && name == agents[pid] {
			out.Agents = append(out.Agents, samples[i]())
		}
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, out)
}

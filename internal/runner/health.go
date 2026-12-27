package runner

import (
	"context"
	"os"
	"strconv"
	"strings"

	"github.com/zonemeen/kitebox/internal/wire"
	"google.golang.org/protobuf/proto"
)

// Check only snapshots state. A slow application probe cannot stall the
// controller's Runner identity check.
func (s *Server) Check(_ context.Context, req *wire.Lease) (*wire.CheckResult, error) {
	expires, err := s.confirm(req)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	h := &wire.Health{ExecutionLimit: uint32(s.limit), ExecutionsRemaining: proto.Uint32(uint32(s.limit - len(s.jobs))), Paused: s.paused}
	s.mu.Unlock()
	if data, err := os.ReadFile("/sys/fs/cgroup/memory.current"); err == nil {
		h.MemoryBytes = number(strings.TrimSpace(string(data)))
	}
	if data, err := os.ReadFile("/sys/fs/cgroup/cpu.stat"); err == nil {
		for line := range strings.SplitSeq(string(data), "\n") {
			if n, ok := strings.CutPrefix(line, "usage_usec "); ok {
				h.CpuUsageUsec = number(n)
				break
			}
		}
	}
	for _, svc := range s.services {
		svc.mu.Lock()
		st, pid := proto.CloneOf(&svc.status), svc.pid
		svc.mu.Unlock()
		if pid > 0 {
			processUsage(pid, st)
		}
		h.Services = append(h.Services, st)
	}
	return &wire.CheckResult{Id: s.id, Health: h, ExpiresAt: expires}, nil
}

func number(s string) *uint64 {
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return nil
	}
	return &v
}

// Linux /proc stat fields 14, 15 and 24. The command may contain spaces or ')'.
func processUsage(pid int, st *wire.ServiceStatus) {
	data, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return
	}
	fields := strings.Fields(string(data[strings.LastIndexByte(string(data), ')')+1:]))
	if len(fields) < 22 {
		return
	}
	user, system, rss := number(fields[11]), number(fields[12]), number(fields[21])
	if user != nil && system != nil {
		// Linux amd64 and arm64 export 100 USER_HZ ticks per second.
		st.CpuUsageUsec = proto.Uint64((*user + *system) * 10000)
	}
	if rss != nil {
		st.RssBytes = proto.Uint64(*rss * uint64(os.Getpagesize()))
	}
}

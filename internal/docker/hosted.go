package docker

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/zonemeen/kitebox"
)

// HostedProfile is also applied to snapshots recovered from the state database.
func HostedProfile(p kitebox.Profile) bool {
	return p.RuntimeClass == "runsc" && p.WithDefaults().Network == "none" && p.HTTPSProxy == "" &&
		len(p.Ports) == 0 && len(p.Mounts) == 0 && p.SeccompProfile == ""
}

// Probe the real runtime with the same image and Runner before serving HTTP.
// A registered runtime name alone is insufficient.
func (d Runtime) VerifyHosted(ctx context.Context, p kitebox.Profile) error {
	if !HostedProfile(p) {
		return kitebox.ErrIsolation
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	limits, err := d.do(ctx, "info", "--format", "{{.CgroupVersion}} {{.MemoryLimit}} {{.CPUCfsQuota}} {{.CPUCfsPeriod}} {{.PidsLimit}}")
	if err != nil {
		return err
	}
	if limits != "2 true true true true" {
		return fmt.Errorf("%w: Docker needs cgroup v2 with memory, CPU and PID limits", kitebox.ErrIsolation)
	}
	p = p.WithDefaults()
	args, err := d.baseArgs(ctx, p)
	if err != nil {
		return err
	}
	args = append(args, "--network=none", fmt.Sprintf("--user=%d:%d", p.UID, p.GID),
		p.Image, "verify-hosted")
	_, err = d.do(ctx, args...)
	return err
}

// Never reuse a legacy container or accept a different runtime or resource
// allocation on reconnect. Destruction must remain possible on mismatch.
func (d Runtime) checkHosted(ctx context.Context, i kitebox.Instance) error {
	if i.Volume != "" || !HostedProfile(i.Profile) || i.UID == "" {
		return kitebox.ErrIsolation
	}
	raw, err := d.do(ctx, "container", "inspect", "--format", "{{json .}}", i.UID)
	if err != nil {
		return err
	}
	var c struct {
		Config struct {
			Labels map[string]string
			User   string
		}
		HostConfig struct {
			Runtime, NetworkMode                    string
			NanoCpus, Memory, MemorySwap, PidsLimit int64
			Privileged, ReadonlyRootfs              bool
			CapAdd, CapDrop, SecurityOpt            []string
			PortBindings                            map[string]json.RawMessage
		}
		Mounts []struct {
			Destination string
			RW          bool
		}
		NetworkSettings struct{ Networks map[string]json.RawMessage }
	}
	if err := json.Unmarshal([]byte(raw), &c); err != nil {
		return err
	}
	h := c.HostConfig
	p := i.Profile.WithDefaults()
	nets := c.NetworkSettings.Networks
	if c.Config.Labels["kitebox.id"] != i.ID || c.Config.Labels["kitebox.hosted"] != "runsc" ||
		c.Config.User != fmt.Sprintf("%d:%d", p.UID, p.GID) ||
		len(h.CapAdd) != 0 || !slices.Contains(h.CapDrop, "ALL") ||
		(!slices.Contains(h.SecurityOpt, "no-new-privileges") && !slices.Contains(h.SecurityOpt, "no-new-privileges:true")) ||
		len(c.Mounts) != 1 || c.Mounts[0].Destination != executable || c.Mounts[0].RW ||
		h.Runtime != "runsc" || h.NetworkMode != "none" || len(nets) != 1 || nets["none"] == nil ||
		len(h.PortBindings) != 0 || h.Privileged || !h.ReadonlyRootfs || h.PidsLimit != 128 ||
		h.NanoCpus != int64(p.CPUMillis)*1_000_000 || h.Memory != int64(p.MemoryMiB)<<20 || h.MemorySwap != h.Memory {
		return kitebox.ErrIsolation
	}
	return nil
}

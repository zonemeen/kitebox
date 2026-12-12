package kitebox

import (
	"io/fs"
	"maps"
	"path"
	"regexp"
	"slices"
	"strings"
)

// Profiles are operator-defined and snapshotted at creation. Never put secrets in Env.
type Profile struct {
	Image          string            `json:"image"`
	CPUMillis      int               `json:"cpu_millis"`
	MemoryMiB      int               `json:"memory_mib"`
	DiskMiB        int               `json:"disk_mib"`
	RuntimeClass   string            `json:"runtime_class,omitempty"`
	Network        string            `json:"network,omitempty"`
	Ports          []int             `json:"ports,omitempty"`
	WorkDir        string            `json:"work_dir,omitempty"`
	UID            int               `json:"uid,omitempty"`
	GID            int               `json:"gid,omitempty"`
	TmpMiB         int               `json:"tmp_mib,omitempty"`
	Mounts         []Mount           `json:"mounts,omitempty"`
	Env            map[string]string `json:"env,omitempty"`
	SeccompProfile string            `json:"seccomp_profile,omitempty"`
}

// A mount is either an existing read-only volume or a private memory filesystem.
type Mount struct {
	Path    string `json:"path"`
	Volume  string `json:"volume,omitempty"`
	SizeMiB int    `json:"size_mib,omitempty"`
}

// WithDefaults also handles existing sandbox records created before these options.
func (p Profile) WithDefaults() Profile {
	if p.WorkDir == "" {
		p.WorkDir = "/work"
	}
	if p.Network == "" {
		p.Network = "none"
	}
	if p.UID == 0 {
		p.UID = 65532
	}
	if p.GID == 0 {
		p.GID = p.UID
	}
	if p.TmpMiB == 0 {
		p.TmpMiB = 32
	}
	return p
}

var (
	resourceName = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)
	envName      = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
)

func (p Profile) valid() bool {
	p = p.WithDefaults()
	if !image.MatchString(p.Image) ||
		p.CPUMillis < 10 || p.CPUMillis > 128000 ||
		p.MemoryMiB < 64 || p.MemoryMiB > 1048576 ||
		p.DiskMiB < 1 || p.DiskMiB > 1048576 ||
		p.UID < 1 || p.UID > 2147483647 || p.GID < 1 || p.GID > 2147483647 ||
		p.TmpMiB < 1 || p.TmpMiB > 1048576 ||
		(p.RuntimeClass != "" && !name.MatchString(p.RuntimeClass)) ||
		!resourceName.MatchString(p.Network) || p.Network == "host" || p.Network == "default" ||
		(p.SeccompProfile != "" && (!fs.ValidPath(p.SeccompProfile) || !strings.HasSuffix(p.SeccompProfile, ".json"))) {
		return false
	}
	for i, port := range p.Ports {
		if port < 1024 || port > 65535 || port == 8443 || slices.Contains(p.Ports[:i], port) {
			return false
		}
	}
	for k, v := range p.Env {
		if !envName.MatchString(k) || strings.ContainsRune(v, 0) {
			return false
		}
	}
	paths := []string{"/tmp", "/identity", "/kitebox", "/kitebox-runner", "/proc", "/sys", "/dev"}
	for _, m := range p.Mounts {
		if m.Volume == "" {
			if m.SizeMiB < 1 || m.SizeMiB > p.MemoryMiB {
				return false
			}
		} else if !resourceName.MatchString(m.Volume) || m.SizeMiB != 0 || strings.HasPrefix(m.Volume, "kitebox-") || strings.HasPrefix(m.Volume, "kb-") {
			return false
		}
		paths = append(paths, m.Path)
	}
	paths = append(paths, p.WorkDir)
	for i, dir := range paths {
		if dir == "/" || !path.IsAbs(dir) || path.Clean(dir) != dir || strings.ContainsAny(dir, "\x00\n\r,:\"$") {
			return false
		}
		for _, other := range paths[:i] {
			if strings.HasPrefix(dir+"/", other+"/") || strings.HasPrefix(other+"/", dir+"/") {
				return false
			}
		}
	}
	return true
}

// RunnerArgs carries only explicit workload variables, not the controller environment.
func (p Profile) RunnerArgs(mode, id string) []string {
	args := []string{mode, id, p.WorkDir}
	for _, k := range slices.Sorted(maps.Keys(p.Env)) {
		args = append(args, k+"="+p.Env[k])
	}
	return args
}

package kitebox

import (
	"crypto/ed25519"
	"encoding/json"
	"io/fs"
	"maps"
	"net/url"
	"path"
	"regexp"
	"slices"
	"strings"

	"github.com/zonemeen/kitebox/internal/wire"
)

type Service = wire.Service

// Profiles are operator-defined and snapshotted at creation. Never put secrets in Env.
type Profile struct {
	Image          string            `json:"image"`
	CPUMillis      int               `json:"cpu_millis"`
	MemoryMiB      int               `json:"memory_mib"`
	DiskMiB        int               `json:"disk_mib"`
	RuntimeClass   string            `json:"runtime_class,omitempty"`
	Network        string            `json:"network,omitempty"`
	HTTPSProxy     string            `json:"https_proxy,omitempty"`
	Ports          []int             `json:"ports,omitempty"`
	Services       []Service         `json:"services,omitempty"`
	WorkDir        string            `json:"work_dir,omitempty"`
	UID            int               `json:"uid,omitempty"`
	GID            int               `json:"gid,omitempty"`
	TmpMiB         int               `json:"tmp_mib,omitempty"`
	Mounts         []Mount           `json:"mounts,omitempty"`
	Env            map[string]string `json:"env,omitempty"`
	SeccompProfile string            `json:"seccomp_profile,omitempty"`
	ExecutionLimit int               `json:"execution_limit,omitempty"`
}

// A mount is either an existing read-only volume or a private memory filesystem.
type Mount struct {
	Path    string `json:"path"`
	Volume  string `json:"volume,omitempty"`
	SizeMiB int    `json:"size_mib,omitempty"`
}

// WithDefaults also handles existing sandbox records created before these options.
func (p Profile) WithDefaults() Profile {
	if p.ExecutionLimit == 0 {
		p.ExecutionLimit = wire.DefaultExecutionLimit
	}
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
		p.ExecutionLimit < 1 || p.ExecutionLimit > wire.MaxExecutionLimit ||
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
	if p.HTTPSProxy != "" {
		u, err := url.Parse(p.HTTPSProxy)
		if err != nil || p.Network == "none" || !resourceName.MatchString(u.Hostname()) || u.Port() != "3128" || p.HTTPSProxy != "http://"+u.Hostname()+":3128" {
			return false
		}
		for k := range p.Env {
			if strings.EqualFold(k, "https_proxy") {
				return false
			}
		}
	}
	for i, port := range p.Ports {
		if !wire.ServicePort(port) || slices.Contains(p.Ports[:i], port) {
			return false
		}
	}
	for i, svc := range p.Services {
		if !name.MatchString(svc.Name) || !wire.ServicePort(svc.Port) || len(svc.Argv) == 0 || svc.Argv[0] == "" ||
			svc.StartupSeconds < 0 || svc.StartupSeconds > 120 || svc.RestartLimit < 0 || svc.RestartLimit > 10 {
			return false
		}
		for _, arg := range svc.Argv {
			if strings.ContainsRune(arg, 0) {
				return false
			}
		}
		if svc.HTTPPath != "" {
			if _, err := url.ParseRequestURI(svc.HTTPPath); err != nil || !strings.HasPrefix(svc.HTTPPath, "/") || strings.HasPrefix(svc.HTTPPath, "//") {
				return false
			}
		}
		for _, prev := range p.Services[:i] {
			if prev.Name == svc.Name || prev.Port == svc.Port {
				return false
			}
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
	return (Instance{ID: id, Profile: p}).RunnerArgs(mode)
}

func (i Instance) RunnerArgs(mode string) []string {
	p := i.Profile.WithDefaults()
	args := []string{mode, i.ID, p.WorkDir}
	options := wire.Launch{Services: p.Services}
	if p.ExecutionLimit != wire.DefaultExecutionLimit {
		options.ExecutionLimit = p.ExecutionLimit
	}
	if i.leaseKey != "" {
		options.ExpiresAt = i.Expires
		options.VerifyKey = i.signer().Public().(ed25519.PublicKey)
	}
	if len(options.Services) > 0 || options.ExpiresAt > 0 || options.ExecutionLimit != 0 {
		raw, _ := json.Marshal(options)
		args = append(args, "--launch="+string(raw))
	}
	for _, k := range slices.Sorted(maps.Keys(p.Env)) {
		args = append(args, k+"="+p.Env[k])
	}
	if p.HTTPSProxy != "" {
		args = append(args, "HTTPS_PROXY="+p.HTTPSProxy, "https_proxy="+p.HTTPSProxy)
	}
	return args
}

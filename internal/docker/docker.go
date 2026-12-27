// Package docker uses the Docker CLI so local contexts and rootless daemons work
// without exposing the daemon socket to a workload.
package docker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/zonemeen/kitebox"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type Runtime struct {
	Runner  string
	Context string
	Hosted  bool
	socket  string
}

const executable = "/kitebox-runner"

func (d Runtime) command(ctx context.Context, args ...string) *exec.Cmd {
	if d.Context != "" {
		args = append([]string{"--context", d.Context}, args...)
	}
	return exec.CommandContext(ctx, "docker", args...)
}

func (d Runtime) do(ctx context.Context, args ...string) (string, error) {
	out, err := d.command(ctx, args...).Output()
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			msg := string(exit.Stderr)
			if strings.Contains(msg, "No such container") || strings.Contains(msg, "No such object") || strings.Contains(msg, "no such volume") {
				return "", kitebox.ErrGone
			}
			return "", fmt.Errorf("docker %s: %.300s", args[0], strings.TrimSpace(msg))
		}
		return "", err
	}
	return strings.TrimSpace(string(out)), nil
}

func (d Runtime) inspect(ctx context.Context, i kitebox.Instance) (string, error) {
	out, err := d.do(ctx, "container", "inspect", "--format", `{{.Id}} {{index .Config.Labels "kitebox.id"}} {{.State.Running}}`, "kitebox-"+i.ID)
	if err != nil {
		return "", err
	}
	parts := strings.Fields(out)
	if len(parts) != 3 || parts[1] != i.ID || (i.UID != "" && parts[0] != i.UID) {
		return "", kitebox.ErrConflict
	}
	if parts[2] != "true" {
		return parts[0], kitebox.ErrPending
	}
	return parts[0], nil
}

func (d Runtime) Ensure(ctx context.Context, i kitebox.Instance) (string, error) {
	if d.Hosted && (i.Volume != "" || !HostedProfile(i.Profile)) {
		return "", kitebox.ErrIsolation
	}
	uid, err := d.ensureContainer(ctx, i)
	// Docker can auto-create a missing named volume when mounting it. Verify
	// its label once the running container pins the mount, including on retry.
	if err == nil && i.Volume != "" {
		err = d.checkVolume(ctx, i.Volume)
		if errors.Is(err, kitebox.ErrGone) || errors.Is(err, kitebox.ErrConflict) {
			err = kitebox.ErrWorkspaceMissing
		}
	}
	return uid, err
}

func (d Runtime) baseArgs(ctx context.Context, p kitebox.Profile) ([]string, error) {
	// Dockerfile VOLUME would silently add unbounded writable mounts.
	n, err := d.do(ctx, "image", "inspect", "--format", "{{len .Config.Volumes}}", p.Image)
	if err != nil {
		return nil, err
	}
	if n != "0" {
		return nil, fmt.Errorf("image declares unmanaged volumes")
	}
	base := []string{"run", "--rm", "--pull=never", "--read-only", "--cap-drop=ALL", "--security-opt=no-new-privileges", "--mount", "type=bind,src=" + d.Runner + ",dst=" + executable + ",readonly", "--entrypoint", executable}
	if p.RuntimeClass != "" {
		base = append(base, "--runtime", p.RuntimeClass)
	}
	return base, nil
}

func (d Runtime) ensureContainer(ctx context.Context, i kitebox.Instance) (string, error) {
	uid, err := d.inspect(ctx, i)
	if !errors.Is(err, kitebox.ErrGone) || i.UID != "" {
		return uid, err
	}
	p := i.Profile.WithDefaults()
	base, err := d.baseArgs(ctx, p)
	if err != nil {
		return "", err
	}
	args := append([]string{}, base...)
	if p.HTTPSProxy != "" {
		// Pin the inspected network ID. An ordinary bridge would allow
		// workloads to ignore the proxy and route directly to the internet.
		out, err := d.do(ctx, "network", "inspect", "--format", `{{.Id}} {{.Driver}} {{.Internal}} {{.EnableIPv6}} {{index .Options "com.docker.network.bridge.gateway_mode_ipv4"}}`, p.Network)
		if err != nil || !strings.HasSuffix(out, " bridge true false isolated") {
			return "", kitebox.ErrIsolation
		}
		p.Network, _, _ = strings.Cut(out, " ")
	}
	args = append(args, "--network="+p.Network, "--workdir="+p.WorkDir, fmt.Sprintf("--user=%d:%d", p.UID, p.GID))
	if p.SeccompProfile != "" {
		args = append(args, "--security-opt=seccomp="+p.SeccompProfile)
	}
	for _, m := range p.Mounts {
		if m.Volume == "" {
			args = append(args, "--tmpfs", memoryMount(m.Path, m.SizeMiB, p))
			continue
		}
		if _, err := d.do(ctx, "volume", "inspect", "--format", "{{.Name}}", m.Volume); err != nil {
			return "", err
		}
		args = append(args, "--mount", "type=volume,src="+m.Volume+",dst="+m.Path+",readonly,volume-nocopy")
	}
	if i.Volume != "" {
		v := "kitebox-" + i.Volume
		err := d.checkVolume(ctx, i.Volume)
		if errors.Is(err, kitebox.ErrGone) {
			if !i.CreateVolume {
				return "", kitebox.ErrWorkspaceMissing
			}
			if _, err = d.do(ctx, "volume", "create", "--label", "kitebox.volume="+i.Volume, v); err != nil {
				return "", err
			}
		} else if errors.Is(err, kitebox.ErrConflict) {
			return "", kitebox.ErrWorkspaceMissing
		} else if err != nil {
			return "", err
		}
		mount := "type=volume,src=" + v + ",volume-nocopy,dst="
		init := append(base, "--network=none", "--cap-add=CHOWN", "--user=0", "--mount", mount+"/work", p.Image, "init-volume", strconv.Itoa(p.UID), strconv.Itoa(p.GID))
		if _, err = d.do(ctx, init...); err != nil {
			return "", err
		}
		args = append(args, "--mount", mount+p.WorkDir)
	} else {
		args = append(args, "--tmpfs", memoryMount(p.WorkDir, p.DiskMiB, p))
	}
	mode := "local"
	if d.Hosted {
		mode = "hosted"
		args = append(args, "--label=kitebox.hosted=runsc", fmt.Sprintf("--memory-swap=%dm", p.MemoryMiB))
	}
	args = append(args, "--detach", "--init", "--name=kitebox-"+i.ID, "--label=kitebox.id="+i.ID,
		"--pids-limit=128", fmt.Sprintf("--tmpfs=/tmp:rw,nosuid,nodev,size=%dm,mode=1777", p.TmpMiB),
		fmt.Sprintf("--cpus=%.3f", float64(p.CPUMillis)/1000), fmt.Sprintf("--memory=%dm", p.MemoryMiB),
		"--log-driver=none", p.Image)
	args = append(args, i.RunnerArgs(mode)...)
	return d.do(ctx, args...)
}

func memoryMount(dir string, size int, p kitebox.Profile) string {
	return fmt.Sprintf("%s:rw,nosuid,nodev,uid=%d,gid=%d,mode=0700,size=%dm", dir, p.UID, p.GID, size)
}

func (d Runtime) Destroy(ctx context.Context, i kitebox.Instance) error {
	uid, err := d.inspect(ctx, i)
	if errors.Is(err, kitebox.ErrGone) {
		return nil
	}
	if err != nil && !errors.Is(err, kitebox.ErrPending) {
		return err
	}
	if _, err = d.do(ctx, "container", "stop", "--time=2", uid); err != nil && !errors.Is(err, kitebox.ErrGone) {
		return err
	}
	// AutoRemove is asynchronous. Give it two brief chances to finish before
	// leaving this reservation to the next controller reconciliation.
	for _, delay := range []time.Duration{0, 40 * time.Millisecond, 80 * time.Millisecond} {
		if delay != 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(delay):
			}
		}
		_, err = d.inspect(ctx, i)
		if errors.Is(err, kitebox.ErrGone) {
			return nil
		}
		if err != nil && !errors.Is(err, kitebox.ErrPending) {
			return err
		}
	}
	return kitebox.ErrPending
}

func (d Runtime) checkVolume(ctx context.Context, vol string) error {
	label, err := d.do(ctx, "volume", "inspect", "--format", `{{if .Labels}}{{index .Labels "kitebox.volume"}}{{end}}`, "kitebox-"+vol)
	if err == nil && label != vol {
		return kitebox.ErrConflict
	}
	return err
}

func (d Runtime) Release(ctx context.Context, vol string) error {
	err := d.checkVolume(ctx, vol)
	if errors.Is(err, kitebox.ErrGone) {
		return nil
	}
	if err != nil {
		return err
	}
	_, err = d.do(ctx, "volume", "rm", "kitebox-"+vol)
	return err
}

func (d Runtime) Connect(ctx context.Context, i kitebox.Instance) (*grpc.ClientConn, error) {
	if d.Hosted {
		if err := d.checkHosted(ctx, i); err != nil {
			return nil, err
		}
	}
	// One private full-duplex Docker exec stream per sandbox, shared by all RPCs.
	dial := func(ctx context.Context, _ string) (net.Conn, error) {
		if d.socket != "" {
			if conn, err := execStream(ctx, d.socket, i.UID); err == nil {
				return conn, nil
			}
			// Older engines may not support this API version. No command
			// has been sent to the Runner yet, so CLI fallback is safe.
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
		}
		front, back := net.Pipe()
		cmd := d.command(context.Background(), "exec", "-i", i.UID, executable, "connect")
		stdin, err := cmd.StdinPipe()
		if err != nil {
			back.Close()
			front.Close()
			return nil, err
		}
		cmd.Stdout = back
		if err := cmd.Start(); err != nil {
			back.Close()
			front.Close()
			return nil, err
		}
		go func() { _, _ = io.Copy(stdin, back); stdin.Close() }()
		go func() { _ = cmd.Wait(); back.Close() }()
		return front, nil
	}
	return grpc.NewClient("passthrough:///"+i.ID, grpc.WithContextDialer(dial),
		grpc.WithStaticStreamWindowSize(256<<10), grpc.WithStaticConnWindowSize(1<<20),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
}

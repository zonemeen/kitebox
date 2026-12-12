//go:build kubernetes

package kube

import (
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"slices"
	"testing"

	"github.com/zonemeen/kitebox"
)

func TestInstanceIdentity(t *testing.T) {
	secret := rand.Text() + rand.Text()
	a, err := newAuthority(secret)
	if err != nil {
		t.Fatal(err)
	}
	b, err := newAuthority(secret)
	if err != nil {
		t.Fatal(err)
	}
	files, err := a.identity("kb-one")
	if err != nil {
		t.Fatal(err)
	}
	block, _ := pem.Decode(files["server.crt"])
	leaf, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	opt := x509.VerifyOptions{DNSName: "kb-one", Roots: b.roots}
	if _, err := leaf.Verify(opt); err != nil {
		t.Fatal(err)
	}
	opt.DNSName = "kb-other"
	if _, err := leaf.Verify(opt); err == nil {
		t.Fatal("certificate valid for another sandbox")
	}
	opt.DNSName = ""
	opt.KeyUsages = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	if _, err := leaf.Verify(opt); err == nil {
		t.Fatal("server identity authenticated as the controller")
	}
}

func TestRuntimeClassAndRestrictions(t *testing.T) {
	p := (&Runtime{}).manifest(kitebox.Instance{ID: "sample", Profile: kitebox.Profile{RuntimeClass: "kata", Image: "demo", CPUMillis: 500, MemoryMiB: 128, DiskMiB: 64}})
	spec := p.Spec
	if *spec.AutomountServiceAccountToken || !*spec.SecurityContext.RunAsNonRoot || *spec.RuntimeClassName != "kata" || spec.HostNetwork || spec.HostPID {
		t.Fatal("pod boundaries")
	}
	if p.Labels["kitebox.io/network"] != "" || spec.SecurityContext.SeccompProfile.Type != "RuntimeDefault" {
		t.Fatal("default isolation")
	}
	c := spec.Containers[0]
	if !*c.SecurityContext.ReadOnlyRootFilesystem || *c.SecurityContext.AllowPrivilegeEscalation || c.SecurityContext.Capabilities.Drop[0] != "ALL" {
		t.Fatal("process boundaries")
	}
	if spec.Volumes[0].EmptyDir.SizeLimit.Value() != 64<<20 || c.Resources.Limits.Memory().Value() != 128<<20 {
		t.Fatal("limits")
	}
}

func TestProfileManifest(t *testing.T) {
	profile := kitebox.Profile{
		Network: "web", Ports: []int{4500}, WorkDir: "/project", UID: 1101, GID: 1202, TmpMiB: 64,
		Env: map[string]string{"TMPDIR": "/scratch", "TAG": "$(VALUE)"}, SeccompProfile: "deploy/bwrap.json",
		Mounts: []kitebox.Mount{{Path: "/scratch", SizeMiB: 16}, {Path: "/tools", Volume: "tools"}},
	}
	p := (&Runtime{}).manifest(kitebox.Instance{ID: "sample", Profile: profile})
	c, sc, vol := p.Spec.Containers[0], p.Spec.SecurityContext, p.Spec.Volumes
	if p.Labels["kitebox.io/network"] != "web" || len(c.Ports) != 0 || *sc.RunAsUser != 1101 || *sc.RunAsGroup != 1202 || *sc.FSGroup != 1202 {
		t.Fatal("network or identity")
	}
	if sc.SeccompProfile.Type != "Localhost" || *sc.SeccompProfile.LocalhostProfile != profile.SeccompProfile || *c.SecurityContext.AllowPrivilegeEscalation {
		t.Fatal("seccomp")
	}
	if !slices.Equal(c.Args, []string{"tls", "sample", "/project", "TAG=$$(VALUE)", "TMPDIR=/scratch"}) || c.WorkingDir != "/project" || c.VolumeMounts[0].MountPath != c.WorkingDir {
		t.Fatal("workspace", c.Args)
	}
	if vol[1].EmptyDir.SizeLimit.Value() != 64<<20 || vol[3].EmptyDir.Medium != "Memory" || vol[3].EmptyDir.SizeLimit.Value() != 16<<20 ||
		vol[4].PersistentVolumeClaim.ClaimName != "tools" || !vol[4].PersistentVolumeClaim.ReadOnly || !c.VolumeMounts[4].ReadOnly {
		t.Fatal("mounts")
	}
}

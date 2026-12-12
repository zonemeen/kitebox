//go:build kubernetes

package kube

import (
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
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
	c := spec.Containers[0]
	if !*c.SecurityContext.ReadOnlyRootFilesystem || *c.SecurityContext.AllowPrivilegeEscalation || c.SecurityContext.Capabilities.Drop[0] != "ALL" {
		t.Fatal("process boundaries")
	}
	if spec.Volumes[0].EmptyDir.SizeLimit.Value() != 64<<20 || c.Resources.Limits.Memory().Value() != 128<<20 {
		t.Fatal("limits")
	}
}

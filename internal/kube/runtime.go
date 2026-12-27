//go:build kubernetes

// Package kube implements a namespace-scoped runtime using core Kubernetes resources.
package kube

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	core "k8s.io/client-go/kubernetes/typed/core/v1"
	network "k8s.io/client-go/kubernetes/typed/networking/v1"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"

	"github.com/zonemeen/kitebox"
)

type Runtime struct {
	pods                      core.PodInterface
	pvcs                      core.PersistentVolumeClaimInterface
	secrets                   core.SecretInterface
	network                   network.NetworkPolicyInterface
	ca                        *authority
	runnerClaim, storageClass string
	dial                      func(context.Context, string) (net.Conn, error)
}

const label = "kitebox.io/id"
const policyName = "kitebox-isolation"

func New(cfg *rest.Config, ns, runnerClaim, class, secret string) (*Runtime, error) {
	ca, err := newAuthority(secret)
	if err != nil {
		return nil, err
	}
	if ns == "" {
		return nil, errors.New("a dedicated namespace is required")
	}
	c, err := core.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	n, err := network.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	return &Runtime{pods: c.Pods(ns), pvcs: c.PersistentVolumeClaims(ns), secrets: c.Secrets(ns),
		network: n.NetworkPolicies(ns), ca: ca, runnerClaim: runnerClaim, storageClass: class}, nil
}

func (r *Runtime) pod(ctx context.Context, i kitebox.Instance) (*v1.Pod, error) {
	p, err := r.pods.Get(ctx, "kb-"+i.ID, meta.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, kitebox.ErrGone
	}
	if err != nil {
		return nil, err
	}
	if p.Labels[label] != i.ID || (i.UID != "" && string(p.UID) != i.UID) {
		return nil, kitebox.ErrConflict
	}
	return p, nil
}

func (r *Runtime) Ensure(ctx context.Context, i kitebox.Instance) (string, error) {
	if i.Profile.HTTPSProxy != "" {
		return "", kitebox.ErrIsolation
	}
	p, err := r.pod(ctx, i)
	if errors.Is(err, kitebox.ErrGone) && i.UID == "" {
		if err = r.checkPolicy(ctx); err != nil {
			return "", err
		}
		if i.Volume != "" {
			if err = r.ensureVolume(ctx, i); err != nil {
				return "", err
			}
		}
		p, err = r.pods.Create(ctx, r.manifest(i), meta.CreateOptions{})
	}
	if err != nil {
		return i.UID, err
	}
	uid := string(p.UID)
	if p.DeletionTimestamp != nil || p.Status.Phase == v1.PodFailed || p.Status.Phase == v1.PodSucceeded {
		return uid, kitebox.ErrGone
	}
	// Pod ownership makes the API server responsible for deleting the TLS secret.
	if i.UID == "" {
		material, err := r.ca.identity(p.Name)
		if err != nil {
			return "", err
		}
		_, err = r.secrets.Create(ctx, &v1.Secret{ObjectMeta: meta.ObjectMeta{Name: p.Name,
			OwnerReferences: []meta.OwnerReference{{APIVersion: "v1", Kind: "Pod", Name: p.Name, UID: p.UID}}}, Data: material}, meta.CreateOptions{})
		if err != nil && !apierrors.IsAlreadyExists(err) {
			return "", err
		}
	}
	if p.Status.Phase != v1.PodRunning {
		return uid, kitebox.ErrPending
	}
	return uid, nil
}

func (r *Runtime) checkPolicy(ctx context.Context) error {
	p, err := r.network.Get(ctx, policyName, meta.GetOptions{})
	if err != nil {
		return err
	}
	ingress, egress := false, false
	for _, t := range p.Spec.PolicyTypes {
		if t == "Ingress" {
			ingress = true
		}
		if t == "Egress" {
			egress = true
		}
	}
	if !ingress || !egress || len(p.Spec.Egress) > 0 || len(p.Spec.PodSelector.MatchExpressions) > 0 ||
		len(p.Spec.PodSelector.MatchLabels) != 1 || p.Spec.PodSelector.MatchLabels["kitebox.io/role"] != "sandbox" {
		return errors.New("sandbox network policy missing default isolation")
	}
	for _, rule := range p.Spec.Ingress {
		if len(rule.From) == 0 || len(rule.Ports) != 1 || rule.Ports[0].Port == nil || rule.Ports[0].Port.IntVal != 8443 ||
			rule.Ports[0].EndPort != nil || ptr.Deref(rule.Ports[0].Protocol, v1.ProtocolTCP) != v1.ProtocolTCP {
			return errors.New("only runner ingress on TCP port 8443 is permitted")
		}
		for _, peer := range rule.From {
			if peer.NamespaceSelector == nil || peer.NamespaceSelector.MatchLabels["kitebox.io/control"] != "true" ||
				peer.PodSelector == nil || peer.PodSelector.MatchLabels["app"] != "kiteboxd" {
				return errors.New("runner ingress must be restricted to controllers")
			}
		}
	}
	return nil
}

func (r *Runtime) Connect(ctx context.Context, i kitebox.Instance) (*grpc.ClientConn, error) {
	p, err := r.pod(ctx, i)
	if err != nil {
		return nil, err
	}
	if net.ParseIP(p.Status.PodIP) == nil {
		return nil, kitebox.ErrPending
	}
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS13, ServerName: p.Name, RootCAs: r.ca.roots, Certificates: []tls.Certificate{r.ca.client}}
	opts := []grpc.DialOption{grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg))}
	if r.dial != nil {
		opts = append(opts, grpc.WithContextDialer(r.dial))
	}
	return grpc.NewClient("passthrough:///"+net.JoinHostPort(p.Status.PodIP, "8443"), opts...)
}

func (r *Runtime) Destroy(ctx context.Context, i kitebox.Instance) error {
	p, err := r.pod(ctx, i)
	if errors.Is(err, kitebox.ErrGone) {
		return nil
	}
	if err != nil {
		return err
	}
	if p.DeletionTimestamp != nil {
		return kitebox.ErrPending
	}
	err = r.pods.Delete(ctx, p.Name, meta.DeleteOptions{Preconditions: &meta.Preconditions{UID: &p.UID}})
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return kitebox.ErrPending
}

func (r *Runtime) ensureVolume(ctx context.Context, i kitebox.Instance) error {
	if r.storageClass == "" {
		return errors.New("storage_class must be configured to retain workspaces")
	}
	name := "kb-" + i.Volume
	v, err := r.pvcs.Get(ctx, name, meta.GetOptions{})
	if apierrors.IsNotFound(err) {
		if !i.CreateVolume {
			return kitebox.ErrWorkspaceMissing
		}
		v, err = r.pvcs.Create(ctx, &v1.PersistentVolumeClaim{
			ObjectMeta: meta.ObjectMeta{Name: name, Labels: map[string]string{label: i.Volume}},
			Spec: v1.PersistentVolumeClaimSpec{StorageClassName: &r.storageClass, AccessModes: []v1.PersistentVolumeAccessMode{v1.ReadWriteOnce},
				Resources: v1.VolumeResourceRequirements{Requests: v1.ResourceList{v1.ResourceStorage: mb(i.Profile.DiskMiB)}}},
		}, meta.CreateOptions{})
	}
	if err != nil {
		return err
	}
	if v.Labels[label] != i.Volume || v.DeletionTimestamp != nil {
		return kitebox.ErrWorkspaceMissing
	}
	return nil
}

func (r *Runtime) Release(ctx context.Context, vol string) error {
	v, err := r.pvcs.Get(ctx, "kb-"+vol, meta.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if v.Labels[label] != vol {
		return kitebox.ErrConflict
	}
	if v.DeletionTimestamp == nil {
		err = r.pvcs.Delete(ctx, v.Name, meta.DeleteOptions{Preconditions: &meta.Preconditions{UID: &v.UID}})
		if err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return kitebox.ErrPending
}

func mb(n int) resource.Quantity { return *resource.NewQuantity(int64(n)<<20, resource.BinarySI) }

func (r *Runtime) manifest(i kitebox.Instance) *v1.Pod {
	name := "kb-" + i.ID
	p := i.Profile.WithDefaults()
	work := v1.VolumeSource{EmptyDir: &v1.EmptyDirVolumeSource{SizeLimit: ptr.To(mb(p.DiskMiB))}}
	if i.Volume != "" {
		work = v1.VolumeSource{PersistentVolumeClaim: &v1.PersistentVolumeClaimVolumeSource{ClaimName: "kb-" + i.Volume}}
	}
	volumes := []v1.Volume{
		{Name: "work", VolumeSource: work},
		{Name: "tmp", VolumeSource: v1.VolumeSource{EmptyDir: &v1.EmptyDirVolumeSource{SizeLimit: ptr.To(mb(p.TmpMiB))}}},
		{Name: "identity", VolumeSource: v1.VolumeSource{Secret: &v1.SecretVolumeSource{SecretName: name, DefaultMode: ptr.To(int32(0440))}}},
	}
	mounts := []v1.VolumeMount{{Name: "work", MountPath: p.WorkDir}, {Name: "tmp", MountPath: "/tmp"}, {Name: "identity", MountPath: "/identity", ReadOnly: true}}
	for n, m := range p.Mounts {
		v := v1.Volume{Name: fmt.Sprintf("extra-%d", n)}
		if m.Volume == "" {
			v.EmptyDir = &v1.EmptyDirVolumeSource{Medium: v1.StorageMediumMemory, SizeLimit: ptr.To(mb(m.SizeMiB))}
		} else {
			v.PersistentVolumeClaim = &v1.PersistentVolumeClaimVolumeSource{ClaimName: m.Volume, ReadOnly: true}
		}
		volumes = append(volumes, v)
		mounts = append(mounts, v1.VolumeMount{Name: v.Name, MountPath: m.Path, ReadOnly: m.Volume != ""})
	}
	bin := "/kitebox-runner"
	if r.runnerClaim != "" {
		volumes = append(volumes, v1.Volume{Name: "runner", VolumeSource: v1.VolumeSource{PersistentVolumeClaim: &v1.PersistentVolumeClaimVolumeSource{ClaimName: r.runnerClaim, ReadOnly: true}}})
		mounts = append(mounts, v1.VolumeMount{Name: "runner", MountPath: "/kitebox", ReadOnly: true})
		bin = "/kitebox/kitebox-runner"
	}
	resources := v1.ResourceList{v1.ResourceCPU: *resource.NewMilliQuantity(int64(p.CPUMillis), resource.DecimalSI), v1.ResourceMemory: mb(p.MemoryMiB), v1.ResourceEphemeralStorage: mb(p.DiskMiB + p.TmpMiB + 32)}
	args := i.RunnerArgs("tls")
	for n, arg := range args {
		args[n] = strings.ReplaceAll(arg, "$", "$$") // Keep profile values literal during kubelet expansion.
	}
	seccomp := &v1.SeccompProfile{Type: v1.SeccompProfileTypeRuntimeDefault}
	if p.SeccompProfile != "" {
		seccomp = &v1.SeccompProfile{Type: v1.SeccompProfileTypeLocalhost, LocalhostProfile: &p.SeccompProfile}
	}
	spec := v1.PodSpec{
		RestartPolicy: v1.RestartPolicyNever, AutomountServiceAccountToken: ptr.To(false), EnableServiceLinks: ptr.To(false),
		ActiveDeadlineSeconds: ptr.To(int64(kitebox.MaxLife / time.Second)), TerminationGracePeriodSeconds: ptr.To(int64(3)),
		SecurityContext: &v1.PodSecurityContext{RunAsNonRoot: ptr.To(true), RunAsUser: ptr.To(int64(p.UID)), RunAsGroup: ptr.To(int64(p.GID)), FSGroup: ptr.To(int64(p.GID)), SeccompProfile: seccomp},
		Volumes:         volumes, Containers: []v1.Container{{
			Name: "runner", Image: p.Image, WorkingDir: p.WorkDir, Command: []string{bin}, Args: args, VolumeMounts: mounts,
			Resources:       v1.ResourceRequirements{Limits: resources, Requests: resources},
			SecurityContext: &v1.SecurityContext{AllowPrivilegeEscalation: ptr.To(false), ReadOnlyRootFilesystem: ptr.To(true), Capabilities: &v1.Capabilities{Drop: []v1.Capability{"ALL"}}},
		}},
	}
	if p.RuntimeClass != "" {
		spec.RuntimeClassName = &p.RuntimeClass
	}
	labels := map[string]string{label: i.ID, "kitebox.io/role": "sandbox"}
	if p.Network != "none" {
		labels["kitebox.io/network"] = p.Network
	}
	return &v1.Pod{ObjectMeta: meta.ObjectMeta{Name: name, Labels: labels}, Spec: spec}
}

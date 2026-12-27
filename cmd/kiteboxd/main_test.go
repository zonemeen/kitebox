package main

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
)

func TestAuthentication(t *testing.T) {
	data, err := os.ReadFile("../../kitebox.json")
	if err != nil {
		t.Fatal(err)
	}
	var cfg config
	if err = json.Unmarshal(data, &cfg); err != nil {
		t.Fatal(err)
	}
	t.Setenv("KITEBOX_TOKEN", "")
	if _, err = cfg.auth(); err == nil {
		t.Fatal("accepted empty API key")
	}
	token := strings.Repeat("x", 32)
	t.Setenv("KITEBOX_TOKEN", token)
	auth, err := cfg.auth()
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest("GET", "/v1/sandboxes", nil)
	r.Header.Set("Authorization", "Bearer wrong")
	if _, ok := auth(r); ok {
		t.Fatal("accepted incorrect token")
	}
	r.Header.Set("Authorization", "Bearer "+token)
	if tenant, ok := auth(r); !ok || tenant.Name != "local" {
		t.Fatal("expected tenant")
	}
	identity, _ := url.Parse("spiffe://example.test/workload")
	cfg.ClientCA = "test"
	cfg.Tenants[0].TokenEnv = ""
	cfg.Tenants[0].Identity = identity.String()
	auth, err = cfg.auth()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := auth(r); ok {
		t.Fatal("accepted token for certificate-only tenant")
	}
	cert := &x509.Certificate{URIs: []*url.URL{identity}}
	r.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{cert}}
	if _, ok := auth(r); ok {
		t.Fatal("trusted unverified identity")
	}
	r.TLS.VerifiedChains = [][]*x509.Certificate{{cert}}
	if tenant, ok := auth(r); !ok || tenant.Name != "local" {
		t.Fatal("verified identity not recognized")
	}
}

func TestHostedConfig(t *testing.T) {
	raw, err := os.ReadFile("../../deploy/hosted.json")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("KITEBOX_TOKEN", strings.Repeat("t", 64))
	var valid config
	if err := json.Unmarshal(raw, &valid); err != nil {
		t.Fatal(err)
	}
	if _, err = valid.auth(); err != nil || !valid.Hosted {
		t.Fatal("invalid hosted sample", err)
	}
	for _, fragment := range []string{
		`{"workspace_retention_days":-1}`,
		`{"workspace_retention_days":36501}`,
		`{"history_retention_days":36501}`,
		`{"namespace":"unverified"}`,
		`{"tenants":[{"workspace_limit":1}]}`,
		`{"tenants":[{"quota":null}]}`,
		`{"tenants":[{"quota":{"cpu_millis":-9223372036854775808}}]}`,
		`{"tenants":[{"quota":{"memory_mib":0}}]}`,
		`{"tenants":[{"quota":{"storage_mib":95}}]}`,
	} {
		var c config
		if err := json.Unmarshal(raw, &c); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal([]byte(fragment), &c); err != nil {
			t.Fatal(err)
		}
		if _, err = c.auth(); err == nil {
			t.Error("accepted", fragment)
		}
	}
	tenant := valid.Tenants[0]
	base := tenant.Profiles["python"]
	for _, fragment := range []string{
		`{"runtime_class":""}`, `{"runtime_class":"runc"}`, `{"network":"web"}`,
		`{"ports":[4500]}`, `{"seccomp_profile":"deploy/bwrap.json"}`,
		`{"mounts":[{"path":"/tools","volume":"tools"}]}`,
	} {
		p := base
		if err := json.Unmarshal([]byte(fragment), &p); err != nil {
			t.Fatal(err)
		}
		tenant.Profiles["python"] = p
		if _, err = valid.auth(); err == nil {
			t.Error("accepted", fragment)
		}
	}
}

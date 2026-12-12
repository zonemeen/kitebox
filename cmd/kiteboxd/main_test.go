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

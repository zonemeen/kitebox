//go:build kubernetes

package kube

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"time"
)

type authority struct {
	cert   *x509.Certificate
	key    ed25519.PrivateKey
	client tls.Certificate
	roots  *x509.CertPool
}

func newAuthority(secret string) (*authority, error) {
	if len(secret) < 32 {
		return nil, errors.New("KITEBOX_CLUSTER_KEY must be a shared random secret of at least 32 bytes")
	}
	seed := sha256.Sum256([]byte("kitebox-runner-ca\x00" + secret))
	key := ed25519.NewKeyFromSeed(seed[:])
	ca := &x509.Certificate{
		Subject: pkix.Name{CommonName: "KiteBox internal CA"}, SerialNumber: big.NewInt(1),
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().AddDate(10, 0, 0),
		BasicConstraintsValid: true, IsCA: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, key.Public(), key)
	if err != nil {
		return nil, err
	}
	root, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, err
	}
	a := &authority{cert: root, key: key, roots: x509.NewCertPool()}
	a.roots.AddCert(root)
	a.client, err = a.issue("controller", x509.ExtKeyUsageClientAuth, 365*24*time.Hour)
	return a, err
}

func (a *authority) issue(host string, usage x509.ExtKeyUsage, lifetime time.Duration) (tls.Certificate, error) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return tls.Certificate{}, err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return tls.Certificate{}, err
	}
	template := &x509.Certificate{
		SerialNumber: serial, DNSNames: []string{host}, ExtKeyUsage: []x509.ExtKeyUsage{usage},
		KeyUsage: x509.KeyUsageDigitalSignature, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(lifetime),
	}
	der, err := x509.CreateCertificate(rand.Reader, template, a.cert, pub, a.key)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv}, err
}

func (a *authority) identity(host string) (map[string][]byte, error) {
	cert, err := a.issue(host, x509.ExtKeyUsageServerAuth, 26*time.Hour)
	if err != nil {
		return nil, err
	}
	key, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	if err != nil {
		return nil, err
	}
	return map[string][]byte{
		"server.crt":  pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]}),
		"server.key":  pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}),
		"clients.crt": pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: a.cert.Raw}),
	}, nil
}

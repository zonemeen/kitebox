package main

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	_ "github.com/lib/pq"
	"github.com/zonemeen/kitebox"
	"github.com/zonemeen/kitebox/internal/docker"
	"github.com/zonemeen/kitebox/internal/wire"
)

type config struct {
	HistoryRetentionDays   int    `json:"history_retention_days"`
	WorkspaceRetentionDays int    `json:"workspace_retention_days"`
	Hosted                 bool   `json:"hosted"`
	Listen                 string `json:"listen"`
	Runner                 string `json:"runner"`
	DockerContext          string `json:"docker_context"`
	Namespace              string `json:"namespace"`
	RunnerClaim            string `json:"runner_claim"`
	StorageClass           string `json:"storage_class"`
	Cert                   string `json:"cert"`
	Key                    string `json:"key"`
	ClientCA               string `json:"client_ca"`
	Tenants                []struct {
		kitebox.Tenant
		TokenEnv string `json:"token_env"`
		Identity string `json:"identity"`
	} `json:"tenants"`
}

func (c config) auth() (kitebox.Authenticate, error) {
	if c.HistoryRetentionDays < 0 || c.HistoryRetentionDays > 36500 {
		return nil, errors.New("history_retention_days must be 0–36500")
	}
	if c.WorkspaceRetentionDays < 0 || c.WorkspaceRetentionDays > 36500 {
		return nil, errors.New("workspace_retention_days must be 0–36500")
	}
	keys := map[[32]byte]kitebox.Tenant{}
	identities := map[string]kitebox.Tenant{}
	seen := map[string]bool{}
	if len(c.Tenants) == 0 {
		return nil, errors.New("no tenants")
	}
	if c.Hosted && c.Namespace != "" {
		return nil, errors.New("hosted mode requires Docker with gVisor")
	}
	for _, entry := range c.Tenants {
		if entry.Validate() != nil || seen[entry.Name] {
			return nil, errors.New("invalid or duplicate tenant or profile")
		}
		seen[entry.Name] = true
		if c.Hosted {
			if entry.Quota == nil || entry.WorkspaceLimit != 0 {
				return nil, fmt.Errorf("hosted tenant %s requires a resource quota and no persistent workspaces", entry.Name)
			}
			for name, p := range entry.Profiles {
				if !docker.HostedProfile(p) {
					return nil, fmt.Errorf("hosted profile %s/%s requires runsc, network none, no ports, extra mounts or custom seccomp", entry.Name, name)
				}
			}
		}
		if c.Namespace != "" && entry.WorkspaceLimit > 0 && c.StorageClass == "" {
			return nil, errors.New("cluster workspaces require storage_class")
		}
		if c.Namespace != "" {
			for _, p := range entry.Profiles {
				if p.HTTPSProxy != "" {
					return nil, errors.New("https_proxy requires a local Docker internal network")
				}
			}
		}
		if entry.Identity != "" {
			if c.ClientCA == "" || entry.TokenEnv != "" || identities[entry.Identity].Name != "" {
				return nil, errors.New("invalid workload identity")
			}
			identities[entry.Identity] = entry.Tenant
			continue
		}
		token := os.Getenv(entry.TokenEnv)
		hash := sha256.Sum256([]byte(token))
		if len(token) < 32 || keys[hash].Name != "" {
			return nil, errors.New("each token_env must name a distinct secret of at least 32 bytes")
		}
		keys[hash] = entry.Tenant
	}
	return func(r *http.Request) (kitebox.Tenant, bool) {
		if r.TLS != nil && len(r.TLS.VerifiedChains) > 0 {
			cert := r.TLS.VerifiedChains[0][0]
			if len(cert.URIs) == 1 {
				t, ok := identities[cert.URIs[0].String()]
				return t, ok
			}
			return kitebox.Tenant{}, false
		}
		raw, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok {
			return kitebox.Tenant{}, false
		}
		t, ok := keys[sha256.Sum256([]byte(raw))]
		return t, ok
	}, nil
}

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)))
	if err := run(); err != nil {
		slog.Error("kiteboxd", "error", err)
		os.Exit(1)
	}
}

func run() error {
	file := flag.String("config", "kitebox.json", "configuration file")
	version := flag.Bool("version", false, "print the KiteBox version and exit")
	flag.Parse()
	if *version {
		fmt.Println(wire.Version)
		return nil
	}
	f, err := os.Open(*file)
	if err != nil {
		return err
	}
	defer f.Close()
	var c config
	d := json.NewDecoder(f)
	d.DisallowUnknownFields()
	if err = d.Decode(&c); err != nil {
		return err
	}
	if d.Decode(new(any)) != io.EOF {
		return errors.New("trailing content in config")
	}
	auth, err := c.auth()
	if err != nil {
		return err
	}
	if c.Listen == "" {
		c.Listen = "127.0.0.1:8090"
	}
	host, _, err := net.SplitHostPort(c.Listen)
	if err != nil {
		return err
	}
	if (c.Cert == "" || c.Key == "") && !net.ParseIP(host).IsLoopback() {
		return errors.New("non-loopback listeners require cert and key")
	}
	srv := &http.Server{Addr: c.Listen, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16384}
	if c.ClientCA != "" {
		pem, err := os.ReadFile(c.ClientCA)
		if err != nil {
			return err
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) || c.Cert == "" || c.Key == "" {
			return errors.New("invalid TLS configuration")
		}
		srv.TLSConfig = &tls.Config{ClientCAs: pool, ClientAuth: tls.VerifyClientCertIfGiven, MinVersion: tls.VersionTLS13}
	}
	dsn := os.Getenv("KITEBOX_DB")
	var rt kitebox.Runtime
	if c.Namespace != "" {
		if !strings.HasPrefix(dsn, "postgres://") && !strings.HasPrefix(dsn, "postgresql://") {
			return errors.New("cluster mode requires PostgreSQL")
		}
		rt, err = cluster(c)
		if err != nil {
			return err
		}
	} else {
		if c.Runner == "" {
			c.Runner = "bin/kitebox-runner"
		}
		path, err := filepath.Abs(c.Runner)
		if err != nil {
			return err
		}
		if st, err := os.Stat(path); err != nil || !st.Mode().IsRegular() || st.Mode()&0111 == 0 {
			return fmt.Errorf("runner is missing or not executable: %s", path)
		}
		local := docker.New(path, c.DockerContext, c.Hosted)
		if c.Hosted {
			verified := make(map[string]bool)
			for _, tenant := range c.Tenants {
				for name, p := range tenant.Profiles {
					if !verified[p.Image] {
						if err := local.VerifyHosted(context.Background(), p); err != nil {
							return fmt.Errorf("gVisor check failed for %s/%s: %w", tenant.Name, name, err)
						}
						verified[p.Image] = true
					}
				}
			}
		}
		rt = local
	}
	if dsn == "" {
		if err = os.MkdirAll(".kitebox", 0700); err != nil {
			return err
		}
		dsn = ".kitebox/state.db"
		if c.Hosted {
			dsn = ".kitebox/hosted.db"
		}
	}
	db, err := kitebox.Open(dsn)
	if err != nil {
		return errors.New("cannot open state database")
	}
	defer db.Close()
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	manager := kitebox.New(db, rt)
	manager.HistoryRetention = time.Duration(c.HistoryRetentionDays) * 24 * time.Hour
	manager.WorkspaceRetention = time.Duration(c.WorkspaceRetentionDays) * 24 * time.Hour
	srv.Handler = manager.Handler(auth)
	done := make(chan struct{})
	go func() { defer close(done); manager.Run(ctx) }()
	errs := make(chan error, 1)
	go func() {
		if c.Key != "" || c.Cert != "" {
			errs <- srv.ListenAndServeTLS(c.Cert, c.Key)
		} else {
			errs <- srv.ListenAndServe()
		}
	}()
	slog.Info("listening", "address", c.Listen)
	select {
	case err = <-errs:
		cancel()
	case <-ctx.Done():
		stop, release := context.WithTimeout(context.Background(), 10*time.Second)
		defer release()
		err = srv.Shutdown(stop)
	}
	<-done
	return err
}

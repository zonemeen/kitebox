//go:build kubernetes

package main

import (
	"os"
	"time"

	"k8s.io/client-go/rest"

	"github.com/zonemeen/kitebox"
	"github.com/zonemeen/kitebox/internal/kube"
)

func cluster(c config) (kitebox.Runtime, error) {
	cfg, err := rest.InClusterConfig()
	if err != nil {
		return nil, err
	}
	cfg.Timeout = 10 * time.Second
	return kube.New(cfg, c.Namespace, c.RunnerClaim, c.StorageClass, os.Getenv("KITEBOX_CLUSTER_KEY"))
}

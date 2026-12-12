//go:build !kubernetes

package main

import (
	"errors"
	"github.com/zonemeen/kitebox"
)

func cluster(config) (kitebox.Runtime, error) {
	return nil, errors.New("build kiteboxd with -tags kubernetes")
}

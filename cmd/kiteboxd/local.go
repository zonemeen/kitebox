//go:build !kubernetes

package main

import (
	"errors"
	"kitebox"
)

func cluster(config) (kitebox.Runtime, error) {
	return nil, errors.New("build kiteboxd with -tags kubernetes")
}

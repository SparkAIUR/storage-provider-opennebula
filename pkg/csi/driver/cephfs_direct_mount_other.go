//go:build !linux

package driver

import (
	"errors"
	"io"
)

func InternalCephFSKernelMount(io.Reader) error { return errors.New("kernel CephFS requires Linux") }

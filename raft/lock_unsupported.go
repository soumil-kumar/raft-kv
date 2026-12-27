//go:build !(windows || darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd)

package raft

import (
	"errors"
	"os"
)

func lockFile(string) (*os.File, error) { return nil, errors.ErrUnsupported }

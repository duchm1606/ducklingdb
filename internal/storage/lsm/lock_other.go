//go:build !unix

package lsm

import (
	"os"
	"path/filepath"
)

// lockDir does not protect the directory on this platform.
func lockDir(dir string) (*os.File, error) {
	return os.Create(filepath.Join(dir, "LOCK"))
}

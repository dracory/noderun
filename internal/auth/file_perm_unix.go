//go:build unix

package auth

import (
	"fmt"
	"os"
)

func verifyFilePermissions(file *os.File, perm os.FileMode) error {
	info, err := file.Stat()
	if err != nil {
		return fmt.Errorf("inspect temporary admin password permissions: %w", err)
	}
	if info.Mode().Perm() != perm {
		return fmt.Errorf("filesystem did not apply admin password permissions %o", perm)
	}
	return nil
}

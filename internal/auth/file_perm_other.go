//go:build !unix

package auth

import "os"

func verifyFilePermissions(_ *os.File, _ os.FileMode) error {
	return nil
}

//go:build !unix

package auth

func preserveExistingFileOwner(_, _ string) error {
	return nil
}

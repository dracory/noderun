//go:build unix

package auth

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

var (
	chownFile   = os.Chown
	currentEuid = os.Geteuid
)

func preserveExistingFileOwner(tmpPath, path string) error {
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("inspect existing admin password owner: %w", err)
	}
	return preserveFileOwner(tmpPath, info)
}

func preserveFileOwner(tmpPath string, info os.FileInfo) error {
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return nil
	}
	if currentEuid() == int(stat.Uid) {
		return nil
	}
	if err := chownFile(tmpPath, int(stat.Uid), int(stat.Gid)); err != nil {
		return fmt.Errorf("preserve existing admin password owner; run reset-password as that service account or correct ownership before retrying: %w", err)
	}
	return nil
}

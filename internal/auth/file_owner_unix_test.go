//go:build unix

package auth

import (
	"errors"
	"os"
	"syscall"
	"testing"
	"time"
)

type ownerTestFileInfo struct {
	stat *syscall.Stat_t
}

func (i ownerTestFileInfo) Name() string       { return "admin-password" }
func (i ownerTestFileInfo) Size() int64        { return 60 }
func (i ownerTestFileInfo) Mode() os.FileMode  { return 0o600 }
func (i ownerTestFileInfo) ModTime() time.Time { return time.Time{} }
func (i ownerTestFileInfo) IsDir() bool        { return false }
func (i ownerTestFileInfo) Sys() any           { return i.stat }

func TestPreserveFileOwnerUsesExistingOwner(t *testing.T) {
	oldChown, oldEuid := chownFile, currentEuid
	defer func() { chownFile, currentEuid = oldChown, oldEuid }()
	currentEuid = func() int { return 0 }
	var gotUID, gotGID int
	chownFile = func(_ string, uid, gid int) error {
		gotUID, gotGID = uid, gid
		return nil
	}
	info := ownerTestFileInfo{stat: &syscall.Stat_t{Uid: 1234, Gid: 4321}}
	if err := preserveFileOwner("temporary-password-file", info); err != nil {
		t.Fatal(err)
	}
	if gotUID != 1234 || gotGID != 4321 {
		t.Fatalf("chown target = %d:%d, want 1234:4321", gotUID, gotGID)
	}
}

func TestPreserveFileOwnerRejectsWhenOwnershipCannotBePreserved(t *testing.T) {
	oldChown, oldEuid := chownFile, currentEuid
	defer func() { chownFile, currentEuid = oldChown, oldEuid }()
	currentEuid = func() int { return 1000 }
	chownErr := errors.New("operation not permitted")
	chownFile = func(_ string, _, _ int) error { return chownErr }
	info := ownerTestFileInfo{stat: &syscall.Stat_t{Uid: 1234, Gid: 4321}}
	if err := preserveFileOwner("temporary-password-file", info); !errors.Is(err, chownErr) {
		t.Fatalf("preserveFileOwner error = %v, want chown failure", err)
	}
}

//go:build linux

package updater

import (
	"fmt"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

func TestInitializedOriginAfterBtrfsRemount(t *testing.T) {
	db, runtime, exe, guard := initializedOriginFixture(t)
	var origin initializedOrigin
	if err := readCompatibilityJSON(guard.originPath(), &origin); err != nil {
		t.Fatal(err)
	}
	var fs unix.Statfs_t
	if err := unix.Statfs(db, &fs); err != nil {
		t.Fatal(err)
	}
	btrfs := uint32(fs.Type) == unix.BTRFS_SUPER_MAGIC
	if strings.HasPrefix(origin.FileIdentity, "btrfs:") != btrfs {
		t.Fatalf("unexpected database identity %q", origin.FileIdentity)
	}
	if _, err := CheckStartupCompatibility(db, runtime, exe, nil); err != nil {
		t.Fatal(err)
	}

	var st unix.Stat_t
	if err := unix.Lstat(db, &st); err != nil {
		t.Fatal(err)
	}
	previous := uint64(1)
	if previous == uint64(st.Dev) {
		previous++
	}
	for _, ino := range []uint64{st.Ino, st.Ino + 1} {
		origin.FileIdentity = fmt.Sprintf("unix:%x:%x", previous, ino)
		if err := durableCompatibilityJSON(guard.originPath(), origin); err != nil {
			t.Fatal(err)
		}
		restarted, err := CheckStartupCompatibility(db, runtime, exe, nil)
		if btrfs && ino == st.Ino {
			if err != nil || !restarted.CanActivateCatalog() {
				t.Fatalf("legacy Btrfs origin rejected after device renumbering: %v", err)
			}
		} else if ErrorCode(err) != CodeCompatibilityRequired {
			t.Fatalf("accepted unrelated origin %s: %v", origin.FileIdentity, err)
		}
	}
}

//go:build linux

package updater

import (
	"errors"
	"fmt"

	"golang.org/x/sys/unix"
)

// Read metadata without opening a second descriptor on a live SQLite file.
func catalogFileStat(path string) (unix.Statx_t, error) {
	const fields = unix.STATX_TYPE | unix.STATX_INO | unix.STATX_BTIME
	var st unix.Statx_t
	if err := unix.Statx(unix.AT_FDCWD, path, unix.AT_SYMLINK_NOFOLLOW, fields, &st); err != nil {
		return st, err
	}
	if st.Mask&fields != fields || st.Mode&unix.S_IFMT != unix.S_IFREG {
		return st, errors.New("catalog file identity unavailable")
	}
	return st, nil
}

func btrfsDatabaseIdentity(path, current string) (string, unix.Statx_t, error) {
	var fs unix.Statfs_t
	if err := unix.Statfs(path, &fs); err != nil {
		return "", unix.Statx_t{}, err
	}
	if uint32(fs.Type) != unix.BTRFS_SUPER_MAGIC {
		return current, unix.Statx_t{}, nil
	}
	st, err := catalogFileStat(path)
	if err != nil {
		return "", st, err
	}
	dev := unix.Mkdev(st.Dev_major, st.Dev_minor)
	if fmt.Sprintf("unix:%x:%x", dev, st.Ino) != current {
		return "", st, errors.New("database changed while reading its identity")
	}
	// Btrfs allocates st_dev on mount. Its statfs ID includes the subvolume.
	id := fmt.Sprintf("btrfs:%08x%08x:%x:%x:%x", uint32(fs.Fsid.Val[0]), uint32(fs.Fsid.Val[1]), st.Ino, st.Btime.Sec, st.Btime.Nsec)
	return id, st, nil
}

func initializedDatabaseIdentity(path, current string) (string, error) {
	id, _, err := btrfsDatabaseIdentity(path, current)
	return id, err
}

func matchesRemountedDatabase(path, originPath, recorded, current string) bool {
	id, db, err := btrfsDatabaseIdentity(path, current)
	if err != nil || id == current {
		return false
	}
	if id == recorded {
		return true
	}

	// Legacy origins only stored device and inode. Accept a different anonymous
	// device only when the same inode predates its co-located origin record.
	var oldDev uint64
	if _, err := fmt.Sscanf(recorded, "unix:%x:", &oldDev); err != nil ||
		recorded != fmt.Sprintf("unix:%x:%x", oldDev, db.Ino) ||
		oldDev == 0 || unix.Major(oldDev) != 0 || db.Dev_major != 0 || unix.Minor(oldDev) == db.Dev_minor {
		return false
	}
	origin, err := catalogFileStat(originPath)
	if err != nil || db.Dev_major != origin.Dev_major || db.Dev_minor != origin.Dev_minor {
		return false
	}
	return db.Btime.Sec < origin.Btime.Sec ||
		(db.Btime.Sec == origin.Btime.Sec && db.Btime.Nsec <= origin.Btime.Nsec)
}

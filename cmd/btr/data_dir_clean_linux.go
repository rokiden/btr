//go:build linux

package main

import (
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

const (
	openDirFlags   = unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC
	statxMountMask = unix.STATX_MNT_ID | unix.STATX_MNT_ID_UNIQUE
)

// mountIDLookup resolves Linux statx mount IDs for entries relative to a directory descriptor and for
// open descriptors. Production uses statxMountIDLookup; tests substitute a fake to exercise mount
// boundaries without requiring mount privileges.
type mountIDLookup struct {
	at func(dirfd int, name string) (uint64, error)
	fd func(fd int) (uint64, error)
}

var statxMountIDLookup = mountIDLookup{
	at: func(dirfd int, name string) (uint64, error) {
		return statxMountID(dirfd, name, unix.AT_SYMLINK_NOFOLLOW)
	},
	fd: func(fd int) (uint64, error) {
		return statxMountID(fd, "", unix.AT_EMPTY_PATH)
	},
}

// statxMountID asks the kernel for the mount ID of path relative to dirfd. Requesting both mount ID
// flavors lets newer kernels return their unique ID while kernels that only know STATX_MNT_ID still
// answer; a kernel or filesystem that reports neither fails closed.
func statxMountID(dirfd int, path string, flags int) (uint64, error) {
	var stx unix.Statx_t
	if err := unix.Statx(dirfd, path, flags, statxMountMask, &stx); err != nil {
		return 0, err
	}
	if stx.Mask&statxMountMask == 0 {
		return 0, fmt.Errorf("kernel did not report a statx mount ID (mask %#x)", stx.Mask)
	}
	if stx.Mnt_id == 0 {
		return 0, fmt.Errorf("kernel reported a zero statx mount ID")
	}
	return stx.Mnt_id, nil
}

func requireSameMountID(rootMountID, got uint64, name string) error {
	if got == 0 {
		return fmt.Errorf("%s: kernel reported a zero mount ID", name)
	}
	if got != rootMountID {
		return fmt.Errorf("%w: %s is on mount ID %d, data directory is on mount ID %d",
			errUnsafeDataDir, name, got, rootMountID)
	}
	return nil
}

// removeDirContents removes every entry of the directory open as dir, recursively. It uses only
// descriptor-relative calls (openat, fstatat, statx, unlinkat) with O_NOFOLLOW, so every operation stays
// on the inode behind dir and symbolic links are removed rather than followed. dir itself may be a
// mountpoint, but no child mountpoint is entered: every entry must have the same Linux statx mount ID as
// dir, including bind mounts of the same filesystem. The full tree is checked before anything is removed,
// and the check is repeated during deletion to catch races. dir itself is not closed or removed.
func removeDirContents(dir *os.File) error {
	return removeDirContentsWithMountLookup(dir, statxMountIDLookup)
}

func removeDirContentsWithMountLookup(dir *os.File, lookup mountIDLookup) error {
	dirfd := int(dir.Fd())
	rootMountID, err := lookup.fd(dirfd)
	if err != nil {
		return fmt.Errorf("clean data directory %s: determine mount ID: %w", dir.Name(), err)
	}
	if rootMountID == 0 {
		return fmt.Errorf("clean data directory %s: kernel reported a zero mount ID", dir.Name())
	}
	if err := scanDirMounts(dirfd, rootMountID, lookup); err != nil {
		return fmt.Errorf("clean data directory %s: preflight mount scan: %w", dir.Name(), err)
	}
	if err := removeEntriesAt(dirfd, rootMountID, lookup); err != nil {
		return fmt.Errorf("clean data directory %s: %w", dir.Name(), err)
	}
	return nil
}

// scanDirMounts verifies that the directory tree below dirfd stays on rootMountID without removing
// anything. Listing through a fresh descriptor leaves dirfd's read offset untouched.
func scanDirMounts(dirfd int, rootMountID uint64, lookup mountIDLookup) error {
	dirMountID, err := lookup.fd(dirfd)
	if err != nil {
		return fmt.Errorf("stat directory mount ID: %w", err)
	}
	if err := requireSameMountID(rootMountID, dirMountID, "."); err != nil {
		return err
	}
	names, err := listDirNames(dirfd)
	if err != nil {
		return err
	}
	for _, name := range names {
		entryMountID, err := lookup.at(dirfd, name)
		if err != nil {
			return fmt.Errorf("stat %s mount ID: %w", name, err)
		}
		if err := requireSameMountID(rootMountID, entryMountID, name); err != nil {
			return err
		}
		var st unix.Stat_t
		if err := unix.Fstatat(dirfd, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return fmt.Errorf("stat %s: %w", name, err)
		}
		if st.Mode&unix.S_IFMT != unix.S_IFDIR {
			continue
		}
		childfd, err := unix.Openat(dirfd, name, openDirFlags, 0)
		if err != nil {
			return fmt.Errorf("open directory %s: %w", name, err)
		}
		childErr := scanDirMounts(childfd, rootMountID, lookup)
		closeErr := unix.Close(childfd)
		if childErr != nil {
			return fmt.Errorf("%s: %w", name, childErr)
		}
		if closeErr != nil {
			return fmt.Errorf("close directory %s: %w", name, closeErr)
		}
	}
	return nil
}

func listDirNames(dirfd int) ([]string, error) {
	listfd, err := unix.Openat(dirfd, ".", openDirFlags, 0)
	if err != nil {
		return nil, fmt.Errorf("open directory for listing: %w", err)
	}
	list := os.NewFile(uintptr(listfd), ".")
	names, readErr := list.Readdirnames(-1)
	closeErr := list.Close()
	if readErr != nil {
		return nil, fmt.Errorf("list directory: %w", readErr)
	}
	if closeErr != nil {
		return nil, fmt.Errorf("close directory listing: %w", closeErr)
	}
	return names, nil
}

// removeEntriesAt removes every entry of the directory referred to by dirfd. dirfd remains open and is
// not closed by this function.
func removeEntriesAt(dirfd int, rootMountID uint64, lookup mountIDLookup) error {
	dirMountID, err := lookup.fd(dirfd)
	if err != nil {
		return fmt.Errorf("stat directory mount ID: %w", err)
	}
	if err := requireSameMountID(rootMountID, dirMountID, "."); err != nil {
		return err
	}
	names, err := listDirNames(dirfd)
	if err != nil {
		return err
	}
	for _, name := range names {
		if err := removeEntryAt(dirfd, name, rootMountID, lookup); err != nil {
			return err
		}
	}
	return nil
}

// removeEntryAt removes the entry name inside the directory referred to by dirfd. Subdirectories are
// emptied recursively through their own descriptors before being removed with AT_REMOVEDIR.
func removeEntryAt(dirfd int, name string, rootMountID uint64, lookup mountIDLookup) error {
	var st unix.Stat_t
	if err := unix.Fstatat(dirfd, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return fmt.Errorf("stat %s: %w", name, err)
	}
	entryMountID, err := lookup.at(dirfd, name)
	if err != nil {
		return fmt.Errorf("stat %s mount ID: %w", name, err)
	}
	if err := requireSameMountID(rootMountID, entryMountID, name); err != nil {
		return err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFDIR {
		// Regular files, FIFOs, sockets, and symbolic links are unlinked without being opened.
		if err := unix.Unlinkat(dirfd, name, 0); err != nil {
			return fmt.Errorf("remove %s: %w", name, err)
		}
		return nil
	}

	childfd, err := unix.Openat(dirfd, name, openDirFlags, 0)
	if err != nil {
		return fmt.Errorf("open directory %s: %w", name, err)
	}
	childErr := removeEntriesAt(childfd, rootMountID, lookup)
	closeErr := unix.Close(childfd)
	if childErr != nil {
		return fmt.Errorf("%s: %w", name, childErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close directory %s: %w", name, closeErr)
	}
	// Recheck the name after descent in case it was swapped for a mountpoint while being emptied.
	finalMountID, err := lookup.at(dirfd, name)
	if err != nil {
		return fmt.Errorf("stat %s mount ID before removal: %w", name, err)
	}
	if err := requireSameMountID(rootMountID, finalMountID, name); err != nil {
		return err
	}
	if err := unix.Unlinkat(dirfd, name, unix.AT_REMOVEDIR); err != nil {
		return fmt.Errorf("remove directory %s: %w", name, err)
	}
	return nil
}

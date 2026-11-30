//go:build linux

package mount

import (
	"fmt"
	"strconv"
	"syscall"
)

func statfsInfo(path string) (FilesystemInfo, error) {
	var stat syscall.Statfs_t
	if err := syscall.Statfs(path, &stat); err != nil {
		return FilesystemInfo{}, err
	}
	var st syscall.Stat_t
	if err := syscall.Stat(path, &st); err != nil {
		return FilesystemInfo{}, err
	}

	info := FilesystemInfo{
		DeviceID: strconv.FormatUint(uint64(st.Dev), 10),
	}

	magic := uint32(stat.Type)
	switch magic {
	case LinuxNFSSuperMagic:
		info.Type, info.IsNetwork = "nfs", true
	case LinuxSMBSuperMagic:
		info.Type, info.IsNetwork = "smb", true
	case LinuxCIFSMagicNumber:
		info.Type, info.IsNetwork = "cifs", true
	case LinuxSMB2MagicNumber:
		info.Type, info.IsNetwork = "smb2", true
	case LinuxAFSSuperMagic:
		info.Type, info.IsNetwork = "afs", true
	case LinuxCephSuperMagic:
		info.Type, info.IsNetwork = "ceph", true
	case LinuxCodaSuperMagic:
		info.Type, info.IsNetwork = "coda", true
	case LinuxExtSuperMagic:
		info.Type = "ext4"
	case LinuxBtrfsSuperMagic:
		info.Type = "btrfs"
	case LinuxXFSSuperMagic:
		info.Type = "xfs"
	case LinuxTmpfsMagic:
		info.Type = "tmpfs"
	case LinuxZFSSuperMagic:
		info.Type = "zfs"
	default:
		info.Type = fmt.Sprintf("0x%x", magic)
	}
	return info, nil
}

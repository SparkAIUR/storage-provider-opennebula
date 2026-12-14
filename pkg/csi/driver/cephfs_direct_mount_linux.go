//go:build linux

package driver

import (
	"encoding/json"
	"io"
	"strings"

	"golang.org/x/sys/unix"
)

// InternalCephFSKernelMount runs only in the fenced self-exec child.
func InternalCephFSKernelMount(input io.Reader) error {
	var req cephFSMountRequest
	if err := json.NewDecoder(io.LimitReader(input, 65536)).Decode(&req); err != nil {
		return err
	}
	if err := checkLocalDiskDirectory(req.Target); err != nil {
		return err
	}
	key, err := req.readKey()
	if err != nil {
		return err
	}
	flags := uintptr(0)
	data := []string{"secret=" + key}
	for _, option := range canonicalStageOptions(req.Options) {
		switch option {
		case "ro":
			flags |= unix.MS_RDONLY
		case "defaults", "_netdev":
		case "rw":
			flags &^= unix.MS_RDONLY
		case "exec":
			flags &^= unix.MS_NOEXEC
		case "dev":
			flags &^= unix.MS_NODEV
		case "suid":
			flags &^= unix.MS_NOSUID
		case "async":
			flags &^= unix.MS_SYNCHRONOUS
		case "diratime":
			flags &^= unix.MS_NODIRATIME
		case "atime":
			flags &^= unix.MS_NOATIME | unix.MS_STRICTATIME | unix.MS_RELATIME
		case "strictatime":
			flags |= unix.MS_STRICTATIME
		case "noatime":
			flags |= unix.MS_NOATIME
		case "nodiratime":
			flags |= unix.MS_NODIRATIME
		case "relatime":
			flags |= unix.MS_RELATIME
		case "nosuid":
			flags |= unix.MS_NOSUID
		case "nodev":
			flags |= unix.MS_NODEV
		case "noexec":
			flags |= unix.MS_NOEXEC
		case "sync":
			flags |= unix.MS_SYNCHRONOUS
		case "dirsync":
			flags |= unix.MS_DIRSYNC
		default:
			data = append(data, option)
		}
	}
	return unix.Mount(req.Device, req.Target, "ceph", flags, strings.Join(data, ","))
}

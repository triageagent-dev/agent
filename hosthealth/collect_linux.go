// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package hosthealth

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"syscall"
	"unsafe"
)

// Native reads this computer: /sys and /proc, the NVMe health log, and the
// journal of the last seven days. journalctl is the one program started.
func Native(ctx context.Context) (Snapshot, error) {
	const sys = "/sys"
	s := Snapshot{Batteries: sysBatteries(sys), Thermal: sysThermal(sys), Disks: sysDisks(sys)}
	note := func(part string, err error) {
		if err != nil {
			s.Errors = append(s.Errors, part+": "+err.Error())
		}
	}
	for i := range s.Disks {
		if s.Disks[i].Bus == "NVMe" {
			note("health of "+s.Disks[i].ID, nvmeHealth(&s.Disks[i]))
		}
	}

	mounts, err := os.ReadFile("/proc/self/mounts")
	note("volumes", err)
	for _, m := range parseMounts(string(mounts)) {
		var st syscall.Statfs_t
		if err := syscall.Statfs(m.point, &st); err != nil || st.Blocks == 0 {
			continue
		}
		size, free := float64(st.Blocks)*float64(st.Bsize), float64(st.Bavail)*float64(st.Bsize)
		s.Volumes = append(s.Volumes, Volume{ID: m.point, Size: &size, Free: &free})
	}

	const since, fields = "--since=-7d", "--output-fields=MESSAGE,MESSAGE_ID,UNIT,COREDUMP_COMM"
	for part, args := range map[string][]string{
		"kernel log":     {"_TRANSPORT=kernel", "--grep=" + kernelPattern()},
		"journal faults": {"--grep=corrupted or uncleanly shut down", "_COMM=systemd-journald"},
		"failed units":   {"MESSAGE_ID=" + journalUnitFailed},
		"crashes":        {"MESSAGE_ID=" + journalCoredump},
	} {
		out, err := journal(ctx, append([]string{"--quiet", "--no-pager", "-o", "json", since, fields}, args...))
		note(part, err)
		s.Events = append(s.Events, parseJournal(out)...)
	}
	s.Load = readLoad(note)
	s.Boot = bootTime(note)
	return s, ctx.Err()
}

// journal runs journalctl. It exits 1 when nothing matches a --grep.
func journal(ctx context.Context, args []string) ([]byte, error) {
	var stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, "journalctl", args...)
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	var exit *exec.ExitError
	if errors.As(err, &exit) && exit.ExitCode() == 1 && stderr.Len() == 0 {
		return out, nil
	}
	if err != nil {
		return out, fmt.Errorf("journalctl: %w: %.200s", err, stderr.String())
	}
	return out, nil
}

// nvmeAdminCommand is struct nvme_admin_cmd (linux/nvme_ioctl.h).
type nvmeAdminCommand struct {
	opcode, flags        uint8
	rsvd                 uint16
	nsid, cdw2, cdw3     uint32
	metadata, addr       uint64
	metadataLen, dataLen uint32
	cdw10, cdw11, cdw12  uint32
	cdw13, cdw14, cdw15  uint32
	timeoutMs, result    uint32
}

const nvmeIoctlAdmin = 0xC0484E41 // NVME_IOCTL_ADMIN_CMD

// nvmeHealth reads the health log of an NVMe disk. It needs CAP_SYS_ADMIN,
// which the packaged unit does not grant.
func nvmeHealth(d *Disk) error {
	f, err := os.Open(filepath.Join("/dev", d.ID))
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	page := make([]byte, nvmeHealthLen)
	// Get Log Page (02h) for the whole controller: log 02h, its length in
	// dwords minus one in the upper half of cdw10.
	// The kernel writes through the address in the command, so the page is
	// pinned where it is.
	var pin runtime.Pinner
	pin.Pin(&page[0])
	defer pin.Unpin()
	cmd := nvmeAdminCommand{opcode: 0x02, nsid: 0xffffffff, dataLen: nvmeHealthLen,
		addr: uint64(uintptr(unsafe.Pointer(&page[0]))), cdw10: 0x02 | (nvmeHealthLen/4-1)<<16}
	if _, _, errno := syscall.Syscall(syscall.SYS_IOCTL, f.Fd(), nvmeIoctlAdmin, uintptr(unsafe.Pointer(&cmd))); errno != 0 {
		return errno
	}
	applyNVMeHealth(d, page)
	return nil
}

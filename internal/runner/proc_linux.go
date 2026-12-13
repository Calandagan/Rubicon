//go:build linux

package runner

import (
	"os/exec"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// LowerSelfPriority reduces the worker daemon's CPU scheduling priority (nice +10)
// so it never steals cycles from active training workloads.
func LowerSelfPriority() {
	_ = unix.Setpriority(unix.PRIO_PROCESS, 0, 10)
}

// ManagedProcess wraps a child process running in its own process group.
type ManagedProcess struct {
	cmd  *exec.Cmd
	pgid int
}

// StartManaged launches cmd in its own process group with normal CPU priority.
func StartManaged(cmd *exec.Cmd) (*ManagedProcess, error) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Setpgid = true

	if err := cmd.Start(); err != nil {
		return nil, err
	}
	pid := cmd.Process.Pid
	// Best-effort restore normal priority for the job process group (daemon runs at nice +10).
	_ = unix.Setpriority(unix.PRIO_PGRP, pid, 0)

	return &ManagedProcess{
		cmd:  cmd,
		pgid: pid,
	}, nil
}

// KillTree sends SIGTERM to the entire process group and escalates to SIGKILL after grace.
func (m *ManagedProcess) KillTree(grace time.Duration, waitDone <-chan struct{}) {
	if m == nil || m.pgid <= 0 {
		return
	}
	_ = syscall.Kill(-m.pgid, syscall.SIGTERM)
	if grace <= 0 {
		grace = 3 * time.Second
	}
	if waitDone != nil {
		timer := time.NewTimer(grace)
		defer timer.Stop()
		select {
		case <-waitDone:
			return
		case <-timer.C:
		}
	} else {
		time.Sleep(grace)
	}
	_ = syscall.Kill(-m.pgid, syscall.SIGKILL)
}

// Cleanup releases OS resources after cmd.Wait has returned.
func (m *ManagedProcess) Cleanup() {}

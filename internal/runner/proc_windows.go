//go:build windows

package runner

import (
	"os/exec"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

// LowerSelfPriority sets the worker daemon to BELOW_NORMAL_PRIORITY_CLASS.
func LowerSelfPriority() {
	_ = windows.SetPriorityClass(windows.CurrentProcess(), windows.BELOW_NORMAL_PRIORITY_CLASS)
}

// ManagedProcess wraps a Windows child process bound to a Win32 Job Object.
type ManagedProcess struct {
	cmd       *exec.Cmd
	jobHandle windows.Handle
	mu        sync.Mutex
	closed    bool
}

// StartManaged launches cmd inside a Win32 Job Object configured with
// JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE so canceling or exiting kills the full tree.
func StartManaged(cmd *exec.Cmd) (*ManagedProcess, error) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.CreationFlags |= windows.CREATE_NEW_PROCESS_GROUP | windows.NORMAL_PRIORITY_CLASS

	job, err := windows.CreateJobObject(nil, nil)
	if err == nil {
		var info windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION
		info.BasicLimitInformation.LimitFlags = windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
		_, _ = windows.SetInformationJobObject(
			job,
			windows.JobObjectExtendedLimitInformation,
			uintptr(unsafe.Pointer(&info)),
			uint32(unsafe.Sizeof(info)),
		)
	}

	if err := cmd.Start(); err != nil {
		if job != 0 {
			_ = windows.CloseHandle(job)
		}
		return nil, err
	}

	mp := &ManagedProcess{
		cmd:       cmd,
		jobHandle: job,
	}

	if job != 0 && cmd.Process != nil {
		procHandle, openErr := windows.OpenProcess(windows.PROCESS_SET_QUOTA|windows.PROCESS_TERMINATE, false, uint32(cmd.Process.Pid))
		if openErr == nil {
			_ = windows.AssignProcessToJobObject(job, procHandle)
			_ = windows.CloseHandle(procHandle)
		}
	}

	return mp, nil
}

// KillTree terminates the entire Win32 Job Object (parent and all child processes).
func (m *ManagedProcess) KillTree(_ time.Duration, _ <-chan struct{}) {
	if m == nil {
		return
	}
	m.mu.Lock()
	job := m.jobHandle
	m.jobHandle = 0
	m.closed = true
	m.mu.Unlock()

	if job != 0 {
		_ = windows.TerminateJobObject(job, 1)
		_ = windows.CloseHandle(job)
		return
	}
	if m.cmd != nil && m.cmd.Process != nil {
		_ = m.cmd.Process.Kill()
	}
}

// Cleanup closes the Job Object handle once cmd.Wait has finished.
func (m *ManagedProcess) Cleanup() {
	if m == nil {
		return
	}
	m.mu.Lock()
	job := m.jobHandle
	m.jobHandle = 0
	m.closed = true
	m.mu.Unlock()

	if job != 0 {
		_ = windows.CloseHandle(job)
	}
}

//go:build windows

package telemetry

import (
	"runtime"
	"unsafe"

	"golang.org/x/sys/windows"
	"golang.org/x/sys/windows/registry"

	"remote-compute-mcp/internal/protocol"
)

var (
	kernel32                 = windows.NewLazySystemDLL("kernel32.dll")
	procGlobalMemoryStatusEx = kernel32.NewProc("GlobalMemoryStatusEx")
)

type memoryStatusEx struct {
	dwLength                uint32
	dwMemoryLoad            uint32
	ullTotalPhys            uint64
	ullAvailPhys            uint64
	ullTotalPageFile        uint64
	ullAvailPageFile        uint64
	ullTotalVirtual         uint64
	ullAvailVirtual         uint64
	ullAvailExtendedVirtual uint64
}

func (c *Collector) collectRaw() protocol.HealthResponse {
	accels := []string{"cpu"}
	if len(c.acceleratorsOverride) > 0 {
		accels = make([]string, len(c.acceleratorsOverride))
		copy(accels, c.acceleratorsOverride)
	}

	var gpu *protocol.GPUInfo
	if name := readWindowsGPUName(); name != "" {
		gpu = &protocol.GPUInfo{
			Name: name,
		}
	}

	return protocol.HealthResponse{
		Status:        "ok",
		OS:            runtime.GOOS,
		Distro:        "windows",
		Arch:          runtime.GOARCH,
		Hostname:      hostName(),
		Accelerators:  accels,
		GPU:           gpu,
		Memory:        readWindowsMemory(),
		WorkerVersion: protocol.WorkerVersion,
	}
}

func readWindowsMemory() protocol.MemoryInfo {
	var ms memoryStatusEx
	ms.dwLength = uint32(unsafe.Sizeof(ms))
	r1, _, _ := procGlobalMemoryStatusEx.Call(uintptr(unsafe.Pointer(&ms)))
	if r1 == 0 {
		return protocol.MemoryInfo{}
	}
	const mib = 1024 * 1024
	totalMB := int64(ms.ullTotalPhys / mib)
	availMB := int64(ms.ullAvailPhys / mib)
	usedMB := totalMB - availMB
	if usedMB < 0 {
		usedMB = 0
	}
	return protocol.MemoryInfo{
		TotalMB:     totalMB,
		AvailableMB: availMB,
		UsedMB:      usedMB,
	}
}

func readWindowsGPUName() string {
	k, err := registry.OpenKey(
		registry.LOCAL_MACHINE,
		`SYSTEM\CurrentControlSet\Control\Class\{4d36e968-e325-11ce-bfc1-08002be10318}\0000`,
		registry.QUERY_VALUE,
	)
	if err != nil {
		return ""
	}
	defer k.Close()

	val, _, err := k.GetStringValue("DriverDesc")
	if err != nil {
		return ""
	}
	return val
}

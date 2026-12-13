//go:build linux

package telemetry

import (
	"bufio"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"

	"remote-compute-mcp/internal/protocol"
)

var cachedDistro = readOSReleaseDistro()

func (c *Collector) collectRaw() protocol.HealthResponse {
	accels := c.detectAccelerators()
	gpu := readLinuxAMDGPU()
	mem := readLinuxMemory()

	return protocol.HealthResponse{
		Status:        "ok",
		OS:            runtime.GOOS,
		Distro:        cachedDistro,
		Arch:          runtime.GOARCH,
		Hostname:      hostName(),
		Accelerators:  accels,
		GPU:           gpu,
		Memory:        mem,
		WorkerVersion: protocol.WorkerVersion,
	}
}

func (c *Collector) detectAccelerators() []string {
	if len(c.acceleratorsOverride) > 0 {
		out := make([]string, len(c.acceleratorsOverride))
		copy(out, c.acceleratorsOverride)
		return out
	}

	accels := make([]string, 0, 2)
	if hasROCmDevice() {
		accels = append(accels, "rocm")
	}
	accels = append(accels, "cpu")
	return accels
}

func hasROCmDevice() bool {
	if _, err := os.Stat("/dev/kfd"); err != nil {
		return false
	}
	matches, err := filepath.Glob("/dev/dri/renderD*")
	return err == nil && len(matches) > 0
}

func readLinuxAMDGPU() *protocol.GPUInfo {
	cards, err := filepath.Glob("/sys/class/drm/card[0-9]*/device")
	if err != nil {
		return nil
	}
	for _, devDir := range cards {
		cardName := filepath.Base(filepath.Dir(devDir))
		if strings.Contains(cardName, "-") {
			continue
		}
		vendor := strings.ToLower(strings.TrimSpace(readTextFile(filepath.Join(devDir, "vendor"))))
		vramTotalStr := strings.TrimSpace(readTextFile(filepath.Join(devDir, "mem_info_vram_total")))
		if vendor != "0x1002" && vramTotalStr == "" {
			continue
		}

		vramTotalBytes, _ := strconv.ParseFloat(vramTotalStr, 64)
		vramUsedBytes, _ := strconv.ParseFloat(strings.TrimSpace(readTextFile(filepath.Join(devDir, "mem_info_vram_used"))), 64)
		busyPct, _ := strconv.Atoi(strings.TrimSpace(readTextFile(filepath.Join(devDir, "gpu_busy_percent"))))
		pciID := strings.ToLower(strings.TrimSpace(readTextFile(filepath.Join(devDir, "device"))))

		const mib = 1024.0 * 1024.0
		totalMB := vramTotalBytes / mib
		usedMB := vramUsedBytes / mib
		freeMB := totalMB - usedMB
		if freeMB < 0 {
			freeMB = 0
		}

		tempC, powerW := readHwmon(devDir)
		name := "AMD Radeon GPU"
		if pciID == "0x7550" {
			name = "AMD Radeon RX 9070 XT (0x7550)"
		} else if pciID != "" {
			name = "AMD Radeon (" + pciID + ")"
		}

		return &protocol.GPUInfo{
			Name:        name,
			PCIID:       pciID,
			VRAMUsedMB:  round1(usedMB),
			VRAMTotalMB: round1(totalMB),
			VRAMFreeMB:  round1(freeMB),
			BusyPercent: busyPct,
			TempC:       round1(tempC),
			PowerW:      round1(powerW),
		}
	}
	return nil
}

func readHwmon(devDir string) (tempC float64, powerW float64) {
	hwmons, err := filepath.Glob(filepath.Join(devDir, "hwmon", "hwmon*"))
	if err != nil {
		return 0, 0
	}
	// Prefer hwmon with name == "amdgpu", fallback to first match with temp/power.
	for _, pass := range []bool{true, false} {
		for _, hw := range hwmons {
			if pass && strings.TrimSpace(readTextFile(filepath.Join(hw, "name"))) != "amdgpu" {
				continue
			}
			var tC, pW float64
			if rawTemp := strings.TrimSpace(readTextFile(filepath.Join(hw, "temp1_input"))); rawTemp != "" {
				if mC, err := strconv.ParseFloat(rawTemp, 64); err == nil {
					tC = mC / 1000.0
				}
			}
			for _, pfile := range []string{"power1_average", "power1_input"} {
				if rawPwr := strings.TrimSpace(readTextFile(filepath.Join(hw, pfile))); rawPwr != "" {
					if uW, err := strconv.ParseFloat(rawPwr, 64); err == nil {
						pW = uW / 1_000_000.0
						break
					}
				}
			}
			if tC > 0 || pW > 0 {
				return tC, pW
			}
		}
	}
	return 0, 0
}

func readLinuxMemory() protocol.MemoryInfo {
	f, err := os.Open("/proc/meminfo")
	if err != nil {
		return protocol.MemoryInfo{}
	}
	defer f.Close()

	var totalKB, availKB int64
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "MemTotal:") {
			totalKB = parseMeminfoKB(line)
		} else if strings.HasPrefix(line, "MemAvailable:") {
			availKB = parseMeminfoKB(line)
		}
		if totalKB > 0 && availKB > 0 {
			break
		}
	}

	totalMB := totalKB / 1024
	availMB := availKB / 1024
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

func parseMeminfoKB(line string) int64 {
	fields := strings.Fields(line)
	if len(fields) < 2 {
		return 0
	}
	v, _ := strconv.ParseInt(fields[1], 10, 64)
	return v
}

func readOSReleaseDistro() string {
	f, err := os.Open("/etc/os-release")
	if err != nil {
		return ""
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "ID=") {
			v := strings.TrimPrefix(line, "ID=")
			return strings.Trim(v, `"' `)
		}
	}
	return ""
}

func readTextFile(p string) string {
	b, err := os.ReadFile(p)
	if err != nil {
		return ""
	}
	return string(b)
}

func round1(v float64) float64 {
	return float64(int64(v*10+0.5)) / 10.0
}

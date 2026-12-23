// Package systune applies idempotent kernel network tuning at process startup:
// BBR congestion control (with fq qdisc) and enlarged TCP/UDP buffers. Living in
// the node binary — rather than install.sh — means already-deployed nodes pick
// up the tuning automatically after a panel-issued self-update, without anyone
// re-running the installer or SSH-ing into the machine.
//
// The tuning is written to /etc/sysctl.d/ (so it survives reboots) and applied
// immediately through /proc/sys. It only runs on Linux, as root, outside
// containers, and can be disabled with `runtime: sysctl_tune: false`.
package systune

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"

	"github.com/cedar2025/xboard-node/internal/nlog"
)

// ConfPath is where the persistent tuning profile is written. Exported so
// xbctl uninstall can offer to remove it.
const ConfPath = "/etc/sysctl.d/99-xboard-node.conf"

// Overridable seams for tests (and for the cross-platform build: the package
// must compile everywhere, it just no-ops outside Linux).
var (
	confPath      = ConfPath
	procSysDir    = "/proc/sys"
	memInfoPath   = "/proc/meminfo"
	dockerEnvPath = "/.dockerenv"
	containerEnv  = "/run/.containerenv" // podman
	cgroupPath    = "/proc/1/cgroup"
	goosFn        = func() string { return runtime.GOOS }
	euidFn        = os.Geteuid
	modprobeBBR   = func() error { return exec.Command("modprobe", "tcp_bbr").Run() }
)

type setting struct {
	key   string // dotted sysctl name, e.g. "net.core.rmem_max"
	value string
}

// baseSettings are the high-bandwidth profile. The 16MB socket buffer ceilings
// matter for QUIC-based protocols (Hysteria2/TUIC) and for TCP on high
// bandwidth-delay-product links; tcp_fastopen=3 enables TFO both ways.
var baseSettings = []setting{
	{"net.core.rmem_max", "16777216"},
	{"net.core.wmem_max", "16777216"},
	{"net.ipv4.tcp_rmem", "4096 87380 16777216"},
	{"net.ipv4.tcp_wmem", "4096 65536 16777216"},
	{"net.ipv4.tcp_fastopen", "3"},
}

var lowMemorySettings = []setting{
	{"net.core.rmem_max", "4194304"},
	{"net.core.wmem_max", "4194304"},
	{"net.ipv4.tcp_rmem", "4096 65536 4194304"},
	{"net.ipv4.tcp_wmem", "4096 65536 4194304"},
	{"net.ipv4.tcp_fastopen", "3"},
}

var optionalSettings = []setting{
	{"net.core.somaxconn", "8192"},
	{"net.ipv4.tcp_max_syn_backlog", "8192"},
	{"net.ipv4.tcp_fin_timeout", "15"},
	{"net.ipv4.tcp_tw_reuse", "1"},
}

// detectLowMemoryHost uses the smaller buffers only for known hosts <= 1.5 GiB.
func detectLowMemoryHost() bool {
	data, err := os.ReadFile(memInfoPath)
	if err != nil {
		return false
	}
	for line := range strings.SplitSeq(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 3 && fields[0] == "MemTotal:" && fields[2] == "kB" {
			kb, err := strconv.ParseUint(fields[1], 10, 64)
			return err == nil && kb > 0 && kb <= 1572864
		}
	}
	return false
}

func (s setting) path() string {
	return filepath.Join(procSysDir, strings.ReplaceAll(s.key, ".", "/"))
}

// bbrSettings are added only when the kernel supports the bbr congestion
// control (fq pairs with bbr as the recommended qdisc).
var bbrSettings = []setting{
	{"net.core.default_qdisc", "fq"},
	{"net.ipv4.tcp_congestion_control", "bbr"},
}

// Apply performs the tuning. enabled comes from config (runtime.sysctl_tune,
// default true). Every failure is a warning at most — tuning must never block
// the node from starting.
func Apply(enabled bool) {
	ApplyProfile(enabled, "auto")
}

// ApplyProfile applies host-wide tuning, selecting buffers by memory in auto mode.
func ApplyProfile(enabled bool, profile string) {
	if !enabled {
		nlog.Core().Info("systune: disabled by config (runtime.sysctl_tune=false)")
		return
	}
	if goosFn() != "linux" {
		return
	}
	if euidFn() != 0 {
		nlog.Core().Info("systune: not running as root, skipping kernel tuning")
		return
	}
	if inContainer() {
		nlog.Core().Info("systune: container environment detected, skipping kernel tuning (tune the host instead)")
		return
	}

	settings := make([]setting, 0, len(bbrSettings)+len(baseSettings)+len(optionalSettings))
	if bbrAvailable() {
		settings = append(settings, bbrSettings...)
	} else {
		nlog.Core().Warn("systune: kernel lacks bbr congestion control, skipping bbr/fq (buffers still applied)")
	}
	profile = strings.ToLower(strings.TrimSpace(profile))
	if profile == "lowmem" || (profile != "highbw" && detectLowMemoryHost()) {
		settings = append(settings, lowMemorySettings...)
	} else {
		settings = append(settings, baseSettings...)
	}
	for _, s := range optionalSettings {
		if _, err := os.Stat(s.path()); err == nil {
			settings = append(settings, s)
		}
	}

	writeConf(settings)
	applyRuntime(settings)
}

// writeConf persists the profile to sysctl.d so it survives reboots. The file
// is only rewritten when its content differs from the desired profile.
func writeConf(settings []setting) {
	var b strings.Builder
	b.WriteString("# Managed by xboard-node (systune). Delete this file to revert; set\n")
	b.WriteString("# `runtime: sysctl_tune: false` in config.yml to stop it being recreated.\n")
	for _, s := range settings {
		fmt.Fprintf(&b, "%s = %s\n", s.key, s.value)
	}
	desired := b.String()

	if cur, err := os.ReadFile(confPath); err == nil && string(cur) == desired {
		return
	}
	if err := os.WriteFile(confPath, []byte(desired), 0o644); err != nil {
		nlog.Core().Warn("systune: cannot write sysctl profile", "path", confPath, "error", err)
		return
	}
	nlog.Core().Info("systune: wrote kernel tuning profile", "path", confPath)
}

// applyRuntime pushes each value into the live kernel via /proc/sys. Values
// that already match are counted as applied; individual failures only warn.
func applyRuntime(settings []setting) {
	applied := 0
	for _, s := range settings {
		path := s.path()
		if cur, err := os.ReadFile(path); err == nil && strings.TrimSpace(string(cur)) == s.value {
			applied++
			continue
		}
		if err := os.WriteFile(path, []byte(s.value), 0o644); err != nil {
			nlog.Core().Warn("systune: cannot apply sysctl", "key", s.key, "error", err)
			continue
		}
		applied++
	}
	nlog.Core().Info("systune: kernel network tuning active", "applied", applied, "total", len(settings))
}

// bbrAvailable reports whether the running kernel offers bbr, loading the
// tcp_bbr module on demand when it is not already listed.
func bbrAvailable() bool {
	availPath := filepath.Join(procSysDir, "net/ipv4/tcp_available_congestion_control")
	if data, err := os.ReadFile(availPath); err == nil && strings.Contains(string(data), "bbr") {
		return true
	}
	if err := modprobeBBR(); err != nil {
		return false
	}
	data, err := os.ReadFile(availPath)
	return err == nil && strings.Contains(string(data), "bbr")
}

// inContainer detects docker/podman/k8s/lxc environments, where /proc/sys is
// namespaced or read-only and tuning belongs to the host.
func inContainer() bool {
	if _, err := os.Stat(dockerEnvPath); err == nil {
		return true
	}
	if _, err := os.Stat(containerEnv); err == nil {
		return true
	}
	data, err := os.ReadFile(cgroupPath)
	if err != nil {
		return false
	}
	s := string(data)
	return strings.Contains(s, "docker") || strings.Contains(s, "kubepods") || strings.Contains(s, "lxc")
}

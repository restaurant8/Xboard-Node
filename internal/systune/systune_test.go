package systune

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// setupFakeSystem redirects every seam to a temp directory that mimics a Linux
// host: a /proc/sys tree with writable files and no container markers.
// availCC is the content of tcp_available_congestion_control.
func setupFakeSystem(t *testing.T, availCC string) (procDir, conf string) {
	t.Helper()
	root := t.TempDir()

	procDir = filepath.Join(root, "proc", "sys")
	conf = filepath.Join(root, "etc", "99-xboard-node.conf")
	if err := os.MkdirAll(filepath.Dir(conf), 0o755); err != nil {
		t.Fatal(err)
	}

	// Create every /proc/sys file the settings touch, plus the availability file.
	keys := make([]setting, 0, len(baseSettings)+len(bbrSettings))
	keys = append(keys, baseSettings...)
	keys = append(keys, bbrSettings...)
	for _, s := range keys {
		p := filepath.Join(procDir, strings.ReplaceAll(s.key, ".", "/"))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte("0\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	availPath := filepath.Join(procDir, "net/ipv4/tcp_available_congestion_control")
	if err := os.WriteFile(availPath, []byte(availCC+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	origConf, origProc, origMemInfo := confPath, procSysDir, memInfoPath
	origDocker, origPodman, origCgroup := dockerEnvPath, containerEnv, cgroupPath
	origGoos, origEuid, origModprobe := goosFn, euidFn, modprobeBBR
	confPath = conf
	procSysDir = procDir
	memInfoPath = filepath.Join(root, "proc", "meminfo")
	dockerEnvPath = filepath.Join(root, "nonexistent-dockerenv")
	containerEnv = filepath.Join(root, "nonexistent-containerenv")
	cgroupPath = filepath.Join(root, "nonexistent-cgroup")
	goosFn = func() string { return "linux" }
	euidFn = func() int { return 0 }
	modprobeBBR = func() error { return os.ErrNotExist }
	t.Cleanup(func() {
		confPath, procSysDir, memInfoPath = origConf, origProc, origMemInfo
		dockerEnvPath, containerEnv, cgroupPath = origDocker, origPodman, origCgroup
		goosFn, euidFn, modprobeBBR = origGoos, origEuid, origModprobe
	})
	return procDir, conf
}

func TestApplyLowMemoryAutoProfile(t *testing.T) {
	procDir, conf := setupFakeSystem(t, "bbr")
	if err := os.WriteFile(memInfoPath, []byte("MemTotal: 1004544 kB\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, s := range optionalSettings[:2] {
		if err := os.WriteFile(s.path(), []byte("0"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	Apply(true)
	data, err := os.ReadFile(conf)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []setting{
		{"net.core.rmem_max", "4194304"}, {"net.core.wmem_max", "4194304"},
		{"net.ipv4.tcp_rmem", "4096 65536 4194304"}, {"net.ipv4.tcp_wmem", "4096 65536 4194304"},
		{"net.ipv4.tcp_fastopen", "3"}, {"net.core.somaxconn", "8192"}, {"net.ipv4.tcp_max_syn_backlog", "8192"},
	} {
		if got := readProc(t, procDir, s.key); got != s.value || !strings.Contains(string(data), s.key+" = "+s.value+"\n") {
			t.Errorf("expected %s = %s in proc and profile, got %q and %s", s.key, s.value, got, data)
		}
	}
	for _, s := range optionalSettings[2:] {
		if _, err := os.Stat(s.path()); !os.IsNotExist(err) || strings.Contains(string(data), s.key) {
			t.Errorf("unavailable setting %s should be skipped", s.key)
		}
	}
}

func TestApplyExplicitProfileOverride(t *testing.T) {
	procDir, _ := setupFakeSystem(t, "bbr")
	for _, tc := range []struct{ memory, profile, want string }{
		{"1004544 kB", "highbw", "16777216"},
		{"4194304 kB", "lowmem", "4194304"},
		{"1572864 kB", "", "4194304"},
		{"1572865 kB", "auto", "16777216"},
		{"bad kB", "auto", "16777216"},
		{"12 MB", "auto", "16777216"},
	} {
		if err := os.WriteFile(memInfoPath, []byte("MemTotal: "+tc.memory+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		ApplyProfile(true, tc.profile)
		if got := readProc(t, procDir, "net.core.rmem_max"); got != tc.want {
			t.Errorf("memory=%q profile=%q: got %s, want %s", tc.memory, tc.profile, got, tc.want)
		}
	}
}

func readProc(t *testing.T, procDir, key string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(procDir, strings.ReplaceAll(key, ".", "/")))
	if err != nil {
		t.Fatalf("read %s: %v", key, err)
	}
	return strings.TrimSpace(string(data))
}

func TestApplyWithBBR(t *testing.T) {
	procDir, conf := setupFakeSystem(t, "reno cubic bbr")

	Apply(true)

	data, err := os.ReadFile(conf)
	if err != nil {
		t.Fatalf("profile not written: %v", err)
	}
	for _, want := range []string{"net.ipv4.tcp_congestion_control = bbr", "net.core.default_qdisc = fq", "net.core.rmem_max = 16777216"} {
		if !strings.Contains(string(data), want) {
			t.Errorf("profile missing %q:\n%s", want, data)
		}
	}
	if got := readProc(t, procDir, "net.ipv4.tcp_congestion_control"); got != "bbr" {
		t.Errorf("tcp_congestion_control = %q, want bbr", got)
	}
	if got := readProc(t, procDir, "net.core.rmem_max"); got != "16777216" {
		t.Errorf("rmem_max = %q, want 16777216", got)
	}
}

func TestApplyWithoutBBRSkipsCongestionControl(t *testing.T) {
	procDir, conf := setupFakeSystem(t, "reno cubic")

	Apply(true)

	data, err := os.ReadFile(conf)
	if err != nil {
		t.Fatalf("profile not written: %v", err)
	}
	if strings.Contains(string(data), "bbr") {
		t.Errorf("profile should not mention bbr when unavailable:\n%s", data)
	}
	if !strings.Contains(string(data), "net.core.rmem_max = 16777216") {
		t.Errorf("buffer settings must still be applied:\n%s", data)
	}
	// The live congestion control value must be untouched.
	if got := readProc(t, procDir, "net.ipv4.tcp_congestion_control"); got != "0" {
		t.Errorf("tcp_congestion_control = %q, want untouched (0)", got)
	}
}

func TestApplyIsIdempotent(t *testing.T) {
	_, conf := setupFakeSystem(t, "bbr")

	Apply(true)
	first, err := os.Stat(conf)
	if err != nil {
		t.Fatal(err)
	}
	// Make a rewrite detectable regardless of mtime resolution.
	if err := os.Chtimes(conf, first.ModTime(), first.ModTime()); err != nil {
		t.Fatal(err)
	}

	Apply(true)
	second, err := os.Stat(conf)
	if err != nil {
		t.Fatal(err)
	}
	if !second.ModTime().Equal(first.ModTime()) {
		t.Error("profile was rewritten although content is unchanged")
	}
}

func TestApplyDisabled(t *testing.T) {
	_, conf := setupFakeSystem(t, "bbr")

	Apply(false)

	if _, err := os.Stat(conf); !os.IsNotExist(err) {
		t.Error("profile must not be written when disabled")
	}
}

func TestApplySkipsInContainer(t *testing.T) {
	root := t.TempDir()
	_, conf := setupFakeSystem(t, "bbr")

	marker := filepath.Join(root, ".dockerenv")
	if err := os.WriteFile(marker, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	orig := dockerEnvPath
	dockerEnvPath = marker
	defer func() { dockerEnvPath = orig }()

	Apply(true)

	if _, err := os.Stat(conf); !os.IsNotExist(err) {
		t.Error("profile must not be written inside a container")
	}
}

func TestApplySkipsNonRoot(t *testing.T) {
	_, conf := setupFakeSystem(t, "bbr")
	euidFn = func() int { return 1000 }

	Apply(true)

	if _, err := os.Stat(conf); !os.IsNotExist(err) {
		t.Error("profile must not be written without root")
	}
}

func TestBBRLoadedViaModprobe(t *testing.T) {
	procDir, conf := setupFakeSystem(t, "reno cubic")

	// modprobe succeeds and makes bbr appear in the availability list.
	modprobeBBR = func() error {
		availPath := filepath.Join(procDir, "net/ipv4/tcp_available_congestion_control")
		return os.WriteFile(availPath, []byte("reno cubic bbr\n"), 0o644)
	}

	Apply(true)

	data, err := os.ReadFile(conf)
	if err != nil {
		t.Fatalf("profile not written: %v", err)
	}
	if !strings.Contains(string(data), "net.ipv4.tcp_congestion_control = bbr") {
		t.Errorf("bbr should be enabled after successful modprobe:\n%s", data)
	}
}

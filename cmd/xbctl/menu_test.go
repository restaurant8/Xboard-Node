package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
)

func testMenu(input string) (*interactiveMenu, *bytes.Buffer) {
	out := new(bytes.Buffer)
	return &interactiveMenu{in: bufio.NewReader(strings.NewReader(input)), out: out}, out
}

func writeTestFile(t *testing.T, path, content string, mode os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), mode); err != nil {
		t.Fatal(err)
	}
}

func readTestFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// Never execute the host's systemctl or use the live installation.
func menuSandbox(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	cfg, creds, meta, status := defaultConfigPath, defaultCredentialsPath, defaultMetaPath, statusPath
	t.Cleanup(func() {
		defaultConfigPath, defaultCredentialsPath, defaultMetaPath, statusPath = cfg, creds, meta, status
	})
	defaultConfigPath = filepath.Join(dir, "config.yml")
	defaultCredentialsPath = filepath.Join(dir, "credentials.env")
	defaultMetaPath = filepath.Join(dir, "install-meta.json")
	statusPath = filepath.Join(dir, "status.json")
	t.Setenv("PATH", dir)
	t.Setenv("COMMANDS", filepath.Join(dir, "commands"))
	writeTestFile(t, filepath.Join(dir, "systemctl"), `#!/bin/sh
echo "$*" >> "$COMMANDS"
case "$1" in
  is-active) echo active ;;
  is-enabled) echo enabled ;;
esac
`, 0o700)
	return dir
}

func TestMenuNonRootCanBrowseAndRecover(t *testing.T) {
	menuSandbox(t)
	m, out := testMenu("  3  \n\n4\n\n0\n")
	if err := m.run(); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"运行中 (active)", "enabled", "未启用", "[提示] 此操作需要 root 权限，请使用 sudo xb 运行", defaultConfigPath} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("missing %q in %s", want, out)
		}
	}
	if strings.Count(out.String(), "Xboard-Node 管理菜单") != 3 || strings.Contains(readTestFile(t, os.Getenv("COMMANDS")), "restart") {
		t.Fatal("permission failure must return to menu without changing service state")
	}
	for _, action := range []string{"1", "2", "3", "7", "8", "9", "10", "11", "12", "13", "14"} {
		if !errors.Is(m.action(action), errRootRequired) {
			t.Errorf("action %s allowed without root", action)
		}
	}
}

func TestMenuServiceActionsAndConfirmations(t *testing.T) {
	menuSandbox(t)
	m, _ := testMenu("\ny\n")
	m.root = true
	for _, n := range []string{"1", "2", "2", "3", "11", "12"} {
		if err := m.action(n); err != nil {
			t.Fatalf("action %s: %v", n, err)
		}
	}
	want := `start xboard-node.service
is-active xboard-node.service
is-active xboard-node.service
stop xboard-node.service
restart xboard-node.service
is-active xboard-node.service
is-active xboard-node.service
enable xboard-node.service
disable xboard-node.service
`
	if got := readTestFile(t, os.Getenv("COMMANDS")); got != want {
		t.Fatalf("commands = %q", got)
	}
}

func TestMenuServiceDoesNotAcceptTransientActiveWithoutProbe(t *testing.T) {
	dir := menuSandbox(t)
	writeTestFile(t, defaultConfigPath, "health_port: 0\n", 0o600)
	writeTestFile(t, filepath.Join(dir, "systemctl"), `#!/bin/sh
if [ ! -f "$COMMANDS" ]; then
  echo active > "$COMMANDS"
  echo active
  exit 0
fi
echo failed
exit 3
`, 0o700)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	health, err := waitForService(ctx)
	if err == nil || health != "" || !strings.Contains(err.Error(), "failed") || !strings.Contains(err.Error(), "诊断日志") {
		t.Fatalf("transient start was not diagnosed: health=%q, err=%v", health, err)
	}
}

func TestMenuServiceRequiresActiveWithHealthyProbe(t *testing.T) {
	dir := menuSandbox(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	port := strings.TrimPrefix(srv.URL, "http://127.0.0.1:")
	writeTestFile(t, defaultConfigPath, "health_port: "+port+"\n", 0o600)
	activeCtx, stop := context.WithTimeout(t.Context(), 3*time.Second)
	defer stop()
	if health, err := waitForService(activeCtx); err != nil || health != "ok" {
		t.Fatalf("active service: health=%q, err=%v", health, err)
	}
	writeTestFile(t, filepath.Join(dir, "systemctl"), "#!/bin/sh\necho inactive\nexit 3\n", 0o700)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if _, err := waitForService(ctx); err == nil || !strings.Contains(err.Error(), "inactive") {
		t.Fatalf("an unrelated healthy endpoint masked an inactive unit: %v", err)
	}
}

func TestMenuHostOverview(t *testing.T) {
	proc := t.TempDir()
	writeTestFile(t, filepath.Join(proc, "loadavg"), "0.15 0.22 0.33 2/50 100\n", 0o600)
	writeTestFile(t, filepath.Join(proc, "meminfo"), "MemAvailable: 262144 kB\nMemTotal: 1048576 kB\n", 0o600)
	writeTestFile(t, filepath.Join(proc, "sys/net/ipv4/tcp_congestion_control"), "bbr\n", 0o600)
	writeTestFile(t, filepath.Join(proc, "sys/net/core/rmem_max"), "4194304\n", 0o600)
	load, mem, net := hostOverview(proc)
	if load != "0.15 0.22 0.33" || mem != "768 / 1024 MB" || net != "BBR | 缓冲上限 4MB (1H1G 安全档)" {
		t.Fatal(load, mem, net)
	}
}

func TestMenuHealthRespectsDeadline(t *testing.T) {
	menuSandbox(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer srv.Close()
	port := strings.TrimPrefix(srv.URL, "http://127.0.0.1:")
	writeTestFile(t, defaultConfigPath, "health_port: "+port+"\n", 0o600)
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	if got := instanceAwareHealthContext(ctx); got != "down" || time.Since(start) > time.Second {
		t.Fatalf("health check did not honor deadline: %s", got)
	}
}

func TestMenuDiagnostics(t *testing.T) {
	dir := menuSandbox(t)
	writeTestFile(t, filepath.Join(dir, "journalctl"), `#!/bin/sh
echo "$*" >> "$COMMANDS"
if [ "$1" = "-k" ]; then
  echo "unrelated kernel line"
  echo "Out of memory: Killed process 1234 (xboard-node)"
fi
`, 0o700)
	m, out := testMenu("")
	if err := m.action("6"); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "Killed process 1234") || strings.Contains(out.String(), "unrelated") ||
		!strings.Contains(readTestFile(t, os.Getenv("COMMANDS")), "-u xboard-node.service -p warning..emerg -n 100 --no-pager") {
		t.Fatal(out)
	}
}

func TestMenuBindingWizardAndRemoval(t *testing.T) {
	menuSandbox(t)
	writeTestFile(t, defaultConfigPath, `runtime: {sysctl_tune: false, sysctl_profile: auto}
instances:
  - panel: {url: "https://panel.test", token_env: KEY, node_id: 1}
    runtime: {sysctl_tune: true, sysctl_profile: lowmem}
`, 0o600)
	writeTestFile(t, defaultCredentialsPath, "KEY=not-shown==\n", 0o600)
	m, out := testMenu("\n\n\n2\n2\n2\nn\n2\ny\n")
	m.root = true
	if err := m.action("7"); err != nil {
		t.Fatal(err)
	}
	instances, err := readBindings(defaultConfigPath)
	if err != nil || len(instances) != 2 || instances[1].Kernel.Type != "xray" {
		t.Fatalf("add-node: %v, %d instances", err, len(instances))
	}
	if !strings.Contains(out.String(), "复用 [https://panel.test]") || !strings.Contains(out.String(), "回车复用同一面板") ||
		strings.Contains(out.String(), "not-shown") || strings.Contains(readTestFile(t, defaultConfigPath), "not-shown") {
		t.Fatal("wizard must offer safe reuse and keep the secret out of output and YAML")
	}
	creds, _, err := readCredentials(defaultCredentialsPath)
	if err != nil || creds[instances[1].Panel.TokenEnv] != "not-shown==" {
		t.Fatal("new instance did not receive existing token")
	}
	if err := m.action("8"); err != nil || !strings.Contains(bindingSummary(), "2 个实例") {
		t.Fatal("declining removal must keep both instances", err)
	}
	if err := m.action("8"); err != nil {
		t.Fatal(err)
	}
	root, err := loadWritableRootConfig(defaultConfigPath)
	if err != nil || len(root.Instances) != 1 || root.Instances[0].Panel.NodeID != 1 {
		t.Fatal("wrong instance removed", err)
	}
	if root.Runtime.SysctlTuneEnabled() || root.Runtime.SysctlProfile != "auto" ||
		!root.Instances[0].Runtime.SysctlTuneEnabled() || root.Instances[0].Runtime.SysctlProfile != "lowmem" {
		t.Fatal("runtime settings lost in binding round trip")
	}
	if got := readTestFile(t, defaultCredentialsPath); got != "KEY=not-shown==\n" {
		t.Fatal("removal should only prune the selected credentials")
	}
}

func TestMenuBindingReadsPastedTokenFromBuffer(t *testing.T) {
	m, out := testMenu("1\nhttps://panel.test\npasted-token\n12\n2\n")
	m.tty = true
	mode, args, err := m.bindingArgs(nil, "")
	want := []string{"--panel-url", "https://panel.test", "--token", "pasted-token", "--node-id", "12", "--kernel", "xray"}
	if err != nil || mode != "node" || !slices.Equal(args, want) {
		t.Fatalf("pasted binding input was not consumed in order: %v", err)
	}
	if strings.Contains(out.String(), "pasted-token") {
		t.Fatal("binding wizard printed the pasted token")
	}
}

func TestMenuBindingValidation(t *testing.T) {
	menuSandbox(t)
	const panel = "https://panel.test"
	node := config.Config{Panel: config.PanelConfig{URL: panel, NodeID: 4, TokenEnv: "NODE"}}
	machine := config.Config{Panel: config.PanelConfig{URL: panel}, Machine: &config.MachineConfig{MachineID: 7, TokenEnv: "MACHINE"}}
	writeTestFile(t, defaultCredentialsPath, "NODE=abc\nMACHINE=def\n", 0o600)
	m, _ := testMenu("2\n\n\n8\n\n")
	mode, args, err := m.bindingArgs([]config.Config{node, machine}, defaultCredentialsPath)
	if err != nil || mode != "machine" || !slices.Equal(args, []string{"--panel-url", panel, "--token", "def", "--machine-id", "8", "--kernel", "singbox"}) {
		t.Fatalf("machine wizard did not select the matching token: %v", err)
	}
	for _, input := range []string{"2\n\n\n8\n\n", "1\nhttps://other.test\n\n8\n\n", "1\n\n\n3a\n\n", "1\n\n\n0\n\n", "1\n\n\n-1\n\n", "1\n\n"} {
		m, _ := testMenu(input)
		if _, _, err := m.bindingArgs([]config.Config{node}, defaultCredentialsPath); err == nil {
			t.Errorf("accepted invalid or incomplete wizard input %q", input)
		}
	}
}

func TestLegacyRemovalDoesNotResurrectLastBinding(t *testing.T) {
	menuSandbox(t)
	writeTestFile(t, defaultConfigPath, "panel: {url: 'https://panel.test', node_id: 7, token: private}\nruntime: {sysctl_tune: false}\n", 0o600)
	m, _ := testMenu("1\ny\n")
	if err := m.deleteBinding(); err != nil {
		t.Fatal(err)
	}
	if rows, err := readBindings(defaultConfigPath); err != nil || len(rows) != 0 || strings.Contains(readTestFile(t, defaultConfigPath), "private") {
		t.Fatal("removed legacy panel still present", err)
	}
	if !strings.Contains(readTestFile(t, os.Getenv("COMMANDS")), "stop xboard-node.service") {
		t.Fatal("last binding should stop service")
	}
}

func TestMenuProfilesAndConfigPreserveLayout(t *testing.T) {
	menuSandbox(t)
	writeTestFile(t, defaultConfigPath, `# keep this
extra: custom
instances:
  - panel: {url: "https://panel.test", token: inline, node_id: 1}
    runtime: {gomemlimit: 256MiB, sysctl_tune: false}
    kernel: {type: singbox}
    log: {level: warn}
`, 0o600)
	m, _ := testMenu("1\n2\n\n2\ndebug\n\n")
	for range 2 {
		if err := m.configure(); err != nil {
			t.Fatal(err)
		}
	}
	for _, profile := range []string{"lowmem", "highbw", "lowmem", "auto", "off"} {
		if err := saveProfile(defaultConfigPath, profile); err != nil {
			t.Fatal(err)
		}
		root, err := config.LoadRoot(defaultConfigPath)
		if err != nil {
			t.Fatal(err)
		}
		inst := root.Instances[0]
		if inst.Kernel.Type != "xray" || inst.Log.Level != "debug" || inst.Panel.Token != "inline" {
			t.Fatalf("common settings or credential lost after %s", profile)
		}
		for _, rt := range []config.RuntimeConfig{root.Runtime, inst.Runtime} {
			if rt.SysctlTuneEnabled() != (profile != "off") || (profile != "off" && rt.SysctlProfile != profile) {
				t.Fatalf("%s: wrong tuning state %+v", profile, rt)
			}
			if profile == "lowmem" && (rt.GoMemLimit != "450MiB" || rt.GoGCPercent != 75) {
				t.Fatalf("low-memory preset missing: %+v", rt)
			}
			if profile != "lowmem" && (rt.GoMemLimit != "" || rt.GoGCPercent != 0) {
				t.Fatalf("low-memory settings persisted after %s", profile)
			}
		}
	}
	if got := readTestFile(t, defaultConfigPath); !strings.Contains(got, "# keep this") || !strings.Contains(got, "extra: custom") {
		t.Fatalf("unrelated fields lost: %s", got)
	}
}

func TestMenuEditorValidation(t *testing.T) {
	dir := menuSandbox(t)
	const original = "log: {level: info}\n"
	writeTestFile(t, defaultConfigPath, original, 0o600)
	for _, input := range []string{"", "bad: [", "log: true", "a: b\n---\nother: 1"} {
		err := editConfigFile(defaultConfigPath, func(path string) error {
			return os.WriteFile(path, []byte(input), 0o600)
		})
		if err == nil || readTestFile(t, defaultConfigPath) != original {
			t.Fatalf("editor accepted invalid document %q", input)
		}
	}
	t.Setenv("EDITOR", "test-editor --flag")
	writeTestFile(t, filepath.Join(dir, "test-editor"), "#!/bin/sh\necho 'log: {level: error}' > \"$2\"\n", 0o700)
	m, _ := testMenu("3\nn\n")
	if err := m.configure(); err != nil || !strings.Contains(readTestFile(t, defaultConfigPath), "error") {
		t.Fatal("editor command was not applied", err)
	}
}

func TestPublicStatusHidesURLSecrets(t *testing.T) {
	menuSandbox(t)
	inst := config.Config{Panel: config.PanelConfig{URL: "https://user:secret@panel.test/secret-path?token=secret", Token: "secret", NodeID: 1}}
	if err := config.WriteStatus(statusPath, "v1", []*config.Config{&inst}); err != nil {
		t.Fatal(err)
	}
	meta, err := loadInstallMeta(statusPath)
	if err != nil || len(meta.Instances) != 1 || meta.Instances[0].PanelURL != "https://panel.test" || strings.Contains(readTestFile(t, statusPath), "secret") {
		t.Fatal("invalid public status", err)
	}
}

func TestMenuReadsEOFOnce(t *testing.T) {
	menuSandbox(t)
	m, _ := testMenu("")
	if !errors.Is(m.run(), io.EOF) {
		t.Fatal("empty input should exit")
	}
}

func TestMenuUninstallRequiresLiteralYes(t *testing.T) {
	for _, tc := range []struct {
		input string
		want  []string
	}{
		{"1\nyes\n", []string{"--yes"}},
		{"2\nyes\n", []string{"--yes", "--purge"}},
		{"2\ny\n", nil},
		{"1\n\n", nil},
		{"2\nYES\n", nil},
	} {
		m, _ := testMenu(tc.input)
		args, err := m.uninstallArgs()
		if err != nil || !slices.Equal(args, tc.want) {
			t.Errorf("confirmation %q produced %v, %v", tc.input, args, err)
		}
	}
}

func TestMenuInterruptReturnsFromLogs(t *testing.T) {
	// A separate test process isolates SIGINT from other tests and the runner.
	if os.Getenv("XBCTL_TEST_LOG_CHILD") == "1" {
		dir := menuSandbox(t)
		writeTestFile(t, filepath.Join(dir, "journalctl"), `#!/bin/sh
echo "$*" >> "$COMMANDS"
kill -INT "$PPID"
exec /bin/sleep 10
`, 0o700)
		m, out := testMenu("5\n0\n")
		if err := m.run(); err != nil {
			t.Fatal(err)
		}
		if strings.Count(out.String(), "Xboard-Node 管理菜单") != 2 ||
			!strings.Contains(readTestFile(t, os.Getenv("COMMANDS")), "-u xboard-node.service -n 50 -f") {
			t.Fatalf("did not return directly from logs: %s", out)
		}
		return
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMenuInterruptReturnsFromLogs$")
	cmd.Env = append(os.Environ(), "XBCTL_TEST_LOG_CHILD=1")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("log interrupt failed: %v\n%s", err, out)
	}
}

func TestRebindPreservesRuntimeAndOtherSettings(t *testing.T) {
	menuSandbox(t)
	writeTestFile(t, defaultConfigPath, `kernel: {custom_config: /tmp/base.json}
runtime: {sysctl_tune: false}
instances:
  - panel: {url: "https://panel.test", token_env: KEY, node_id: 1}
    kernel: {type: singbox, config_dir: /srv/custom}
    health_port: 45000
    runtime: {gomemlimit: 1GiB, sysctl_tune: false, sysctl_profile: highbw}
  - panel: {url: "https://another.test", token: inline, node_id: 4}
    runtime: {sysctl_profile: lowmem}
`, 0o600)
	if err := runConfigInit([]string{"--mode", "node", "--config", defaultConfigPath, "--panel-url", "https://panel.test",
		"--node-id", "1", "--token", "new", "--credentials-out", defaultCredentialsPath}); err != nil {
		t.Fatal(err)
	}
	root, err := loadWritableRootConfig(defaultConfigPath)
	if err != nil || len(root.Instances) != 2 {
		t.Fatalf("rebind: %v", err)
	}
	first := root.Instances[0]
	if root.Runtime.SysctlTuneEnabled() || first.Runtime.SysctlTuneEnabled() || first.Runtime.SysctlProfile != "highbw" ||
		first.Runtime.GoMemLimit != "1GiB" || root.Kernel.CustomConfig != "/tmp/base.json" || first.Kernel.ConfigDir != "/srv/custom" ||
		first.HealthPort != 45000 || root.Instances[1].Panel.Token != "inline" || root.Instances[1].Runtime.SysctlProfile != "lowmem" {
		t.Fatal("rebind discarded existing configuration")
	}
}

func TestMenuHighBandwidthKeepsLargerCustomLimit(t *testing.T) {
	menuSandbox(t)
	writeTestFile(t, defaultConfigPath, "runtime: {sysctl_tune: false, gomemlimit: 1GiB, gogc: 88}\n", 0o600)
	if err := saveProfile(defaultConfigPath, "highbw"); err != nil {
		t.Fatal(err)
	}
	root, err := loadWritableRootConfig(defaultConfigPath)
	if err != nil || !root.Runtime.SysctlTuneEnabled() || root.Runtime.GoMemLimit != "1GiB" || root.Runtime.GoGCPercent != 88 {
		t.Fatalf("high bandwidth should preserve larger custom limits: %v", err)
	}
}

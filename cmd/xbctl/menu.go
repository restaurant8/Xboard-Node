package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/cedar2025/xboard-node/internal/buildinfo"
	"golang.org/x/term"
)

type interactiveMenu struct {
	in   *bufio.Reader
	out  io.Writer
	tty  bool
	root bool
}

func runInteractiveMenu() error {
	m := interactiveMenu{
		in: bufio.NewReader(os.Stdin), out: os.Stdout,
		tty:  term.IsTerminal(int(os.Stdin.Fd())) && term.IsTerminal(int(os.Stdout.Fd())),
		root: os.Geteuid() == 0,
	}
	err := m.run()
	if errors.Is(err, io.EOF) {
		return nil
	}
	return err
}

func (m *interactiveMenu) style(code, s string) string {
	if !m.tty {
		return s
	}
	return "\033[" + code + "m" + s + "\033[0m"
}

func (m *interactiveMenu) prompt(label string) (string, error) {
	fmt.Fprint(m.out, label)
	line, err := m.in.ReadString('\n')
	return strings.TrimSpace(line), err
}

func (m *interactiveMenu) confirm(label string) (bool, error) {
	answer, err := m.prompt(label + " [y/N] ")
	return strings.EqualFold(answer, "y") || strings.EqualFold(answer, "yes"), err
}

func (m *interactiveMenu) choose(label, fallback string, choices ...string) (string, error) {
	answer, err := m.prompt(label)
	if err != nil {
		return "", err
	}
	if answer == "" {
		answer = fallback
	}
	for _, choice := range choices {
		if answer == choice {
			return answer, nil
		}
	}
	return "", errors.New("选项无效，请重新选择")
}

const menuOptions = `
  1  启动服务                     8  删除已有绑定
  2  停止服务                     9  修改常用配置
  3  重启服务                    10  1H1G 性能与网络调优
  4  查看详细状态与节点列表      11  设置开机自启
  5  查看实时滚动日志            12  取消开机自启
  6  查看最近错误与断连诊断      13  在线升级 / 切换版本
  7  添加节点 / 整机绑定         14  卸载 Xboard-Node

  0  退出菜单
`

func (m *interactiveMenu) run() error {
	for {
		m.dashboard()
		fmt.Fprint(m.out, menuOptions)
		choice, err := m.prompt("请选择 [0-14]  ")
		if err != nil || choice == "0" {
			return err
		}
		if choice == "" {
			continue
		}
		err = m.action(choice)
		switch {
		case errors.Is(err, io.EOF):
			return nil
		case errors.Is(err, errRootRequired):
			fmt.Fprintln(m.out, m.style("1;33", "[提示] 此操作需要 root 权限，请使用 sudo xb 运行"))
		case err != nil:
			fmt.Fprintln(m.out, m.style("31", "[错误] "+err.Error()))
		case choice == "5":
			continue
		}
		if _, err := m.prompt("\n按回车返回主菜单…"); err != nil {
			return err
		}
	}
}

var errRootRequired = errors.New("root required")

func (m *interactiveMenu) action(choice string) error {
	switch choice {
	case "1", "2", "3", "7", "8", "9", "10", "11", "12", "13", "14":
		if !m.root {
			return errRootRequired
		}
	}
	switch choice {
	case "1":
		return m.service("start")
	case "2":
		ok, err := m.confirm("停止服务将断开现有连接，确认停止？")
		if err != nil || !ok {
			return err
		}
		return m.service("stop")
	case "3":
		return m.service("restart")
	case "4":
		fmt.Fprintln(m.out, "配置文件", defaultConfigPath)
		return runStatus()
	case "5":
		return m.followLogs()
	case "6":
		return m.diagnostics()
	case "7":
		return m.addBinding()
	case "8":
		return m.deleteBinding()
	case "9":
		return m.configure()
	case "10":
		return m.tune()
	case "11":
		return m.service("enable")
	case "12":
		return m.service("disable")
	case "13":
		return m.upgrade()
	case "14":
		return m.uninstall()
	default:
		return errors.New("请输入 0 到 14 之间的菜单编号")
	}
}

func (m *interactiveMenu) dashboard() {
	if m.tty {
		fmt.Fprint(m.out, "\033[2J\033[H")
	}
	fmt.Fprintf(m.out, "%s   %s  ·  %s/%s\n", m.style("1;36", "Xboard-Node 管理菜单"), buildinfo.Version, runtime.GOOS, runtime.GOARCH)
	fmt.Fprintln(m.out, m.style("36", strings.Repeat("─", 58)))
	state := systemctlState()
	status := m.style("31", "○ 未运行 ("+state+")")
	if state == "active" {
		status = m.style("32", "● 运行中 (active)")
	}
	enabled, _ := exec.Command("systemctl", "is-enabled", serviceName).Output()
	boot := strings.TrimSpace(string(enabled))
	if boot == "" {
		boot = "未知"
	}
	fmt.Fprintf(m.out, "服务  %s    开机自启  %s\n", status, boot)
	fmt.Fprintf(m.out, "健康  %s    已绑定  %s\n", m.healthLabel(instanceAwareHealth()), bindingSummary())
	load, memory, network := hostOverview("/proc")
	fmt.Fprintf(m.out, "负载  %s    内存  %s\n网络  %s\n", load, memory, network)
	fmt.Fprintln(m.out, m.style("36", strings.Repeat("─", 58)))
}

func (m *interactiveMenu) healthLabel(health string) string {
	switch health {
	case "ok":
		return m.style("32", "● 正常 (ok)")
	case "down":
		return m.style("31", "○ 异常 (down)")
	default:
		return "未启用"
	}
}

func hostOverview(proc string) (load, memory, network string) {
	read := func(name string) string {
		data, _ := os.ReadFile(proc + "/" + name)
		return strings.TrimSpace(string(data))
	}
	load, memory, network = "未知", "未知", "未知"
	if fields := strings.Fields(read("loadavg")); len(fields) >= 3 {
		load = strings.Join(fields[:3], " ")
	}
	var total, available uint64
	var hasAvailable bool
	for line := range strings.SplitSeq(read("meminfo"), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 3 || fields[2] != "kB" {
			continue
		}
		value, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			continue
		}
		switch fields[0] {
		case "MemTotal:":
			total = value
		case "MemAvailable:":
			available, hasAvailable = value, true
		}
	}
	if total > 0 && hasAvailable && available <= total {
		memory = fmt.Sprintf("%d / %d MB", (total-available)/1024, total/1024)
	}
	if cc := read("sys/net/ipv4/tcp_congestion_control"); cc != "" {
		network = strings.ToUpper(cc)
	}
	if n, err := strconv.ParseUint(read("sys/net/core/rmem_max"), 10, 64); err == nil {
		if n%(1<<20) == 0 {
			network += fmt.Sprintf(" | 缓冲上限 %dMB", n>>20)
		} else {
			network += fmt.Sprintf(" | 缓冲上限 %dKB", n>>10)
		}
		if n == 4<<20 {
			network += " (1H1G 安全档)"
		}
	}
	return
}

func (m *interactiveMenu) service(action string) error {
	if err := runCommand("systemctl", action, serviceName); err != nil {
		return err
	}
	if action != "start" && action != "restart" {
		fmt.Fprintln(m.out, "服务设置已更新。")
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	health, err := waitForService(ctx)
	if err != nil {
		return err
	}
	fmt.Fprintln(m.out, "服务已启动，健康探针", m.healthLabel(health))
	return nil
}

func waitForService(ctx context.Context) (string, error) {
	state, lastHealth := "unknown", ""
	for ctx.Err() == nil {
		current := systemctlStateContext(ctx)
		if ctx.Err() != nil {
			break
		}
		state = current
		if state == "active" {
			health := instanceAwareHealthContext(ctx)
			// Without a probe, require two consecutive active observations.
			if health == "ok" || (health == "disabled" && lastHealth == "disabled") {
				return health, nil
			}
			lastHealth = health
		} else {
			lastHealth = ""
		}
		select {
		case <-ctx.Done():
		case <-time.After(500 * time.Millisecond):
		}
	}
	if lastHealth == "down" {
		return "", errors.New("服务健康检查超时，请查看菜单 6 的断连诊断日志")
	}
	return "", fmt.Errorf("服务启动确认超时（systemd 状态 %s），请查看菜单 6 的断连诊断日志", state)
}

func (m *interactiveMenu) followLogs() error {
	// Catch Ctrl+C only during journalctl. CommandContext also stops the child
	// if the parent alone received SIGINT (e.g. a terminal multiplexer).
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	cmd := exec.CommandContext(ctx, "journalctl", "-u", serviceName, "-n", "50", "-f")
	cmd.Stdout, cmd.Stderr = m.out, m.out
	fmt.Fprintln(m.out, "实时日志 · 按 Ctrl+C 返回主菜单")
	err := cmd.Run()
	if ctx.Err() != nil {
		return nil
	}
	return err
}

func (m *interactiveMenu) diagnostics() error {
	fmt.Fprintln(m.out, "最近 100 条警告及错误")
	err := runCommand("journalctl", "-u", serviceName, "-p", "warning..emerg", "-n", "100", "--no-pager")
	fmt.Fprintln(m.out, "\n内核内存不足 (OOM) 记录")
	log, kernelErr := exec.Command("journalctl", "-k", "-n", "1000", "--no-pager").Output()
	if kernelErr != nil || len(log) == 0 || strings.TrimSpace(string(log)) == "-- No entries --" {
		log, kernelErr = exec.Command("dmesg").Output()
	}
	if kernelErr != nil {
		fmt.Fprintln(m.out, "无法读取内核日志，请检查日志权限。")
		return err
	}
	found := false
	for line := range strings.SplitSeq(string(log), "\n") {
		s := strings.ToLower(line)
		if strings.Contains(s, "out of memory:") || strings.Contains(s, "oom-kill") || strings.Contains(s, "killed process") {
			fmt.Fprintln(m.out, m.style("33", line))
			found = true
		}
	}
	if !found {
		fmt.Fprintln(m.out, "最近的内核日志中未发现 OOM 记录。")
	}
	return err
}

func (m *interactiveMenu) upgrade() error {
	mode, err := m.choose("1. 升级到最新稳定版 (latest) [默认]\n2. 指定版本号\n请选择  ", "1", "1", "2")
	if err != nil {
		return err
	}
	if mode == "1" {
		return runUpgrade(nil)
	}
	version, err := m.prompt("版本号（例如 v1.0.4）  ")
	if err != nil {
		return err
	}
	if version == "" || strings.ContainsAny(version, "/?# \t") || version == "." || version == ".." {
		return errors.New("版本号无效")
	}
	return runUpgrade([]string{"--version", version})
}

func (m *interactiveMenu) uninstall() error {
	args, err := m.uninstallArgs()
	if err != nil || args == nil {
		return err
	}
	if err := runUninstall(args); err != nil {
		return err
	}
	return io.EOF
}

func (m *interactiveMenu) uninstallArgs() ([]string, error) {
	mode, err := m.choose("1. 仅卸载程序与服务，保留 /etc/xboard-node\n2. 彻底清除，包括配置文件与证书 (--purge)\n请选择  ", "", "1", "2")
	if err != nil {
		return nil, err
	}
	args := []string{"--yes"}
	warning := "确认卸载程序与服务"
	if mode == "2" {
		warning = "将永久删除程序、服务、配置和证书"
		args = append(args, "--purge")
	}
	answer, err := m.prompt(warning + "，输入 yes 继续  ")
	if err != nil || answer != "yes" {
		return nil, err
	}
	return args, nil
}

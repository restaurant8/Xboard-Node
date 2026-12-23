package main

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/cedar2025/xboard-node/internal/config"
	"golang.org/x/term"
)

// Read the file as written. A login shell generally lacks the service's token
// environment, and a stale installation manifest must never select a deletion.
func readBindings(path string) ([]config.Config, error) {
	root, err := loadWritableRootConfig(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(normalizeRootInstances(root), func(inst config.Config) bool {
		return inst.IsStandalone()
	}), nil
}

func bindingTarget(inst config.Config) string {
	if inst.IsMachineMode() {
		return fmt.Sprintf("machine_id=%d", inst.Machine.MachineID)
	}
	if len(inst.Nodes) > 0 {
		var ids []string
		for _, n := range inst.Nodes {
			ids = append(ids, strconv.Itoa(n.NodeID))
		}
		return "nodes=" + strings.Join(ids, "/")
	}
	return fmt.Sprintf("node_id=%d", inst.Panel.NodeID)
}

func bindingSummary() string {
	var targets []string
	if instances, err := readBindings(defaultConfigPath); err == nil {
		for _, inst := range instances {
			targets = append(targets, bindingTarget(inst))
		}
	} else if meta, err := loadInstallMeta(defaultMetaPath); err == nil {
		for _, inst := range meta.Instances {
			targets = append(targets, formatTarget(inst.NodeID, inst.MachineID))
		}
	} else {
		return "无法读取实例信息"
	}
	label := fmt.Sprintf("%d 个实例", len(targets))
	if len(targets) > 3 {
		targets = append(targets[:3], "…")
	}
	if len(targets) > 0 {
		label += "  " + strings.Join(targets, ", ")
	}
	return label
}

func (m *interactiveMenu) addBinding() error {
	instances, err := readBindings(defaultConfigPath)
	if err != nil {
		return err
	}
	mode, args, err := m.bindingArgs(instances, defaultCredentialsPath)
	if err != nil {
		return err
	}
	return runBindAdd(mode, args)
}

func (m *interactiveMenu) bindingArgs(instances []config.Config, credentials string) (string, []string, error) {
	choice, err := m.choose("1. 单节点模式 (Node) [默认]\n2. 整机模式 (Machine)\n请选择  ", "1", "1", "2")
	if err != nil {
		return "", nil, err
	}
	mode, idLabel := "node", "Node ID"
	if choice == "2" {
		mode, idLabel = "machine", "Machine ID"
	}

	existing := ""
	for _, inst := range instances {
		if inst.Panel.URL != "" && (existing == "" || instanceMode(inst) == mode) {
			existing = inst.Panel.URL
			if instanceMode(inst) == mode {
				break
			}
		}
	}
	prompt := "面板 URL  "
	if existing != "" {
		prompt += "直接回车复用 [" + existing + "]  "
	}
	panel, err := m.prompt(prompt)
	if err != nil {
		return "", nil, err
	}
	if panel == "" {
		panel = existing
	}
	u, err := url.Parse(panel)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil {
		return "", nil, errors.New("请输入有效的 HTTP 或 HTTPS 面板地址")
	}
	token := reusableToken(instances, credentials, panel, mode)
	prompt = "通讯 Token  "
	if token != "" {
		prompt += "回车复用同一面板的现有 Token，或输入新 Token  "
	}
	var entered string
	if m.tty && m.in.Buffered() == 0 {
		fmt.Fprint(m.out, prompt)
		var secret []byte
		secret, err = term.ReadPassword(int(os.Stdin.Fd()))
		fmt.Fprintln(m.out)
		entered = strings.TrimSpace(string(secret))
	} else {
		entered, err = m.prompt(prompt)
	}
	if err != nil {
		return "", nil, err
	}
	if entered != "" {
		token = entered
	}
	if token == "" || strings.ContainsAny(token, "\r\n\x00") {
		return "", nil, errors.New("通讯 Token 不能为空或包含换行符")
	}
	rawID, err := m.prompt(idLabel + "  ")
	if err != nil {
		return "", nil, err
	}
	id, err := strconv.Atoi(rawID)
	if err != nil || id <= 0 {
		return "", nil, fmt.Errorf("%s 必须是正整数", idLabel)
	}
	kernel, err := m.selectKernel()
	if err != nil {
		return "", nil, err
	}
	return mode, []string{"--panel-url", panel, "--token", token, "--" + mode + "-id", strconv.Itoa(id), "--kernel", kernel}, nil
}

func (m *interactiveMenu) selectKernel() (string, error) {
	choice, err := m.choose("1. singbox [默认]   2. xray\n选择代理内核  ", "1", "1", "2")
	if choice == "2" {
		return "xray", err
	}
	return "singbox", err
}

// Never offer another panel's credentials or mix machine tokens with API keys.
// If a panel has multiple different keys, ask for an explicit one.
func reusableToken(instances []config.Config, path, panel, mode string) string {
	values, _, err := readCredentials(path)
	if err != nil {
		return ""
	}
	var token string
	for _, inst := range instances {
		if instanceMode(inst) != mode || strings.TrimRight(inst.Panel.URL, "/") != strings.TrimRight(panel, "/") {
			continue
		}
		key := inst.Panel.TokenEnv
		if mode == "machine" {
			key = inst.Machine.TokenEnv
		}
		if value := values[key]; key != "" && value != "" {
			if token != "" && token != value {
				return ""
			}
			token = value
		}
	}
	return token
}

func (m *interactiveMenu) deleteBinding() error {
	instances, err := readBindings(defaultConfigPath)
	if err != nil {
		return err
	}
	id, err := m.selectBinding(instances)
	if err != nil || id == "" {
		return err
	}
	return removeBinding("", 0, 0, id)
}

func (m *interactiveMenu) selectBinding(instances []config.Config) (string, error) {
	if len(instances) == 0 {
		return "", errors.New("当前没有可删除的绑定")
	}
	for i, inst := range instances {
		fmt.Fprintf(m.out, "[%d] %s  %s  %s\n", i+1, instanceMode(inst), inst.Panel.URL, bindingTarget(inst))
	}
	raw, err := m.prompt("选择要删除的序号（回车取消）  ")
	if err != nil || raw == "" {
		return "", err
	}
	num, err := strconv.Atoi(raw)
	if err != nil || num < 1 || num > len(instances) {
		return "", errors.New("序号超出范围")
	}
	selected := instances[num-1]
	id, err := selected.AutoInstanceID()
	if err != nil {
		return "", err
	}
	label := fmt.Sprintf("确认删除 %s 的 %s 绑定？", selected.Panel.URL, bindingTarget(selected))
	if len(instances) == 1 {
		label += " 最后一个绑定删除后会停止服务。"
	}
	ok, err := m.confirm(label)
	if err != nil || !ok {
		return "", err
	}
	return id, nil
}

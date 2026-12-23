package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/systune"
	"gopkg.in/yaml.v3"
)

func (m *interactiveMenu) configure() error {
	action, err := m.choose(`1. 切换默认代理内核 (singbox / xray，多实例保留各自的显式内核设置)
2. 修改日志级别
3. 使用系统编辑器修改 config.yml
请选择  `, "", "1", "2", "3")
	if err != nil {
		return err
	}
	if action == "3" {
		fmt.Fprintln(m.out, "正在编辑配置副本。通过 YAML 检查后将替换", defaultConfigPath)
		err = editConfigFile(defaultConfigPath, openEditor)
	} else {
		var section, key, value string
		if action == "1" {
			section, key = "kernel", "type"
			value, err = m.selectKernel()
		} else {
			section, key = "log", "level"
			value, err = m.choose("日志级别 (debug / info / warn / error)  ", "", "debug", "info", "warn", "error")
		}
		if err != nil {
			return err
		}
		err = updateSettings(defaultConfigPath, section, func(settings *yaml.Node) {
			setField(settings, key, value)
		})
	}
	if err != nil {
		return err
	}
	return m.offerRestart()
}

func (m *interactiveMenu) offerRestart() error {
	ok, err := m.confirm("配置已保存。是否立即重启服务？")
	if err != nil || !ok {
		return err
	}
	return m.service("restart")
}

func (m *interactiveMenu) tune() error {
	choice, err := m.choose(`1. 1H1G 小内存高并发安全档（推荐 ≤1G 内存，4MB 缓冲）
2. 2G+ 大内存高带宽档（16MB 缓冲）
3. 恢复自动识别档 (auto)
4. 关闭系统内核调优 (sysctl_tune: false)
请选择  `, "", "1", "2", "3", "4")
	if err != nil {
		return err
	}
	profile := map[string]string{"1": "lowmem", "2": "highbw", "3": "auto", "4": "off"}[choice]
	if err := saveProfile(defaultConfigPath, profile); err != nil {
		return err
	}
	if profile == "off" {
		fmt.Fprintln(m.out, "已关闭启动时的内核调优。当前内核参数保持不变。")
		if data, err := os.ReadFile(systune.ConfPath); err == nil && bytes.HasPrefix(data, []byte("# Managed by xboard-node (systune)")) {
			if err := os.Remove(systune.ConfPath); err != nil {
				return err
			}
			fmt.Fprintln(m.out, "已移除自动生成的 sysctl 配置，重启主机后恢复系统默认设置。")
		}
	} else {
		systune.ApplyProfile(true, profile)
		fmt.Fprintln(m.out, "已选择", profile, "档。可在主菜单查看当前内核参数。")
	}
	return m.offerRestart()
}

func saveProfile(path, profile string) error {
	return updateSettings(path, "runtime", func(rt *yaml.Node) {
		previous := field(rt, "sysctl_profile")
		wasLowMemory := previous != nil && previous.Value == "lowmem"
		setField(rt, "sysctl_tune", profile != "off")
		if profile == "off" {
			return
		}
		setField(rt, "sysctl_profile", profile)
		if profile == "lowmem" {
			setField(rt, "gomemlimit", "450MiB")
			setField(rt, "gogc", 75)
			return
		}
		// Undo the low-memory preset without discarding larger custom budgets.
		if mem := field(rt, "gomemlimit"); mem != nil {
			limit, err := config.ParseMemLimit(mem.Value)
			if err == nil && ((wasLowMemory && limit == 450<<20) || (profile == "highbw" && limit <= 450<<20)) {
				setField(rt, "gomemlimit", nil)
			}
		}
		if gc := field(rt, "gogc"); wasLowMemory && gc != nil && gc.Value == "75" {
			setField(rt, "gogc", nil)
		}
	})
}

func openEditor(path string) error {
	for _, candidate := range []string{os.Getenv("EDITOR"), "nano", "vi"} {
		argv := strings.Fields(candidate)
		if len(argv) == 0 {
			continue
		}
		if editor, err := exec.LookPath(argv[0]); err == nil {
			return runCommand(editor, append(argv[1:], path)...)
		}
	}
	return errors.New("找不到编辑器，请设置 EDITOR 或安装 nano、vi")
}

// Stage edits alongside config.yml. The node watches that file for reloads,
// so neither an incomplete editor save nor invalid YAML should reach it.
func editConfigFile(path string, edit func(string) error) error {
	original, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".xbctl-*.yml")
	if err != nil {
		return err
	}
	name := tmp.Name()
	defer os.Remove(name)
	_, err = tmp.Write(original)
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err := edit(name); err != nil {
		return err
	}
	data, err := os.ReadFile(name)
	if err != nil {
		return err
	}
	if _, err := configDocument(data); err != nil {
		return err
	}
	if bytes.Equal(data, original) {
		return nil
	}
	current, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if !bytes.Equal(current, original) {
		return errors.New("编辑期间配置文件已被其他进程修改，未覆盖")
	}
	if err := os.Chmod(name, 0o600); err != nil {
		return err
	}
	return os.Rename(name, path)
}

func configDocument(data []byte) (*yaml.Node, error) {
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	var doc yaml.Node
	if err := decoder.Decode(&doc); err != nil || len(doc.Content) != 1 || doc.Content[0].Kind != yaml.MappingNode {
		return nil, errors.New("配置必须是有效的 YAML 映射，原文件未修改")
	}
	if err := doc.Decode(&config.RootConfig{}); err != nil {
		return nil, fmt.Errorf("配置检查失败，原文件未修改 (%w)", err)
	}
	if err := decoder.Decode(&yaml.Node{}); err != io.EOF {
		return nil, errors.New("配置仅支持一份 YAML 文档，原文件未修改")
	}
	return &doc, nil
}

// Modify individual YAML fields to preserve comments, inline credentials,
// extensions and the layout of legacy single-instance configurations.
func updateSettings(path, section string, change func(settings *yaml.Node)) error {
	return editConfigFile(path, func(tmp string) error {
		data, err := os.ReadFile(tmp)
		if err != nil {
			return err
		}
		doc, err := configDocument(data)
		if err != nil {
			return err
		}
		root := doc.Content[0]
		settings := field(root, section)
		if settings == nil {
			setField(root, section, map[string]any{})
			settings = field(root, section)
		}
		if settings.Kind != yaml.MappingNode {
			return fmt.Errorf("请使用编辑器修改 %s 配置", section)
		}
		change(settings)
		// The node reads process-wide logging and runtime settings from its
		// first instance. A single installed instance can also pin its kernel.
		if instances := field(root, "instances"); instances != nil && len(instances.Content) > 0 &&
			(section != "kernel" || len(instances.Content) == 1) {
			first := instances.Content[0]
			if instances.Kind != yaml.SequenceNode || first.Kind != yaml.MappingNode {
				return errors.New("请使用编辑器修改实例配置")
			}
			if override := field(first, section); override != nil {
				if override.Kind != yaml.MappingNode {
					return fmt.Errorf("请使用编辑器修改 %s 配置", section)
				}
				change(override)
			}
		}
		data, err = yaml.Marshal(doc)
		if err != nil {
			return err
		}
		return os.WriteFile(tmp, data, 0o600)
	})
}

func field(mapping *yaml.Node, name string) *yaml.Node {
	for i := 0; i < len(mapping.Content); i += 2 {
		if mapping.Content[i].Value == name {
			return mapping.Content[i+1]
		}
	}
	return nil
}

func setField(mapping *yaml.Node, name string, value any) {
	for i := 0; i < len(mapping.Content); i += 2 {
		if mapping.Content[i].Value != name {
			continue
		}
		if value == nil {
			mapping.Content = append(mapping.Content[:i], mapping.Content[i+2:]...)
		} else {
			_ = mapping.Content[i+1].Encode(value)
		}
		return
	}
	if value != nil {
		k, v := new(yaml.Node), new(yaml.Node)
		_ = k.Encode(name)
		_ = v.Encode(value)
		mapping.Content = append(mapping.Content, k, v)
	}
}

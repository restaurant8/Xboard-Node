package config

import (
	"encoding/json"
	"net/url"
	"os"
)

// StatusPath lets unprivileged xbctl users inspect the last started instances
// without granting traversal of /etc/xboard-node or access to credentials.
const StatusPath = "/run/xboard-node-status.json"

type InstanceSummary struct {
	ID         string `json:"id"`
	PanelURL   string `json:"panel_url"`
	Mode       string `json:"mode"`
	NodeID     *int   `json:"node_id"`
	MachineID  *int   `json:"machine_id"`
	HealthPort int    `json:"health_port"`
}

// WriteStatus publishes only the panel origin and non-secret display fields.
// AutoInstanceID normally embeds the panel path, so derive it from the origin too.
func WriteStatus(path, version string, instances []*Config) error {
	status := struct {
		Version   string            `json:"version"`
		Instances []InstanceSummary `json:"instances"`
	}{Version: version}
	for _, inst := range instances {
		if inst.IsStandalone() {
			continue
		}
		u, err := url.Parse(inst.Panel.URL)
		if err != nil || u.Host == "" {
			continue
		}
		origin := u.Scheme + "://" + u.Host
		display := *inst
		display.Panel.URL = origin
		id, err := display.AutoInstanceID()
		if err != nil {
			return err
		}
		item := InstanceSummary{ID: id, PanelURL: origin, Mode: "node", HealthPort: inst.HealthPort}
		if inst.IsMachineMode() {
			item.Mode = "machine"
			item.MachineID = &inst.Machine.MachineID
		} else {
			item.NodeID = &inst.Panel.NodeID
		}
		status.Instances = append(status.Instances, item)
	}
	data, err := json.Marshal(status)
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o644)
}

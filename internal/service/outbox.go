package service

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/cedar2025/xboard-node/internal/nlog"
)

// The panel retains report IDs for seven days. Replaying an older packet
// could bill a user twice. Keep such records for manual reconciliation.
const replayWindow = 7 * 24 * time.Hour

type billingPacket struct {
	ID       string           `json:"report_id"`
	RecordAt int64            `json:"record_at"`
	Traffic  map[int][2]int64 `json:"traffic"`
}

func (s *Service) reportDir() string {
	if s.cfg == nil || s.cfg.Kernel.ConfigDir == "" {
		return ""
	}
	panel := s.cfg.Panel
	digest := sha256.Sum256([]byte(fmt.Sprintf("%s:%d:%d", panel.URL, panel.MachineID, panel.NodeID)))
	return filepath.Join(s.cfg.Kernel.ConfigDir, ".pending-traffic", fmt.Sprintf("%x", digest[:16]))
}

func (s *Service) persistReport(packet billingPacket) {
	if len(packet.Traffic) == 0 || s.reportDir() == "" {
		return
	}
	if err := writePacket(s.reportDir(), packet); err != nil {
		nlog.Core().Error("traffic persistence failed, retrying from memory", "error", err)
	}
}

func writePacket(dir string, packet billingPacket) error {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".writing-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err = json.NewEncoder(f).Encode(packet); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Rename(f.Name(), filepath.Join(dir, packet.ID+".json"))
}

func (s *Service) removeReport(id string) {
	if dir := s.reportDir(); dir != "" && id != "" {
		if err := os.Remove(filepath.Join(dir, id+".json")); err != nil && !os.IsNotExist(err) {
			nlog.Core().Warn("could not remove confirmed traffic packet", "error", err)
		}
	}
}

func (s *Service) restoreReports() {
	dir := s.reportDir()
	if dir == "" {
		return
	}
	entries, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return
	}
	if err != nil {
		nlog.Core().Error("traffic recovery unavailable", "error", err)
		return
	}
	for _, entry := range entries {
		name := entry.Name()
		if !entry.Type().IsRegular() || !strings.HasPrefix(name, "node-") || !strings.HasSuffix(name, ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, name))
		var packet billingPacket
		if err != nil || json.Unmarshal(data, &packet) != nil || packet.ID+".json" != name || len(packet.Traffic) == 0 || packet.RecordAt <= 0 {
			nlog.Core().Error("invalid pending traffic packet, manual review needed", "file", name)
			continue
		}
		s.backlog = append(s.backlog, packet)
	}
	sort.SliceStable(s.backlog, func(i, j int) bool { return s.backlog[i].RecordAt < s.backlog[j].RecordAt })
	s.activateReport(time.Now())
}

func (s *Service) activateReport(now time.Time) {
	s.reportMu.Lock()
	defer s.reportMu.Unlock()
	for {
		if s.retryReportID == "" {
			if len(s.backlog) == 0 {
				return
			}
			next := s.backlog[0]
			s.backlog[0] = billingPacket{}
			s.backlog = s.backlog[1:]
			s.retryTraffic, s.retryReportID, s.retryRecordAt = next.Traffic, next.ID, next.RecordAt
		}
		age := now.Unix() - s.retryRecordAt
		if age >= -300 && age <= int64(replayWindow/time.Second) {
			return
		}
		nlog.Core().Error("traffic packet outside deduplication window, manual review needed", "report_id", s.retryReportID)
		if dir := s.reportDir(); dir != "" {
			path := filepath.Join(dir, s.retryReportID+".json")
			if err := os.Rename(path, path+".expired"); err != nil && !os.IsNotExist(err) {
				nlog.Core().Error("failed to archive expired traffic", "error", err)
			}
		}
		s.clearRetryLocked(s.retryReportID)
	}
}

func (s *Service) saveTail() {
	traffic := s.tracker.FlushTraffic()
	if len(traffic) == 0 {
		return
	}
	s.reportMu.Lock()
	packet := billingPacket{s.nextReportIDLocked(), time.Now().Unix(), traffic}
	s.reportMu.Unlock()
	s.persistReport(packet)
	s.reportMu.Lock()
	s.backlog = append(s.backlog, packet)
	s.reportMu.Unlock()
}

package main

import (
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// WorkloadResult summarizes one real Maelstrom run stored under results/<name>/.
type WorkloadResult struct {
	Name        string   `json:"name"`
	Valid       bool     `json:"valid"`
	WorkloadOK  bool     `json:"workloadOk"`
	Avail       float64  `json:"availability"`
	AllMsgsOp   float64  `json:"allMsgsPerOp"`
	SrvMsgsOp   float64  `json:"srvMsgsPerOp"`
	LostCount   *int     `json:"lostCount,omitempty"`
	StableCount *int     `json:"stableCount,omitempty"`
	DupCount    *int     `json:"dupCount,omitempty"`
	HasSVG      bool     `json:"hasSvg"`
	HasTimeline bool     `json:"hasTimeline"`
	HasHistory  bool     `json:"hasHistory"`
	HasEDN      bool     `json:"hasEdn"`
	NodeLogs    []string `json:"nodeLogs,omitempty"`
}

var (
	reOkFrac = regexp.MustCompile(`:ok-fraction\s+([0-9.]+)`)
	reMsgsOp = regexp.MustCompile(`:msgs-per-op\s+([0-9.]+)`)
	reValid  = regexp.MustCompile(`:valid\?\s+(true|false)`)
	reLost   = regexp.MustCompile(`:lost-count\s+(\d+)`)
	reStable = regexp.MustCompile(`:stable-count\s+(\d+)`)
	reDup    = regexp.MustCompile(`:duplicated-count\s+(\d+)`)
)

var workloadOrder = map[string]int{
	"echo":         1,
	"unique-ids":   2,
	"broadcast-3a": 3,
	"broadcast-3b": 4,
	"broadcast-3c": 5,
	"broadcast-3d": 6,
	"g-counter":    7,
	"kafka":        8,
	"txn":          9,
	"riftlog":      10,
}

func loadResults(resultsDir string) []WorkloadResult {
	entries, err := os.ReadDir(resultsDir)
	if err != nil {
		return []WorkloadResult{}
	}
	var out []WorkloadResult
	for _, e := range entries {
		if !e.IsDir() || e.Name() == "store" || e.Name() == "bin-linux" {
			continue
		}
		dir := filepath.Join(resultsDir, e.Name())
		ednPath := filepath.Join(dir, "results.edn")
		raw, err := os.ReadFile(ednPath)
		if err != nil {
			continue
		}
		text := string(raw)
		wr := WorkloadResult{
			Name:        e.Name(),
			HasEDN:      true,
			HasSVG:      fileExists(filepath.Join(dir, "messages.svg")),
			HasTimeline: fileExists(filepath.Join(dir, "timeline.html")),
			HasHistory:  fileExists(filepath.Join(dir, "history.txt")),
		}
		if matches := reValid.FindAllStringSubmatch(text, -1); len(matches) > 0 {
			wr.Valid = matches[len(matches)-1][1] == "true"
		}
		if idx := strings.Index(text, ":workload {"); idx >= 0 {
			if m := reValid.FindStringSubmatch(text[idx:]); len(m) == 2 {
				wr.WorkloadOK = m[1] == "true"
			}
		}
		if m := reOkFrac.FindStringSubmatch(text); len(m) == 2 {
			wr.Avail, _ = strconv.ParseFloat(m[1], 64)
		}
		if ms := reMsgsOp.FindAllStringSubmatch(text, -1); len(ms) > 0 {
			wr.AllMsgsOp, _ = strconv.ParseFloat(ms[0][1], 64)
			wr.SrvMsgsOp, _ = strconv.ParseFloat(ms[len(ms)-1][1], 64)
		}
		if m := reLost.FindStringSubmatch(text); len(m) == 2 {
			v, _ := strconv.Atoi(m[1])
			wr.LostCount = &v
		}
		if m := reStable.FindStringSubmatch(text); len(m) == 2 {
			v, _ := strconv.Atoi(m[1])
			wr.StableCount = &v
		}
		if m := reDup.FindStringSubmatch(text); len(m) == 2 {
			v, _ := strconv.Atoi(m[1])
			wr.DupCount = &v
		}
		if logs, err := os.ReadDir(filepath.Join(dir, "node-logs")); err == nil {
			for _, lf := range logs {
				if !lf.IsDir() {
					wr.NodeLogs = append(wr.NodeLogs, lf.Name())
				}
			}
			sort.Strings(wr.NodeLogs)
		}
		out = append(out, wr)
	}
	sort.Slice(out, func(i, j int) bool {
		oi, oki := workloadOrder[out[i].Name]
		oj, okj := workloadOrder[out[j].Name]
		if oki && okj {
			return oi < oj
		}
		if oki {
			return true
		}
		if okj {
			return false
		}
		return out[i].Name < out[j].Name
	})
	return out
}

func fileExists(p string) bool {
	info, err := os.Stat(p)
	return err == nil && !info.IsDir()
}

func safeResultFile(resultsDir, workload, rel string) (string, bool) {
	if strings.Contains(workload, "..") || strings.ContainsAny(workload, `/\`) {
		return "", false
	}
	cleanRel := filepath.Clean(filepath.FromSlash(rel))
	if strings.HasPrefix(cleanRel, "..") || filepath.IsAbs(cleanRel) {
		return "", false
	}
	base := filepath.Join(resultsDir, workload)
	full := filepath.Join(base, cleanRel)
	absBase, err := filepath.Abs(base)
	if err != nil {
		return "", false
	}
	absFull, err := filepath.Abs(full)
	if err != nil {
		return "", false
	}
	if !strings.HasPrefix(absFull, absBase+string(os.PathSeparator)) {
		return "", false
	}
	if !fileExists(absFull) {
		return "", false
	}
	return absFull, true
}

package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	maxEvents    = 600
	linKVService = "lin-kv"
	clientID     = "c1"
)

// ServiceInfo describes one real compiled binary from cmd/.
type ServiceInfo struct {
	ID           string `json:"id"`
	Name         string `json:"name"`
	Summary      string `json:"summary"`
	DefaultNodes int    `json:"defaultNodes"`
	MinNodes     int    `json:"minNodes"`
	MaxNodes     int    `json:"maxNodes"`
	UsesLinKV    bool   `json:"usesLinKV"`
	HasTopology  bool   `json:"hasTopology"`
	Available    bool   `json:"available"`
	BinaryPath   string `json:"binaryPath,omitempty"`
}

func catalogServices(binDir string) []ServiceInfo {
	defs := []ServiceInfo{
		{ID: "riftlog", Name: "riftlog", Summary: "Multi-node replicated, partitioned event log with lin-kv offsets, hole-stopping poll, anti-entropy sync & monotonic commits", DefaultNodes: 3, MinNodes: 1, MaxNodes: 5, UsesLinKV: true},
		{ID: "txnkv", Name: "txnkv", Summary: "Transactional KV store using optimistic compare-and-set replay over a single lin-kv JSON register", DefaultNodes: 3, MinNodes: 1, MaxNodes: 5, UsesLinKV: true},
		{ID: "broadcast", Name: "broadcast", Summary: "Topology-aware eventually consistent grow-only set with bidirectional delta gossip and anti-entropy", DefaultNodes: 5, MinNodes: 1, MaxNodes: 7, HasTopology: true},
		{ID: "gcounter", Name: "gcounter", Summary: "Partition-available grow-only CRDT counter with per-node slots and periodic gc_merge max-union", DefaultNodes: 3, MinNodes: 1, MaxNodes: 5},
		{ID: "kafka", Name: "kafka", Summary: "Single-node append-only log per key with committed offsets (in-memory)", DefaultNodes: 1, MinNodes: 1, MaxNodes: 1},
		{ID: "uniqid", Name: "uniqid", Summary: "Coordination-free globally unique ID generator (nodeID-counter), totally available under partitions", DefaultNodes: 3, MinNodes: 1, MaxNodes: 5},
		{ID: "echo", Name: "echo", Summary: "Minimal Maelstrom node returning payloads unchanged", DefaultNodes: 1, MinNodes: 1, MaxNodes: 3},
	}
	for i := range defs {
		p := resolveBinary(binDir, defs[i].ID)
		defs[i].BinaryPath = p
		defs[i].Available = p != ""
	}
	return defs
}

func resolveBinary(binDir, id string) string {
	candidates := []string{
		filepath.Join(binDir, id),
	}
	if runtime.GOOS == "windows" {
		candidates = append([]string{filepath.Join(binDir, id+".exe")}, candidates...)
	}
	for _, c := range candidates {
		if info, err := os.Stat(c); err == nil && !info.IsDir() {
			return c
		}
	}
	return ""
}

// WireMessage matches the Maelstrom newline-delimited JSON envelope.
type WireMessage struct {
	Src  string         `json:"src"`
	Dest string         `json:"dest"`
	Body map[string]any `json:"body"`
}

// MessageEvent is pushed to the UI via SSE for live packet animation & Lamport logs.
type MessageEvent struct {
	Seq     int64          `json:"seq"`
	Ts      int64          `json:"ts"` // unix ms
	RelMs   int64          `json:"relMs"`
	Src     string         `json:"src"`
	Dest    string         `json:"dest"`
	Type    string         `json:"type"`
	Status  string         `json:"status"` // delivered | partitioned | dropped | error
	Latency int64          `json:"latencyMs,omitempty"`
	Body    map[string]any `json:"body"`
}

// FaultConfig holds live nemesis parameters.
type FaultConfig struct {
	LatencyMs int  `json:"latencyMs"`
	DropPct   int  `json:"dropPct"`
	Paused    bool `json:"paused"`
}

// ClusterConfig configures a cluster start.
type ClusterConfig struct {
	Service   string `json:"service"`
	NodeCount int    `json:"nodeCount"`
	Topology  string `json:"topology"` // grid | ring | line | star | full
}

// ObservedNode tracks real wire-observed state for visualization without extra probe traffic.
type ObservedNode struct {
	ID         string                    `json:"id"`
	Alive      bool                      `json:"alive"`
	Peers      []string                  `json:"peers"`
	SentCount  int64                     `json:"sentCount"`
	RecvCount  int64                     `json:"recvCount"`
	Logs       map[string]map[string]any `json:"logs,omitempty"`       // riftlog/kafka: key -> offsetStr -> msg
	Commits    map[string]int64          `json:"commits,omitempty"`    // riftlog/kafka: key -> highest committed
	Messages   []int64                   `json:"messages,omitempty"`   // broadcast: known set
	Counters   map[string]int64          `json:"counters,omitempty"`   // gcounter: node -> count
	CounterSum int64                     `json:"counterSum,omitempty"` // gcounter total
	GenCount   int64                     `json:"genCount,omitempty"`   // uniqid generated
	LastID     string                    `json:"lastId,omitempty"`     // uniqid latest
	TxnCache   string                    `json:"txnCache,omitempty"`   // txnkv latest observed raw JSON
	TxnRetries int64                     `json:"txnRetries,omitempty"` // txnkv cas retries
	StderrTail []string                  `json:"stderrTail,omitempty"`
}

// ClusterSnapshot is the full UI view of the running cluster.
type ClusterSnapshot struct {
	Running     bool                `json:"running"`
	Service     string              `json:"service"`
	Topology    string              `json:"topology"`
	TopoEdges   map[string][]string `json:"topoEdges"`
	StartedAt   int64               `json:"startedAt"`
	Nodes       []ObservedNode      `json:"nodes"`
	UsesLinKV   bool                `json:"usesLinKV"`
	LinKV       map[string]any      `json:"linKV"`
	LinKVStats  LinKVStats          `json:"linKVStats"`
	Partitions  []string            `json:"partitions"` // sorted "a|b" pairs
	Faults      FaultConfig         `json:"faults"`
	Stats       TrafficStats        `json:"stats"`
	UniqueIDs   UniqueIDStats       `json:"uniqueIds"`
	Events      []MessageEvent      `json:"events"`
	RecentError string              `json:"recentError,omitempty"`
}

type LinKVStats struct {
	Reads    int64 `json:"reads"`
	Writes   int64 `json:"writes"`
	CASOK    int64 `json:"casOk"`
	CASFail  int64 `json:"casFail"`
	NotFound int64 `json:"notFound"`
}

type TrafficStats struct {
	Total       int64 `json:"total"`
	Delivered   int64 `json:"delivered"`
	Partitioned int64 `json:"partitioned"`
	Dropped     int64 `json:"dropped"`
	ClientOps   int64 `json:"clientOps"`
	ServerRPCs  int64 `json:"serverRpcs"`
	LinKVRPCs   int64 `json:"linKvRpcs"`
}

type UniqueIDStats struct {
	Total      int64    `json:"total"`
	Duplicates int64    `json:"duplicates"`
	Sample     []string `json:"sample"`
}

type procNode struct {
	id      string
	cmd     *exec.Cmd
	stdin   io.WriteCloser
	writeMu sync.Mutex
	alive   bool
}

type pendingRPC struct {
	ch   chan WireMessage
	sent time.Time
}

// ClusterManager runs real compiled Go binaries and routes Maelstrom JSON messages between them.
type ClusterManager struct {
	binDir string

	mu          sync.Mutex
	running     bool
	service     string
	topology    string
	topoEdges   map[string][]string
	usesLinKV   bool
	startedAt   time.Time
	procs       map[string]*procNode
	nodeOrder   []string
	observed    map[string]*ObservedNode
	obsSets     map[string]map[int64]struct{} // broadcast sets
	linKV       map[string]any
	linKVStats  LinKVStats
	partitions  map[string]bool // normalized "a|b"
	faults      FaultConfig
	stats       TrafficStats
	uniqueSeen  map[string]int
	uniqueStats UniqueIDStats

	nextClientMsg int
	pending       map[int]pendingRPC
	inFlightSend  map[string]map[string]any // key -> tracking pending sends? Actually we map by node+msg_id
	clientCalls   map[string]callCtx

	seq    int64
	events []MessageEvent

	subMu sync.Mutex
	subs  map[chan string]struct{}
	rng   *rand.Rand
	stop  chan struct{}
}

type callCtx struct {
	node string
	typ  string
	body map[string]any
}

func NewClusterManager(binDir string) *ClusterManager {
	return &ClusterManager{
		binDir:      binDir,
		procs:       map[string]*procNode{},
		observed:    map[string]*ObservedNode{},
		obsSets:     map[string]map[int64]struct{}{},
		linKV:       map[string]any{},
		partitions:  map[string]bool{},
		pending:     map[int]pendingRPC{},
		clientCalls: map[string]callCtx{},
		uniqueSeen:  map[string]int{},
		topoEdges:   map[string][]string{},
		subs:        map[chan string]struct{}{},
		rng:         rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

func normPair(a, b string) string {
	if a > b {
		a, b = b, a
	}
	return a + "|" + b
}

func buildTopology(ids []string, style string) map[string][]string {
	edges := map[string][]string{}
	add := func(a, b string) {
		if a == b {
			return
		}
		for _, existing := range edges[a] {
			if existing == b {
				return
			}
		}
		edges[a] = append(edges[a], b)
	}
	n := len(ids)
	if n <= 1 {
		for _, id := range ids {
			edges[id] = []string{}
		}
		return edges
	}
	switch style {
	case "line":
		for i := 0; i < n-1; i++ {
			add(ids[i], ids[i+1])
			add(ids[i+1], ids[i])
		}
	case "ring":
		for i := 0; i < n; i++ {
			j := (i + 1) % n
			add(ids[i], ids[j])
			add(ids[j], ids[i])
		}
	case "star":
		for i := 1; i < n; i++ {
			add(ids[0], ids[i])
			add(ids[i], ids[0])
		}
	case "full":
		for i := 0; i < n; i++ {
			for j := 0; j < n; j++ {
				if i != j {
					add(ids[i], ids[j])
				}
			}
		}
	default: // grid
		cols := 2
		if n >= 5 {
			cols = 3
		}
		for i := 0; i < n; i++ {
			r, c := i/cols, i%cols
			for j := 0; j < n; j++ {
				r2, c2 := j/cols, j%cols
				if (r == r2 && abs(c-c2) == 1) || (c == c2 && abs(r-r2) == 1) {
					add(ids[i], ids[j])
				}
			}
		}
	}
	return edges
}

func abs(x int) int {
	if x < 0 {
		return -x
	}
	return x
}

func (cm *ClusterManager) Services() []ServiceInfo {
	return catalogServices(cm.binDir)
}

func (cm *ClusterManager) Start(cfg ClusterConfig) error {
	cm.Stop()

	svcs := catalogServices(cm.binDir)
	var chosen *ServiceInfo
	for i := range svcs {
		if svcs[i].ID == cfg.Service {
			chosen = &svcs[i]
			break
		}
	}
	if chosen == nil {
		return fmt.Errorf("unknown service %q", cfg.Service)
	}
	if !chosen.Available {
		return fmt.Errorf("binary for %q not found in %s (run: go build -o bin/ ./cmd/...)", cfg.Service, cm.binDir)
	}

	count := cfg.NodeCount
	if count < chosen.MinNodes {
		count = chosen.DefaultNodes
	}
	if count > chosen.MaxNodes {
		count = chosen.MaxNodes
	}
	topo := cfg.Topology
	if topo == "" {
		if chosen.HasTopology {
			topo = "grid"
		} else {
			topo = "full"
		}
	}

	nodeIDs := make([]string, count)
	for i := 0; i < count; i++ {
		nodeIDs[i] = fmt.Sprintf("n%d", i)
	}
	edges := buildTopology(nodeIDs, topo)

	cm.mu.Lock()
	cm.service = chosen.ID
	cm.topology = topo
	cm.topoEdges = edges
	cm.usesLinKV = chosen.UsesLinKV
	cm.startedAt = time.Now()
	cm.nodeOrder = nodeIDs
	cm.procs = map[string]*procNode{}
	cm.observed = map[string]*ObservedNode{}
	cm.obsSets = map[string]map[int64]struct{}{}
	cm.linKV = map[string]any{}
	cm.linKVStats = LinKVStats{}
	cm.partitions = map[string]bool{}
	cm.stats = TrafficStats{}
	cm.uniqueSeen = map[string]int{}
	cm.uniqueStats = UniqueIDStats{}
	cm.pending = map[int]pendingRPC{}
	cm.clientCalls = map[string]callCtx{}
	cm.events = nil
	cm.seq = 0
	cm.nextClientMsg = 0
	cm.stop = make(chan struct{})
	stopCh := cm.stop

	for _, id := range nodeIDs {
		peers := make([]string, 0, len(nodeIDs)-1)
		for _, p := range nodeIDs {
			if p != id {
				peers = append(peers, p)
			}
		}
		cm.observed[id] = &ObservedNode{
			ID:       id,
			Alive:    true,
			Peers:    peers,
			Logs:     map[string]map[string]any{},
			Commits:  map[string]int64{},
			Counters: map[string]int64{},
		}
		cm.obsSets[id] = map[int64]struct{}{}
	}
	cm.mu.Unlock()

	for _, id := range nodeIDs {
		cmd := exec.Command(chosen.BinaryPath)
		stdin, err := cmd.StdinPipe()
		if err != nil {
			cm.Stop()
			return err
		}
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			cm.Stop()
			return err
		}
		stderr, err := cmd.StderrPipe()
		if err != nil {
			cm.Stop()
			return err
		}
		if err := cmd.Start(); err != nil {
			cm.Stop()
			return fmt.Errorf("start %s: %w", id, err)
		}
		p := &procNode{id: id, cmd: cmd, stdin: stdin, alive: true}
		cm.mu.Lock()
		cm.procs[id] = p
		cm.mu.Unlock()

		go cm.readStdout(p, stdout, stopCh)
		go cm.readStderr(p, stderr)
	}

	cm.mu.Lock()
	cm.running = true
	cm.mu.Unlock()

	// Send init to every node.
	for _, id := range nodeIDs {
		initID := cm.allocMsgID()
		msg := WireMessage{
			Src:  clientID,
			Dest: id,
			Body: map[string]any{
				"type":     "init",
				"msg_id":   initID,
				"node_id":  id,
				"node_ids": nodeIDs,
			},
		}
		_, _ = cm.sendRaw(pOrNil(cm, id), msg)
		cm.recordEvent(msg, "delivered", 0)
	}

	// Send topology for topology-aware services (broadcast).
	if chosen.HasTopology {
		topoPayload := map[string]any{}
		for k, v := range edges {
			topoPayload[k] = v
		}
		for _, id := range nodeIDs {
			msg := WireMessage{
				Src:  clientID,
				Dest: id,
				Body: map[string]any{
					"type":     "topology",
					"msg_id":   cm.allocMsgID(),
					"topology": topoPayload,
				},
			}
			_, _ = cm.sendRaw(pOrNil(cm, id), msg)
			cm.recordEvent(msg, "delivered", 0)
		}
	}

	cm.broadcastSSE("snapshot", cm.Snapshot())
	return nil
}

func pOrNil(cm *ClusterManager, id string) *procNode {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	return cm.procs[id]
}

func (cm *ClusterManager) Stop() {
	cm.mu.Lock()
	if cm.stop != nil {
		close(cm.stop)
		cm.stop = nil
	}
	procs := cm.procs
	cm.procs = map[string]*procNode{}
	cm.running = false
	for id, pr := range cm.pending {
		close(pr.ch)
		delete(cm.pending, id)
	}
	cm.mu.Unlock()

	for _, p := range procs {
		_ = p.stdin.Close()
		if p.cmd != nil && p.cmd.Process != nil {
			_ = p.cmd.Process.Kill()
			_, _ = p.cmd.Process.Wait()
		}
	}
}

func (cm *ClusterManager) allocMsgID() int {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	cm.nextClientMsg++
	return cm.nextClientMsg
}

func (cm *ClusterManager) sendRaw(p *procNode, msg WireMessage) (bool, error) {
	if p == nil {
		return false, errors.New("node not running")
	}
	b, err := json.Marshal(msg)
	if err != nil {
		return false, err
	}
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	if !p.alive {
		return false, errors.New("node dead")
	}
	if _, err := p.stdin.Write(append(b, '\n')); err != nil {
		return false, err
	}
	return true, nil
}

func (cm *ClusterManager) readStderr(p *procNode, r io.Reader) {
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		cm.mu.Lock()
		if obs := cm.observed[p.id]; obs != nil {
			obs.StderrTail = append(obs.StderrTail, line)
			if len(obs.StderrTail) > 20 {
				obs.StderrTail = obs.StderrTail[len(obs.StderrTail)-20:]
			}
		}
		cm.mu.Unlock()
	}
}

func (cm *ClusterManager) readStdout(p *procNode, r io.Reader, stopCh chan struct{}) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 1<<20), 1<<26)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		var msg WireMessage
		if err := json.Unmarshal(line, &msg); err != nil || msg.Body == nil {
			continue
		}
		cm.handleOutgoing(msg, stopCh)
	}
	p.writeMu.Lock()
	p.alive = false
	p.writeMu.Unlock()

	cm.mu.Lock()
	if obs := cm.observed[p.id]; obs != nil {
		obs.Alive = false
	}
	cm.mu.Unlock()
}

func (cm *ClusterManager) handleOutgoing(msg WireMessage, stopCh chan struct{}) {
	// Update traffic stats and observe state changes on replies/messages.
	cm.observeMessage(msg)

	// Replies back to the UI client.
	if msg.Dest == clientID {
		irt := int(toInt64(msg.Body["in_reply_to"]))
		cm.mu.Lock()
		pr, ok := cm.pending[irt]
		if ok {
			delete(cm.pending, irt)
		}
		cm.mu.Unlock()
		var lat int64
		if ok {
			lat = time.Since(pr.sent).Milliseconds()
			select {
			case pr.ch <- msg:
			default:
			}
		}
		cm.recordEvent(msg, "delivered", lat)
		cm.broadcastSnapshotThrottled()
		return
	}

	// Check partitions & faults.
	cm.mu.Lock()
	partKey := normPair(msg.Src, msg.Dest)
	isPartitioned := cm.partitions[partKey]
	faults := cm.faults
	drop := false
	if !isPartitioned && faults.DropPct > 0 && cm.rng.Intn(100) < faults.DropPct {
		drop = true
	}
	cm.mu.Unlock()

	if isPartitioned {
		cm.recordEvent(msg, "partitioned", 0)
		cm.broadcastSnapshotThrottled()
		return
	}
	if drop {
		cm.recordEvent(msg, "dropped", 0)
		cm.broadcastSnapshotThrottled()
		return
	}

	// Route with optional injected latency (async so stdout scanner never blocks).
	go func() {
		if faults.LatencyMs > 0 {
			jitter := faults.LatencyMs / 2
			delay := faults.LatencyMs
			if jitter > 0 {
				delay = delay/2 + cm.randIntn(jitter+1)
			}
			select {
			case <-time.After(time.Duration(delay) * time.Millisecond):
			case <-stopCh:
				return
			}
		}
		if msg.Dest == linKVService {
			resp := cm.handleLinKV(msg)
			cm.recordEvent(msg, "delivered", int64(faults.LatencyMs))
			cm.observeMessage(resp)
			cm.mu.Lock()
			stillPart := cm.partitions[normPair(linKVService, msg.Src)]
			dest := cm.procs[msg.Src]
			cm.mu.Unlock()
			if stillPart {
				cm.recordEvent(resp, "partitioned", 0)
				cm.broadcastSnapshotThrottled()
				return
			}
			if _, err := cm.sendRaw(dest, resp); err == nil {
				cm.recordEvent(resp, "delivered", 0)
			}
			cm.broadcastSnapshotThrottled()
			return
		}
		cm.mu.Lock()
		dest := cm.procs[msg.Dest]
		stillPart := cm.partitions[normPair(msg.Src, msg.Dest)]
		cm.mu.Unlock()
		if stillPart {
			cm.recordEvent(msg, "partitioned", 0)
			cm.broadcastSnapshotThrottled()
			return
		}
		if dest == nil {
			cm.recordEvent(msg, "error", 0)
			cm.broadcastSnapshotThrottled()
			return
		}
		if _, err := cm.sendRaw(dest, msg); err == nil {
			cm.recordEvent(msg, "delivered", int64(faults.LatencyMs))
			cm.broadcastSnapshotThrottled()
		}
	}()
}

func (cm *ClusterManager) randIntn(n int) int {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	if n <= 1 {
		return 0
	}
	return cm.rng.Intn(n)
}

// handleLinKV implements Maelstrom's linearizable KV semantics (read, write, cas).
func (cm *ClusterManager) handleLinKV(msg WireMessage) WireMessage {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	typ := toStr(msg.Body["type"])
	key := toStr(msg.Body["key"])
	reply := map[string]any{
		"in_reply_to": msg.Body["msg_id"],
	}

	switch typ {
	case "read":
		cm.linKVStats.Reads++
		val, ok := cm.linKV[key]
		if !ok {
			cm.linKVStats.NotFound++
			reply["type"] = "error"
			reply["code"] = 20
			reply["text"] = "key does not exist"
		} else {
			reply["type"] = "read_ok"
			reply["value"] = val
		}
	case "write":
		cm.linKVStats.Writes++
		cm.linKV[key] = msg.Body["value"]
		reply["type"] = "write_ok"
	case "cas":
		create, _ := msg.Body["create_if_not_exists"].(bool)
		cur, exists := cm.linKV[key]
		if !exists {
			if create {
				cm.linKV[key] = msg.Body["to"]
				cm.linKVStats.CASOK++
				reply["type"] = "cas_ok"
			} else {
				cm.linKVStats.NotFound++
				reply["type"] = "error"
				reply["code"] = 20
				reply["text"] = "key does not exist"
			}
		} else if jsonEqual(cur, msg.Body["from"]) {
			cm.linKV[key] = msg.Body["to"]
			cm.linKVStats.CASOK++
			reply["type"] = "cas_ok"
		} else {
			cm.linKVStats.CASFail++
			reply["type"] = "error"
			reply["code"] = 22
			reply["text"] = fmt.Sprintf("precondition failed: current=%v from=%v", cur, msg.Body["from"])
			if obs := cm.observed[msg.Src]; obs != nil && cm.service == "txnkv" {
				obs.TxnRetries++
			}
		}
	default:
		reply["type"] = "error"
		reply["code"] = 10
		reply["text"] = "unsupported lin-kv op: " + typ
	}

	// Track txnkv cached register value on replies.
	if cm.service == "txnkv" && (reply["type"] == "read_ok" || reply["type"] == "cas_ok") {
		if obs := cm.observed[msg.Src]; obs != nil {
			if s, ok := cm.linKV["txnkv/state"].(string); ok {
				obs.TxnCache = s
			}
		}
	}

	return WireMessage{Src: linKVService, Dest: msg.Src, Body: reply}
}

func jsonEqual(a, b any) bool {
	ja, ea := json.Marshal(a)
	jb, eb := json.Marshal(b)
	if ea != nil || eb != nil {
		return false
	}
	return bytes.Equal(ja, jb)
}

func (cm *ClusterManager) observeMessage(msg WireMessage) {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	if obs := cm.observed[msg.Src]; obs != nil {
		obs.SentCount++
	}
	if obs := cm.observed[msg.Dest]; obs != nil {
		obs.RecvCount++
	}

	typ := toStr(msg.Body["type"])
	switch cm.service {
	case "riftlog", "kafka":
		switch typ {
		case "send_ok":
			key := fmt.Sprintf("%s#%d", msg.Src, toInt64(msg.Body["in_reply_to"]))
			if ctx, ok := cm.clientCalls[key]; ok {
				delete(cm.clientCalls, key)
				k := toStr(ctx.body["key"])
				off := fmt.Sprintf("%d", toInt64(msg.Body["offset"]))
				cm.recordLogLocked(msg.Src, k, off, ctx.body["msg"])
			}
		case "append":
			k := toStr(msg.Body["key"])
			off := fmt.Sprintf("%d", toInt64(msg.Body["offset"]))
			if !cm.partitions[normPair(msg.Src, msg.Dest)] {
				cm.recordLogLocked(msg.Dest, k, off, msg.Body["msg"])
			}
		case "sync_ok":
			if entries, ok := msg.Body["entries"].(map[string]any); ok {
				if !cm.partitions[normPair(msg.Src, msg.Dest)] {
					for k, rawList := range entries {
						if list, ok := rawList.([]any); ok {
							for _, pair := range list {
								if arr, ok := pair.([]any); ok && len(arr) == 2 {
									cm.recordLogLocked(msg.Dest, k, fmt.Sprintf("%d", toInt64(arr[0])), arr[1])
								}
							}
						}
					}
				}
			}
		case "commit_offsets_ok":
			key := fmt.Sprintf("%s#%d", msg.Src, toInt64(msg.Body["in_reply_to"]))
			if ctx, ok := cm.clientCalls[key]; ok {
				delete(cm.clientCalls, key)
				if offs, ok := ctx.body["offsets"].(map[string]any); ok {
					obs := cm.observed[msg.Src]
					if obs != nil {
						for k, v := range offs {
							nv := toInt64(v)
							if nv > obs.Commits[k] {
								obs.Commits[k] = nv
							}
						}
					}
				}
			}
		case "poll_ok":
			if msgs, ok := msg.Body["msgs"].(map[string]any); ok {
				for k, rawList := range msgs {
					if list, ok := rawList.([]any); ok {
						for _, pair := range list {
							if arr, ok := pair.([]any); ok && len(arr) == 2 {
								cm.recordLogLocked(msg.Src, k, fmt.Sprintf("%d", toInt64(arr[0])), arr[1])
							}
						}
					}
				}
			}
		}
	case "broadcast":
		switch typ {
		case "read_ok":
			if list, ok := msg.Body["messages"].([]any); ok {
				s := cm.obsSets[msg.Src]
				if s != nil {
					for _, v := range list {
						s[toInt64(v)] = struct{}{}
					}
					cm.syncBroadcastSliceLocked(msg.Src)
				}
			}
		case "gossip":
			if !cm.partitions[normPair(msg.Src, msg.Dest)] {
				if list, ok := msg.Body["msgs"].([]any); ok {
					if s := cm.obsSets[msg.Dest]; s != nil {
						for _, v := range list {
							s[toInt64(v)] = struct{}{}
						}
						cm.syncBroadcastSliceLocked(msg.Dest)
					}
				}
			}
		case "gossip_ok":
			if !cm.partitions[normPair(msg.Src, msg.Dest)] {
				if list, ok := msg.Body["msgs"].([]any); ok {
					if s := cm.obsSets[msg.Dest]; s != nil {
						for _, v := range list {
							s[toInt64(v)] = struct{}{}
						}
						cm.syncBroadcastSliceLocked(msg.Dest)
					}
				}
			}
		}
	case "gcounter":
		switch typ {
		case "gc_merge_ok":
			if !cm.partitions[normPair(msg.Src, msg.Dest)] {
				if counts, ok := msg.Body["counts"].(map[string]any); ok {
					cm.mergeCounterLocked(msg.Src, counts)
					cm.mergeCounterLocked(msg.Dest, counts)
				}
			}
		case "gc_merge":
			if !cm.partitions[normPair(msg.Src, msg.Dest)] {
				if counts, ok := msg.Body["counts"].(map[string]any); ok {
					cm.mergeCounterLocked(msg.Dest, counts)
				}
			}
		case "read_ok":
			if obs := cm.observed[msg.Src]; obs != nil {
				obs.CounterSum = toInt64(msg.Body["value"])
			}
		}
	case "uniqid":
		if typ == "generate_ok" {
			id := toStr(msg.Body["id"])
			if id != "" {
				cm.uniqueStats.Total++
				if cm.uniqueSeen[id] > 0 {
					cm.uniqueStats.Duplicates++
				}
				cm.uniqueSeen[id]++
				cm.uniqueStats.Sample = append(cm.uniqueStats.Sample, id)
				if len(cm.uniqueStats.Sample) > 12 {
					cm.uniqueStats.Sample = cm.uniqueStats.Sample[len(cm.uniqueStats.Sample)-12:]
				}
				if obs := cm.observed[msg.Src]; obs != nil {
					obs.GenCount++
					obs.LastID = id
				}
			}
		}
	}
}

func (cm *ClusterManager) recordLogLocked(nodeID, key, off string, val any) {
	obs := cm.observed[nodeID]
	if obs == nil || key == "" {
		return
	}
	if obs.Logs[key] == nil {
		obs.Logs[key] = map[string]any{}
	}
	obs.Logs[key][off] = val
}

func (cm *ClusterManager) syncBroadcastSliceLocked(nodeID string) {
	s := cm.obsSets[nodeID]
	obs := cm.observed[nodeID]
	if s == nil || obs == nil {
		return
	}
	out := make([]int64, 0, len(s))
	for m := range s {
		out = append(out, m)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	obs.Messages = out
}

func (cm *ClusterManager) mergeCounterLocked(nodeID string, counts map[string]any) {
	obs := cm.observed[nodeID]
	if obs == nil {
		return
	}
	for k, v := range counts {
		val := toInt64(v)
		if val > obs.Counters[k] {
			obs.Counters[k] = val
		}
	}
	var sum int64
	for _, v := range obs.Counters {
		sum += v
	}
	obs.CounterSum = sum
}

func (cm *ClusterManager) recordEvent(msg WireMessage, status string, latMs int64) {
	cm.mu.Lock()
	cm.seq++
	typ := toStr(msg.Body["type"])
	ev := MessageEvent{
		Seq:     cm.seq,
		Ts:      time.Now().UnixMilli(),
		RelMs:   time.Since(cm.startedAt).Milliseconds(),
		Src:     msg.Src,
		Dest:    msg.Dest,
		Type:    typ,
		Status:  status,
		Latency: latMs,
		Body:    msg.Body,
	}
	cm.events = append(cm.events, ev)
	if len(cm.events) > maxEvents {
		cm.events = cm.events[len(cm.events)-maxEvents:]
	}
	cm.stats.Total++
	switch status {
	case "delivered":
		cm.stats.Delivered++
	case "partitioned":
		cm.stats.Partitioned++
	case "dropped":
		cm.stats.Dropped++
	}
	if msg.Src == clientID || msg.Dest == clientID {
		cm.stats.ClientOps++
	} else if msg.Src == linKVService || msg.Dest == linKVService {
		cm.stats.LinKVRPCs++
	} else {
		cm.stats.ServerRPCs++
	}
	cm.mu.Unlock()

	cm.broadcastSSE("event", ev)
}

// Call executes a real RPC from client c1 to target node and waits for its reply.
func (cm *ClusterManager) Call(nodeID string, body map[string]any, timeout time.Duration) (WireMessage, int64, error) {
	cm.mu.Lock()
	if !cm.running {
		cm.mu.Unlock()
		return WireMessage{}, 0, errors.New("cluster is not running")
	}
	p := cm.procs[nodeID]
	if p == nil {
		cm.mu.Unlock()
		return WireMessage{}, 0, fmt.Errorf("unknown node %q", nodeID)
	}
	cm.nextClientMsg++
	id := cm.nextClientMsg
	ch := make(chan WireMessage, 1)
	start := time.Now()
	cm.pending[id] = pendingRPC{ch: ch, sent: start}
	bodyCopy := make(map[string]any, len(body)+1)
	for k, v := range body {
		bodyCopy[k] = v
	}
	bodyCopy["msg_id"] = id
	cm.clientCalls[fmt.Sprintf("%s#%d", nodeID, id)] = callCtx{node: nodeID, typ: toStr(body["type"]), body: bodyCopy}
	cm.mu.Unlock()

	msg := WireMessage{Src: clientID, Dest: nodeID, Body: bodyCopy}
	if _, err := cm.sendRaw(p, msg); err != nil {
		cm.mu.Lock()
		delete(cm.pending, id)
		delete(cm.clientCalls, fmt.Sprintf("%s#%d", nodeID, id))
		cm.mu.Unlock()
		return WireMessage{}, 0, err
	}
	cm.recordEvent(msg, "delivered", 0)

	// Record optimistic local-apply inputs for broadcast & gcounter so UI updates immediately.
	cm.recordClientInput(nodeID, bodyCopy)

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case resp, ok := <-ch:
		lat := time.Since(start).Milliseconds()
		if !ok {
			return WireMessage{}, lat, errors.New("cluster stopped")
		}
		cm.broadcastSSE("snapshot", cm.Snapshot())
		return resp, lat, nil
	case <-timer.C:
		cm.mu.Lock()
		delete(cm.pending, id)
		delete(cm.clientCalls, fmt.Sprintf("%s#%d", nodeID, id))
		cm.mu.Unlock()
		return WireMessage{}, time.Since(start).Milliseconds(), errors.New("rpc timeout")
	}
}

func (cm *ClusterManager) recordClientInput(nodeID string, body map[string]any) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	typ := toStr(body["type"])
	switch cm.service {
	case "broadcast":
		if typ == "broadcast" {
			if s := cm.obsSets[nodeID]; s != nil {
				s[toInt64(body["message"])] = struct{}{}
				cm.syncBroadcastSliceLocked(nodeID)
			}
		}
	case "gcounter":
		if typ == "add" {
			if obs := cm.observed[nodeID]; obs != nil {
				obs.Counters[nodeID] += toInt64(body["delta"])
				var sum int64
				for _, v := range obs.Counters {
					sum += v
				}
				obs.CounterSum = sum
			}
		}
	}
}

func (cm *ClusterManager) SetPartitionLink(a, b string, partitioned bool) {
	cm.mu.Lock()
	k := normPair(a, b)
	if partitioned {
		cm.partitions[k] = true
	} else {
		delete(cm.partitions, k)
	}
	cm.mu.Unlock()
	cm.broadcastSSE("snapshot", cm.Snapshot())
}

func (cm *ClusterManager) IsolateNode(nodeID string) {
	cm.mu.Lock()
	for _, other := range cm.nodeOrder {
		if other != nodeID {
			cm.partitions[normPair(nodeID, other)] = true
		}
	}
	if cm.usesLinKV {
		cm.partitions[normPair(nodeID, linKVService)] = true
	}
	cm.mu.Unlock()
	cm.broadcastSSE("snapshot", cm.Snapshot())
}

func (cm *ClusterManager) SplitBrain() {
	cm.mu.Lock()
	n := len(cm.nodeOrder)
	mid := n / 2
	if mid < 1 {
		mid = 1
	}
	left := cm.nodeOrder[:mid]
	right := cm.nodeOrder[mid:]
	cm.partitions = map[string]bool{}
	for _, a := range left {
		for _, b := range right {
			cm.partitions[normPair(a, b)] = true
		}
	}
	cm.mu.Unlock()
	cm.broadcastSSE("snapshot", cm.Snapshot())
}

func (cm *ClusterManager) HealAll() {
	cm.mu.Lock()
	cm.partitions = map[string]bool{}
	cm.mu.Unlock()
	cm.broadcastSSE("snapshot", cm.Snapshot())
}

func (cm *ClusterManager) SetFaults(cfg FaultConfig) {
	if cfg.LatencyMs < 0 {
		cfg.LatencyMs = 0
	}
	if cfg.LatencyMs > 2000 {
		cfg.LatencyMs = 2000
	}
	if cfg.DropPct < 0 {
		cfg.DropPct = 0
	}
	if cfg.DropPct > 90 {
		cfg.DropPct = 90
	}
	cm.mu.Lock()
	cm.faults = cfg
	cm.mu.Unlock()
	cm.broadcastSSE("snapshot", cm.Snapshot())
}

func (cm *ClusterManager) Snapshot() ClusterSnapshot {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	nodes := make([]ObservedNode, 0, len(cm.nodeOrder))
	for _, id := range cm.nodeOrder {
		obs := cm.observed[id]
		if obs == nil {
			continue
		}
		cp := ObservedNode{
			ID:         obs.ID,
			Alive:      obs.Alive,
			Peers:      append([]string(nil), obs.Peers...),
			SentCount:  obs.SentCount,
			RecvCount:  obs.RecvCount,
			GenCount:   obs.GenCount,
			LastID:     obs.LastID,
			TxnCache:   obs.TxnCache,
			TxnRetries: obs.TxnRetries,
			CounterSum: obs.CounterSum,
			StderrTail: append([]string(nil), obs.StderrTail...),
		}
		if len(obs.Messages) > 0 {
			cp.Messages = append([]int64(nil), obs.Messages...)
		}
		if len(obs.Counters) > 0 {
			cp.Counters = make(map[string]int64, len(obs.Counters))
			for k, v := range obs.Counters {
				cp.Counters[k] = v
			}
		}
		if len(obs.Commits) > 0 {
			cp.Commits = make(map[string]int64, len(obs.Commits))
			for k, v := range obs.Commits {
				cp.Commits[k] = v
			}
		}
		if len(obs.Logs) > 0 {
			cp.Logs = make(map[string]map[string]any, len(obs.Logs))
			for k, m := range obs.Logs {
				inner := make(map[string]any, len(m))
				for ok, ov := range m {
					inner[ok] = ov
				}
				cp.Logs[k] = inner
			}
		}
		nodes = append(nodes, cp)
	}

	parts := make([]string, 0, len(cm.partitions))
	for k := range cm.partitions {
		parts = append(parts, k)
	}
	sort.Strings(parts)

	kv := make(map[string]any, len(cm.linKV))
	for k, v := range cm.linKV {
		kv[k] = v
	}

	edges := make(map[string][]string, len(cm.topoEdges))
	for k, v := range cm.topoEdges {
		edges[k] = append([]string(nil), v...)
	}

	evs := make([]MessageEvent, len(cm.events))
	copy(evs, cm.events)

	var startedMs int64
	if !cm.startedAt.IsZero() {
		startedMs = cm.startedAt.UnixMilli()
	}

	return ClusterSnapshot{
		Running:    cm.running,
		Service:    cm.service,
		Topology:   cm.topology,
		TopoEdges:  edges,
		StartedAt:  startedMs,
		Nodes:      nodes,
		UsesLinKV:  cm.usesLinKV,
		LinKV:      kv,
		LinKVStats: cm.linKVStats,
		Partitions: parts,
		Faults:     cm.faults,
		Stats:      cm.stats,
		UniqueIDs:  cm.uniqueStats,
		Events:     evs,
	}
}

func (cm *ClusterManager) Subscribe() chan string {
	ch := make(chan string, 128)
	cm.subMu.Lock()
	cm.subs[ch] = struct{}{}
	cm.subMu.Unlock()
	return ch
}

func (cm *ClusterManager) Unsubscribe(ch chan string) {
	cm.subMu.Lock()
	delete(cm.subs, ch)
	cm.subMu.Unlock()
	close(ch)
}

func (cm *ClusterManager) broadcastSSE(event string, payload any) {
	b, err := json.Marshal(payload)
	if err != nil {
		return
	}
	frame := fmt.Sprintf("event: %s\ndata: %s\n\n", event, string(b))
	cm.subMu.Lock()
	for ch := range cm.subs {
		select {
		case ch <- frame:
		default:
		}
	}
	cm.subMu.Unlock()
}

var (
	lastSnapMu sync.Mutex
	lastSnapAt time.Time
)

func (cm *ClusterManager) broadcastSnapshotThrottled() {
	lastSnapMu.Lock()
	if time.Since(lastSnapAt) < 120*time.Millisecond {
		lastSnapMu.Unlock()
		return
	}
	lastSnapAt = time.Now()
	lastSnapMu.Unlock()
	cm.broadcastSSE("snapshot", cm.Snapshot())
}

func toInt64(v any) int64 {
	switch x := v.(type) {
	case float64:
		return int64(x)
	case int64:
		return x
	case int:
		return int64(x)
	case json.Number:
		i, _ := x.Int64()
		return i
	}
	return 0
}

func toStr(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

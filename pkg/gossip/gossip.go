// Package gossip implements a SWIM-style gossip protocol for failure detection and cluster membership.
// This implementation uses infection-style dissemination where state changes (suspect, dead, alive)
// are piggybacked on regular protocol messages rather than broadcast.
package gossip

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"net"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gharabakloo/kvstore/pkg/log"
)

// getRoutableIP returns a routable IP address for the local machine.
func getRoutableIP() string {
	ifaces, err := net.Interfaces()
	if err == nil {
		for _, iface := range ifaces {
			if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
				continue
			}
			addrs, err := iface.Addrs()
			if err != nil {
				continue
			}
			for _, addr := range addrs {
				var ip net.IP
				switch v := addr.(type) {
				case *net.IPNet:
					ip = v.IP
				case *net.IPAddr:
					ip = v.IP
				}
				if ip != nil && ip.To4() != nil && !ip.IsLoopback() {
					return ip.String()
				}
			}
		}
	}
	return "127.0.0.1"
}

// NodeState represents the state of a node in the cluster.
type NodeState int32

const (
	StateAlive   NodeState = iota // Node is healthy
	StateSuspect                  // Node might be down
	StateDead                     // Node is confirmed dead
	StateLeft                     // Node gracefully left
)

func (s NodeState) String() string {
	switch s {
	case StateAlive:
		return "ALIVE"
	case StateSuspect:
		return "SUSPECT"
	case StateDead:
		return "DEAD"
	case StateLeft:
		return "LEFT"
	default:
		return "UNKNOWN"
	}
}

// Member represents a cluster member.
type Member struct {
	ID        string            `json:"id"`
	Address   string            `json:"address"`
	Port      int               `json:"port"`
	State     NodeState         `json:"state"`
	Heartbeat uint64            `json:"heartbeat"`
	Metadata  map[string]string `json:"metadata,omitempty"`

	// Internal tracking (not serialized)
	lastUpdate time.Time
	suspectAt  time.Time
}

// Addr returns the full address.
func (m *Member) Addr() string {
	return fmt.Sprintf("%s:%d", m.Address, m.Port)
}

// MemberList manages cluster membership.
type MemberList struct {
	mu       sync.RWMutex
	members  map[string]*Member
	selfID   string
	sequence uint64
}

// NewMemberList creates a new member list.
func NewMemberList(selfID string) *MemberList {
	return &MemberList{
		members: make(map[string]*Member),
		selfID:  selfID,
	}
}

// Add adds or updates a member.
func (ml *MemberList) Add(m *Member) bool {
	ml.mu.Lock()
	defer ml.mu.Unlock()

	existing, exists := ml.members[m.ID]
	if exists {
		if m.Heartbeat <= existing.Heartbeat {
			return false
		}
	}

	m.lastUpdate = time.Now()
	ml.members[m.ID] = m
	return true
}

// Get returns a member by ID.
func (ml *MemberList) Get(id string) *Member {
	ml.mu.RLock()
	defer ml.mu.RUnlock()
	if m, ok := ml.members[id]; ok {
		// Return a deep copy to avoid race conditions
		cpy := *m
		if m.Metadata != nil {
			cpy.Metadata = make(map[string]string, len(m.Metadata))
			for k, v := range m.Metadata {
				cpy.Metadata[k] = v
			}
		}
		return &cpy
	}
	return nil
}

// Remove removes a member.
func (ml *MemberList) Remove(id string) {
	ml.mu.Lock()
	defer ml.mu.Unlock()
	delete(ml.members, id)
}

// All returns all members.
func (ml *MemberList) All() []*Member {
	ml.mu.RLock()
	defer ml.mu.RUnlock()

	members := make([]*Member, 0, len(ml.members))
	for _, m := range ml.members {
		cpy := *m
		// Deep copy Metadata map to avoid race conditions
		if m.Metadata != nil {
			cpy.Metadata = make(map[string]string, len(m.Metadata))
			for k, v := range m.Metadata {
				cpy.Metadata[k] = v
			}
		}
		members = append(members, &cpy)
	}
	return members
}

// Alive returns all alive members.
func (ml *MemberList) Alive() []*Member {
	ml.mu.RLock()
	defer ml.mu.RUnlock()

	members := make([]*Member, 0, len(ml.members))
	for _, m := range ml.members {
		if m.State == StateAlive {
			cpy := *m
			// Deep copy Metadata map to avoid race conditions
			if m.Metadata != nil {
				cpy.Metadata = make(map[string]string, len(m.Metadata))
				for k, v := range m.Metadata {
					cpy.Metadata[k] = v
				}
			}
			members = append(members, &cpy)
		}
	}
	return members
}

// AliveExcept returns alive members except specified IDs.
func (ml *MemberList) AliveExcept(excludeIDs ...string) []*Member {
	ml.mu.RLock()
	defer ml.mu.RUnlock()

	exclude := make(map[string]bool)
	for _, id := range excludeIDs {
		exclude[id] = true
	}

	members := make([]*Member, 0, len(ml.members))
	for _, m := range ml.members {
		if m.State == StateAlive && !exclude[m.ID] {
			cpy := *m
			// Deep copy Metadata map to avoid race conditions
			if m.Metadata != nil {
				cpy.Metadata = make(map[string]string, len(m.Metadata))
				for k, v := range m.Metadata {
					cpy.Metadata[k] = v
				}
			}
			members = append(members, &cpy)
		}
	}
	return members
}

// RandomAlive returns n random alive members.
func (ml *MemberList) RandomAlive(n int, exclude string) []*Member {
	alive := ml.AliveExcept(exclude)
	if len(alive) <= n {
		return alive
	}

	rand.Shuffle(len(alive), func(i, j int) {
		alive[i], alive[j] = alive[j], alive[i]
	})

	return alive[:n]
}

// UpdateState updates a member's state.
func (ml *MemberList) UpdateState(id string, state NodeState) {
	ml.mu.Lock()
	defer ml.mu.Unlock()

	if m, ok := ml.members[id]; ok {
		m.State = state
		m.lastUpdate = time.Now()
		if state == StateSuspect {
			m.suspectAt = time.Now()
		}
	}
}

// Count returns the number of members.
func (ml *MemberList) Count() int {
	ml.mu.RLock()
	defer ml.mu.RUnlock()
	return len(ml.members)
}

// NextSequence returns the next sequence number.
func (ml *MemberList) NextSequence() uint64 {
	return atomic.AddUint64(&ml.sequence, 1)
}

// GossipConfig holds gossip protocol configuration.
type GossipConfig struct {
	BindAddr       string        // Address to bind for gossip
	BindPort       int           // Port to bind for gossip
	SeedNodes      []string      // Initial nodes to contact
	GossipInterval time.Duration // How often to gossip
	GossipFanout   int           // Number of nodes to gossip to
	SuspectTimeout time.Duration // Time before marking suspect
	DeadTimeout    time.Duration // Time before marking dead
	SyncInterval   time.Duration // Full state sync interval

	// Seen rumor tracking configuration
	SeenRumorTTL     time.Duration // How long to remember seen rumors (default: 5m)
	SeenRumorMaxSize int           // Max seen rumors before forced eviction (default: 10000)
}

// DefaultGossipConfig returns default configuration.
func DefaultGossipConfig() GossipConfig {
	return GossipConfig{
		BindAddr:         "0.0.0.0",
		BindPort:         7946,
		GossipInterval:   1 * time.Second,
		GossipFanout:     3,
		SuspectTimeout:   5 * time.Second,
		DeadTimeout:      30 * time.Second,
		SyncInterval:     30 * time.Second,
		SeenRumorTTL:     5 * time.Minute,
		SeenRumorMaxSize: 10000,
	}
}

// MessageType represents gossip message types.
type MessageType uint8

const (
	MsgPing        MessageType = iota // Heartbeat ping
	MsgPingReq                        // Indirect ping request
	MsgAck                            // Acknowledgment
	MsgPushPull                       // Full state exchange request
	MsgPushPullAck                    // Full state exchange response
)

func (mt MessageType) String() string {
	switch mt {
	case MsgPing:
		return "PING"
	case MsgPingReq:
		return "PING_REQ"
	case MsgAck:
		return "ACK"
	case MsgPushPull:
		return "PUSH_PULL"
	case MsgPushPullAck:
		return "PUSH_PULL_ACK"
	default:
		return "UNKNOWN"
	}
}

// RumorType represents the type of state change rumor.
type RumorType uint8

const (
	RumorSuspect RumorType = iota // Node is suspected
	RumorAlive                    // Node is alive (refutation)
	RumorDead                     // Node is confirmed dead
)

func (rt RumorType) String() string {
	switch rt {
	case RumorSuspect:
		return "SUSPECT"
	case RumorAlive:
		return "ALIVE"
	case RumorDead:
		return "DEAD"
	default:
		return "UNKNOWN"
	}
}

// Rumor represents a state change that spreads through the cluster.
// Rumors are piggybacked on regular protocol messages (infection-style).
type Rumor struct {
	Type      RumorType `json:"type"`
	Target    string    `json:"target"`              // Node this rumor is about
	From      string    `json:"from"`                // Node that originated the rumor
	Heartbeat uint64    `json:"heartbeat,omitempty"` // For alive refutations
	SeqNo     uint64    `json:"seq_no"`              // To detect duplicates
}

// rumorEntry tracks a rumor and its retransmission count.
type rumorEntry struct {
	rumor      *Rumor
	retransmit int // Remaining times to piggyback this rumor
}

// Message represents a gossip protocol message.
type Message struct {
	Type      MessageType `json:"type"`
	SeqNo     uint64      `json:"seq_no"`
	From      string      `json:"from"`
	Target    string      `json:"target,omitempty"` // For PingReq
	Members   []*Member   `json:"members,omitempty"`
	Rumors    []*Rumor    `json:"rumors,omitempty"` // Piggybacked state changes
	Timestamp int64       `json:"timestamp"`
}

// EventType represents cluster event types.
type EventType int

const (
	EventMemberJoin EventType = iota
	EventMemberLeave
	EventMemberFailed
	EventMemberUpdate
)

// Event represents a cluster membership event.
type Event struct {
	Type   EventType
	Member *Member
}

// Gossip implements the SWIM-style gossip protocol.
type Gossip struct {
	config  GossipConfig
	members *MemberList
	self    *Member
	selfMu  sync.RWMutex // Protects self.Metadata and self.Heartbeat

	conn    *net.UDPConn
	eventCh chan Event

	// Infection-style rumor spreading
	rumors    []*rumorEntry
	rumorMu   sync.Mutex
	seenRumor map[uint64]time.Time // Track seen rumors with timestamp for expiration
	seenMu    sync.RWMutex

	// Configuration for seen rumor expiration
	seenRumorTTL      time.Duration // How long to remember seen rumors
	seenRumorMaxSize  int           // Max entries before forced cleanup
	seenCleanupTicker *time.Ticker

	// Failure detection - pending acks
	ackCh map[uint64]chan struct{}
	ackMu sync.Mutex

	// State
	running atomic.Bool
	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup

	// Callbacks
	onJoin  func(*Member)
	onLeave func(*Member)
	onFail  func(*Member)
}

// New creates a new gossip instance.
func New(nodeID string, config GossipConfig) (*Gossip, error) {
	ctx, cancel := context.WithCancel(context.Background())

	// Use routable address for self (convert 0.0.0.0 to a real IP)
	selfAddr := config.BindAddr
	if selfAddr == "0.0.0.0" || selfAddr == "" {
		selfAddr = getRoutableIP()
	}

	self := &Member{
		ID:        nodeID,
		Address:   selfAddr,
		Port:      config.BindPort,
		State:     StateAlive,
		Heartbeat: 0,
		Metadata:  make(map[string]string),
	}

	// Apply defaults for seen rumor config if not set
	seenTTL := config.SeenRumorTTL
	if seenTTL == 0 {
		seenTTL = 5 * time.Minute
	}
	seenMaxSize := config.SeenRumorMaxSize
	if seenMaxSize == 0 {
		seenMaxSize = 10000
	}

	g := &Gossip{
		config:           config,
		members:          NewMemberList(nodeID),
		self:             self,
		eventCh:          make(chan Event, 100),
		rumors:           make([]*rumorEntry, 0),
		seenRumor:        make(map[uint64]time.Time),
		seenRumorTTL:     seenTTL,
		seenRumorMaxSize: seenMaxSize,
		ackCh:            make(map[uint64]chan struct{}),
		ctx:              ctx,
		cancel:           cancel,
	}

	g.members.Add(self)

	return g, nil
}

// Start starts the gossip protocol.
func (g *Gossip) Start() error {
	addr := fmt.Sprintf("%s:%d", g.config.BindAddr, g.config.BindPort)
	log.Info("[GOSSIP] Starting gossip on %s (self=%s:%d)", addr, g.self.Address, g.self.Port)

	udpAddr, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		return fmt.Errorf("resolve address: %w", err)
	}

	conn, err := net.ListenUDP("udp", udpAddr)
	if err != nil {
		return fmt.Errorf("listen udp: %w", err)
	}
	g.conn = conn

	g.running.Store(true)

	g.wg.Add(5)
	go g.receiveLoop()
	go g.gossipLoop()
	go g.probeLoop()
	go g.syncLoop()
	go g.seenCleanupLoop()

	// Join seed nodes
	for _, seed := range g.config.SeedNodes {
		if err := g.join(seed); err != nil {
			log.Warn("[GOSSIP] Failed to join seed %s: %v", seed, err)
		}
	}

	return nil
}

// Stop stops the gossip protocol.
func (g *Gossip) Stop() error {
	if !g.running.Swap(false) {
		return nil
	}

	g.cancel()
	if g.conn != nil {
		g.conn.Close()
	}
	g.wg.Wait()
	close(g.eventCh)

	return nil
}

// join attempts to join the cluster via a seed node.
func (g *Gossip) join(seedAddr string) error {
	log.Debug("[GOSSIP] Joining cluster via seed: %s", seedAddr)

	msg := &Message{
		Type:      MsgPushPull,
		SeqNo:     g.members.NextSequence(),
		From:      g.self.ID,
		Members:   g.members.All(),
		Timestamp: time.Now().UnixNano(),
	}

	return g.sendTo(seedAddr, msg)
}

// spreadRumor adds a rumor to be spread via infection-style dissemination.
// The rumor will be piggybacked on regular gossip messages for O(log N) rounds.
func (g *Gossip) spreadRumor(rumorType RumorType, targetID string, heartbeat uint64) {
	g.rumorMu.Lock()
	defer g.rumorMu.Unlock()

	// Calculate retransmit limit: λ * log(N+1) where λ is typically 3
	// This ensures the rumor reaches all nodes with high probability
	n := g.members.Count()
	if n < 1 {
		n = 1
	}
	lambda := 3.0
	retransmitLimit := int(lambda * math.Log(float64(n+1)))
	if retransmitLimit < 3 {
		retransmitLimit = 3 // Minimum retransmissions
	}

	rumor := &Rumor{
		Type:      rumorType,
		Target:    targetID,
		From:      g.self.ID,
		Heartbeat: heartbeat,
		SeqNo:     g.members.NextSequence(),
	}

	log.Debug("[GOSSIP] Spreading rumor: %s about %s (retransmit=%d)",
		rumorType, targetID, retransmitLimit)

	g.rumors = append(g.rumors, &rumorEntry{
		rumor:      rumor,
		retransmit: retransmitLimit,
	})
}

// getPendingRumors returns rumors to piggyback and decrements their retransmit count.
// Only rumors that are actually sent have their retransmit count decremented.
// Rumors that have been retransmitted enough times are removed.
func (g *Gossip) getPendingRumors(maxRumors int) []*Rumor {
	g.rumorMu.Lock()
	defer g.rumorMu.Unlock()

	if len(g.rumors) == 0 {
		return nil
	}

	// Collect rumors to send
	result := make([]*Rumor, 0, maxRumors)
	remaining := make([]*rumorEntry, 0, len(g.rumors))

	for _, entry := range g.rumors {
		if len(result) < maxRumors {
			// This rumor will be sent - decrement retransmit count
			result = append(result, entry.rumor)
			entry.retransmit--

			if entry.retransmit > 0 {
				remaining = append(remaining, entry)
			} else {
				log.Debug("[GOSSIP] Rumor fully propagated: %s about %s", entry.rumor.Type, entry.rumor.Target)
			}
		} else {
			// This rumor won't be sent this round - keep it with same retransmit count
			remaining = append(remaining, entry)
		}
	}

	g.rumors = remaining
	return result
}

// processRumors handles incoming rumors piggybacked on messages.
func (g *Gossip) processRumors(rumors []*Rumor) {
	for _, rumor := range rumors {
		// Check if we've seen this rumor before (with double-check pattern)
		g.seenMu.RLock()
		_, seen := g.seenRumor[rumor.SeqNo]
		g.seenMu.RUnlock()

		if seen {
			continue
		}

		// Mark as seen with timestamp for TTL-based expiration
		g.seenMu.Lock()
		// Double-check after acquiring write lock
		if _, seen := g.seenRumor[rumor.SeqNo]; seen {
			g.seenMu.Unlock()
			continue
		}
		g.seenRumor[rumor.SeqNo] = time.Now()
		g.seenMu.Unlock()

		// Process the rumor
		switch rumor.Type {
		case RumorSuspect:
			g.handleSuspectRumor(rumor)
		case RumorAlive:
			g.handleAliveRumor(rumor)
		case RumorDead:
			g.handleDeadRumor(rumor)
		}

		// Re-spread the rumor (infection continues)
		g.rebroadcastRumor(rumor)
	}
}

// rebroadcastRumor adds a received rumor to our rumor queue to continue spreading it.
func (g *Gossip) rebroadcastRumor(rumor *Rumor) {
	g.rumorMu.Lock()
	defer g.rumorMu.Unlock()

	// Use fewer retransmits for rebroadcast (we're not the originator)
	n := g.members.Count()
	if n < 1 {
		n = 1
	}
	retransmitLimit := int(2 * math.Log(float64(n+1)))
	if retransmitLimit < 2 {
		retransmitLimit = 2
	}

	g.rumors = append(g.rumors, &rumorEntry{
		rumor:      rumor,
		retransmit: retransmitLimit,
	})
}

// handleSuspectRumor processes a suspect rumor.
func (g *Gossip) handleSuspectRumor(rumor *Rumor) {
	if rumor.Target == g.self.ID {
		// Someone suspects us! Refute by spreading alive rumor with higher heartbeat
		g.selfMu.Lock()
		g.self.Heartbeat++
		newHeartbeat := g.self.Heartbeat
		g.selfMu.Unlock()
		log.Debug("[GOSSIP] Refuting suspicion about self, new heartbeat=%d", newHeartbeat)
		g.spreadRumor(RumorAlive, g.self.ID, newHeartbeat)
		return
	}

	member := g.members.Get(rumor.Target)
	if member == nil || member.State != StateAlive {
		return
	}

	log.Warn("[GOSSIP] Marking %s as SUSPECT (from rumor by %s)", rumor.Target, rumor.From)
	g.members.UpdateState(rumor.Target, StateSuspect)
	g.emitEvent(EventMemberUpdate, member)
}

// handleAliveRumor processes an alive rumor (refutation).
func (g *Gossip) handleAliveRumor(rumor *Rumor) {
	member := g.members.Get(rumor.Target)
	if member == nil {
		return
	}

	// Only accept if heartbeat is higher (prevents old alive messages from overriding)
	if rumor.Heartbeat > member.Heartbeat {
		log.Debug("[GOSSIP] Marking %s as ALIVE (heartbeat %d > %d)",
			rumor.Target, rumor.Heartbeat, member.Heartbeat)

		// CRITICAL: If this rumor is about ourselves, update g.self.Heartbeat too!
		// This ensures our outgoing heartbeats are high enough for other nodes to accept.
		if rumor.Target == g.self.ID {
			g.selfMu.Lock()
			if rumor.Heartbeat > g.self.Heartbeat {
				g.self.Heartbeat = rumor.Heartbeat
			}
			g.selfMu.Unlock()
		}

		member.Heartbeat = rumor.Heartbeat
		member.State = StateAlive
		member.lastUpdate = time.Now()
		g.members.Add(member)

		g.emitEvent(EventMemberUpdate, member)
	}
}

// handleDeadRumor processes a dead rumor.
func (g *Gossip) handleDeadRumor(rumor *Rumor) {
	if rumor.Target == g.self.ID {
		// Someone thinks we're dead! Refute strongly
		g.selfMu.Lock()
		g.self.Heartbeat++
		newHeartbeat := g.self.Heartbeat
		g.selfMu.Unlock()
		log.Warn("[GOSSIP] Refuting DEAD rumor about self, new heartbeat=%d", newHeartbeat)
		g.spreadRumor(RumorAlive, g.self.ID, newHeartbeat)
		return
	}

	member := g.members.Get(rumor.Target)
	if member == nil || member.State == StateDead {
		return
	}

	log.Warn("[GOSSIP] Marking %s as DEAD (from rumor by %s)", rumor.Target, rumor.From)
	g.members.UpdateState(rumor.Target, StateDead)
	g.emitEvent(EventMemberFailed, member)
}

// receiveLoop handles incoming messages.
func (g *Gossip) receiveLoop() {
	defer g.wg.Done()

	buf := make([]byte, 65535)
	var networkErrors int
	for g.running.Load() {
		g.conn.SetReadDeadline(time.Now().Add(1 * time.Second))
		n, remoteAddr, err := g.conn.ReadFromUDP(buf)
		if err != nil {
			if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
				continue
			}
			if !g.running.Load() {
				return
			}
			// Log network errors (rate limited to avoid log spam)
			networkErrors++
			if networkErrors <= 10 || networkErrors%100 == 0 {
				log.Warn("[GOSSIP] Network read error (count=%d): %v", networkErrors, err)
			}
			continue
		}

		var msg Message
		if err := json.Unmarshal(buf[:n], &msg); err != nil {
			log.Warn("[GOSSIP] Failed to unmarshal message from %s: %v", remoteAddr, err)
			continue
		}

		g.handleMessage(&msg, remoteAddr)
	}
}

// handleMessage processes an incoming message.
func (g *Gossip) handleMessage(msg *Message, from *net.UDPAddr) {
	// CRITICAL: If we receive ANY message from a node we think is DEAD,
	// that's proof the node is alive! Check and resurrect if needed.
	g.checkAndResurrect(msg.From, from)

	// Process any piggybacked rumors first
	if len(msg.Rumors) > 0 {
		g.processRumors(msg.Rumors)
	}

	switch msg.Type {
	case MsgPing:
		g.handlePing(msg, from)
	case MsgPingReq:
		g.handlePingReq(msg, from)
	case MsgAck:
		g.handleAck(msg)
	case MsgPushPull:
		g.handlePushPull(msg, from)
	case MsgPushPullAck:
		g.handlePushPullAck(msg)
	}
}

// handlePing responds to a ping message.
func (g *Gossip) handlePing(msg *Message, from *net.UDPAddr) {
	// Merge membership info
	for _, m := range msg.Members {
		g.mergeMember(m)
	}

	// Send ack with our state and pending rumors
	ack := &Message{
		Type:      MsgAck,
		SeqNo:     msg.SeqNo,
		From:      g.self.ID,
		Members:   g.members.All(),
		Rumors:    g.getPendingRumors(10), // Piggyback up to 10 rumors
		Timestamp: time.Now().UnixNano(),
	}

	g.sendToAddr(from, ack)
}

// handlePingReq handles indirect ping request (for failure detection).
func (g *Gossip) handlePingReq(msg *Message, from *net.UDPAddr) {
	target := g.members.Get(msg.Target)
	if target == nil {
		return
	}

	// Ping the target on behalf of the requester
	ping := &Message{
		Type:      MsgPing,
		SeqNo:     msg.SeqNo,
		From:      g.self.ID,
		Rumors:    g.getPendingRumors(5),
		Timestamp: time.Now().UnixNano(),
	}

	targetAddr, err := net.ResolveUDPAddr("udp", target.Addr())
	if err != nil {
		return
	}

	g.sendToAddr(targetAddr, ping)
}

// handleAck handles acknowledgment messages.
func (g *Gossip) handleAck(msg *Message) {
	// Signal any waiting probe
	g.ackMu.Lock()
	ch, ok := g.ackCh[msg.SeqNo]
	g.ackMu.Unlock()

	if ok {
		select {
		case ch <- struct{}{}:
		default:
		}
	}

	// Merge membership info
	for _, m := range msg.Members {
		g.mergeMember(m)
	}
}

// handlePushPull handles full state exchange request.
func (g *Gossip) handlePushPull(msg *Message, from *net.UDPAddr) {
	for _, m := range msg.Members {
		g.mergeMember(m)
	}

	response := &Message{
		Type:      MsgPushPullAck,
		SeqNo:     msg.SeqNo,
		From:      g.self.ID,
		Members:   g.members.All(),
		Rumors:    g.getPendingRumors(10),
		Timestamp: time.Now().UnixNano(),
	}

	g.sendToAddr(from, response)
}

// handlePushPullAck handles full state exchange response.
func (g *Gossip) handlePushPullAck(msg *Message) {
	for _, m := range msg.Members {
		g.mergeMember(m)
	}
}

// checkAndResurrect checks if a message sender was marked DEAD and resurrects them.
// Receiving a message from a node is irrefutable proof it's alive.
func (g *Gossip) checkAndResurrect(senderID string, fromAddr *net.UDPAddr) {
	if senderID == "" || senderID == g.self.ID {
		return
	}

	existing := g.members.Get(senderID)
	if existing == nil {
		return
	}

	if existing.State == StateDead || existing.State == StateLeft {
		log.Info("[GOSSIP] Received message from DEAD node %s - resurrecting", senderID)

		// Use higher heartbeat + 1 to ensure protocol consistency
		newHeartbeat := existing.Heartbeat + 1

		g.members.mu.Lock()
		if m, ok := g.members.members[senderID]; ok {
			m.State = StateAlive
			m.Heartbeat = newHeartbeat
			m.lastUpdate = time.Now()
		}
		g.members.mu.Unlock()

		g.emitEvent(EventMemberJoin, existing)

		// Spread ALIVE rumor so all nodes know
		g.spreadRumor(RumorAlive, senderID, newHeartbeat)
	}
}

// mergeMember merges a member into our list.
// NOTE: This is called when processing member lists from OTHER nodes (PushPull),
// not when receiving direct messages from the node itself.
// Resurrection of DEAD nodes is handled by checkAndResurrect() which only
// fires when we receive an actual message FROM the supposedly-dead node.
func (g *Gossip) mergeMember(m *Member) {
	existing := g.members.Get(m.ID)
	if existing == nil {
		log.Info("[GOSSIP] New member discovered: %s (addr=%s:%d)",
			m.ID, m.Address, m.Port)
		m.lastUpdate = time.Now()
		g.members.Add(m)
		g.emitEvent(EventMemberJoin, m)
		return
	}

	// Don't let stale info from other nodes resurrect a DEAD node.
	// Only direct communication from the node itself can resurrect it
	// (handled by checkAndResurrect in handleMessage).
	if existing.State == StateDead || existing.State == StateLeft {
		return
	}

	// Normal heartbeat update for alive/suspect nodes
	if m.Heartbeat > existing.Heartbeat {
		m.lastUpdate = time.Now()
		g.members.Add(m)
	}
}

// gossipLoop periodically gossips to random nodes.
func (g *Gossip) gossipLoop() {
	defer g.wg.Done()

	ticker := time.NewTicker(g.config.GossipInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			g.doGossip()
		case <-g.ctx.Done():
			return
		}
	}
}

// doGossip sends gossip to random nodes with piggybacked rumors.
func (g *Gossip) doGossip() {
	// Increment own heartbeat
	g.selfMu.Lock()
	g.self.Heartbeat++
	g.selfMu.Unlock()
	g.members.Add(g.self)

	// Select random nodes
	targets := g.members.RandomAlive(g.config.GossipFanout, g.self.ID)
	if len(targets) == 0 {
		return
	}

	// Create message with membership state AND pending rumors
	msg := &Message{
		Type:      MsgPing,
		SeqNo:     g.members.NextSequence(),
		From:      g.self.ID,
		Members:   g.members.All(),
		Rumors:    g.getPendingRumors(10), // Piggyback rumors!
		Timestamp: time.Now().UnixNano(),
	}

	for _, target := range targets {
		g.sendTo(target.Addr(), msg)
	}
}

// probeLoop handles failure detection.
func (g *Gossip) probeLoop() {
	defer g.wg.Done()

	ticker := time.NewTicker(g.config.GossipInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			g.probe()
		case <-g.ctx.Done():
			return
		}
	}
}

// probe checks node health and creates rumors for state changes.
func (g *Gossip) probe() {
	now := time.Now()

	for _, m := range g.members.All() {
		if m.ID == g.self.ID {
			continue
		}

		timeSinceUpdate := now.Sub(m.lastUpdate)

		switch m.State {
		case StateAlive:
			if timeSinceUpdate > g.config.SuspectTimeout {
				log.Warn("[GOSSIP] No heartbeat from %s for %v, marking SUSPECT",
					m.ID, timeSinceUpdate)
				g.members.UpdateState(m.ID, StateSuspect)

				// Spread suspect rumor via infection (NOT broadcast!)
				g.spreadRumor(RumorSuspect, m.ID, 0)
			}

		case StateSuspect:
			if timeSinceUpdate > g.config.DeadTimeout {
				log.Warn("[GOSSIP] No heartbeat from %s for %v, marking DEAD",
					m.ID, timeSinceUpdate)
				g.members.UpdateState(m.ID, StateDead)
				g.emitEvent(EventMemberFailed, m)

				// Spread dead rumor via infection (NOT broadcast!)
				g.spreadRumor(RumorDead, m.ID, 0)
			}
		}
	}
}

// syncLoop periodically does full state sync.
func (g *Gossip) syncLoop() {
	defer g.wg.Done()

	ticker := time.NewTicker(g.config.SyncInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			g.fullSync()
		case <-g.ctx.Done():
			return
		}
	}
}

// seenCleanupLoop periodically removes expired entries from the seenRumor map.
// This prevents unbounded memory growth while ensuring we don't re-process
// recent rumors that might still be circulating in the cluster.
func (g *Gossip) seenCleanupLoop() {
	defer g.wg.Done()

	// Cleanup interval is 1/3 of TTL for good balance between memory and CPU
	cleanupInterval := g.seenRumorTTL / 3
	if cleanupInterval < 30*time.Second {
		cleanupInterval = 30 * time.Second
	}

	ticker := time.NewTicker(cleanupInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			g.cleanupSeenRumors()
		case <-g.ctx.Done():
			return
		}
	}
}

// cleanupSeenRumors removes expired entries from the seenRumor map.
// It uses two strategies:
// 1. TTL-based: Remove entries older than seenRumorTTL
// 2. Size-based: If still over maxSize after TTL cleanup, remove oldest entries
func (g *Gossip) cleanupSeenRumors() {
	g.seenMu.Lock()
	defer g.seenMu.Unlock()

	if len(g.seenRumor) == 0 {
		return
	}

	now := time.Now()
	expiredCount := 0

	// Phase 1: TTL-based expiration
	for seqNo, seenAt := range g.seenRumor {
		if now.Sub(seenAt) > g.seenRumorTTL {
			delete(g.seenRumor, seqNo)
			expiredCount++
		}
	}

	// Phase 2: Size-based eviction if still over limit
	// This handles burst scenarios where many rumors arrive quickly
	if len(g.seenRumor) > g.seenRumorMaxSize {
		// Find and remove oldest entries until we're under 80% of max
		targetSize := int(float64(g.seenRumorMaxSize) * 0.8)
		toRemove := len(g.seenRumor) - targetSize

		if toRemove > 0 {
			// Collect entries with timestamps for sorting
			type entry struct {
				seqNo  uint64
				seenAt time.Time
			}
			entries := make([]entry, 0, len(g.seenRumor))
			for seqNo, seenAt := range g.seenRumor {
				entries = append(entries, entry{seqNo, seenAt})
			}

			// Sort by timestamp (oldest first) using efficient sort
			sort.Slice(entries, func(i, j int) bool {
				return entries[i].seenAt.Before(entries[j].seenAt)
			})

			// Remove oldest entries
			for i := 0; i < toRemove && i < len(entries); i++ {
				delete(g.seenRumor, entries[i].seqNo)
				expiredCount++
			}
		}
	}

	if expiredCount > 0 {
		log.Debug("[GOSSIP] Cleaned up %d expired seen rumors, %d remaining",
			expiredCount, len(g.seenRumor))
	}
}

// fullSync does a full state exchange with a random node.
func (g *Gossip) fullSync() {
	targets := g.members.RandomAlive(1, g.self.ID)
	if len(targets) == 0 {
		return
	}

	msg := &Message{
		Type:      MsgPushPull,
		SeqNo:     g.members.NextSequence(),
		From:      g.self.ID,
		Members:   g.members.All(),
		Rumors:    g.getPendingRumors(10),
		Timestamp: time.Now().UnixNano(),
	}

	g.sendTo(targets[0].Addr(), msg)
}

// sendTo sends a message to an address.
func (g *Gossip) sendTo(addr string, msg *Message) error {
	udpAddr, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		return err
	}
	return g.sendToAddr(udpAddr, msg)
}

// MaxMessageSize is the maximum size of a gossip message.
// UDP practical limit is ~65KB, but we use a smaller limit for reliability.
const MaxMessageSize = 60000

// ErrMessageTooLarge is returned when a message exceeds MaxMessageSize.
var ErrMessageTooLarge = fmt.Errorf("message size exceeds %d bytes", MaxMessageSize)

// sendToAddr sends a message to a UDP address.
func (g *Gossip) sendToAddr(addr *net.UDPAddr, msg *Message) error {
	data, err := json.Marshal(msg)
	if err != nil {
		log.Error("[GOSSIP] Failed to marshal message type %d: %v", msg.Type, err)
		return err
	}

	if len(data) > MaxMessageSize {
		log.Warn("[GOSSIP] Message type %d too large: %d bytes (max %d)", msg.Type, len(data), MaxMessageSize)
		return ErrMessageTooLarge
	}

	_, err = g.conn.WriteToUDP(data, addr)
	if err != nil && g.running.Load() {
		// Only log if we're still running (not during shutdown)
		log.Debug("[GOSSIP] Failed to send message type %d to %s: %v", msg.Type, addr, err)
	}
	return err
}

// emitEvent sends an event to the event channel.
// Critical events (join, leave, fail) wait briefly before dropping.
func (g *Gossip) emitEvent(eventType EventType, member *Member) {
	event := Event{Type: eventType, Member: member}

	// Try non-blocking first
	select {
	case g.eventCh <- event:
		return
	default:
	}

	// For critical membership events, wait a short time before dropping
	if eventType == EventMemberJoin || eventType == EventMemberLeave || eventType == EventMemberFailed {
		select {
		case g.eventCh <- event:
			return
		case <-time.After(100 * time.Millisecond):
			log.Error("[GOSSIP] Dropped critical event %d for member %s (channel full)", eventType, member.ID)
		}
	}
}

// Events returns the event channel.
func (g *Gossip) Events() <-chan Event {
	return g.eventCh
}

// Members returns all members.
func (g *Gossip) Members() []*Member {
	return g.members.All()
}

// AliveMembers returns alive members.
func (g *Gossip) AliveMembers() []*Member {
	return g.members.Alive()
}

// Self returns self member.
func (g *Gossip) Self() *Member {
	return g.self
}

// SetMetadata sets metadata on self.
func (g *Gossip) SetMetadata(key, value string) {
	g.selfMu.Lock()
	g.self.Metadata[key] = value
	g.selfMu.Unlock()
}

// OnJoin sets callback for member join.
func (g *Gossip) OnJoin(fn func(*Member)) {
	g.onJoin = fn
}

// OnLeave sets callback for member leave.
func (g *Gossip) OnLeave(fn func(*Member)) {
	g.onLeave = fn
}

// OnFail sets callback for member failure.
func (g *Gossip) OnFail(fn func(*Member)) {
	g.onFail = fn
}

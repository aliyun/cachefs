/*
 * Copyright 2023 Alibaba Cloud, Inc. or its affiliates.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package chunk

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aliyun/cachefs/pkg/rpcsvc"
	ss "github.com/aliyun/cachefs/pkg/serf"
	"github.com/aliyun/cachefs/pkg/utils"
	"github.com/eryugey/serf/serf"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/willf/bitset"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// number of peer candidate
	nrPeerCandidate = 10

	// timeout for a single ExchangeTracker RPC call on initial join
	exchangeTrackerTimeout = 10 * time.Second

	// channel size for buffering peer addresses pending ExchangeTracker
	exchangeTrackerChSize = 512

	// number of worker goroutines serving the exchange channel
	exchangeTrackerWorkers = 4
)

// interval to aggregate blacklist skip logs into one summary line;
// a var so tests can shorten it
var blacklistSkipLogInterval = 10 * time.Second

var (
	once sync.Once

	// remote cache server metrics
	uploadCount = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "remote_server_upload_count",
		Help: "uploaded block count by remote cache server",
	})
	uploadBytes = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "remote_server_upload_bytes",
		Help: "uploaded bytes by remote cache server",
	})
	fallbackUploadCount = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "remote_server_fallback_upload_count",
		Help: "uploaded block count through TCP fallback by remote cache server",
	})
	fallbackUploadBytes = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "remote_server_fallback_upload_bytes",
		Help: "uploaded bytes through TCP fallback by remote cache server",
	})
	missCount = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "remote_server_miss_count",
		Help: "cache miss count of remote cache server",
	})
	missBytes = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "remote_server_miss_bytes",
		Help: "cache miss bytes of remote cache server",
	})
	uploadTimeout = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "remote_server_timeout",
		Help: "upload timeout count",
	})
)

type remoteCache interface {
	announce(target string, nrblk uint32)
	revoke(target string, nrblk uint32)
	load(ctx context.Context, target string, nrblk, blklen uint32) (*Page, error)
	setDataReady()
	addMetaInfo(remoteMeta *metaInfo) (int, int)
	reconcilePeer(remoteMeta *metaInfo) (int, int)
	trackerSnapshot(prefixes []string) map[string]map[string]*bitset.BitSet
	stop()
}

type remoteCacheConfig struct {
	blockSize       uint32
	localIP         string
	localPort       int
	localAddr       string
	transport       string
	transportNics   []string
	uploadLimit     int64
	downloadLimit   int64
	totalLimit      int64
	singleLimit     int64
	peerTimeout     time.Duration
	blacklistTime   time.Duration
	exchangeTime    time.Duration
	serfGroup       string
	hasher          string
	rdmaBufSize     int
	rdmaBufCount    int
	rdmaMaxMem      uint64
	rdmaFallbackTcp bool
	rdmaGroup       string
	cacherootPort   int
	cacherootAddrs  []string
	cacherootNics   []string
	cacherootXprt   string
}

type targetBlocks struct {
	target string
	blocks *bitset.BitSet
}

type pendingTargetMeta struct {
	// set of block numbers waiting to be broadcast
	blocks map[uint32]struct{}

	// largest block number and its encoded entry size; blocks are only added
	// while pending, so both are maintained incrementally in addPendingEvents
	maxBlk    uint32
	entrySize int

	// creation time
	ctime time.Time
}

type peerCache struct {
	config    *remoteCacheConfig
	store     *store
	transport transportInterface
	cacheroot cacheRoot // secondary P2P tracker in addition to serf

	serfUser *ss.SerfUser
	serf     ss.SerfService
	rpc      rpcsvc.RpcService

	// P2P tracker info broadcast related fields.
	// announceCh/revokeCh carry batches of pending blocks to workers that update
	// local indexes and broadcast through announceBC/revokeBC.
	announceCh    chan *metaInfo
	revokeCh      chan *metaInfo
	stopCh        chan struct{}
	stopOnce      sync.Once
	announceBC    *broadCaster
	revokeBC      *broadCaster
	announceReady chan struct{} // closed when the announce worker is ready.

	// pendingAnnounce/pendingRevoke collect and deduplicate block changes by target,
	// reducing the number of Serf events needed to broadcast.
	// announceMu/revokeMu protect the maps. Two background goroutines periodically
	// flush eligible targets to announceCh/revokeCh.
	announceMu      sync.Mutex
	revokeMu        sync.Mutex
	pendingAnnounce map[string]*pendingTargetMeta
	pendingRevoke   map[string]*pendingTargetMeta

	// meta map tracks cache blocks own by which nodes,
	// first indexed by target file, then by block number, then node ip that has this block.
	// RWMutex: findCandidates and trackerSnapshot only read metaMap and take RLock so they
	// run concurrently; addBlocks/delBlocks/cleanupMember mutate it and take the write Lock.
	metaMu  sync.RWMutex
	metaMap map[string]map[uint32]map[string]struct{}

	// peerMap is a reverse view of metaMap: node ip -> target -> bitset of blocks that node
	// holds. It is maintained in lockstep with metaMap under metaMu, so it always mirrors it.
	peerMap map[string]map[string]*bitset.BitSet

	// seeders, and can be a seeder if data is ready
	seederMu  sync.Mutex
	seeders   map[string]struct{}
	dataReady atomic.Bool

	// peer black list due to connection/load timeout
	blackMu    sync.Mutex
	blacklists map[string]time.Time

	// skip counts per peer for blacklist skip log aggregation, guarded by blackMu
	skipCounts  map[string]int64
	lastSkipLog time.Time

	// exchangeCh buffers peer addresses that need an ExchangeTracker RPC.
	// Worker goroutines consume from this channel and perform the exchange.
	exchangeCh chan string

	// exchangeDoneCh is closed when the initial serf join completes,
	// signaling handleSerfMemberJoinEvent to stop pushing to exchangeCh.
	exchangeDoneCh chan struct{}
}

func (cfg *remoteCacheConfig) checksumEnabled() bool {
	return cfg.hasher != ""
}

func (cfg *remoteCacheConfig) cacherootServerEnabled() bool {
	return cfg.cacherootPort > 0
}

func (cfg *remoteCacheConfig) cacherootClientEnabled() bool {
	return len(cfg.cacherootAddrs) > 0
}

func (cfg *remoteCacheConfig) deepCopy() *remoteCacheConfig {
	newCfg := *cfg
	newCfg.transportNics = make([]string, len(cfg.transportNics))
	copy(newCfg.transportNics, cfg.transportNics)
	newCfg.cacherootAddrs = make([]string, len(cfg.cacherootAddrs))
	copy(newCfg.cacherootAddrs, cfg.cacherootAddrs)
	newCfg.cacherootNics = make([]string, len(cfg.cacherootNics))
	copy(newCfg.cacherootNics, cfg.cacherootNics)
	return &newCfg
}

func initPackageMetrics(reg prometheus.Registerer) {
	if reg == nil {
		return
	}
	reg.MustRegister(uploadCount)
	reg.MustRegister(uploadBytes)
	reg.MustRegister(fallbackUploadCount)
	reg.MustRegister(fallbackUploadBytes)
	reg.MustRegister(missCount)
	reg.MustRegister(missBytes)
	reg.MustRegister(uploadTimeout)
}

func newRemoteCache(cfg *remoteCacheConfig, store *store, reg prometheus.Registerer) remoteCache {
	var err error

	// announceCh is a channel that process announce event, with at least 1024 size
	announceChSize := max(ss.EventQueueDepth/ss.EventWorkerCount, 1024)
	cache := &peerCache{
		config:          cfg,
		store:           store,
		rpc:             store.rpc,
		serf:            store.serf,
		stopCh:          make(chan struct{}),
		announceCh:      make(chan *metaInfo, announceChSize),
		revokeCh:        make(chan *metaInfo, 1024),
		announceReady:   make(chan struct{}),
		metaMap:         make(map[string]map[uint32]map[string]struct{}),
		peerMap:         make(map[string]map[string]*bitset.BitSet),
		seeders:         make(map[string]struct{}),
		dataReady:       atomic.Bool{},
		blacklists:      make(map[string]time.Time),
		skipCounts:      make(map[string]int64),
		lastSkipLog:     time.Now(),
		pendingAnnounce: make(map[string]*pendingTargetMeta),
		pendingRevoke:   make(map[string]*pendingTargetMeta),
		exchangeCh:      make(chan string, exchangeTrackerChSize),
		exchangeDoneCh:  make(chan struct{}),
	}
	cache.announceBC = cache.newBroadcaster(announceEvent)
	cache.revokeBC = cache.newBroadcaster(revokeEvent)
	initPackageMetrics(reg)

	// Start transport server first, then register serf service, so we could serve
	// requests as soon as possible.
	cache.transport, err = newTransport(cfg, store, reg)
	if err != nil {
		logger.Fatalf("Create transport: %s", err)
	}

	cache.cacheroot, err = newCacheRoot(cache, reg)
	if err != nil {
		logger.Fatalf("Create cacheroot: %s", err)
	}

	// Register as a user of serf service
	cache.serfUser = &ss.SerfUser{
		Name:               "store",
		UserEvents:         supportedSerfEvents,
		MemberJoinCh:       make(chan []ss.SerfMember, 128),
		MemberLeaveCh:      make(chan []ss.SerfMember, 128),
		UserEventCh:        make(chan serf.UserEvent, announceChSize<<1),
		UserEventCoalescer: newUserEventCoalescer(cache),
		Filter:             &storeEventFilter{},
		ReadyCh:            make(chan struct{}),
		JoinedCh:           make(chan struct{}, 16),
	}
	if err := cache.serf.RegisterUser(cache.serfUser); err != nil {
		logger.Fatalf("Register serf user: %s", err)
	}

	// Start goroutines that work with serf service to maintain P2P tracker info.
	go cache.serveAnnounce()
	go cache.serveRevoke()
	go cache.collectMeta()
	go cache.scanPendingEvents()
	go cache.handleSerfUserEvent()
	go cache.handleSerfMemberJoinEvent()
	go cache.handleSerfMemberLeaveEvent()

	// Start exchange tracker workers
	for i := 0; i < exchangeTrackerWorkers; i++ {
		go cache.serveExchangeTracker(i)
	}
	// Start periodic exchange if configured
	if cfg.exchangeTime > 0 {
		go cache.periodicExchange()
	}

	go cache.gcBlacklist()
	once.Do(func() {
		http.HandleFunc("/peer_blacklist", func(w http.ResponseWriter, r *http.Request) {
			lists := cache.getBlacklist()
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			if err := json.NewEncoder(w).Encode(lists); err != nil {
				http.Error(w, "Unable to encode JSON", http.StatusInternalServerError)
			}
		})
	})
	return cache
}

// takePendingEvents packs pending targets into size-limited batches. A batch
// that cannot fit the next entry flushes immediately; the last batch waits
// until it contains a target older than 2 x GossipInterval, even if it happens
// to be full, so young tails keep aggregating.
// An entry too large for any batch flushes alone: the local tracker still gets
// updated through the regular handler, and the send-time broadcaster drops it.
func takePendingEvents(typ, srcAddr string, blockSize uint32, mu *sync.Mutex,
	pending map[string]*pendingTargetMeta) []*metaInfo {
	// Measure the fixed payload overhead (an empty event as template) and the per-event budget.
	newMetaInfo := func() *metaInfo {
		return &metaInfo{
			SrcAddr:   srcAddr,
			BlockSize: blockSize,
			Targets:   make(map[string]*targetMeta),
		}
	}
	base, err := json.Marshal(newMetaInfo())
	if err != nil {
		logger.Warnf("Failed to marshal empty meta info: %s", err)
		return nil
	}
	budget := ss.UserEventBudget(typ)

	mu.Lock()
	defer mu.Unlock()
	now := time.Now()

	// Move one target out of pendingTargetMeta into one targetMeta in metaInfo
	// of the given target.
	takeOne := func(batch *metaInfo, target string) {
		ptm := pending[target]
		blocks := bitset.New(uint(ptm.maxBlk) + 1)
		for blk := range ptm.blocks {
			blocks.Set(uint(blk))
		}
		batch.Targets[target] = &targetMeta{Blocks: blocks}
		delete(pending, target)
	}

	// Measure each target and isolate entries too large for any event: they
	// flush alone so the local tracker still gets updated, and the send-time
	// broadcaster drops them.
	targets := make([]string, 0, len(pending))
	sizes := make([]int, 0, len(pending))
	var oversized []*metaInfo
	for target, ptm := range pending {
		if len(base)+ptm.entrySize > budget {
			single := newMetaInfo()
			takeOne(single, target)
			oversized = append(oversized, single)
			continue
		}
		targets = append(targets, target)
		sizes = append(sizes, ptm.entrySize)
	}

	// Pack the normal entries by size. Non-last batches are full by construction
	// and flush immediately; the last batch waits for an aged target even if it
	// happens to fill the budget, else it stays pending to keep aggregating.
	var batches []*metaInfo
	first := 0
	ends := ss.PackSizes(len(base), budget, sizes)
	for i, end := range ends {
		aged := false
		for _, target := range targets[first:end] {
			aged = aged || pending[target].ctime.Add(2*ss.GossipInterval).Before(now)
		}
		if i < len(ends)-1 || aged {
			batch := newMetaInfo()
			for _, target := range targets[first:end] {
				takeOne(batch, target)
			}
			batches = append(batches, batch)
		}
		first = end
	}
	return append(batches, oversized...)
}

func (r *peerCache) scanPendingEvents() {
	// wait serveAnnounce to be running for 1s
	t := time.NewTimer(time.Second)
	select {
	case <-t.C:
		logger.Warn("Waiting for serveAnnounce timed out, scan pending announce anyway")
	case <-r.announceReady:
	}

	scanFunc := func(typ string, ch chan<- *metaInfo, mu *sync.Mutex,
		pending map[string]*pendingTargetMeta) {
		for {
			select {
			case <-r.stopCh:
				return
			default:
			}

			addr := r.config.localAddr
			bs := r.config.blockSize
			events := takePendingEvents(typ, addr, bs, mu, pending)
			for _, info := range events {
				select {
				case ch <- info:
				case <-r.stopCh:
					return
				}
			}
			time.Sleep(ss.GossipInterval)
		}
	}

	// scan both pending announce and revoke messages
	go scanFunc(announceEvent, r.announceCh, &r.announceMu, r.pendingAnnounce)
	time.Sleep(ss.GossipInterval / 2)
	go scanFunc(revokeEvent, r.revokeCh, &r.revokeMu, r.pendingRevoke)
}

func addPendingEvents(mu *sync.Mutex, pending map[string]*pendingTargetMeta,
	stopCh <-chan struct{}, target string, nrblk uint32) {
	select {
	case <-stopCh:
		return
	default:
	}

	mu.Lock()
	defer mu.Unlock()
	ptm, ok := pending[target]
	if !ok {
		ptm = &pendingTargetMeta{
			blocks:    make(map[uint32]struct{}),
			ctime:     time.Now(),
			maxBlk:    nrblk,
			entrySize: serfEventEntrySize(target, nrblk),
		}
		pending[target] = ptm
	}
	ptm.blocks[nrblk] = struct{}{}
	if nrblk > ptm.maxBlk {
		ptm.maxBlk = nrblk
		ptm.entrySize = serfEventEntrySize(target, nrblk)
	}
}

// announce `target` block `nrblk` to peers
func (r *peerCache) announce(target string, nrblk uint32) {
	addPendingEvents(&r.announceMu, r.pendingAnnounce, r.stopCh, target, nrblk)
}

// revoke `target` block `nrblk` to peers
func (r *peerCache) revoke(target string, nrblk uint32) {
	addPendingEvents(&r.revokeMu, r.pendingRevoke, r.stopCh, target, nrblk)
}

// add given peer addr to black list
func (r *peerCache) addBlacklist(addr string) {
	if r.config.blacklistTime == 0 {
		return
	}
	r.blackMu.Lock()
	r.blacklists[addr] = time.Now()
	r.blackMu.Unlock()
}

func (r *peerCache) inBlacklist(addr string) bool {
	if r.config.blacklistTime == 0 {
		return false
	}
	r.blackMu.Lock()
	defer r.blackMu.Unlock()
	ctime, ok := r.blacklists[addr]
	if !ok {
		return false
	}
	if ctime.Add(r.config.blacklistTime).Before(time.Now()) {
		delete(r.blacklists, addr)
		return false
	} else {
		return true
	}
}

// countBlacklistSkip accumulates per-peer blacklist skip counts and lazily
// flushes one aggregated log line per blacklistSkipLogInterval, instead of
// logging on every skipped request.
func (r *peerCache) countBlacklistSkip(addr string) {
	r.blackMu.Lock()
	if r.skipCounts == nil {
		r.skipCounts = make(map[string]int64)
	}
	if r.lastSkipLog.IsZero() {
		r.lastSkipLog = time.Now()
	}
	r.skipCounts[addr]++
	var counts map[string]int64
	var elapsed time.Duration
	if time.Since(r.lastSkipLog) >= blacklistSkipLogInterval {
		counts = r.skipCounts
		r.skipCounts = make(map[string]int64)
		elapsed = time.Since(r.lastSkipLog)
		r.lastSkipLog = time.Now()
	}
	r.blackMu.Unlock()
	if counts != nil {
		logger.Infof("Blacklist skip stats in last %s: %v", elapsed.Round(time.Second), counts)
	}
}

func (r *peerCache) getBlacklist() []string {
	r.blackMu.Lock()
	defer r.blackMu.Unlock()
	if len(r.blacklists) == 0 {
		return []string{}
	}
	blacklist := make([]string, 0, len(r.blacklists))
	for addr := range r.blacklists {
		blacklist = append(blacklist, addr)
	}
	return blacklist
}

func (r *peerCache) gcBlacklist() {
	timeout := r.config.blacklistTime
	if timeout == 0 {
		return
	}
	for {
		select {
		case <-r.stopCh:
			return
		default:
			now := time.Now()
			remain := []string{}
			removed := []string{}
			r.blackMu.Lock()
			for addr, ctime := range r.blacklists {
				if ctime.Add(timeout).Before(now) {
					delete(r.blacklists, addr)
					removed = append(removed, addr)
				} else {
					remain = append(remain, addr)
				}
			}
			r.blackMu.Unlock()
			if len(remain) > 0 || len(removed) > 0 {
				logger.Infof("GC peer blacklist, removed %v, still in list: %v", removed, remain)
			}
			utils.SleepWithJitter(5 * time.Minute)
		}
	}
}

func (r *peerCache) findCandidates(target string, nrblk uint32, n int, skipLocal bool) []string {
	candidates := []string{}

	r.metaMu.RLock()
	blockMap, ok := r.metaMap[target]
	if !ok {
		r.metaMu.RUnlock()
		return candidates
	}
	hostMap, ok := blockMap[nrblk]
	if !ok {
		r.metaMu.RUnlock()
		return candidates
	}

	// find at most n random candidates
	for addr := range hostMap {
		if skipLocal && addr == r.config.localAddr {
			continue
		}
		candidates = append(candidates, addr)
		if n > 0 && len(candidates) >= n {
			break
		}
	}
	r.metaMu.RUnlock()

	// Randomize order to avoid repeatedly hitting the same peer.
	rand.Shuffle(len(candidates), func(i, j int) {
		candidates[i], candidates[j] = candidates[j], candidates[i]
	})
	return candidates
}

// findRdmaCandidates returns same-group peers before out-of-group peers.
// n <= 0 means all.
func (r *peerCache) findRdmaCandidates(target string, nrblk uint32, n int) []string {
	r.metaMu.RLock()
	hostMap := r.metaMap[target][nrblk]
	if len(hostMap) == 0 {
		r.metaMu.RUnlock()
		return []string{}
	}
	capacity := n
	if n <= 0 {
		capacity = len(hostMap)
	}
	same := make([]string, 0, capacity)
	other := make([]string, 0, capacity)
	for addr := range hostMap {
		if addr == r.config.localAddr {
			continue
		}
		if r.transport.isRdmaPeer(addr) {
			same = append(same, addr)
			if n > 0 && len(same) == n {
				break
			}
		} else if n <= 0 || len(other) < n {
			other = append(other, addr)
		}
	}
	r.metaMu.RUnlock()

	for _, candidates := range [][]string{same, other} {
		rand.Shuffle(len(candidates), func(i, j int) {
			candidates[i], candidates[j] = candidates[j], candidates[i]
		})
	}
	candidates := append(same, other...)
	if n > 0 && len(candidates) > n {
		candidates = candidates[:n]
	}
	return candidates
}

func (r *peerCache) loadCandidates(target string, nrblk uint32) []string {
	if r.config.rdmaGroup == "" {
		return r.findCandidates(target, nrblk, nrPeerCandidate, true)
	}
	return r.findRdmaCandidates(target, nrblk, nrPeerCandidate)
}

// Copy the metaMap into a node-aware view keyed by restored target (internal key prefix stripped),
// then by node address, each value a bitset of the blocks that node holds. When prefixes is
// non-empty, only targets whose internal key matches one of the gen'd prefixes are included, so the
// metaMu is held only long enough to scan matching targets. Callers that only need cluster presence
// (a block cached on any node) union the per-node bitsets of a target.
func (r *peerCache) trackerSnapshot(prefixes []string) map[string]map[string]*bitset.BitSet {
	genPrefixes := make([]string, 0, len(prefixes))
	for _, p := range prefixes {
		genPrefixes = append(genPrefixes, r.store.genTarget(p))
	}
	strip := r.store.config.KeyPrefix + r.store.sourcePrefix
	out := make(map[string]map[string]*bitset.BitSet)

	r.metaMu.RLock()
	for key, blockMap := range r.metaMap {
		if len(genPrefixes) > 0 && !hasAnyPrefix(key, genPrefixes) {
			continue
		}
		perNode := make(map[string]*bitset.BitSet)
		for blk, hosts := range blockMap {
			for node := range hosts {
				bs := perNode[node]
				if bs == nil {
					bs = bitset.New(0)
					perNode[node] = bs
				}
				bs.Set(uint(blk))
			}
		}
		out[strings.TrimPrefix(key, strip)] = perNode
	}
	r.metaMu.RUnlock()
	return out
}

func hasAnyPrefix(s string, prefixes []string) bool {
	for _, p := range prefixes {
		if strings.HasPrefix(s, p) {
			return true
		}
	}
	return false
}

func (r *peerCache) loadFromPeer(ctx context.Context, target string, nrblk uint32, blklen uint32, peers []string, group string, cacheroot bool) (p *Page, rerr error) {
	// potentially allocate page via memfd so we could pass this fd to cachefs fuse
	// client via UDS if we're running in cachefs daemon mode.
	key := CacheKey{target, nrblk}
	page, err := AllocPage(int(blklen), key.String())
	if err != nil {
		return nil, err
	}
	defer func() {
		if rerr != nil {
			page.Release()
		}
	}()

	for _, addr := range peers {
		if r.inBlacklist(addr) {
			r.countBlacklistSkip(addr)
			r.store.remoteBlacklist.Inc()
			continue
		}
		err := r.transport.load(ctx, addr, target, nrblk, blklen, page, group, cacheroot)
		if err == nil {
			if !cacheroot && !r.transport.isRdmaPeer(addr) {
				r.store.remoteFallbackRdmaGroupHits.Inc()
				r.store.remoteFallbackRdmaGroupBytes.Add(float64(blklen))
			}
			return page, nil
		}

		// coro-rpc may return "Connection timed out" on transport timeout,
		// and will retry on connection refused until timeout, and return
		// "not connected", so add to blacklist as well.
		if status.Code(err) == codes.DeadlineExceeded ||
			strings.Contains(err.Error(), "time out") ||
			strings.Contains(err.Error(), "timed out") ||
			strings.Contains(err.Error(), "timeout") ||
			strings.Contains(err.Error(), "not connected") {
			r.store.remoteTimeout.Inc()
			r.addBlacklist(addr)
		}
	}
	return nil, ErrNotFound
}

func (r *peerCache) load(ctx context.Context, target string, nrblk uint32, blklen uint32) (*Page, error) {
	group := r.config.serfGroup
	candidates := r.loadCandidates(target, nrblk)

	start := time.Now()
	if len(candidates) > 0 {
		page, err := r.loadFromPeer(ctx, target, nrblk, blklen, candidates, group, false)
		if err == nil {
			return page, nil
		}
	}

	// cache not loaded from candidates, try seeders
	r.seederMu.Lock()
	seeders := make([]string, 0, len(r.seeders))
	for addr := range r.seeders {
		seeders = append(seeders, addr)
	}
	r.seederMu.Unlock()
	if len(seeders) > 0 {
		page, err := r.loadFromPeer(ctx, target, nrblk, blklen, seeders, group, false)
		if err == nil {
			r.store.seederHits.Inc()
			r.store.seederHitBytes.Add(float64(blklen))
			return page, nil
		}
	}

	// try hash owner
	if r.store.config.HashringEnabled() && r.store.serf.GetMemberCount() > 1 {
		ownerKey := CacheKey{target, nrblk}
		_, ownerAddr, oerr := r.store.serf.GetHashOwner(ownerKey.String())
		if oerr != nil {
			logger.Infof("Get hash owner of %s block %d: %s", target, nrblk, oerr)
		} else if ownerAddr != "" && ownerAddr != r.config.localAddr && !slices.Contains(candidates, ownerAddr) {
			page, err := r.loadFromPeer(ctx, target, nrblk, blklen, []string{ownerAddr}, group, false)
			if err == nil {
				r.store.hashOwnerHits.Inc()
				r.store.hashOwnerHitBytes.Add(float64(blklen))
				return page, nil
			}
			r.store.hashOwnerMiss.Inc()
			r.store.hashOwnerMissBytes.Add(float64(blklen))
		}
	}

	var cacherootPeers []string
	var err error
	if r.config.cacherootClientEnabled() {
		r.store.cacherootQuery.Inc()
		cacherootPeers, group, err = r.cacheroot.query(ctx, target, nrblk)
		if err != nil {
			r.store.cacherootQueryMiss.Inc()
			return nil, err
		}
		r.store.cacherootQueryHits.Inc()

		// Randomize candidates to avoid overloading the same server
		rand.Shuffle(len(cacherootPeers), func(i, j int) {
			cacherootPeers[i], cacherootPeers[j] = cacherootPeers[j], cacherootPeers[i]
		})
		if len(cacherootPeers) > nrPeerCandidate {
			cacherootPeers = cacherootPeers[:nrPeerCandidate]
		}
		page, err := r.loadFromPeer(ctx, target, nrblk, blklen, cacherootPeers, group, true)
		if err == nil {
			r.store.cacherootHits.Inc()
			r.store.cacherootHitBytes.Add(float64(blklen))
			return page, nil
		} else {
			r.store.cacherootMiss.Inc()
			r.store.cacherootMissBytes.Add(float64(blklen))
		}
	}

	if len(candidates) > 0 || len(cacherootPeers) > 0 {
		logger.Infof("Peer Load: %s block %d, tried local candidates %v, "+
			"cacheroot candidates %v in %s but all failed",
			target, nrblk, candidates, cacherootPeers, time.Since(start))
	}
	return nil, ErrNotFound
}

func (r *peerCache) validateMetaInfo(info *metaInfo) error {
	if info.SrcAddr == "" {
		return fmt.Errorf("has no SrcAddr: %v", info)
	}
	if info.BlockSize != r.config.blockSize {
		return fmt.Errorf("SrcAddr %s has different block size: %d", info.SrcAddr, info.BlockSize)
	}
	return nil
}

func (r *peerCache) fromLocal(addr string) bool {
	return addr == r.config.localAddr
}

// setPeerBlock records that host owns block i of target, updating both metaMap and its
// reverse view peerMap. Caller must hold metaMu (write).
func (r *peerCache) setPeerBlock(host, target string, i uint32) {
	blockMap, ok := r.metaMap[target]
	if !ok {
		blockMap = make(map[uint32]map[string]struct{})
		r.metaMap[target] = blockMap
	}
	hostMap, ok := blockMap[i]
	if !ok {
		hostMap = make(map[string]struct{})
		blockMap[i] = hostMap
	}
	hostMap[host] = struct{}{}

	tm, ok := r.peerMap[host]
	if !ok {
		tm = make(map[string]*bitset.BitSet)
		r.peerMap[host] = tm
	}
	bs, ok := tm[target]
	if !ok {
		bs = bitset.New(uint(i) + 1)
		tm[target] = bs
	}
	bs.Set(uint(i))
}

// clearPeerBlock removes host as an owner of block i of target from both metaMap and
// peerMap, pruning any emptied maps/bitsets. Caller must hold metaMu (write).
func (r *peerCache) clearPeerBlock(host, target string, i uint32) {
	if blockMap, ok := r.metaMap[target]; ok {
		if hostMap, ok := blockMap[i]; ok {
			delete(hostMap, host)
			if len(hostMap) == 0 {
				delete(blockMap, i)
			}
		}
		if len(blockMap) == 0 {
			delete(r.metaMap, target)
		}
	}
	if tm, ok := r.peerMap[host]; ok {
		if bs, ok := tm[target]; ok {
			bs.Clear(uint(i))
			if bs.None() {
				delete(tm, target)
			}
		}
		if len(tm) == 0 {
			delete(r.peerMap, host)
		}
	}
}

func (r *peerCache) addMetaInfo(info *metaInfo) (int, int) {
	var targetcnt, blkcnt int

	if info == nil || info.SrcAddr == "" {
		return 0, 0
	}

	addBlocks := func(target string, blocks *bitset.BitSet) {
		logger.Debugf("Add announce info for target %s blocks %v", target, blocks)
		r.metaMu.Lock()
		for i, e := blocks.NextSet(0); e; i, e = blocks.NextSet(i + 1) {
			r.setPeerBlock(info.SrcAddr, target, uint32(i))
			blkcnt++
		}
		r.metaMu.Unlock()
	}

	for target, tm := range info.Targets {
		targetcnt++
		// Skip targets without a block bitset; there are no blocks to track.
		if tm.Blocks == nil {
			logger.Warnf("Skip target %s without block bitset from %s", target, info.SrcAddr)
			continue
		}
		addBlocks(target, tm.Blocks)
	}

	return targetcnt, blkcnt
}

func (r *peerCache) delMetaInfo(info *metaInfo) {
	delBlocks := func(target string, blocks *bitset.BitSet) {
		r.metaMu.Lock()
		defer r.metaMu.Unlock()
		for i, e := blocks.NextSet(0); e; i, e = blocks.NextSet(i + 1) {
			r.clearPeerBlock(info.SrcAddr, target, uint32(i))
		}
	}
	for target, tm := range info.Targets {
		if tm.Blocks == nil {
			logger.Warnf("Skip target %s without block bitset from %s", target, info.SrcAddr)
			continue
		}
		delBlocks(target, tm.Blocks)
	}
}

// reconcilePeer merges a peer's full metaInfo dump exchanged via ExchangeTracker. Unlike
// addMetaInfo, which only unions, it also removes blocks the peer no longer holds: the dump is the
// peer's complete current state, so any block recorded locally for this peer but absent from the
// dump is stale and dropped. Returns (targetCount, addedBlocks) to match addMetaInfo's stats.
func (r *peerCache) reconcilePeer(info *metaInfo) (int, int) {
	if info == nil || info.SrcAddr == "" || r.fromLocal(info.SrcAddr) {
		return 0, 0
	}
	host := info.SrcAddr

	// Expand the dump into the desired per-target block sets, skipping
	// targets without a bitset.
	newSet := make(map[string]*bitset.BitSet, len(info.Targets))
	for target, tm := range info.Targets {
		if tm.Blocks == nil {
			logger.Warnf("Skip target %s without block bitset from %s", target, host)
			continue
		}
		newSet[target] = tm.Blocks
	}

	r.metaMu.Lock()
	old := r.peerMap[host]

	var added, removed int

	// Removals: blocks the peer used to hold but the dump no longer lists.
	for target, obs := range old {
		want := newSet[target]
		for i, e := obs.NextSet(0); e; i, e = obs.NextSet(i + 1) {
			if want != nil && want.Test(i) {
				continue
			}
			r.clearPeerBlock(host, target, uint32(i))
			removed++
		}
	}

	// Additions: blocks in the dump not already recorded for this peer.
	for target, want := range newSet {
		obs := old[target]
		for i, e := want.NextSet(0); e; i, e = want.NextSet(i + 1) {
			if obs != nil && obs.Test(i) {
				continue
			}
			r.setPeerBlock(host, target, uint32(i))
			added++
		}
	}
	r.metaMu.Unlock()

	if removed > 0 {
		logger.Debugf("Reconciled peer %s: added %d, removed %d stale blocks", host, added, removed)
	}
	return len(info.Targets), added
}

func (r *peerCache) serveAnnounce() {
	// Wait for serf service to be started
	if !r.waitSerfReady() {
		return
	}

	// Notify announce channel is ready
	close(r.announceReady)
	for {
		select {
		case <-r.stopCh:
			logger.Info("Stop serving announce event")
			return
		case info := <-r.announceCh:
			if err := r.validateMetaInfo(info); err != nil {
				logger.Warnf("Skip invalid announce meta info: %s", err)
				continue
			}
			r.addMetaInfo(info)

			// broadcast event to cluster if request is from local
			if r.fromLocal(info.SrcAddr) {
				r.broadCast(announceEvent, info)
				continue
			}
			logger.Debugf("Handle announce %v", info)
		}
	}
}

func (r *peerCache) serveRevoke() {
	for {
		select {
		case <-r.stopCh:
			logger.Info("Stop serving revoke event")
			return
		case info := <-r.revokeCh:
			if err := r.validateMetaInfo(info); err != nil {
				logger.Warnf("Skip invalid revoke meta info: %s", err)
				continue
			}
			r.delMetaInfo(info)

			// broadcast event to cluster if request is from local
			if r.fromLocal(info.SrcAddr) {
				r.broadCast(revokeEvent, info)
				continue
			}
			logger.Debugf("Handle revoke %v", info)
		}
	}
}

func (r *peerCache) setDataReady() {
	r.dataReady.Store(true)
	r.broadCast(dataEvent, &metaInfo{
		SrcAddr:   r.config.localAddr,
		BlockSize: r.config.blockSize,
	})
}

func (r *peerCache) stop() {
	r.stopOnce.Do(func() {
		logger.Info("Stop cachefs remote cache")

		if r.transport != nil {
			r.transport.stop()
		}
		if r.cacheroot != nil {
			r.cacheroot.stop()
		}
		if r.stopCh != nil {
			close(r.stopCh)
		}
		if r.announceBC != nil {
			r.announceBC.Close()
		}
		if r.revokeBC != nil {
			r.revokeBC.Close()
		}
	})
}

func (r *peerCache) addSeeders(addrs []string) {
	logger.Debugf("Processing new seeders: %v", addrs)
	added := make([]string, 0, len(addrs))
	r.seederMu.Lock()
	for _, addr := range addrs {
		if _, ok := r.seeders[addr]; ok {
			continue
		}
		r.seeders[addr] = struct{}{}
		added = append(added, addr)
	}
	count := len(r.seeders)
	r.seederMu.Unlock()
	if len(added) > 0 {
		logger.Infof("Added %v as new seeders, total count: %d", added, count)
	}
}

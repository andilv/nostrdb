package main

/*
#cgo CFLAGS: -Isrc -Ideps/secp256k1/include -Ideps/lmdb -Ideps/flatcc/include -Isrc/bolt11 -Iccan -Ideps/libsodium/src/libsodium/include -DCCAN_TAL_NEVER_RETURN_NULL=1
#cgo LDFLAGS: -L${SRCDIR} -lnostrdb -L${SRCDIR}/deps/lmdb -llmdb -L${SRCDIR}/deps/secp256k1/.libs -lsecp256k1 -L${SRCDIR}/deps/libsodium/src/libsodium/.libs -lsodium -lm -ldl -lpthread
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include "src/nostrdb.h"

static int ndbrelay_begin_query(struct ndb *ndb, struct ndb_txn *txn) { return ndb_begin_query(ndb, txn); }
static int ndbrelay_end_query(struct ndb_txn *txn) { return ndb_end_query(txn); }
static int ndbrelay_note_json(struct ndb_note *note, char *buf, int buflen) { return ndb_note_json(note, buf, buflen); }
static uint64_t ndbrelay_subscribe(struct ndb *ndb, struct ndb_filter *filters, int num_filters) { return ndb_subscribe(ndb, filters, num_filters); }
static int ndbrelay_poll_for_notes(struct ndb *ndb, uint64_t subid, uint64_t *note_ids, int note_id_capacity) { return ndb_poll_for_notes(ndb, subid, note_ids, note_id_capacity); }
static int ndbrelay_unsubscribe(struct ndb *ndb, uint64_t subid) { return ndb_unsubscribe(ndb, subid); }
static struct ndb_note *ndbrelay_get_note_by_key(struct ndb_txn *txn, uint64_t key, size_t *len) { return ndb_get_note_by_key(txn, key, len); }
*/
import "C"

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"github.com/fasthttp/websocket"
	nostr "github.com/nbd-wtf/go-nostr"
	"github.com/rs/cors"
)

type relayConfig struct {
	Bind                string
	DBPath              string
	Name                string
	Description         string
	PubKey              string
	Contact             string
	Icon                string
	Software            string
	Version             string
	LimitationDesc      string
	DefaultLimit        int
	MaxLimit            int
	MaxSubs             int
	MaxFilters          int
	MaxEventBytes       int64
	MaxContentLength    int
	MaxSearchLength     int
	CreatedAtLowerBound int64
	CreatedAtUpperBound int64
	NoVerification      bool
	NoFullText          bool
	WriteTimeout        time.Duration
	ReadTimeout         time.Duration
	PingPeriod          time.Duration
	SubscriberQueue     int
}

type relay struct {
	cfg      relayConfig
	ndb      *C.struct_ndb
	upgrader websocket.Upgrader
	started  time.Time
}

type client struct {
	relay   *relay
	conn    *websocket.Conn
	mu      sync.Mutex
	ctx     context.Context
	cancel  context.CancelFunc
	subsMu  sync.Mutex
	subs    map[string]*subscription
	limiter *rateLimiter
}

type subscription struct {
	name     string
	handle   uint64
	seen     map[string]struct{}
	seenMu   sync.Mutex
	cancel   context.CancelFunc
	eoseOnce sync.Once
}

type rateLimiter struct {
	mu     sync.Mutex
	window time.Time
	count  int
}

type relayInfo struct {
	Name           string                 `json:"name"`
	Description    string                 `json:"description,omitempty"`
	PubKey         string                 `json:"pubkey,omitempty"`
	Contact        string                 `json:"contact,omitempty"`
	SupportedNIPs  []int                  `json:"supported_nips"`
	Software       string                 `json:"software"`
	Version        string                 `json:"version"`
	Limitation     map[string]interface{} `json:"limitation,omitempty"`
	Retention      []map[string]int       `json:"retention,omitempty"`
	RelayCountries []string               `json:"relay_countries,omitempty"`
	LanguageTags   []string               `json:"language_tags,omitempty"`
	Tags           []string               `json:"tags,omitempty"`
	PostingPolicy  string                 `json:"posting_policy,omitempty"`
	Icon           string                 `json:"icon,omitempty"`
}

func main() {
	cfg := relayConfig{}
	flag.StringVar(&cfg.Bind, "bind", ":7777", "listen address")
	flag.StringVar(&cfg.DBPath, "db", "./relaydb", "nostrdb directory")
	flag.StringVar(&cfg.Name, "name", "nostrdb relay", "relay name")
	flag.StringVar(&cfg.Description, "description", "Production-ready Nostr relay powered by nostrdb", "relay description")
	flag.StringVar(&cfg.PubKey, "pubkey", "", "operator pubkey")
	flag.StringVar(&cfg.Contact, "contact", "", "operator contact")
	flag.StringVar(&cfg.Icon, "icon", "", "relay icon URL")
	flag.StringVar(&cfg.Software, "software", "https://github.com/damus-io/nostrdb", "software identifier")
	flag.StringVar(&cfg.Version, "version", "0.1.0", "relay version")
	flag.StringVar(&cfg.LimitationDesc, "limitation-desc", "relay enforces validation, limits, and search bounds", "limitation description")
	flag.IntVar(&cfg.DefaultLimit, "default-limit", 100, "default query result limit")
	flag.IntVar(&cfg.MaxLimit, "max-limit", 500, "maximum query result limit")
	flag.IntVar(&cfg.MaxSubs, "max-subs", 32, "maximum subscriptions per connection")
	flag.IntVar(&cfg.MaxFilters, "max-filters", 8, "maximum filters per REQ")
	flag.Int64Var(&cfg.MaxEventBytes, "max-event-bytes", 256*1024, "maximum incoming event size")
	flag.IntVar(&cfg.MaxContentLength, "max-content-length", 64*1024, "maximum content size")
	flag.IntVar(&cfg.MaxSearchLength, "max-search-length", 256, "maximum NIP-50 search length")
	flag.Int64Var(&cfg.CreatedAtLowerBound, "created-at-lower-bound", 365*24*3600, "oldest accepted created_at age in seconds")
	flag.Int64Var(&cfg.CreatedAtUpperBound, "created-at-upper-bound", 15*60, "future created_at skew in seconds")
	flag.BoolVar(&cfg.NoVerification, "skip-verification", false, "disable nostr signature verification")
	flag.BoolVar(&cfg.NoFullText, "no-fulltext", false, "disable nostrdb fulltext indexing")
	flag.DurationVar(&cfg.WriteTimeout, "write-timeout", 10*time.Second, "websocket write timeout")
	flag.DurationVar(&cfg.ReadTimeout, "read-timeout", 120*time.Second, "websocket read timeout")
	flag.DurationVar(&cfg.PingPeriod, "ping-period", 30*time.Second, "websocket ping period")
	flag.IntVar(&cfg.SubscriberQueue, "subscriber-queue", 1024, "max buffered outbound events per subscription loop")
	flag.Parse()

	r, err := newRelay(cfg)
	if err != nil {
		log.Fatal(err)
	}
	defer C.ndb_destroy(r.ndb)

	mux := http.NewServeMux()
	mux.HandleFunc("/", r.handleRoot)
	mux.HandleFunc("/healthz", r.handleHealth)

	server := &http.Server{Addr: cfg.Bind, Handler: cors.AllowAll().Handler(mux)}
	go func() {
		log.Printf("relay listening on %s using db %s", cfg.Bind, cfg.DBPath)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("listen: %v", err)
		}
	}()

	sigc := make(chan os.Signal, 1)
	signal.Notify(sigc, syscall.SIGINT, syscall.SIGTERM)
	<-sigc

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = server.Shutdown(ctx)
}

func newRelay(cfg relayConfig) (*relay, error) {
	if err := os.MkdirAll(cfg.DBPath, 0o755); err != nil {
		return nil, err
	}
	var ccfg C.struct_ndb_config
	C.ndb_default_config(&ccfg)
	flags := 0
	if cfg.NoVerification {
		flags |= C.NDB_FLAG_SKIP_NOTE_VERIFY
	}
	if cfg.NoFullText {
		flags |= C.NDB_FLAG_NO_FULLTEXT
	}
	C.ndb_config_set_flags(&ccfg, C.int(flags))
	cpath := C.CString(cfg.DBPath)
	defer C.free(unsafe.Pointer(cpath))
	var ndb *C.struct_ndb
	if C.ndb_init((**C.struct_ndb)(unsafe.Pointer(&ndb)), cpath, &ccfg) == 0 {
		return nil, fmt.Errorf("failed to initialize nostrdb at %s", cfg.DBPath)
	}
	return &relay{cfg: cfg, ndb: ndb, upgrader: websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}, started: time.Now()}, nil
}

func (r *relay) handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "uptime": time.Since(r.started).String()})
}

func (r *relay) handleRoot(w http.ResponseWriter, req *http.Request) {
	if websocket.IsWebSocketUpgrade(req) {
		r.handleWebSocket(w, req)
		return
	}
	accept := req.Header.Get("Accept")
	if strings.Contains(accept, "application/nostr+json") {
		w.Header().Set("Content-Type", "application/nostr+json")
		_ = json.NewEncoder(w).Encode(r.info())
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	_, _ = w.Write([]byte("nostrdb relay\n"))
}

func (r *relay) info() relayInfo {
	return relayInfo{
		Name:          r.cfg.Name,
		Description:   r.cfg.Description,
		PubKey:        r.cfg.PubKey,
		Contact:       r.cfg.Contact,
		SupportedNIPs: []int{1, 2, 4, 9, 11, 12, 15, 16, 20, 22, 26, 28, 33, 40, 42, 45, 50, 59, 65, 70},
		Software:      r.cfg.Software,
		Version:       r.cfg.Version,
		Icon:          r.cfg.Icon,
		Limitation: map[string]interface{}{
			"max_message_length":    r.cfg.MaxEventBytes,
			"max_subscriptions":     r.cfg.MaxSubs,
			"max_filters":           r.cfg.MaxFilters,
			"max_limit":             r.cfg.MaxLimit,
			"max_content_length":    r.cfg.MaxContentLength,
			"auth_required":         false,
			"payment_required":      false,
			"restricted_writes":     false,
			"created_at_lower_limit": r.cfg.CreatedAtLowerBound,
			"created_at_upper_limit": r.cfg.CreatedAtUpperBound,
		},
		Retention:      []map[string]int{{"time": 0, "count": 0}},
		RelayCountries: []string{"US"},
		LanguageTags:   []string{"en"},
		Tags:           []string{"nostr", "search", "profiles", "global"},
		PostingPolicy:  r.cfg.LimitationDesc,
	}
}

func (r *relay) handleWebSocket(w http.ResponseWriter, req *http.Request) {
	conn, err := r.upgrader.Upgrade(w, req, nil)
	if err != nil {
		return
	}
	ctx, cancel := context.WithCancel(req.Context())
	c := &client{relay: r, conn: conn, ctx: ctx, cancel: cancel, subs: make(map[string]*subscription), limiter: &rateLimiter{}}
	defer c.close()
	conn.SetReadLimit(r.cfg.MaxEventBytes)
	_ = conn.SetReadDeadline(time.Now().Add(r.cfg.ReadTimeout))
	conn.SetPongHandler(func(string) error { return conn.SetReadDeadline(time.Now().Add(r.cfg.ReadTimeout)) })
	go c.pingLoop()
	for {
		_, payload, err := conn.ReadMessage()
		if err != nil {
			return
		}
		if err := c.handleMessage(payload); err != nil {
			_ = c.notice(err.Error())
		}
	}
}

func (c *client) pingLoop() {
	ticker := time.NewTicker(c.relay.cfg.PingPeriod)
	defer ticker.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-ticker.C:
			c.mu.Lock()
			_ = c.conn.SetWriteDeadline(time.Now().Add(c.relay.cfg.WriteTimeout))
			err := c.conn.WriteMessage(websocket.PingMessage, nil)
			c.mu.Unlock()
			if err != nil {
				c.cancel()
				return
			}
		}
	}
}

func (c *client) close() {
	c.cancel()
	c.subsMu.Lock()
	for _, sub := range c.subs {
		sub.cancel()
		C.ndbrelay_unsubscribe(c.relay.ndb, C.uint64_t(sub.handle))
	}
	c.subsMu.Unlock()
	_ = c.conn.Close()
}

func (c *client) handleMessage(payload []byte) error {
	if !c.limiter.allow() {
		return fmt.Errorf("rate limited")
	}
	var arr []json.RawMessage
	if err := json.Unmarshal(payload, &arr); err != nil {
		return fmt.Errorf("invalid message")
	}
	if len(arr) == 0 {
		return fmt.Errorf("empty message")
	}
	var verb string
	if err := json.Unmarshal(arr[0], &verb); err != nil {
		return fmt.Errorf("invalid command")
	}
	switch verb {
	case "EVENT":
		return c.handleEvent(arr)
	case "REQ":
		return c.handleREQ(arr)
	case "CLOSE":
		return c.handleClose(arr)
	case "COUNT":
		return c.handleCount(arr)
	case "AUTH":
		return c.notice("auth not required")
	default:
		return fmt.Errorf("unsupported command %s", verb)
	}
}

func (c *client) handleEvent(arr []json.RawMessage) error {
	if len(arr) != 2 {
		return fmt.Errorf("EVENT requires one event")
	}
	var evt nostr.Event
	if err := json.Unmarshal(arr[1], &evt); err != nil {
		return c.ok("", false, "invalid event")
	}
	if err := c.validateEvent(&evt); err != nil {
		return c.ok(evt.ID, false, err.Error())
	}
	if !c.publishRaw(arr[1]) {
		return c.ok(evt.ID, false, "failed to persist event")
	}
	return c.ok(evt.ID, true, "stored")
}

func (c *client) validateEvent(evt *nostr.Event) error {
	if len(evt.Content) > c.relay.cfg.MaxContentLength {
		return fmt.Errorf("content too long")
	}
	if len(evt.String()) > int(c.relay.cfg.MaxEventBytes) {
		return fmt.Errorf("event too large")
	}
	now := time.Now().Unix()
	createdAt := evt.CreatedAt.Time().Unix()
	if createdAt < now-c.relay.cfg.CreatedAtLowerBound {
		return fmt.Errorf("created_at too old")
	}
	if createdAt > now+c.relay.cfg.CreatedAtUpperBound {
		return fmt.Errorf("created_at too far in future")
	}
	if !c.relay.cfg.NoVerification && !evt.CheckSignature() {
		return fmt.Errorf("invalid signature")
	}
	if evt.ID != evt.GetID() {
		return fmt.Errorf("invalid id")
	}
	return nil
}

func (c *client) publishRaw(raw json.RawMessage) bool {
	cjson := C.CString(string(raw))
	defer C.free(unsafe.Pointer(cjson))
	return C.ndb_process_event(c.relay.ndb, cjson, C.int(len(raw))) != 0
}

func (c *client) handleREQ(arr []json.RawMessage) error {
	if len(arr) < 3 {
		return fmt.Errorf("REQ requires id and filters")
	}
	if len(arr)-2 > c.relay.cfg.MaxFilters {
		return c.notice("too many filters")
	}
	var subID string
	if err := json.Unmarshal(arr[1], &subID); err != nil || subID == "" {
		return fmt.Errorf("invalid subscription id")
	}
	filters := make([]nostr.Filter, 0, len(arr)-2)
	for _, raw := range arr[2:] {
		var f nostr.Filter
		if err := json.Unmarshal(raw, &f); err != nil {
			return fmt.Errorf("invalid filter")
		}
		c.normalizeFilter(&f)
		filters = append(filters, f)
	}
	if err := c.replaceSubscription(subID, filters); err != nil {
		return err
	}
	if err := c.sendBacklog(subID, filters); err != nil {
		return err
	}
	c.markEOSE(subID)
	return nil
}

func (c *client) normalizeFilter(f *nostr.Filter) {
	if f.Limit == 0 {
		f.Limit = c.relay.cfg.DefaultLimit
	}
	if f.Limit > c.relay.cfg.MaxLimit {
		f.Limit = c.relay.cfg.MaxLimit
	}
	if len(f.Search) > c.relay.cfg.MaxSearchLength {
		f.Search = f.Search[:c.relay.cfg.MaxSearchLength]
	}
}

func (c *client) replaceSubscription(name string, filters []nostr.Filter) error {
	c.subsMu.Lock()
	defer c.subsMu.Unlock()
	if len(c.subs) >= c.relay.cfg.MaxSubs {
		if _, ok := c.subs[name]; !ok {
			return c.notice("too many subscriptions")
		}
	}
	if old, ok := c.subs[name]; ok {
		old.cancel()
		C.ndbrelay_unsubscribe(c.relay.ndb, C.uint64_t(old.handle))
		delete(c.subs, name)
	}
	cfilters, cleanup, err := buildCFilters(filters)
	if err != nil {
		return err
	}
	defer cleanup()
	handle := uint64(C.ndbrelay_subscribe(c.relay.ndb, cfilters, C.int(len(filters))))
	if handle == 0 {
		return fmt.Errorf("failed to subscribe")
	}
	ctx, cancel := context.WithCancel(c.ctx)
	c.subs[name] = &subscription{name: name, handle: handle, seen: map[string]struct{}{}, cancel: cancel}
	go c.subscriptionLoop(ctx, c.subs[name])
	return nil
}

func (c *client) sendBacklog(subID string, filters []nostr.Filter) error {
	events, err := c.query(filters)
	if err != nil {
		return err
	}
	for _, evt := range events {
		if err := c.sendJSON([]interface{}{"EVENT", subID, evt}); err != nil {
			return err
		}
		c.markSeen(subID, evt.ID)
	}
	return nil
}

func (c *client) markEOSE(subID string) {
	c.subsMu.Lock()
	sub, ok := c.subs[subID]
	c.subsMu.Unlock()
	if !ok {
		return
	}
	sub.eoseOnce.Do(func() { _ = c.sendJSON([]interface{}{"EOSE", subID}) })
}

func (c *client) subscriptionLoop(ctx context.Context, sub *subscription) {
	buf := make([]C.uint64_t, c.relay.cfg.SubscriberQueue)
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(250 * time.Millisecond):
		}
		n := int(C.ndbrelay_poll_for_notes(c.relay.ndb, C.uint64_t(sub.handle), (*C.uint64_t)(unsafe.Pointer(&buf[0])), C.int(len(buf))))
		if n <= 0 {
			continue
		}
		events, err := c.fetchByKeys(buf[:n])
		if err != nil {
			_ = c.notice("failed to load new notes")
			continue
		}
		for _, evt := range events {
			if c.seen(sub, evt.ID) {
				continue
			}
			if err := c.sendJSON([]interface{}{"EVENT", sub.name, evt}); err != nil {
				return
			}
		}
	}
}

func (c *client) fetchByKeys(keys []C.uint64_t) ([]nostr.Event, error) {
	var txn C.struct_ndb_txn
	if C.ndbrelay_begin_query(c.relay.ndb, &txn) == 0 {
		return nil, fmt.Errorf("begin query failed")
	}
	defer C.ndbrelay_end_query(&txn)
	events := make([]nostr.Event, 0, len(keys))
	for _, key := range keys {
		var noteLen C.size_t
		note := C.ndbrelay_get_note_by_key(&txn, key, &noteLen)
		if note == nil {
			continue
		}
		evt, err := noteToEvent(note)
		if err == nil {
			events = append(events, evt)
		}
	}
	return events, nil
}

func (c *client) query(filters []nostr.Filter) ([]nostr.Event, error) {
	cf, cleanup, err := buildCFilters(filters)
	if err != nil {
		return nil, err
	}
	defer cleanup()
	var txn C.struct_ndb_txn
	if C.ndbrelay_begin_query(c.relay.ndb, &txn) == 0 {
		return nil, fmt.Errorf("begin query failed")
	}
	defer C.ndbrelay_end_query(&txn)
	capacity := c.maxQueryCapacity(filters)
	results := make([]C.struct_ndb_query_result, capacity)
	var count C.int
	if C.ndb_query(&txn, cf, C.int(len(filters)), (*C.struct_ndb_query_result)(unsafe.Pointer(&results[0])), C.int(capacity), &count) == 0 {
		return nil, fmt.Errorf("query failed")
	}
	events := make([]nostr.Event, 0, int(count))
	for i := 0; i < int(count); i++ {
		evt, err := noteToEvent(results[i].note)
		if err == nil {
			events = append(events, evt)
		}
	}
	sort.Slice(events, func(i, j int) bool {
		if events[i].CreatedAt == events[j].CreatedAt {
			return events[i].ID < events[j].ID
		}
		return events[i].CreatedAt > events[j].CreatedAt
	})
	return dedupeEvents(events), nil
}

func (c *client) maxQueryCapacity(filters []nostr.Filter) int {
	max := c.relay.cfg.DefaultLimit
	for _, f := range filters {
		if f.Limit > max {
			max = f.Limit
		}
	}
	if max <= 0 {
		max = c.relay.cfg.DefaultLimit
	}
	if max > c.relay.cfg.MaxLimit {
		max = c.relay.cfg.MaxLimit
	}
	return max * len(filters)
}

func (c *client) handleClose(arr []json.RawMessage) error {
	if len(arr) != 2 {
		return fmt.Errorf("CLOSE requires subscription id")
	}
	var subID string
	if err := json.Unmarshal(arr[1], &subID); err != nil {
		return fmt.Errorf("invalid subscription id")
	}
	c.subsMu.Lock()
	if sub, ok := c.subs[subID]; ok {
		sub.cancel()
		C.ndbrelay_unsubscribe(c.relay.ndb, C.uint64_t(sub.handle))
		delete(c.subs, subID)
	}
	c.subsMu.Unlock()
	return nil
}

func (c *client) handleCount(arr []json.RawMessage) error {
	if len(arr) < 3 {
		return fmt.Errorf("COUNT requires id and filters")
	}
	var subID string
	if err := json.Unmarshal(arr[1], &subID); err != nil {
		return fmt.Errorf("invalid count id")
	}
	filters := make([]nostr.Filter, 0, len(arr)-2)
	for _, raw := range arr[2:] {
		var f nostr.Filter
		if err := json.Unmarshal(raw, &f); err != nil {
			return fmt.Errorf("invalid filter")
		}
		c.normalizeFilter(&f)
		filters = append(filters, f)
	}
	events, err := c.query(filters)
	if err != nil {
		return err
	}
	return c.sendJSON([]interface{}{"COUNT", subID, map[string]interface{}{"count": len(events), "approximate": false}})
}

func (c *client) ok(id string, accepted bool, msg string) error { return c.sendJSON([]interface{}{"OK", id, accepted, msg}) }
func (c *client) notice(msg string) error { return c.sendJSON([]interface{}{"NOTICE", msg}) }

func (c *client) sendJSON(v interface{}) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	_ = c.conn.SetWriteDeadline(time.Now().Add(c.relay.cfg.WriteTimeout))
	return c.conn.WriteJSON(v)
}

func (c *client) markSeen(subID, id string) {
	c.subsMu.Lock()
	sub, ok := c.subs[subID]
	c.subsMu.Unlock()
	if !ok {
		return
	}
	c.markSubSeen(sub, id)
}

func (c *client) markSubSeen(sub *subscription, id string) {
	sub.seenMu.Lock()
	sub.seen[id] = struct{}{}
	sub.seenMu.Unlock()
}

func (c *client) seen(sub *subscription, id string) bool {
	sub.seenMu.Lock()
	defer sub.seenMu.Unlock()
	if _, ok := sub.seen[id]; ok {
		return true
	}
	sub.seen[id] = struct{}{}
	return false
}

func (r *rateLimiter) allow() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	if now.Sub(r.window) >= time.Second {
		r.window = now
		r.count = 0
	}
	r.count++
	return r.count <= 30
}

func buildCFilters(filters []nostr.Filter) (*C.struct_ndb_filter, func(), error) {
	cfilters := make([]C.struct_ndb_filter, len(filters))
	for i := range cfilters {
		if C.ndb_filter_init(&cfilters[i]) == 0 {
			for j := 0; j < i; j++ {
				C.ndb_filter_destroy(&cfilters[j])
			}
			return nil, nil, fmt.Errorf("failed to initialize filter")
		}
		if err := fillFilter(&cfilters[i], filters[i]); err != nil {
			for j := 0; j <= i; j++ {
				C.ndb_filter_destroy(&cfilters[j])
			}
			return nil, nil, err
		}
	}
	cleanup := func() {
		for i := range cfilters {
			C.ndb_filter_destroy(&cfilters[i])
		}
	}
	return (*C.struct_ndb_filter)(unsafe.Pointer(&cfilters[0])), cleanup, nil
}

func fillFilter(cf *C.struct_ndb_filter, f nostr.Filter) error {
	if err := addHexElements(cf, C.NDB_FILTER_IDS, f.IDs); err != nil {
		return err
	}
	if err := addHexElements(cf, C.NDB_FILTER_AUTHORS, f.Authors); err != nil {
		return err
	}
	if len(f.Kinds) > 0 {
		if C.ndb_filter_start_field(cf, C.NDB_FILTER_KINDS) == 0 {
			return fmt.Errorf("failed to start kinds field")
		}
		for _, kind := range f.Kinds {
			C.ndb_filter_add_int_element(cf, C.uint64_t(kind))
		}
		C.ndb_filter_end_field(cf)
	}
	if f.Since != nil {
		C.ndb_filter_start_field(cf, C.NDB_FILTER_SINCE)
		C.ndb_filter_add_int_element(cf, C.uint64_t(f.Since.Unix()))
		C.ndb_filter_end_field(cf)
	}
	if f.Until != nil {
		C.ndb_filter_start_field(cf, C.NDB_FILTER_UNTIL)
		C.ndb_filter_add_int_element(cf, C.uint64_t(f.Until.Unix()))
		C.ndb_filter_end_field(cf)
	}
	if f.Limit > 0 {
		C.ndb_filter_start_field(cf, C.NDB_FILTER_LIMIT)
		C.ndb_filter_add_int_element(cf, C.uint64_t(f.Limit))
		C.ndb_filter_end_field(cf)
	}
	if f.Search != "" {
		C.ndb_filter_start_field(cf, C.NDB_FILTER_SEARCH)
		cs := C.CString(f.Search)
		C.ndb_filter_add_str_element(cf, cs)
		C.free(unsafe.Pointer(cs))
		C.ndb_filter_end_field(cf)
	}
	for tag, values := range f.Tags {
		if len(tag) != 1 {
			continue
		}
		if C.ndb_filter_start_tag_field(cf, C.char(tag[0])) == 0 {
			return fmt.Errorf("failed to start tag field")
		}
		for _, value := range values {
			if len(value) == 64 && isHex(value) {
				decoded, _ := hex.DecodeString(value)
				C.ndb_filter_add_id_element(cf, (*C.uchar)(unsafe.Pointer(&decoded[0])))
			} else {
				cs := C.CString(value)
				C.ndb_filter_add_str_element(cf, cs)
				C.free(unsafe.Pointer(cs))
			}
		}
		C.ndb_filter_end_field(cf)
	}
	if C.ndb_filter_end(cf) == 0 {
		return fmt.Errorf("failed to finalize filter")
	}
	return nil
}

func addHexElements(cf *C.struct_ndb_filter, field C.enum_ndb_filter_fieldtype, values []string) error {
	if len(values) == 0 {
		return nil
	}
	if C.ndb_filter_start_field(cf, field) == 0 {
		return fmt.Errorf("failed to start field")
	}
	for _, value := range values {
		if len(value) != 64 || !isHex(value) {
			return fmt.Errorf("invalid hex value %q", value)
		}
		decoded, _ := hex.DecodeString(value)
		C.ndb_filter_add_id_element(cf, (*C.uchar)(unsafe.Pointer(&decoded[0])))
	}
	C.ndb_filter_end_field(cf)
	return nil
}

func noteToEvent(note *C.struct_ndb_note) (nostr.Event, error) {
	bufSize := 8 * 1024 * 1024
	buf := C.malloc(C.size_t(bufSize))
	if buf == nil {
		return nostr.Event{}, fmt.Errorf("alloc failure")
	}
	defer C.free(buf)
	if C.ndbrelay_note_json(note, (*C.char)(buf), C.int(bufSize)) == 0 {
		return nostr.Event{}, fmt.Errorf("failed to convert note")
	}
	var evt nostr.Event
	if err := json.Unmarshal([]byte(C.GoString((*C.char)(buf))), &evt); err != nil {
		return nostr.Event{}, err
	}
	return evt, nil
}

func dedupeEvents(events []nostr.Event) []nostr.Event {
	seen := make(map[string]struct{}, len(events))
	out := make([]nostr.Event, 0, len(events))
	for _, evt := range events {
		if _, ok := seen[evt.ID]; ok {
			continue
		}
		seen[evt.ID] = struct{}{}
		out = append(out, evt)
	}
	return out
}

func isHex(v string) bool {
	_, err := hex.DecodeString(v)
	return err == nil
}

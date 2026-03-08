package main

/*
#cgo CFLAGS: -Isrc -Ideps/secp256k1/include -Ideps/lmdb -Ideps/flatcc/include -Isrc/bolt11 -Iccan -Ideps/libsodium/src/libsodium/include -DCCAN_TAL_NEVER_RETURN_NULL=1
#cgo LDFLAGS: -L${SRCDIR} -lnostrdb -L${SRCDIR}/deps/lmdb -llmdb -L${SRCDIR}/deps/secp256k1/.libs -lsecp256k1 -L${SRCDIR}/deps/libsodium/src/libsodium/.libs -lsodium -lm -ldl -lpthread
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include "src/nostrdb.h"
*/
import "C"

import (
    "encoding/json"
    "errors"
    "net"
    "net/http"
    "net/http/httptest"
    "path/filepath"
    "reflect"
    "strings"
    "testing"
    "time"

    "github.com/fasthttp/websocket"
    nostr "github.com/nbd-wtf/go-nostr"
)

func TestNormalizeFilterEnforcesLimits(t *testing.T) {
    c := &client{relay: &relay{cfg: relayConfig{DefaultLimit: 50, MaxLimit: 200, MaxSearchLength: 5}}}
    filter := nostr.Filter{Search: "abcdef", Limit: 0}

    c.normalizeFilter(&filter)

    if filter.Limit != 50 {
        t.Fatalf("expected default limit, got %d", filter.Limit)
    }
    if filter.Search != "abcde" {
        t.Fatalf("expected truncated search, got %q", filter.Search)
    }

    filter.Limit = 500
    c.normalizeFilter(&filter)
    if filter.Limit != 200 {
        t.Fatalf("expected max limit cap, got %d", filter.Limit)
    }
}

func TestValidateEventRejectsBadEvents(t *testing.T) {
    cfg := relayConfig{
        MaxContentLength:    8,
        MaxEventBytes:       2048,
        CreatedAtLowerBound: 60,
        CreatedAtUpperBound: 60,
    }
    c := &client{relay: &relay{cfg: cfg}}

    t.Run("content too long", func(t *testing.T) {
        evt := signedEvent(t, nostr.KindTextNote, strings.Repeat("x", 9), nil, time.Now())
        if err := c.validateEvent(&evt); err == nil || err.Error() != "content too long" {
            t.Fatalf("expected content too long, got %v", err)
        }
    })

    t.Run("created_at too old", func(t *testing.T) {
        evt := signedEvent(t, nostr.KindTextNote, "ok", nil, time.Now().Add(-2*time.Minute))
        if err := c.validateEvent(&evt); err == nil || err.Error() != "created_at too old" {
            t.Fatalf("expected created_at too old, got %v", err)
        }
    })

    t.Run("created_at too far in future", func(t *testing.T) {
        evt := signedEvent(t, nostr.KindTextNote, "ok", nil, time.Now().Add(2*time.Minute))
        if err := c.validateEvent(&evt); err == nil || err.Error() != "created_at too far in future" {
            t.Fatalf("expected created_at too far in future, got %v", err)
        }
    })

    t.Run("invalid signature", func(t *testing.T) {
        evt := signedEvent(t, nostr.KindTextNote, "ok", nil, time.Now())
        evt.Sig = strings.Repeat("0", len(evt.Sig))
        if err := c.validateEvent(&evt); err == nil || err.Error() != "invalid signature" {
            t.Fatalf("expected invalid signature, got %v", err)
        }
    })

    t.Run("invalid id", func(t *testing.T) {
        evt := signedEvent(t, nostr.KindTextNote, "ok", nil, time.Now())
        evt.ID = strings.Repeat("0", len(evt.ID))
        if err := c.validateEvent(&evt); err == nil || err.Error() != "invalid id" {
            t.Fatalf("expected invalid id, got %v", err)
        }
    })
}

func TestDedupeEventsPreservesFirstOccurrence(t *testing.T) {
    events := []nostr.Event{{ID: "b", Content: "first-b"}, {ID: "a", Content: "a"}, {ID: "b", Content: "second-b"}}
    got := dedupeEvents(events)
    if len(got) != 2 {
        t.Fatalf("expected 2 events, got %d", len(got))
    }
    if got[0].Content != "first-b" || got[1].ID != "a" {
        t.Fatalf("unexpected dedupe order: %#v", got)
    }
}

func TestHandleRootServesRelayInfoAndPlainText(t *testing.T) {
    r := &relay{cfg: relayConfig{Name: "relay", Description: "desc", Software: "soft", Version: "1.0", MaxEventBytes: 1, MaxSubs: 2, MaxFilters: 3, MaxLimit: 4, MaxContentLength: 5, CreatedAtLowerBound: 6, CreatedAtUpperBound: 7}}

    jsonReq := httptest.NewRequest(http.MethodGet, "/", nil)
    jsonReq.Header.Set("Accept", "application/nostr+json")
    jsonRec := httptest.NewRecorder()
    r.handleRoot(jsonRec, jsonReq)
    if ct := jsonRec.Header().Get("Content-Type"); !strings.Contains(ct, "application/nostr+json") {
        t.Fatalf("unexpected content type %q", ct)
    }
    var info relayInfo
    if err := json.Unmarshal(jsonRec.Body.Bytes(), &info); err != nil {
        t.Fatalf("decode relay info: %v", err)
    }
    if info.Name != "relay" || info.Version != "1.0" {
        t.Fatalf("unexpected relay info: %#v", info)
    }

    plainReq := httptest.NewRequest(http.MethodGet, "/", nil)
    plainRec := httptest.NewRecorder()
    r.handleRoot(plainRec, plainReq)
    if body := plainRec.Body.String(); body != "nostrdb relay\n" {
        t.Fatalf("unexpected plaintext body %q", body)
    }
}

func TestHandleHealthReportsOK(t *testing.T) {
    r := &relay{started: time.Now().Add(-time.Second)}
    rec := httptest.NewRecorder()
    r.handleHealth(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))

    var payload map[string]any
    if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
        t.Fatalf("decode health payload: %v", err)
    }
    if payload["ok"] != true {
        t.Fatalf("expected ok true, got %#v", payload)
    }
    if _, ok := payload["uptime"].(string); !ok {
        t.Fatalf("expected uptime string, got %#v", payload)
    }
}

func TestRelayWebsocketLifecycle(t *testing.T) {
    testRelayScenario(t, func(t *testing.T, baseURL string, wsURL string) {
        resp, err := http.Get(baseURL + "/healthz")
        if err != nil {
            t.Fatalf("health request failed: %v", err)
        }
        defer resp.Body.Close()
        if resp.StatusCode != http.StatusOK {
            t.Fatalf("unexpected health status %d", resp.StatusCode)
        }

        pub, sk := mustGenerateKeyPair(t)
        conn := dialWebsocket(t, wsURL)
        defer conn.Close()

        evt1 := signedEventWithPub(t, sk, pub, nostr.KindTextNote, "first relay event", nostr.Tags{{"t", "alpha"}}, time.Now().Add(-2*time.Second))
        mustWriteJSON(t, conn, []any{"EVENT", evt1})
        assertOKMessage(t, readMessage(t, conn), evt1.ID, true, "stored")

        evt2 := signedEventWithPub(t, sk, pub, nostr.KindTextNote, "second relay event", nostr.Tags{{"t", "beta"}}, time.Now().Add(-time.Second))
        mustWriteJSON(t, conn, []any{"EVENT", evt2})
        assertOKMessage(t, readMessage(t, conn), evt2.ID, true, "stored")

        invalid := evt2
        invalid.Content = strings.Repeat("z", 70000)
        invalid.ID = invalid.GetID()
        if err := invalid.Sign(sk); err != nil {
            t.Fatalf("sign invalid event: %v", err)
        }
        mustWriteJSON(t, conn, []any{"EVENT", invalid})
        assertOKMessage(t, readMessage(t, conn), invalid.ID, false, "content too long")

        mustWriteJSON(t, conn, []any{"REQ", "sub1", map[string]any{"authors": []string{pub}, "limit": 10}})
        msg1 := readMessage(t, conn)
        msg2 := readMessage(t, conn)
        msg3 := readMessage(t, conn)
        events, eoseSeen := collectSubscriptionMessages([][]any{msg1, msg2, msg3})
        if !eoseSeen {
            t.Fatalf("expected EOSE, got %#v %#v %#v", msg1, msg2, msg3)
        }
        if len(events) != 2 {
            t.Fatalf("expected 2 backlog events, got %d", len(events))
        }
        if events[0].ID != evt2.ID || events[1].ID != evt1.ID {
            t.Fatalf("expected newest-first backlog, got %#v", events)
        }

        mustWriteJSON(t, conn, []any{"COUNT", "cnt1", map[string]any{"authors": []string{pub}, "limit": 10}})
        countMsg := readMessage(t, conn)
        assertCountMessage(t, countMsg, "cnt1", 2)

        evt3 := signedEventWithPub(t, sk, pub, nostr.KindTextNote, "live relay event", nostr.Tags{{"t", "gamma"}}, time.Now())
        mustWriteJSON(t, conn, []any{"EVENT", evt3})
        assertOKMessage(t, readMessage(t, conn), evt3.ID, true, "stored")
        liveMsg := readMessage(t, conn)
        assertEventMessage(t, liveMsg, "sub1", evt3)

        mustWriteJSON(t, conn, []any{"CLOSE", "sub1"})

        evt4 := signedEventWithPub(t, sk, pub, nostr.KindTextNote, "after close", nostr.Tags{{"t", "delta"}}, time.Now().Add(time.Second))
        mustWriteJSON(t, conn, []any{"EVENT", evt4})
        assertOKMessage(t, readMessage(t, conn), evt4.ID, true, "stored")
        _ = conn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
        _, _, err = conn.ReadMessage()
        if !isTimeout(err) {
            t.Fatalf("expected no live event after close, got %v", err)
        }
    })
}

func TestRelayRejectsTooManyFiltersAndSubscriptions(t *testing.T) {
    testRelayScenario(t, func(t *testing.T, _ string, wsURL string) {
        conn := dialWebsocket(t, wsURL)
        defer conn.Close()

        mustWriteJSON(t, conn, []any{"REQ", "too-many-filters", map[string]any{"limit": 1}, map[string]any{"limit": 1}, map[string]any{"limit": 1}})
        assertNoticeMessage(t, readMessage(t, conn), "too many filters")

        mustWriteJSON(t, conn, []any{"REQ", "a", map[string]any{"limit": 1}})
        readMessage(t, conn)
        readMessage(t, conn)

        mustWriteJSON(t, conn, []any{"REQ", "b", map[string]any{"limit": 1}})
        readMessage(t, conn)
        readMessage(t, conn)

        mustWriteJSON(t, conn, []any{"REQ", "c", map[string]any{"limit": 1}})
        assertNoticeMessage(t, readMessage(t, conn), "too many subscriptions")
    })
}

func TestRelayRejectsBadCommands(t *testing.T) {
    testRelayScenario(t, func(t *testing.T, _ string, wsURL string) {
        conn := dialWebsocket(t, wsURL)
        defer conn.Close()

        mustWriteRaw(t, conn, []byte("not-json"))
        assertNoticeMessage(t, readMessage(t, conn), "invalid message")

        mustWriteJSON(t, conn, []any{"BOGUS"})
        assertNoticeMessage(t, readMessage(t, conn), "unsupported command BOGUS")

        mustWriteJSON(t, conn, []any{"AUTH", "challenge"})
        assertNoticeMessage(t, readMessage(t, conn), "auth not required")
    })
}

func testRelayScenario(t *testing.T, fn func(t *testing.T, baseURL string, wsURL string)) {
    t.Helper()
    cfg := relayConfig{
        Bind:                "127.0.0.1:0",
        DBPath:              filepath.Join(t.TempDir(), "db"),
        Name:                "test relay",
        Description:         "test relay description",
        Software:            "nostrdb-test",
        Version:             "test",
        LimitationDesc:      "tests",
        DefaultLimit:        2,
        MaxLimit:            20,
        MaxSubs:             2,
        MaxFilters:          2,
        MaxEventBytes:       256 * 1024,
        MaxContentLength:    64 * 1024,
        MaxSearchLength:     16,
        CreatedAtLowerBound: 3600,
        CreatedAtUpperBound: 3600,
        WriteTimeout:        2 * time.Second,
        ReadTimeout:         5 * time.Second,
        PingPeriod:          30 * time.Second,
        SubscriberQueue:     16,
    }
    r, err := newRelay(cfg)
    if err != nil {
        t.Fatalf("newRelay: %v", err)
    }
    defer C.ndb_destroy(r.ndb)

    mux := http.NewServeMux()
    mux.HandleFunc("/", r.handleRoot)
    mux.HandleFunc("/healthz", r.handleHealth)
    server := httptest.NewServer(mux)
    defer server.Close()

    wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/"
    fn(t, server.URL, wsURL)
}

func dialWebsocket(t *testing.T, url string) *websocket.Conn {
    t.Helper()
    conn, _, err := websocket.DefaultDialer.Dial(url, nil)
    if err != nil {
        t.Fatalf("dial websocket: %v", err)
    }
    _ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
    return conn
}

func mustWriteJSON(t *testing.T, conn *websocket.Conn, v any) {
    t.Helper()
    _ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
    if err := conn.WriteJSON(v); err != nil {
        t.Fatalf("write json: %v", err)
    }
}

func mustWriteRaw(t *testing.T, conn *websocket.Conn, payload []byte) {
    t.Helper()
    _ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
    if err := conn.WriteMessage(websocket.TextMessage, payload); err != nil {
        t.Fatalf("write raw: %v", err)
    }
}

func readMessage(t *testing.T, conn *websocket.Conn) []any {
    t.Helper()
    _ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
    _, payload, err := conn.ReadMessage()
    if err != nil {
        t.Fatalf("read message: %v", err)
    }
    var msg []any
    if err := json.Unmarshal(payload, &msg); err != nil {
        t.Fatalf("decode message %s: %v", string(payload), err)
    }
    return msg
}

func collectSubscriptionMessages(msgs [][]any) ([]nostr.Event, bool) {
    events := make([]nostr.Event, 0, len(msgs))
    eoseSeen := false
    for _, msg := range msgs {
        if len(msg) == 0 {
            continue
        }
        typ, _ := msg[0].(string)
        switch typ {
        case "EVENT":
            raw, _ := json.Marshal(msg[2])
            var evt nostr.Event
            _ = json.Unmarshal(raw, &evt)
            events = append(events, evt)
        case "EOSE":
            eoseSeen = true
        }
    }
    return events, eoseSeen
}

func assertOKMessage(t *testing.T, msg []any, id string, accepted bool, reason string) {
    t.Helper()
    expected := []any{"OK", id, accepted, reason}
    if !reflect.DeepEqual(msg, expected) {
        t.Fatalf("unexpected OK message: got %#v want %#v", msg, expected)
    }
}

func assertNoticeMessage(t *testing.T, msg []any, notice string) {
    t.Helper()
    expected := []any{"NOTICE", notice}
    if !reflect.DeepEqual(msg, expected) {
        t.Fatalf("unexpected NOTICE message: got %#v want %#v", msg, expected)
    }
}

func assertCountMessage(t *testing.T, msg []any, subID string, count int) {
    t.Helper()
    if len(msg) != 3 || msg[0] != "COUNT" || msg[1] != subID {
        t.Fatalf("unexpected COUNT message envelope: %#v", msg)
    }
    body, ok := msg[2].(map[string]any)
    if !ok {
        t.Fatalf("unexpected COUNT body: %#v", msg[2])
    }
    if body["count"] != float64(count) || body["approximate"] != false {
        t.Fatalf("unexpected COUNT body: %#v", body)
    }
}

func assertEventMessage(t *testing.T, msg []any, subID string, want nostr.Event) {
    t.Helper()
    if len(msg) != 3 || msg[0] != "EVENT" || msg[1] != subID {
        t.Fatalf("unexpected EVENT envelope: %#v", msg)
    }
    raw, err := json.Marshal(msg[2])
    if err != nil {
        t.Fatalf("marshal event payload: %v", err)
    }
    var got nostr.Event
    if err := json.Unmarshal(raw, &got); err != nil {
        t.Fatalf("unmarshal event payload: %v", err)
    }
    if got.ID != want.ID || got.Content != want.Content || got.PubKey != want.PubKey {
        t.Fatalf("unexpected EVENT payload: got %#v want %#v", got, want)
    }
}

func signedEvent(t *testing.T, kind int, content string, tags nostr.Tags, createdAt time.Time) nostr.Event {
    t.Helper()
    _, sk := mustGenerateKeyPair(t)
    return signedEventWithPub(t, sk, "", kind, content, tags, createdAt)
}

func signedEventWithPub(t *testing.T, sk string, pub string, kind int, content string, tags nostr.Tags, createdAt time.Time) nostr.Event {
    t.Helper()
    if pub == "" {
        var err error
        pub, err = nostr.GetPublicKey(sk)
        if err != nil {
            t.Fatalf("get pubkey: %v", err)
        }
    }
    evt := nostr.Event{
        PubKey:    pub,
        CreatedAt: nostr.Timestamp(createdAt.Unix()),
        Kind:      kind,
        Tags:      tags,
        Content:   content,
    }
    evt.ID = evt.GetID()
    if err := evt.Sign(sk); err != nil {
        t.Fatalf("sign event: %v", err)
    }
    return evt
}

func mustGenerateKeyPair(t *testing.T) (string, string) {
    t.Helper()
    sk := nostr.GeneratePrivateKey()
    pub, err := nostr.GetPublicKey(sk)
    if err != nil {
        t.Fatalf("get public key: %v", err)
    }
    return pub, sk
}

func isTimeout(err error) bool {
    if err == nil {
        return false
    }
    var netErr net.Error
    return errors.As(err, &netErr) && netErr.Timeout()
}

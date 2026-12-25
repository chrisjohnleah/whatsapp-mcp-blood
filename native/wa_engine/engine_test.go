package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
)

func TestInitStatusUnknownActionAndStop(t *testing.T) {
	dir := t.TempDir()
	outbox := filepath.Join(dir, "outbox")
	if err := os.MkdirAll(outbox, 0o700); err != nil {
		t.Fatal(err)
	}
	cfg := marshalJSON(map[string]any{
		"whatsapp_db_path":    filepath.Join(dir, "whatsapp.db"),
		"store_dir":           dir,
		"device_name":         "TestEngine",
		"auto_download_media": false,
		"media_roots":         []string{outbox},
	})
	eng, err := initEngine(cfg)
	if err != nil {
		t.Fatalf("initEngine failed: %v", err)
	}
	defer eng.Stop()

	// whatsapp.db must exist on disk without connecting.
	if _, err := os.Stat(filepath.Join(dir, "whatsapp.db")); err != nil {
		t.Fatalf("expected whatsapp.db to be created: %v", err)
	}

	st := eng.Status()
	if st.Connected || st.Paired || st.State != "disconnected" {
		t.Fatalf("unexpected initial status: %+v", st)
	}

	// Unknown action returns {"ok": false, "error": ...}.
	raw := eng.Call("does_not_exist", "{}")
	var resp map[string]any
	if err := json.Unmarshal([]byte(raw), &resp); err != nil {
		t.Fatalf("invalid JSON %q: %v", raw, err)
	}
	if ok, _ := resp["ok"].(bool); ok {
		t.Fatalf("expected ok=false, got %v", resp)
	}

	// Empty poll returns false immediately.
	if _, ok := eng.PollEvent(0); ok {
		t.Fatal("expected empty event queue")
	}
	// Short timeout returns false without hanging.
	start := time.Now()
	if _, ok := eng.PollEvent(15); ok {
		t.Fatal("expected timeout on empty queue")
	}
	if time.Since(start) < 10*time.Millisecond {
		t.Fatal("poll returned too early")
	}

	// Stop closes queue cleanly and is idempotent.
	eng.Stop()
	eng.Stop()
	if _, ok := eng.PollEvent(100); ok {
		t.Fatal("expected closed queue to return false")
	}
}

func TestMediaPathConfinementAndSymlinkEscape(t *testing.T) {
	dir := t.TempDir()
	allowed := filepath.Join(dir, "outbox")
	outside := filepath.Join(dir, "outside")
	if err := os.MkdirAll(allowed, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(outside, 0o700); err != nil {
		t.Fatal(err)
	}
	goodFile := filepath.Join(allowed, "note.txt")
	secretFile := filepath.Join(outside, "secret.txt")
	if err := os.WriteFile(goodFile, []byte("ok"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(secretFile, []byte("nope"), 0o600); err != nil {
		t.Fatal(err)
	}
	escapeLink := filepath.Join(allowed, "escape.txt")
	if err := os.Symlink(secretFile, escapeLink); err != nil {
		t.Fatal(err)
	}

	roots, err := resolveMediaRoots([]string{allowed})
	if err != nil {
		t.Fatalf("resolveMediaRoots failed: %v", err)
	}
	if got, err := validateMediaPath(goodFile, roots); err != nil || got == "" {
		t.Fatalf("expected allowed file to pass, got %q, %v", got, err)
	}
	if _, err := validateMediaPath(secretFile, roots); err == nil {
		t.Fatal("expected outside file to be rejected")
	}
	if _, err := validateMediaPath(escapeLink, roots); err == nil {
		t.Fatal("expected symlink escape to be rejected")
	}
	if _, err := validateMediaPath("relative/file.txt", roots); err == nil {
		t.Fatal("expected relative path to be rejected")
	}

	// Prefix boundary check (/outbox vs /outbox2).
	if pathHasPrefix("/tmp/outbox2/a.txt", "/tmp/outbox") {
		t.Fatal("prefix boundary bypass detected")
	}
	if !pathHasPrefix("/tmp/outbox/a.txt", "/tmp/outbox") {
		t.Fatal("expected child path to match parent")
	}
}

func TestSendRejectsOutsideMediaAndInternalProtocolOffline(t *testing.T) {
	dir := t.TempDir()
	allowed := filepath.Join(dir, "outbox")
	outside := filepath.Join(dir, "secret.txt")
	_ = os.MkdirAll(allowed, 0o700)
	_ = os.WriteFile(outside, []byte("secret"), 0o600)

	eng, err := initEngine(marshalJSON(map[string]any{
		"whatsapp_db_path": filepath.Join(dir, "whatsapp.db"),
		"store_dir":        dir,
		"media_roots":      []string{allowed},
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Stop()

	// Outside media_path must be blocked before network check.
	raw := eng.Call("send", marshalJSON(map[string]any{
		"recipient":  "447700900123",
		"media_path": outside,
	}))
	var resp map[string]any
	_ = json.Unmarshal([]byte(raw), &resp)
	if resp["success"] != false || resp["blocked"] != true {
		t.Fatalf("expected blocked media_path, got %v", resp)
	}

	// Internal protocol text must be blocked before network check.
	raw2 := eng.Call("send", marshalJSON(map[string]any{
		"recipient": "447700900123",
		"message":   "WAKE_RESULT: ok",
	}))
	resp = nil
	_ = json.Unmarshal([]byte(raw2), &resp)
	if resp["success"] != false || resp["blocked"] != true {
		t.Fatalf("expected blocked internal protocol, got %v", resp)
	}
}

func TestEventQueueOverflowIsLoggedAndHoldsALongStall(t *testing.T) {
	old := os.Stderr
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stderr = w
	q := newEventQueue(1)
	q.Push("a")
	q.Push("b")
	os.Stderr = old
	_ = w.Close()
	logged, _ := io.ReadAll(r)
	if !strings.Contains(string(logged), "event queue full, 1 events LOST") {
		t.Fatalf("a drop was silent: %q", logged)
	}

	big := newEventQueue(0)
	for i := 0; i < 10000; i++ {
		big.Push("x")
	}
	if big.Dropped() != 0 {
		t.Fatalf("10000 queued events dropped %d", big.Dropped())
	}
}

func TestEventQueueFIFOOverflowAndClose(t *testing.T) {
	q := newEventQueue(2)
	q.Push(`{"n":1}`)
	q.Push(`{"n":2}`)
	q.Push(`{"n":3}`) // drops {"n":1}

	if q.Dropped() != 1 {
		t.Fatalf("expected 1 dropped event, got %d", q.Dropped())
	}
	ev1, ok := q.Poll(0)
	if !ok || ev1 != `{"n":2}` {
		t.Fatalf("expected {\"n\":2}, got %q (%v)", ev1, ok)
	}
	ev2, ok := q.Poll(0)
	if !ok || ev2 != `{"n":3}` {
		t.Fatalf("expected {\"n\":3}, got %q (%v)", ev2, ok)
	}
	if _, ok := q.Poll(0); ok {
		t.Fatal("expected empty queue")
	}

	go func() {
		time.Sleep(10 * time.Millisecond)
		q.Push(`{"n":4}`)
	}()
	ev3, ok := q.Poll(200)
	if !ok || ev3 != `{"n":4}` {
		t.Fatalf("expected woken poll {\"n\":4}, got %q (%v)", ev3, ok)
	}

	q.Close()
	if q.Push(`{"n":5}`) {
		t.Fatal("push after close should return false")
	}
}

func TestHelpersParity(t *testing.T) {
	if got := outboundFileName(`C:\Users\bob\outbox\report.pdf`); got != "report.pdf" {
		t.Fatalf("unexpected outboundFileName: %q", got)
	}
	if got := extractDirectPathFromURL("https://mmg.whatsapp.net/v/t62/abc.enc?oh=1&oe=2"); got != "/v/t62/abc.enc?oh=1&oe=2" {
		t.Fatalf("unexpected direct path: %q", got)
	}
	if got := clampHistoryCount(0); got != 50 {
		t.Fatalf("expected default 50, got %d", got)
	}
	if got := clampHistoryCount(9999); got != 500 {
		t.Fatalf("expected max 500, got %d", got)
	}
	pn := types.NewJID("447700900123", types.DefaultUserServer)
	lid := types.NewJID("123456789", types.HiddenUserServer)
	if got := reactionTargets(pn, lid, false); len(got) != 1 || got[0] != lid {
		t.Fatalf("add reaction should target LID only, got %v", got)
	}
	if got := reactionTargets(pn, lid, true); len(got) != 2 || got[0] != lid || got[1] != pn {
		t.Fatalf("clear reaction should target LID+PN, got %v", got)
	}
	if _, _, err := analyzeOggOpus([]byte("not-ogg")); err == nil {
		t.Fatal("expected error for invalid ogg")
	}
	if wf := placeholderWaveform(12); len(wf) != 64 {
		t.Fatalf("expected 64-byte waveform, got %d", len(wf))
	}
}

func TestGroupValidation(t *testing.T) {
	if _, err := parseGroupJID("447700900123@s.whatsapp.net"); err == nil {
		t.Fatal("expected DM JID to be rejected")
	}
	if _, err := parseGroupJID("120363000000000000@g.us"); err != nil {
		t.Fatalf("expected valid group JID, got %v", err)
	}
	members, err := validateGroupMembers([]string{"447700900123", "447700900123", "447700900124@s.whatsapp.net"}, false)
	if err != nil || len(members) != 2 {
		t.Fatalf("expected deduped 2 members, got %v, %v", members, err)
	}
	if _, err := validateGroupMembers([]string{"120363000000000000@g.us"}, false); err == nil {
		t.Fatal("expected group JID participant to be rejected")
	}
	if _, err := validateGroupName(""); err == nil {
		t.Fatal("expected empty group name to be rejected")
	}
}

func TestSendFailureSaysWhenDeliveryIsUnknown(t *testing.T) {
	for _, err := range []error{
		whatsmeow.ErrMessageTimedOut,
		whatsmeow.ErrIQTimedOut,
		&whatsmeow.DisconnectedError{Action: "message send"},
	} {
		if got := sendFailureMessage(err); !strings.HasPrefix(got, "Delivery unknown") {
			t.Errorf("%v: %q", err, got)
		}
	}
	for _, err := range []error{
		whatsmeow.ErrNotConnected,
		fmt.Errorf("failed to get group members: %w", whatsmeow.ErrIQTimedOut),
		&whatsmeow.DisconnectedError{Action: "info query"},
	} {
		if got := sendFailureMessage(err); !strings.HasPrefix(got, "Error sending message") {
			t.Errorf("%v: %q", err, got)
		}
	}
}

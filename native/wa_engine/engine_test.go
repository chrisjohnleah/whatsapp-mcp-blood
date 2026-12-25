package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"rsc.io/qr"
	"strings"
	"syscall"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.mau.fi/whatsmeow/util/gcmutil"
	"go.mau.fi/whatsmeow/util/hkdfutil"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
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

func stderrOf(t *testing.T, f func()) string {
	old := os.Stderr
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stderr = w
	defer func() { os.Stderr = old }()
	f()
	_ = w.Close()
	logged, _ := io.ReadAll(r)
	return string(logged)
}

// Offline, so the attempt itself is what shows: it fails and says so.
func TestConnectingMarksTheDeviceAvailable(t *testing.T) {
	client := whatsmeow.NewClient(&store.Device{}, waLog.Noop)
	eng := &Engine{events: newEventQueue(4)}
	logged := stderrOf(t, func() { eng.handleEvent(client, &events.Connected{}) })
	if !strings.Contains(logged, "cannot mark this device available") {
		t.Fatalf("presence was never sent: %q", logged)
	}
}

func TestEventQueueOverflowIsLoggedAndHoldsALongStall(t *testing.T) {
	q := newEventQueue(1)
	logged := stderrOf(t, func() {
		q.Push("a")
		q.Push("b")
	})
	if !strings.Contains(logged, "event queue full, 1 events LOST") {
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
		&whatsmeow.DisconnectedError{Action: "message send (retry)"},
		context.DeadlineExceeded,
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

// oneSecret is the message secret of a single original message.
type oneSecret struct {
	store.MsgSecretStore
	secret []byte
	sender types.JID
}

func (o oneSecret) GetMessageSecret(context.Context, types.JID, types.JID, types.MessageID) ([]byte, types.JID, error) {
	return o.secret, o.sender, nil
}

func TestEncryptedEditBecomesAnEditEvent(t *testing.T) {
	group := types.NewJID("120363000000000001", types.GroupServer)
	sender := types.NewJID("440000000001", types.DefaultUserServer)
	secret := bytes.Repeat([]byte{7}, 32)
	plain, err := proto.Marshal(&waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
		Type:          waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(),
		EditedMessage: &waE2E.Message{Conversation: proto.String("the new wording")},
	}})
	if err != nil {
		t.Fatal(err)
	}
	// WhatsApp's derivation: original id, original sender, editor, use case.
	key := hkdfutil.SHA256(secret, nil, []byte("ORIG"+sender.String()+sender.String()+"Message Edit"), 32)
	iv := bytes.Repeat([]byte{1}, 12)
	sealed, err := gcmutil.Encrypt(key, iv, plain, nil)
	if err != nil {
		t.Fatal(err)
	}
	client := whatsmeow.NewClient(&store.Device{MsgSecrets: oneSecret{secret: secret, sender: sender}}, waLog.Noop)
	eng := &Engine{events: newEventQueue(4), origTS: map[string]time.Time{}}
	edit := func(kind waE2E.SecretEncryptedMessage_SecretEncType, payload []byte) *events.Message {
		return &events.Message{
			Info: types.MessageInfo{ID: "E1", MessageSource: types.MessageSource{Chat: group, Sender: sender, IsGroup: true}},
			Message: &waE2E.Message{SecretEncryptedMessage: &waE2E.SecretEncryptedMessage{
				SecretEncType:    kind.Enum(),
				TargetMessageKey: &waCommon.MessageKey{ID: proto.String("ORIG"), RemoteJID: proto.String(group.String()), Participant: proto.String(sender.String())},
				EncIV:            iv,
				EncPayload:       payload,
			}},
		}
	}

	eng.emitMessageEvent(client, edit(waE2E.SecretEncryptedMessage_MESSAGE_EDIT, sealed))
	raw, ok := eng.events.Poll(0)
	if !ok {
		t.Fatal("no event for an encrypted edit")
	}
	var ev map[string]any
	if err := json.Unmarshal([]byte(raw), &ev); err != nil {
		t.Fatal(err)
	}
	if ev["is_edit"] != true || ev["edit_target_id"] != "ORIG" || ev["edit_text"] != "the new wording" {
		t.Fatalf("not reported as an edit: %v", ev)
	}

	// One that will not decrypt, and other secret types, are not messages: nothing is stored.
	eng.emitMessageEvent(client, edit(waE2E.SecretEncryptedMessage_MESSAGE_EDIT, []byte("rubbish-rubbish-rubbish")))
	eng.emitMessageEvent(client, edit(waE2E.SecretEncryptedMessage_EVENT_EDIT, sealed))
	if raw, ok := eng.events.Poll(0); ok {
		t.Fatalf("unexpected event: %s", raw)
	}
}

func TestDisconnectTakesNoMoreButKeepsTheQueue(t *testing.T) {
	disconnected := false
	eng := &Engine{events: newEventQueue(4), connection: newConnectionManager(false)}
	eng.connection.disconnect = func() { disconnected = true }
	eng.events.Push("queued")
	if res := eng.Call("disconnect", "{}"); !strings.Contains(res, `"ok":true`) {
		t.Fatalf("disconnect: %s", res)
	}
	if !disconnected {
		t.Fatal("still connected")
	}
	if item, ok := eng.PollEvent(0); !ok || item != "queued" {
		t.Fatalf("the queue was lost: %q %v", item, ok)
	}
}

func downloadRequest() string {
	return marshalJSON(map[string]any{"message_id": "M", "chat_jid": "120363000000000001@g.us", "media_type": "document",
		"url": "https://x.example.net/f", "media_key": []byte{1}, "file_sha256": []byte{2},
		"file_enc_sha256": []byte{3}, "file_length": 4096, "timestamp": "2026-12-24 10:10:10+00:00"})
}

// A stopping bridge must not wait out a download, nor start another.
func TestDisconnectAbandonsDownloads(t *testing.T) {
	started := make(chan struct{}, 2)
	eng := &Engine{cfg: EngineConfig{StoreDir: t.TempDir()}, events: newEventQueue(4), connection: newConnectionManager(false)}
	eng.download = func(ctx context.Context, _ *MediaDownloader) ([]byte, error) {
		started <- struct{}{}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(5 * time.Second):
			return []byte("too late"), nil
		}
	}
	done := make(chan string, 1)
	go func() { done <- eng.handleDownload(downloadRequest()) }()
	<-started
	eng.Call("disconnect", "{}")
	select {
	case res := <-done:
		if !strings.Contains(res, `"success":false`) {
			t.Fatalf("abandoned download: %s", res)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("still downloading after disconnect")
	}
	if res := eng.handleDownload(downloadRequest()); !strings.Contains(res, `"success":false`) || len(started) != 0 {
		t.Fatalf("a download started while stopping: %s", res)
	}
}

// Half a file at the final name would be reported as "already downloaded" for ever after.
func TestAFailedSaveLeavesNoHalfFile(t *testing.T) {
	eng := &Engine{cfg: EngineConfig{StoreDir: t.TempDir()}}
	eng.download = func(context.Context, *MediaDownloader) ([]byte, error) { return make([]byte, 4096), nil }

	// The disk takes the first 1024 bytes and no more.
	signal.Ignore(syscall.SIGXFSZ)
	defer signal.Reset(syscall.SIGXFSZ)
	var limit syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_FSIZE, &limit); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &syscall.Rlimit{Cur: 1024, Max: limit.Max}); err != nil {
		t.Fatal(err)
	}
	failed := eng.handleDownload(downloadRequest())
	if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &limit); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(failed, `"success":false`) {
		t.Fatalf("save: %s", failed)
	}

	var again struct{ Message, Path string }
	if err := json.Unmarshal([]byte(eng.handleDownload(downloadRequest())), &again); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(again.Path)
	if again.Message != "Media downloaded" || err != nil || info.Size() != 4096 || info.Mode().Perm() != 0o600 {
		t.Fatalf("after a failed save: %+v %v %v", again, info, err)
	}
	if left, _ := filepath.Glob(filepath.Join(filepath.Dir(again.Path), ".*")); len(left) != 0 {
		t.Fatalf("left behind: %v", left)
	}
}

func TestAStuckSendIsGivenUpAndTheNextGetsItsTurn(t *testing.T) {
	defer func(d time.Duration) { sendLimit = d }(sendLimit)
	sendLimit = 50 * time.Millisecond
	eng := &Engine{}
	stuck := func(ctx context.Context) (whatsmeow.SendResponse, error) {
		<-ctx.Done() // the answer to a resend that never comes
		return whatsmeow.SendResponse{}, ctx.Err()
	}
	results := make(chan error)
	for range 3 {
		go func() {
			_, err := eng.boundedSend(stuck)
			results <- err
		}()
	}
	for range 3 {
		select {
		case err := <-results:
			if got := sendFailureMessage(err); !strings.HasPrefix(got, "Delivery unknown") {
				t.Errorf("%q", got)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("a stuck send blocks the others")
		}
	}
	src, err := os.ReadFile("handlers.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, unbounded := range []string{"SendMessage(context.Background()", "SendPeerMessage(context.Background()"} {
		if bytes.Contains(src, []byte(unbounded)) {
			t.Errorf("handlers.go sends without a time limit: %s", unbounded)
		}
	}
}

func TestAGroupMessageCarriesTheGroupsName(t *testing.T) {
	group := types.NewJID("120363000000000001", types.GroupServer)
	sender := types.NewJID("440000000001", types.DefaultUserServer)
	client := whatsmeow.NewClient(&store.Device{}, waLog.Noop)
	asked := 0
	eng := &Engine{events: newEventQueue(8), origTS: map[string]time.Time{}}
	eng.groupSubject = func(*whatsmeow.Client, types.JID) (string, error) {
		asked++
		return "First name", nil
	}
	named := func(want string) {
		t.Helper()
		eng.emitMessageEvent(client, &events.Message{
			Info:    types.MessageInfo{ID: "M", MessageSource: types.MessageSource{Chat: group, Sender: sender, IsGroup: true}},
			Message: &waE2E.Message{Conversation: proto.String("x")},
		})
		raw, ok := eng.events.Poll(0)
		if !ok || !strings.Contains(raw, `"chat_name":"`+want+`"`) {
			t.Fatalf("want %q in %s", want, raw)
		}
	}
	named("First name")
	named("First name")
	if asked != 1 {
		t.Fatalf("asked %d times", asked)
	}
	eng.handleEvent(client, &events.GroupInfo{JID: group, Name: &types.GroupName{Name: "Renamed"}})
	eng.events.Poll(0)
	named("Renamed")
}

func TestEachMessagesDownloadHasItsOwnFile(t *testing.T) {
	dir := t.TempDir()
	eng := &Engine{cfg: EngineConfig{StoreDir: dir}}
	chat := "120363000000000001@g.us"
	chatDir := filepath.Join(dir, chat)
	if err := os.MkdirAll(chatDir, 0o700); err != nil {
		t.Fatal(err)
	}
	write := func(name, body string) {
		if err := os.WriteFile(filepath.Join(chatDir, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	download := func(id, body string) map[string]any {
		sum := sha256.Sum256([]byte(body))
		payload := marshalJSON(map[string]any{"message_id": id, "chat_jid": chat, "media_type": "document",
			"filename": "quote.pdf", "timestamp": "2026-12-24 10:10:10+00:00", "file_sha256": sum[:]})
		out := map[string]any{}
		if err := json.Unmarshal([]byte(eng.handleDownload(payload)), &out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	write("document_20261224_101010_OLD", "old bridge")
	write("quote.pdf", "saved since the switch")
	for id, body := range map[string]string{"OLD": "old bridge", "NEW": "saved since the switch"} {
		got := download(id, body)
		want := map[string]string{"OLD": "document_20261224_101010_OLD", "NEW": "quote.pdf"}[id]
		if got["success"] != true || got["filename"] != want {
			t.Fatalf("%s: %v", id, got)
		}
	}
	// A third file of the same name is not either of them.
	if got := download("OTHER", "a different quote"); got["success"] == true {
		t.Fatalf("another message's file was returned: %v", got)
	}
}

func TestContactCardsKeepTheirNumbersAndWhatTheyReplyTo(t *testing.T) {
	for _, c := range []struct{ name, vcard, want string }{
		{"Ann", "BEGIN:VCARD\nitem1.TEL;waid=1:+44 0000 000001\nitem1.X-ABLabel:Mobile\nEND:VCARD", "Ann (+44 0000 000001)"},
		{"Ann", "TEL;type=CELL:+44 0000\r\n  000001\r\nTEL;type=WORK:+44 0000 000002", "Ann (+44 0000 000001, +44 0000 000002)"},
		{"Ann", "TEL;VALUE=uri:tel:+440000000001", "Ann (+440000000001)"},
		{"", "item1.TEL:+440000000001", " (+440000000001)"},
		{"Ann", "FN:Ann", "Ann"},
		{"", "FN:", ""},
	} {
		if got := formatContactContent(c.name, c.vcard); got != c.want {
			t.Errorf("%q: got %q, want %q", c.vcard, got, c.want)
		}
	}
	info := &waE2E.ContextInfo{StanzaID: proto.String("ORIG"), Participant: proto.String("440000000001@s.whatsapp.net"),
		QuotedMessage: &waE2E.Message{Conversation: proto.String("quoted")}, MentionedJID: []string{"440000000001@s.whatsapp.net"}}
	for _, m := range []*waE2E.Message{
		{ContactMessage: &waE2E.ContactMessage{ContextInfo: info}},
		{ContactsArrayMessage: &waE2E.ContactsArrayMessage{ContextInfo: info}},
	} {
		if id, _, text := extractQuotedMessageInfo(m); id != "ORIG" || text != "quoted" || len(extractMentionedJIDs(m)) != 1 {
			t.Errorf("a reply made with a card lost its context: %q %q", id, text)
		}
	}
}

func TestHistoryKeepsTheGroupAuthorAndWhatWasRead(t *testing.T) {
	client := whatsmeow.NewClient(&store.Device{}, waLog.Noop)
	eng := &Engine{events: newEventQueue(8), origTS: map[string]time.Time{}}
	eng.groupSubject = func(*whatsmeow.Client, types.JID) (string, error) { return "", errors.New("offline") }
	group := "120363000000000001@g.us"
	eng.emitHistorySyncEvent(client, &events.HistorySync{Data: &waHistorySync.HistorySync{Conversations: []*waHistorySync.Conversation{{
		ID:          proto.String(group),
		UnreadCount: proto.Uint32(0),
		Messages: []*waHistorySync.HistorySyncMsg{{Message: &waWeb.WebMessageInfo{
			Key:              &waCommon.MessageKey{ID: proto.String("H1"), RemoteJID: proto.String(group)},
			Participant:      proto.String("440000000001@s.whatsapp.net"),
			MessageTimestamp: proto.Uint64(1766570400),
			Message:          &waE2E.Message{Conversation: proto.String("x")},
		}}},
	}, {
		ID: proto.String("440000000002@s.whatsapp.net"), // nothing in it
	}}}})
	raw, _ := eng.events.Poll(0)
	if strings.Contains(raw, "440000000002") {
		t.Fatalf("an empty conversation must not become a chat: %s", raw)
	}
	for _, want := range []string{`"sender":"440000000001"`, `"read_up_to":"2025-12-24T10:00:00Z"`} {
		if !strings.Contains(raw, want) {
			t.Fatalf("missing %s in %s", want, raw)
		}
	}
}

func TestTheStoreIsKeptToItsOwner(t *testing.T) {
	old := syscall.Umask(0)
	defer syscall.Umask(old)
	dir := filepath.Join(t.TempDir(), "store")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	messages := filepath.Join(dir, "messages.db")
	for _, f := range []string{messages, messages + "-wal", filepath.Join(dir, ".bridge-token")} {
		if err := os.WriteFile(f, nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	config := marshalJSON(map[string]any{
		"store_dir": dir, "whatsapp_db_path": filepath.Join(dir, "whatsapp.db"),
		"private_files": []string{messages, filepath.Join(dir, ".bridge-token")},
	})
	if _, err := initEngine(config); err != nil {
		t.Fatal(err)
	}
	later := filepath.Join(dir, "later")
	if err := os.WriteFile(later, nil, 0o666); err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string]os.FileMode{
		dir: 0o700, messages: 0o600, messages + "-wal": 0o600, later: 0o600,
		filepath.Join(dir, ".bridge-token"): 0o600, filepath.Join(dir, "whatsapp.db"): 0o600,
	} {
		info, err := os.Stat(path)
		if err != nil || info.Mode().Perm() != want {
			t.Errorf("%s: %v %v, want %v", filepath.Base(path), info.Mode().Perm(), err, want)
		}
	}
}

func TestPresenceCanBeSwitchedOff(t *testing.T) {
	client := whatsmeow.NewClient(&store.Device{}, waLog.Noop) // cannot send, so an attempt complains
	attempted := func(setting string) bool {
		t.Setenv("WHATSAPP_ALWAYS_ONLINE", setting)
		r, w, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		real := os.Stderr
		os.Stderr = w
		(&Engine{}).handleEvent(client, &events.Connected{})
		os.Stderr = real
		w.Close()
		out, _ := io.ReadAll(r)
		return strings.Contains(string(out), "cannot mark this device available")
	}
	if !attempted("") || !attempted("true") {
		t.Fatal("online is the default, as it was")
	}
	if attempted("false") || attempted("0") {
		t.Fatal("presence was still sent")
	}
}

func TestTheQRCodeIsDrawnForATerminal(t *testing.T) {
	q, err := qr.Encode("2@not-a-real-pairing-code", qr.L)
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	drawQR(&out, q)
	lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	if len(lines) != (q.Size+5)/2 {
		t.Fatalf("%d lines for %d modules", len(lines), q.Size)
	}
	// Read the drawing back: every module must be where the code has it.
	shades := map[rune][2]bool{'█': {false, false}, '▀': {false, true}, '▄': {true, false}, ' ': {true, true}}
	for i, line := range lines {
		cells := []rune(line)
		for x := 0; x < q.Size; x++ {
			got := shades[cells[x+2]]
			for half := 0; half < 2; half++ {
				y := i*2 - 2 + half
				if y >= 0 && y < q.Size && got[half] != q.Black(x, y) {
					t.Fatalf("module %d,%d drawn wrong", x, y)
				}
			}
		}
	}
}

func TestTheDisappearingTimerComesWithTheMessage(t *testing.T) {
	chat := types.NewJID("440000000001", types.DefaultUserServer)
	client := whatsmeow.NewClient(&store.Device{}, waLog.Noop)
	eng := &Engine{events: newEventQueue(8), origTS: map[string]time.Time{}}
	sent := time.Unix(1766570400, 0)
	saw := func(msg *waE2E.Message, want string) {
		t.Helper()
		eng.emitMessageEvent(client, &events.Message{
			Info:    types.MessageInfo{ID: "M", Timestamp: sent, MessageSource: types.MessageSource{Chat: chat, Sender: chat}},
			Message: msg,
		})
		if raw, ok := eng.events.Poll(0); !ok || !strings.Contains(raw, want) {
			t.Fatalf("want %s in %s", want, raw)
		}
	}
	saw(&waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: proto.String("x"), ContextInfo: &waE2E.ContextInfo{
		Expiration: proto.Uint32(86400), EphemeralSettingTimestamp: proto.Int64(2000)}}},
		`"ephemeral_expiration":86400,"ephemeral_setting_timestamp":2000`)
	// Switching it off says 0, and a change with no time of its own takes the message's.
	saw(&waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_EPHEMERAL_SETTING.Enum()}},
		`"ephemeral_expiration":0,"ephemeral_setting_timestamp":1766570400`)
}

func TestADisappearingSendSaysItFollowsTheChatsSetting(t *testing.T) {
	msg := &waE2E.Message{Conversation: proto.String("x")}
	applyEphemeral(msg, 86400, 2000)
	mode := msg.GetExtendedTextMessage().GetContextInfo().GetDisappearingMode()
	if mode.GetInitiator() != waE2E.DisappearingMode_CHANGED_IN_CHAT || mode.Trigger == nil || mode.GetTrigger() != waE2E.DisappearingMode_CHAT_SETTING {
		t.Fatalf("got %v", mode)
	}
}

func TestCallEventsNameTheCallerAsGoDid(t *testing.T) {
	eng := &Engine{events: newEventQueue(8)}
	eng.emitCallEvent("offer", types.BasicCallMeta{
		CallID: "C1", From: types.NewJID("440000000001", types.DefaultUserServer),
		GroupJID: types.NewJID("120363000000000001", types.GroupServer),
	}, "audio", false, "")
	raw, ok := eng.events.Poll(0)
	if !ok {
		t.Fatal("no event")
	}
	for _, want := range []string{`"from_jid":"440000000001@s.whatsapp.net"`, `"chat_jid":"120363000000000001@g.us"`, `"call_type":"voice"`, `"is_group":true`} {
		if !strings.Contains(raw, want) {
			t.Errorf("missing %s in %s", want, raw)
		}
	}
}

func TestARetriedMessageKeepsItsEarliestTime(t *testing.T) {
	eng := &Engine{origTS: map[string]time.Time{}}
	first := time.Unix(1766570400, 0)
	eng.rememberOrigTS("R1", first)
	eng.rememberOrigTS("R1", first.Add(time.Minute))
	if got, _ := eng.takeOrigTS("R1"); !got.Equal(first) {
		t.Fatalf("got %v, want %v", got, first)
	}
}

func TestWhatsmeowsOwnLinesReachStderr(t *testing.T) {
	out := stderrOf(t, func() {
		log := stderrLog("whatsmeow").Sub("Socket")
		log.Warnf("lost %d", 1)
		log.Debugf("not this")
	})
	if !strings.Contains(out, "[whatsmeow/Socket WARN] lost 1") || strings.Contains(out, "not this") {
		t.Fatalf("got %q", out)
	}
}

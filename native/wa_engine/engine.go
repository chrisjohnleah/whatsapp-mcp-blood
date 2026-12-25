package main

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"go.mau.fi/whatsmeow"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/proto/waCompanionReg"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
	"rsc.io/qr"
)

// Room for a long stall in the host (a slow webhook, a locked database): whatsmeow has
// already acknowledged whatever is queued here, so a dropped entry is gone for good.
const defaultEventQueueCap = 16384

type EngineConfig struct {
	WhatsAppDBPath    string   `json:"whatsapp_db_path"`
	StoreDir          string   `json:"store_dir"`
	DeviceName        string   `json:"device_name"`
	FullHistoryPair   bool     `json:"full_history_pair"`
	AutoDownloadMedia *bool    `json:"auto_download_media"`
	MediaRoots        []string `json:"media_roots"`
	PrivateFiles      []string `json:"private_files"`
}

// lockDown keeps the message history, session keys and token to their owner: folders and files
// already there are tightened, and the umask covers whatever is made later.
func lockDown(dirs, files []string) {
	syscall.Umask(0o077)
	for _, dir := range dirs {
		if filepath.Clean(dir) != "." { // never the folder somebody happened to start us in
			_ = os.Chmod(dir, 0o700)
		}
	}
	for _, file := range files {
		for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
			_ = os.Chmod(file+suffix, 0o600) // most of these do not exist
		}
	}
}

func (c EngineConfig) autoDownload() bool {
	if c.AutoDownloadMedia == nil {
		return true
	}
	return *c.AutoDownloadMedia
}

// eventQueue is a bounded, thread-safe FIFO ring buffer that drops oldest
// entries on overflow so whatsmeow's event goroutine never blocks.
type eventQueue struct {
	mu      sync.Mutex
	cap     int
	buf     []string
	head    int
	count   int
	dropped uint64
	closed  bool
	notify  chan struct{}
	done    chan struct{}
}

func newEventQueue(capacity int) *eventQueue {
	if capacity <= 0 {
		capacity = defaultEventQueueCap
	}
	return &eventQueue{
		cap:    capacity,
		buf:    make([]string, capacity),
		notify: make(chan struct{}, 1),
		done:   make(chan struct{}),
	}
}

func (q *eventQueue) Push(item string) bool {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return false
	}
	if q.count == q.cap {
		q.buf[q.head] = ""
		q.head = (q.head + 1) % q.cap
		q.count--
		q.dropped++
		// stderr only: the host may be speaking JSON-RPC on stdout.
		if q.dropped == 1 || q.dropped%100 == 0 {
			fmt.Fprintf(os.Stderr, "wa_engine: event queue full, %d events LOST so far\n", q.dropped)
		}
	}
	tail := (q.head + q.count) % q.cap
	q.buf[tail] = item
	q.count++
	q.mu.Unlock()

	select {
	case q.notify <- struct{}{}:
	default:
	}
	return true
}

func (q *eventQueue) popLocked() (string, bool) {
	if q.count == 0 {
		return "", false
	}
	item := q.buf[q.head]
	q.buf[q.head] = ""
	q.head = (q.head + 1) % q.cap
	q.count--
	return item, true
}

func (q *eventQueue) Poll(timeoutMS int) (string, bool) {
	q.mu.Lock()
	if item, ok := q.popLocked(); ok {
		q.mu.Unlock()
		return item, true
	}
	if q.closed || timeoutMS <= 0 {
		q.mu.Unlock()
		return "", false
	}
	q.mu.Unlock()

	timer := time.NewTimer(time.Duration(timeoutMS) * time.Millisecond)
	defer timer.Stop()

	for {
		select {
		case <-q.notify:
			q.mu.Lock()
			item, ok := q.popLocked()
			closed := q.closed
			q.mu.Unlock()
			if ok {
				return item, true
			}
			if closed {
				return "", false
			}
		case <-q.done:
			q.mu.Lock()
			item, ok := q.popLocked()
			q.mu.Unlock()
			return item, ok
		case <-timer.C:
			return "", false
		}
	}
}

func (q *eventQueue) Close() {
	q.mu.Lock()
	if !q.closed {
		q.closed = true
		close(q.done)
	}
	q.mu.Unlock()
}

func (q *eventQueue) Dropped() uint64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.dropped
}

// Engine owns the whatsmeow client, sqlstore, connection manager, and event queue.
// It emits zero stdout output so host processes running MCP JSON-RPC over stdio stay clean.
type Engine struct {
	cfg          EngineConfig
	mediaRoots   []string
	container    *sqlstore.Container
	connection   *connectionManager
	events       *eventQueue
	mediaRefresh *mediaRefreshManager
	logger       waLog.Logger
	started      atomic.Bool
	stopped      atomic.Bool
	handlerID    atomic.Uint32

	sendMu sync.Mutex // one send at a time, so each send's time limit starts at its turn

	download func(context.Context, *MediaDownloader) ([]byte, error) // nil asks WhatsApp

	// downloads ends when the bridge is stopping, and every download in progress with it.
	downloadsOnce    sync.Once
	downloads        context.Context
	abandonDownloads context.CancelFunc

	groupNames   sync.Map                                           // group JID -> subject, since message events carry none
	groupSubject func(*whatsmeow.Client, types.JID) (string, error) // nil asks WhatsApp

	origTSMu sync.Mutex
	origTS   map[string]time.Time
}

// stderrLog is waLog.Stdout without debug lines, on stderr.
type stderrLog string

func (l stderrLog) write(level, msg string, args []any) {
	fmt.Fprintf(os.Stderr, "%s [%s %s] %s\n", time.Now().UTC().Format(time.RFC3339), l, level, fmt.Sprintf(msg, args...))
}
func (l stderrLog) Errorf(msg string, args ...any) { l.write("ERROR", msg, args) }
func (l stderrLog) Warnf(msg string, args ...any)  { l.write("WARN", msg, args) }
func (l stderrLog) Infof(msg string, args ...any)  { l.write("INFO", msg, args) }
func (l stderrLog) Debugf(string, ...any)          {}
func (l stderrLog) Sub(module string) waLog.Logger { return l + "/" + stderrLog(module) }

func initEngine(configJSON string) (*Engine, error) {
	var cfg EngineConfig
	if strings.TrimSpace(configJSON) != "" {
		if err := json.Unmarshal([]byte(configJSON), &cfg); err != nil {
			return nil, fmt.Errorf("invalid config JSON: %w", err)
		}
	}
	if cfg.StoreDir == "" {
		if cfg.WhatsAppDBPath != "" {
			cfg.StoreDir = filepath.Dir(cfg.WhatsAppDBPath)
		} else {
			cfg.StoreDir = "store"
		}
	}
	if cfg.WhatsAppDBPath == "" {
		cfg.WhatsAppDBPath = filepath.Join(cfg.StoreDir, "whatsapp.db")
	}
	if err := os.MkdirAll(cfg.StoreDir, 0o700); err != nil {
		return nil, fmt.Errorf("create store_dir %q: %w", cfg.StoreDir, err)
	}
	if dbDir := filepath.Dir(cfg.WhatsAppDBPath); dbDir != "" {
		if err := os.MkdirAll(dbDir, 0o700); err != nil {
			return nil, fmt.Errorf("create whatsapp_db_path dir %q: %w", dbDir, err)
		}
	}

	lockDown([]string{cfg.StoreDir, filepath.Dir(cfg.WhatsAppDBPath)}, append(cfg.PrivateFiles, cfg.WhatsAppDBPath))

	mediaRoots, err := resolveMediaRoots(cfg.MediaRoots)
	if err != nil {
		return nil, err
	}

	if cfg.FullHistoryPair {
		store.DeviceProps.RequireFullSync = proto.Bool(true)
		store.DeviceProps.HistorySyncConfig = &waCompanionReg.DeviceProps_HistorySyncConfig{
			FullSyncDaysLimit:   proto.Uint32(3650),
			FullSyncSizeMbLimit: proto.Uint32(102400),
			StorageQuotaMb:      proto.Uint32(102400),
		}
	}
	if name := strings.TrimSpace(cfg.DeviceName); name != "" {
		store.DeviceProps.Os = proto.String(name)
	}

	// whatsmeow's own lines are how a failing link is diagnosed. Stderr: stdout is MCP's.
	var logger waLog.Logger = stderrLog("whatsmeow")
	dsn := "file:" + cfg.WhatsAppDBPath + "?_foreign_keys=on"
	container, err := sqlstore.New(context.Background(), "sqlite3", dsn, logger)
	if err != nil {
		return nil, fmt.Errorf("open whatsmeow sqlstore: %w", err)
	}
	deviceStore, err := container.GetFirstDevice(context.Background())
	if err != nil {
		_ = container.Close()
		return nil, fmt.Errorf("get device store: %w", err)
	}

	client := whatsmeow.NewClient(deviceStore, logger)
	client.EnableAutoReconnect = false

	evq := newEventQueue(defaultEventQueueCap)
	conn := newConnectionManager(client.Store.ID != nil)
	conn.client.Store(client)
	conn.onStatusChange = func(s connectionStatus) {
		evq.Push(marshalJSON(map[string]any{
			"type":        "connection",
			"timestamp":   s.UpdatedAt.UTC().Format(time.RFC3339),
			"state":       s.State,
			"connected":   s.Connected,
			"paired":      s.Paired,
			"message":     s.Message,
			"qrCode":      s.QRCode,
			"qrExpiresAt": s.QRExpiresAt,
			"updatedAt":   s.UpdatedAt,
			"lastError":   s.LastError,
		}))
	}

	mr := newMediaRefreshManager()
	mr.normalizeChat = func(chat types.JID) types.JID {
		return resolveUserJID(conn.client.Load(), chat, types.EmptyJID)
	}

	eng := &Engine{
		cfg:          cfg,
		mediaRoots:   mediaRoots,
		container:    container,
		connection:   conn,
		events:       evq,
		mediaRefresh: mr,
		logger:       logger,
		origTS:       make(map[string]time.Time),
	}

	conn.connect = func(ctx context.Context) error { return conn.client.Load().ConnectContext(ctx) }
	conn.disconnect = func() {
		if c := conn.client.Load(); c != nil {
			c.Disconnect()
		}
	}
	conn.socketAlive = func() bool {
		c := conn.client.Load()
		return c != nil && c.IsConnected()
	}
	conn.qrChannel = func(ctx context.Context) (<-chan whatsmeow.QRChannelItem, error) {
		return conn.client.Load().GetQRChannel(ctx)
	}
	conn.preparePairing = func() {
		conn.replaceDeletedClient(container.NewDevice, eng.registerClientHandlers)
	}
	conn.renderQR = func(code string) {
		eng.writeQRPNG(code)
	}

	eng.registerClientHandlers(client)
	return eng, nil
}

func (e *Engine) registerClientHandlers(client *whatsmeow.Client) {
	if client == nil {
		return
	}
	id := client.AddEventHandler(func(evt any) {
		if e.connection.client.Load() != client {
			return
		}
		e.mediaRefresh.handleEvent(evt)
		e.connection.handleEvent(evt)
		e.handleEvent(client, evt)
	})
	e.handlerID.Store(id)
}

func (e *Engine) client() *whatsmeow.Client {
	if e.connection == nil {
		return nil
	}
	return e.connection.client.Load()
}

func (e *Engine) Start() error {
	if e.stopped.Load() {
		return fmt.Errorf("engine is stopped")
	}
	if e.started.CompareAndSwap(false, true) {
		e.connection.start()
	}
	return nil
}

func (e *Engine) Stop() {
	if !e.stopped.CompareAndSwap(false, true) {
		return
	}
	if e.connection != nil {
		e.connection.close()
	}
	if e.events != nil {
		e.events.Close()
	}
	if e.container != nil {
		_ = e.container.Close()
	}
}

func (e *Engine) Status() connectionStatus {
	return e.connection.snapshot()
}

func (e *Engine) PollEvent(timeoutMS int) (string, bool) {
	return e.events.Poll(timeoutMS)
}

func (e *Engine) downloadScope() (context.Context, context.CancelFunc) {
	e.downloadsOnce.Do(func() { e.downloads, e.abandonDownloads = context.WithCancel(context.Background()) })
	return e.downloads, e.abandonDownloads
}

func (e *Engine) Call(action, payload string) string {
	switch action {
	case "disconnect":
		// Stops intake ahead of exit; what is already queued can still be polled.
		// Downloads are given up, or they would hold the exit past launchd's kill.
		_, abandon := e.downloadScope()
		abandon()
		e.connection.close()
		return okJSON()
	case "reconnect":
		e.connection.reconnect()
		return marshalJSON(e.connection.snapshot())
	case "send":
		return e.handleSend(payload)
	case "mark_read":
		return e.handleMarkRead(payload)
	case "react":
		return e.handleReact(payload)
	case "download":
		return e.handleDownload(payload)
	case "typing":
		return e.handleTyping(payload)
	case "history":
		return e.handleHistory(payload)
	case "edit":
		return e.handleEdit(payload)
	case "revoke":
		return e.handleRevoke(payload)
	case "group_profile":
		return e.handleGroupProfile(payload)
	case "group_create":
		return e.handleGroupCreate(payload)
	case "group_participants":
		return e.handleGroupParticipants(payload)
	case "group_name":
		return e.handleGroupName(payload)
	case "resolve_lid":
		return e.handleResolveLID(payload)
	case "resolve_pn":
		return e.handleResolvePN(payload)
	default:
		return errJSON("unknown action: " + action)
	}
}

func (e *Engine) rememberOrigTS(id string, ts time.Time) {
	if id == "" || ts.IsZero() {
		return
	}
	e.origTSMu.Lock()
	if len(e.origTS) > 4096 {
		e.origTS = make(map[string]time.Time)
	}
	// The earliest: a second failed delivery carries a later time than the send.
	if was, ok := e.origTS[id]; !ok || ts.Before(was) {
		e.origTS[id] = ts
	}
	e.origTSMu.Unlock()
}

func (e *Engine) takeOrigTS(id string) (time.Time, bool) {
	e.origTSMu.Lock()
	ts, ok := e.origTS[id]
	if ok {
		delete(e.origTS, id)
	}
	e.origTSMu.Unlock()
	return ts, ok
}

func (e *Engine) writeQRPNG(code string) {
	q, err := qr.Encode(code, qr.L)
	if err != nil {
		return
	}
	path := filepath.Join(e.cfg.StoreDir, "qr.png")
	_ = os.WriteFile(path, q.PNG(), 0o600)
	// stderr, never stdout: stdout can be the MCP protocol. Drawn only for a person at a terminal.
	if info, err := os.Stderr.Stat(); err == nil && info.Mode()&os.ModeCharDevice != 0 {
		drawQR(os.Stderr, q)
	}
	fmt.Fprintf(os.Stderr, "wa_engine: scan the QR code with WhatsApp (Linked devices) to pair; also saved as %s\n", path)
}

// drawQR draws the code in half blocks, light on a dark terminal, two rows of modules a line.
func drawQR(w io.Writer, q *qr.Code) {
	dark := func(x, y int) int {
		if x >= 0 && y >= 0 && x < q.Size && y < q.Size && q.Black(x, y) {
			return 1
		}
		return 0
	}
	blocks := [4]string{"█", "▀", "▄", " "} // by (top dark, bottom dark)
	for y := -2; y < q.Size+2; y += 2 {
		line := ""
		for x := -2; x < q.Size+2; x++ {
			line += blocks[dark(x, y)*2+dark(x, y+1)]
		}
		fmt.Fprintln(w, line)
	}
}

func (e *Engine) handleEvent(client *whatsmeow.Client, evt any) {
	switch v := evt.(type) {
	case *events.Connected:
		// Marked available, as the Go bridge did, or WhatsApp sends no typing notices
		// (events.ChatPresence). It can also quieten the phone's own notifications, so
		// WHATSAPP_ALWAYS_ONLINE=false leaves presence alone.
		switch strings.ToLower(strings.TrimSpace(os.Getenv("WHATSAPP_ALWAYS_ONLINE"))) {
		case "false", "0", "no", "off":
			return
		}
		if err := client.SendPresence(context.Background(), types.PresenceAvailable); err != nil {
			fmt.Fprintf(os.Stderr, "wa_engine: cannot mark this device available, so no typing notices: %v\n", err)
		}

	case *events.UndecryptableMessage:
		e.rememberOrigTS(v.Info.ID, v.Info.Timestamp)

	case *events.Message:
		e.emitMessageEvent(client, v)

	case *events.HistorySync:
		e.emitHistorySyncEvent(client, v)

	case *events.Receipt:
		chat := resolveLIDChat(client, v.Chat, v.SenderAlt, v.RecipientAlt, v.IsFromMe).String()
		sender := resolveUserJID(client, v.Sender, v.SenderAlt).User
		ids := make([]string, len(v.MessageIDs))
		for i, id := range v.MessageIDs {
			ids[i] = string(id)
		}
		isSelfRead := v.Type == types.ReceiptTypeReadSelf || (v.Type == types.ReceiptTypeRead && v.IsFromMe)
		e.events.Push(marshalJSON(map[string]any{
			"type":         "receipt",
			"timestamp":    v.Timestamp.UTC().Format(time.RFC3339),
			"chat_jid":     chat,
			"sender":       sender,
			"receipt_type": string(v.Type),
			"message_ids":  ids,
			"is_self_read": isSelfRead,
			"is_from_me":   v.IsFromMe,
		}))

	case *events.ChatPresence:
		chat := resolveLIDChat(client, v.Chat, v.SenderAlt, v.RecipientAlt, v.IsFromMe).String()
		sender := resolveUserJID(client, v.Sender, v.SenderAlt).String()
		e.events.Push(marshalJSON(map[string]any{
			"type":       "typing",
			"timestamp":  time.Now().UTC().Format(time.RFC3339),
			"chat_jid":   chat,
			"sender_jid": sender,
			"is_typing":  v.State == types.ChatPresenceComposing,
			"media":      string(v.Media),
		}))

	case *events.CallOffer:
		e.emitCallEvent("offer", v.BasicCallMeta, "voice", false, "")
	case *events.CallOfferNotice:
		e.emitCallEvent("offer", v.BasicCallMeta, v.Media, v.Type == "group", "")
	case *events.CallAccept:
		e.emitCallEvent("accept", v.BasicCallMeta, "", false, "")
	case *events.CallReject:
		e.emitCallEvent("reject", v.BasicCallMeta, "", false, "")
	case *events.CallTerminate:
		e.emitCallEvent("terminate", v.BasicCallMeta, "", false, v.Reason)

	case *events.GroupInfo:
		ev := map[string]any{
			"type":      "group_info",
			"timestamp": v.Timestamp.UTC().Format(time.RFC3339),
			"chat_jid":  v.JID.String(),
		}
		if v.Name != nil {
			ev["name"] = v.Name.Name
			e.groupNames.Store(v.JID.String(), v.Name.Name)
		}
		if v.Ephemeral != nil {
			exp := uint32(0)
			if v.Ephemeral.IsEphemeral {
				exp = v.Ephemeral.DisappearingTimer
			}
			ev["ephemeral_expiration"] = exp
			ev["ephemeral_setting_timestamp"] = v.Timestamp.Unix()
		}
		if len(v.Join) > 0 {
			ev["participants_added"] = jidsToStrings(v.Join)
		}
		if len(v.Leave) > 0 {
			ev["participants_removed"] = jidsToStrings(v.Leave)
		}
		if len(v.Promote) > 0 {
			ev["participants_promoted"] = jidsToStrings(v.Promote)
		}
		if len(v.Demote) > 0 {
			ev["participants_demoted"] = jidsToStrings(v.Demote)
		}
		e.events.Push(marshalJSON(ev))
	}
}

func (e *Engine) emitCallEvent(eventName string, meta types.BasicCallMeta, callType string, isGroup bool, reason string) {
	creator := meta.CallCreator
	if creator.IsEmpty() {
		creator = meta.From
	}
	creator = creator.ToNonAD()
	chat := creator
	if !meta.GroupJID.IsEmpty() {
		chat = meta.GroupJID.ToNonAD()
		isGroup = true
	}
	if callType == "audio" {
		callType = "voice"
	}
	ev := map[string]any{
		"type":      "call",
		"event":     eventName,
		"timestamp": meta.Timestamp.UTC().Format(time.RFC3339),
		"call_id":   meta.CallID,
		"chat_jid":  chat.String(),
		"from_jid":  creator.String(),
		"is_group":  isGroup,
	}
	if c := e.client(); c != nil && c.Store != nil && c.Store.ID != nil {
		ev["is_from_me"] = creator.User == c.Store.ID.User
	}
	if callType != "" {
		ev["call_type"] = callType
	}
	if reason != "" {
		ev["reason"] = reason
	}
	e.events.Push(marshalJSON(ev))
}

// groupName is a group's subject, looked up once: without it a group first seen in a message
// stays nameless. A failed lookup is tried again with the next message.
func (e *Engine) groupName(client *whatsmeow.Client, jid types.JID) string {
	if jid.Server != types.GroupServer {
		return ""
	}
	if name, ok := e.groupNames.Load(jid.String()); ok {
		return name.(string)
	}
	lookup := e.groupSubject
	if lookup == nil {
		lookup = func(client *whatsmeow.Client, jid types.JID) (string, error) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			info, err := client.GetGroupInfo(ctx, jid)
			if err != nil {
				return "", err
			}
			return info.Name, nil
		}
	}
	name, err := lookup(client, jid)
	if err != nil || name == "" {
		return ""
	}
	e.groupNames.Store(jid.String(), name)
	return name
}

func (e *Engine) emitMessageEvent(client *whatsmeow.Client, msg *events.Message) {
	if msg == nil || msg.Message == nil {
		return
	}
	chat := resolveLIDChat(client, msg.Info.Chat, msg.Info.SenderAlt, msg.Info.RecipientAlt, msg.Info.IsFromMe)
	chatJID := chat.String()
	senderAlt := msg.Info.SenderAlt
	if msg.Info.IsFromMe && client.Store != nil && client.Store.ID != nil {
		senderAlt = *client.Store.ID
	}
	sender := resolveUserJID(client, msg.Info.Sender, senderAlt).User

	ts := msg.Info.Timestamp
	if orig, ok := e.takeOrigTS(msg.Info.ID); ok {
		ts = orig
	}
	if ts.IsZero() {
		ts = time.Now().UTC()
	}

	raw := unwrapMessageContent(msg.Message)
	ev := map[string]any{
		"type":       "message",
		"timestamp":  ts.UTC().Format(time.RFC3339),
		"id":         msg.Info.ID,
		"chat_jid":   chatJID,
		"sender":     sender,
		"is_from_me": msg.Info.IsFromMe,
		"is_group":   msg.Info.IsGroup,
		"push_name":  msg.Info.PushName,
		"content":    extractTextContent(raw),
	}
	if name := e.groupName(client, chat); name != "" {
		ev["chat_name"] = name
	}

	if rxn := raw.GetReactionMessage(); rxn != nil {
		ev["is_reaction"] = true
		ev["reaction_emoji"] = rxn.GetText()
		if key := rxn.GetKey(); key != nil {
			ev["reaction_target_id"] = key.GetID()
		}
	}
	// The chat's disappearing-message timer. A message carrying one tells us of a timer set
	// before we were here; a change to it arrives on its own.
	if ctx := contextInfoOf(raw); ctx.GetEphemeralSettingTimestamp() != 0 {
		ev["ephemeral_expiration"] = ctx.GetExpiration()
		ev["ephemeral_setting_timestamp"] = ctx.GetEphemeralSettingTimestamp()
	}
	if pm := raw.GetProtocolMessage(); pm != nil {
		switch pm.GetType() {
		case waProto.ProtocolMessage_REVOKE:
			ev["is_revoke"] = true
			if key := pm.GetKey(); key != nil {
				ev["revoke_target_id"] = key.GetID()
			}
		case waProto.ProtocolMessage_MESSAGE_EDIT:
			ev["is_edit"] = true
			if key := pm.GetKey(); key != nil {
				ev["edit_target_id"] = key.GetID()
			}
			ev["edit_text"] = extractTextContent(pm.GetEditedMessage())
		case waProto.ProtocolMessage_EPHEMERAL_SETTING:
			ev["ephemeral_expiration"] = pm.GetEphemeralExpiration() // 0 switches it off
			ev["ephemeral_setting_timestamp"] = cmp.Or(pm.GetEphemeralSettingTimestamp(), ts.Unix())
		}
	}

	// Current phone clients send an edit as a SecretEncryptedMessage, encrypted with the
	// original message's secret. Nothing else of that type is a message of its own.
	if enc := msg.Message.GetSecretEncryptedMessage(); enc != nil {
		if enc.GetSecretEncType() != waE2E.SecretEncryptedMessage_MESSAGE_EDIT {
			return
		}
		targetID := enc.GetTargetMessageKey().GetID()
		edited, err := client.DecryptSecretEncryptedMessage(context.Background(), msg)
		if err != nil {
			fmt.Fprintf(os.Stderr, "wa_engine: cannot decrypt the edit of message %s: %v\n", targetID, err)
			return
		}
		if p := edited.GetProtocolMessage(); p.GetType() == waE2E.ProtocolMessage_MESSAGE_EDIT {
			edited = p.GetEditedMessage()
		}
		ev["is_edit"] = true
		ev["edit_target_id"] = targetID
		ev["edit_text"] = extractTextContent(edited)
		e.events.Push(marshalJSON(ev))
		return
	}

	mediaType, filename, rawURL, mediaKey, fileSHA256, fileEncSHA256, fileLength := extractMediaInfo(raw, ts, msg.Info.ID)
	if mediaType != "" {
		ev["media_type"] = mediaType
		ev["filename"] = filename
		ev["url"] = rawURL
		ev["media_key"] = mediaKey
		ev["file_sha256"] = fileSHA256
		ev["file_enc_sha256"] = fileEncSHA256
		ev["file_length"] = fileLength
	}
	if qid, qsender, qcontent := extractQuotedMessageInfo(raw); qid != "" {
		ev["quoted_message_id"] = qid
		ev["quoted_sender_jid"] = qsender
		ev["quoted_content"] = qcontent
	}
	if mentions := extractMentionedJIDs(raw); len(mentions) > 0 {
		ev["mentions"] = mentions
	}
	e.events.Push(marshalJSON(ev))
}

func (e *Engine) emitHistorySyncEvent(client *whatsmeow.Client, hs *events.HistorySync) {
	if hs == nil || hs.Data == nil {
		return
	}
	chats := make([]map[string]any, 0, len(hs.Data.Conversations))
	msgs := make([]map[string]any, 0)
	for _, conv := range hs.Data.Conversations {
		if conv.ID == nil {
			continue
		}
		jid, err := types.ParseJID(*conv.ID)
		if err != nil {
			continue
		}
		resolved := resolveLIDChat(client, jid, types.EmptyJID, types.EmptyJID, false)
		chatJID := resolved.String()
		chatEntry := map[string]any{
			"jid":                         chatJID,
			"name":                        cmp.Or(conv.GetName(), e.groupName(client, resolved)),
			"ephemeral_expiration":        conv.GetEphemeralExpiration(),
			"ephemeral_setting_timestamp": conv.GetEphemeralSettingTimestamp(),
		}
		if conv.UnreadCount != nil {
			chatEntry["unread_count"] = conv.GetUnreadCount()
			chatEntry["marked_as_unread"] = conv.GetMarkedAsUnread()
		}
		var newest int64

		for _, m := range conv.Messages {
			if m == nil || m.Message == nil {
				continue
			}
			tsSec := int64(m.Message.GetMessageTimestamp())
			if tsSec == 0 {
				continue
			}
			ts := time.Unix(tsSec, 0).UTC()
			key := m.Message.GetKey()
			msgID := ""
			fromMe := false
			sender := resolved.User
			if key != nil {
				msgID = key.GetID()
				fromMe = key.GetFromMe()
				// A group's author is on the message itself; the key's field is an old fallback.
				// In a one-to-one chat the sender is the chat.
				p := ""
				if jid.Server != types.DefaultUserServer && jid.Server != types.HiddenUserServer && jid.Server != types.NewsletterServer {
					p = cmp.Or(m.Message.GetParticipant(), key.GetParticipant())
				}
				if fromMe && client.Store != nil && client.Store.ID != nil {
					sender = client.Store.ID.User
				} else if p != "" {
					if pj, err := types.ParseJID(p); err == nil {
						sender = resolveUserJID(client, pj, types.EmptyJID).User
					}
				}
			}
			content := extractTextContent(m.Message.Message)
			mediaType, filename, rawURL, mediaKey, fileSHA256, fileEncSHA256, fileLength := extractMediaInfo(m.Message.Message, ts, msgID)
			if content == "" && mediaType == "" {
				continue
			}
			newest = max(newest, tsSec)
			entry := map[string]any{
				"id":         msgID,
				"chat_jid":   chatJID,
				"sender":     sender,
				"content":    content,
				"timestamp":  ts.Format(time.RFC3339),
				"is_from_me": fromMe,
			}
			if mediaType != "" {
				entry["media_type"] = mediaType
				entry["filename"] = filename
				entry["url"] = rawURL
				entry["media_key"] = mediaKey
				entry["file_sha256"] = fileSHA256
				entry["file_enc_sha256"] = fileEncSHA256
				entry["file_length"] = fileLength
			}
			msgs = append(msgs, entry)
		}
		// As Go: a conversation with nothing to keep does not become a chat.
		if newest > 0 {
			chats = append(chats, chatEntry)
		}
		// Only when WhatsApp says so: a partial sync leaves the count out, which reads as zero.
		if newest > 0 && conv.UnreadCount != nil && conv.GetUnreadCount() == 0 && !conv.GetMarkedAsUnread() {
			chatEntry["read_up_to"] = time.Unix(newest, 0).UTC().Format(time.RFC3339)
		}
	}
	e.events.Push(marshalJSON(map[string]any{
		"type":      "history_sync",
		"timestamp": time.Now().UTC().Format(time.RFC3339),
		"sync_type": hs.Data.GetSyncType().String(),
		"progress":  hs.Data.GetProgress(),
		"chats":     chats,
		"messages":  msgs,
	}))
}

func jidsToStrings(jids []types.JID) []string {
	out := make([]string, len(jids))
	for i, j := range jids {
		out[i] = j.String()
	}
	return out
}

func okJSON() string {
	return `{"ok":true}`
}

func errJSON(msg string) string {
	return marshalJSON(map[string]any{"ok": false, "error": msg})
}

func marshalJSON(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return `{"ok":false,"error":"json marshal failed"}`
	}
	return string(b)
}

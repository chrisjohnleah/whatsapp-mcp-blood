package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"mime"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"go.mau.fi/whatsmeow"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/proto/waMmsRetry"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

const defaultOutboxSubpath = ".local/share/whatsapp-mcp/outbox"

func resolveMediaRoots(configured []string) ([]string, error) {
	if len(configured) > 0 {
		var roots []string
		for _, raw := range configured {
			raw = strings.TrimSpace(raw)
			if raw == "" {
				continue
			}
			if !filepath.IsAbs(raw) {
				return nil, fmt.Errorf("WHATSAPP_MEDIA_ROOTS entries must be absolute paths, got %q", raw)
			}
			resolved, err := canonicalizePath(raw)
			if err != nil {
				return nil, fmt.Errorf("resolve %q: %w", raw, err)
			}
			roots = append(roots, resolved)
		}
		if len(roots) == 0 {
			return nil, errors.New("WHATSAPP_MEDIA_ROOTS is set but contains no valid entries")
		}
		return roots, nil
	}

	if env := strings.TrimSpace(os.Getenv("WHATSAPP_MEDIA_ROOTS")); env != "" {
		return resolveMediaRoots(strings.Split(env, string(os.PathListSeparator)))
	}

	home, err := os.UserHomeDir()
	if err != nil {
		return nil, fmt.Errorf("determine home directory: %w", err)
	}
	def := filepath.Join(home, defaultOutboxSubpath)
	if err := os.MkdirAll(def, 0o700); err != nil {
		return nil, fmt.Errorf("create default outbox %q: %w", def, err)
	}
	resolved, err := canonicalizePath(def)
	if err != nil {
		return nil, fmt.Errorf("resolve default outbox: %w", err)
	}
	return []string{resolved}, nil
}

func canonicalizePath(p string) (string, error) {
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", err
	}
	resolved, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return abs, nil
	}
	return resolved, nil
}

func validateMediaPath(mediaPath string, allowedRoots []string) (string, error) {
	if mediaPath == "" {
		return "", errors.New("media_path is empty")
	}
	if !filepath.IsAbs(mediaPath) {
		return "", fmt.Errorf("media_path must be absolute, got %q", mediaPath)
	}
	resolved, err := filepath.EvalSymlinks(mediaPath)
	if err != nil {
		return "", fmt.Errorf("resolve media_path: %w", err)
	}
	info, err := os.Stat(resolved)
	if err != nil {
		return "", fmt.Errorf("stat media_path: %w", err)
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("media_path is not a regular file: %q", resolved)
	}
	for _, root := range allowedRoots {
		if pathHasPrefix(resolved, root) {
			return resolved, nil
		}
	}
	return "", fmt.Errorf("media_path %q is outside the configured media roots", resolved)
}

func pathHasPrefix(child, parent string) bool {
	if child == parent {
		return true
	}
	if !strings.HasPrefix(child, parent) {
		return false
	}
	return strings.HasPrefix(child[len(parent):], string(os.PathSeparator))
}

func pathWithin(root, path string) bool {
	rel, err := filepath.Rel(root, path)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel)
}

func validateStorePathComponent(name, value string) error {
	if value == "" || value == "." || value == ".." || filepath.IsAbs(value) ||
		filepath.Base(value) != value || strings.ContainsAny(value, `/\`) {
		return fmt.Errorf("invalid %s for media store path", name)
	}
	return nil
}

// mediaDownloadStorePaths names a download <type>_<time>_<message id>, as the old bridge did: one
// file per message, whatever the sender called it.
func mediaDownloadStorePaths(storeDir, chatJID, mediaType, messageID string, timestamp time.Time) (string, string, string, error) {
	chatComponent := strings.ReplaceAll(chatJID, ":", "_")
	if err := validateStorePathComponent("chat JID", chatComponent); err != nil {
		return "", "", "", err
	}
	if err := validateStorePathComponent("message ID", messageID); err != nil {
		return "", "", "", err
	}
	if err := validateStorePathComponent("media type", mediaType); err != nil {
		return "", "", "", err
	}
	if !filepath.IsLocal(chatComponent) || !filepath.IsLocal(messageID) || !filepath.IsLocal(mediaType) {
		return "", "", "", errors.New("invalid path component for media store")
	}

	var ext string
	switch mediaType {
	case "image":
		ext = ".jpg"
	case "video":
		ext = ".mp4"
	case "audio":
		ext = ".ogg"
	case "sticker":
		ext = ".webp"
	}
	if timestamp.IsZero() {
		timestamp = time.Now().UTC()
	}
	filename := fmt.Sprintf("%s_%s_%s%s", mediaType, timestamp.Format("20060102_150405"), messageID, ext)

	if storeDir == "" {
		storeDir = "store"
	}
	storeRoot, err := filepath.Abs(storeDir)
	if err != nil {
		return "", "", "", fmt.Errorf("resolve media store path: %w", err)
	}
	chatDir := filepath.Join(storeRoot, chatComponent)
	localPath := filepath.Join(chatDir, filename)
	if !pathWithin(storeRoot, chatDir) || !pathWithin(storeRoot, localPath) {
		return "", "", "", errors.New("media store path escapes store directory")
	}
	return chatDir, localPath, filename, nil
}

func outboundFileName(mediaPath string) string {
	name := mediaPath
	if i := strings.LastIndexAny(name, `/\`); i >= 0 {
		name = name[i+1:]
	}
	if len(mediaPath) >= 2 && mediaPath[1] == ':' &&
		((mediaPath[0] >= 'A' && mediaPath[0] <= 'Z') || (mediaPath[0] >= 'a' && mediaPath[0] <= 'z')) &&
		len(name) >= 2 && name[1] == ':' &&
		((name[0] >= 'A' && name[0] <= 'Z') || (name[0] >= 'a' && name[0] <= 'z')) {
		name = name[2:]
	}
	if name == "" {
		return "file"
	}
	return name
}

func classifyMediaPath(mediaPath string) (whatsmeow.MediaType, string, string) {
	ext := strings.ToLower(strings.TrimPrefix(filepath.Ext(mediaPath), "."))
	switch ext {
	case "jpg", "jpeg":
		return whatsmeow.MediaImage, "image/jpeg", "image"
	case "png":
		return whatsmeow.MediaImage, "image/png", "image"
	case "gif":
		return whatsmeow.MediaImage, "image/gif", "image"
	case "webp":
		return whatsmeow.MediaImage, "image/webp", "image"
	case "ogg":
		return whatsmeow.MediaAudio, "audio/ogg; codecs=opus", "audio"
	case "mp4":
		return whatsmeow.MediaVideo, "video/mp4", "video"
	case "avi":
		return whatsmeow.MediaVideo, "video/avi", "video"
	case "mov":
		return whatsmeow.MediaVideo, "video/quicktime", "video"
	default:
		if m := mime.TypeByExtension("." + ext); m != "" {
			return whatsmeow.MediaDocument, m, "document"
		}
		return whatsmeow.MediaDocument, "application/octet-stream", "document"
	}
}

func extractDirectPathFromURL(rawURL string) string {
	parts := strings.SplitN(rawURL, ".net/", 2)
	if len(parts) < 2 {
		return rawURL
	}
	return "/" + parts[1]
}

func extractMediaInfo(msg *waProto.Message, msgTimestamp time.Time, msgID string) (mediaType, filename, rawURL string, mediaKey, fileSHA256, fileEncSHA256 []byte, fileLength uint64) {
	msg = unwrapMessageContent(msg)
	if msg == nil {
		return "", "", "", nil, nil, nil, 0
	}
	ts := msgTimestamp
	if ts.IsZero() {
		ts = time.Now().UTC()
	}
	suffix := ts.Format("20060102_150405")
	if msgID != "" {
		suffix = suffix + "_" + msgID
	}
	if img := msg.GetImageMessage(); img != nil {
		return "image", "image_" + suffix + ".jpg",
			img.GetURL(), img.GetMediaKey(), img.GetFileSHA256(), img.GetFileEncSHA256(), img.GetFileLength()
	}
	if vid := msg.GetVideoMessage(); vid != nil {
		return "video", "video_" + suffix + ".mp4",
			vid.GetURL(), vid.GetMediaKey(), vid.GetFileSHA256(), vid.GetFileEncSHA256(), vid.GetFileLength()
	}
	if aud := msg.GetAudioMessage(); aud != nil {
		return "audio", "audio_" + suffix + ".ogg",
			aud.GetURL(), aud.GetMediaKey(), aud.GetFileSHA256(), aud.GetFileEncSHA256(), aud.GetFileLength()
	}
	if doc := msg.GetDocumentMessage(); doc != nil {
		fn := doc.GetFileName()
		if fn == "" {
			fn = "document_" + suffix
		}
		return "document", fn,
			doc.GetURL(), doc.GetMediaKey(), doc.GetFileSHA256(), doc.GetFileEncSHA256(), doc.GetFileLength()
	}
	if stk := msg.GetStickerMessage(); stk != nil {
		return "sticker", "sticker_" + suffix + ".webp",
			stk.GetURL(), stk.GetMediaKey(), stk.GetFileSHA256(), stk.GetFileEncSHA256(), stk.GetFileLength()
	}
	return "", "", "", nil, nil, nil, 0
}

type MediaDownloader struct {
	URL           string
	DirectPath    string
	MediaKey      []byte
	FileLength    uint64
	FileSHA256    []byte
	FileEncSHA256 []byte
	MediaType     whatsmeow.MediaType
}

func (d *MediaDownloader) GetDirectPath() string               { return d.DirectPath }
func (d *MediaDownloader) GetURL() string                      { return d.URL }
func (d *MediaDownloader) GetMediaKey() []byte                 { return d.MediaKey }
func (d *MediaDownloader) GetFileLength() uint64               { return d.FileLength }
func (d *MediaDownloader) GetFileSHA256() []byte               { return d.FileSHA256 }
func (d *MediaDownloader) GetFileEncSHA256() []byte            { return d.FileEncSHA256 }
func (d *MediaDownloader) GetMediaType() whatsmeow.MediaType   { return d.MediaType }

func hasCompleteMediaInfo(rawURL string, mediaKey, fileSHA256, fileEncSHA256 []byte, fileLength uint64) bool {
	return rawURL != "" && len(mediaKey) != 0 && len(fileSHA256) != 0 && len(fileEncSHA256) != 0 && fileLength != 0
}

func downloadWithRefresh(ctx context.Context, media *MediaDownloader, download func(context.Context, *MediaDownloader) ([]byte, error), refresh func(context.Context) (string, error)) ([]byte, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	data, err := download(ctx, media)
	if !errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith403) &&
		!errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith404) &&
		!errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith410) {
		return data, "", err
	}
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	path, err := refresh(ctx)
	if err != nil {
		return nil, "", fmt.Errorf("refresh expired media: %w", err)
	}
	if _, pathErr := url.ParseRequestURI(path); pathErr != nil || !strings.HasPrefix(path, "/") || strings.HasPrefix(path, "//") || strings.ContainsAny(path, `\#`) {
		return nil, "", errors.New("phone returned an invalid media path")
	}
	media.DirectPath, media.URL = path, ""
	data, err = download(ctx, media)
	return data, path, err
}

type mediaRefreshKey struct {
	chat, id string
	fromMe   bool
}

type mediaRefreshManager struct {
	normalizeChat func(types.JID) types.JID
	mu            sync.Mutex
	waiters       map[mediaRefreshKey]map[chan *events.MediaRetry]struct{}
}

func newMediaRefreshManager() *mediaRefreshManager {
	return &mediaRefreshManager{waiters: make(map[mediaRefreshKey]map[chan *events.MediaRetry]struct{})}
}

func (m *mediaRefreshManager) chatKey(chat types.JID) string {
	if m.normalizeChat != nil {
		chat = m.normalizeChat(chat)
	}
	return chat.ToNonAD().String()
}

func (m *mediaRefreshManager) handleEvent(raw any) {
	evt, ok := raw.(*events.MediaRetry)
	if !ok || evt == nil {
		return
	}
	key := mediaRefreshKey{m.chatKey(evt.ChatID), evt.MessageID, evt.FromMe}
	m.mu.Lock()
	defer m.mu.Unlock()
	for ch := range m.waiters[key] {
		select {
		case ch <- evt:
		default:
		}
	}
}

func (m *mediaRefreshManager) request(ctx context.Context, info *types.MessageInfo, mediaKey []byte, send func(context.Context, *types.MessageInfo, []byte) error) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	key := mediaRefreshKey{m.chatKey(info.Chat), info.ID, info.IsFromMe}
	ch := make(chan *events.MediaRetry, 1)
	m.mu.Lock()
	if m.waiters[key] == nil {
		m.waiters[key] = make(map[chan *events.MediaRetry]struct{})
	}
	m.waiters[key][ch] = struct{}{}
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		delete(m.waiters[key], ch)
		if len(m.waiters[key]) == 0 {
			delete(m.waiters, key)
		}
		m.mu.Unlock()
	}()
	if err := send(ctx, info, mediaKey); err != nil {
		return "", err
	}
	select {
	case <-ctx.Done():
		return "", fmt.Errorf("phone did not refresh attachment in time: %w", ctx.Err())
	case evt := <-ch:
		if (evt.Error == nil || evt.Ciphertext != nil) && len(evt.IV) != 12 {
			return "", errors.New("phone returned an invalid media retry notification")
		}
		notif, err := whatsmeow.DecryptMediaRetryNotification(evt, mediaKey)
		if err != nil {
			return "", err
		}
		if notif.GetResult() != waMmsRetry.MediaRetryNotification_SUCCESS {
			return "", fmt.Errorf("phone could not restore attachment: %s", notif.GetResult())
		}
		return notif.GetDirectPath(), nil
	}
}

var internalProtocolRe = regexp.MustCompile(`(?im)` +
	`(^WAKE_RESULT\s*:)` +
	`|(^SENT\s*:\s*(yes|no)\b)` +
	`|(^VERIFIED\s*:)` +
	`|(^OPEN_ITEMS\s*:)` +
	`|(^ARTIFACTS\s*:)` +
	`|(^OBJECTIVE\s*:)` +
	`|(^EVIDENCE\s*:)` +
	`|(whatsapp-business__)` +
	`|(whatsapp__send)` +
	`|(send_message\s*\()` +
	`|(quoted_message_id\s*=)`)

func internalProtocolReason(message string) string {
	m := internalProtocolRe.FindStringSubmatch(message)
	if m == nil {
		return ""
	}
	for _, g := range m[1:] {
		if g != "" {
			return g
		}
	}
	return strings.TrimSpace(m[0])
}

func analyzeOggOpus(data []byte) (duration uint32, waveform []byte, err error) {
	if len(data) < 4 || string(data[0:4]) != "OggS" {
		return 0, nil, errors.New("not a valid Ogg file (missing OggS signature)")
	}
	var lastGranule uint64
	var sampleRate uint32 = 48000
	var preSkip uint16
	foundOpusHead := false

	for i := 0; i < len(data); {
		if i+27 >= len(data) {
			break
		}
		if string(data[i:i+4]) != "OggS" {
			i++
			continue
		}
		granulePos := binary.LittleEndian.Uint64(data[i+6 : i+14])
		pageSeqNum := binary.LittleEndian.Uint32(data[i+18 : i+22])
		numSegments := int(data[i+26])
		if i+27+numSegments >= len(data) {
			break
		}
		segmentTable := data[i+27 : i+27+numSegments]
		pageSize := 27 + numSegments
		for _, segLen := range segmentTable {
			pageSize += int(segLen)
		}
		if !foundOpusHead && pageSeqNum <= 1 && i+pageSize <= len(data) {
			pageData := data[i : i+pageSize]
			if headPos := bytes.Index(pageData, []byte("OpusHead")); headPos >= 0 {
				headPos += 8
				if headPos+16 <= len(pageData) {
					preSkip = binary.LittleEndian.Uint16(pageData[headPos+10 : headPos+12])
					sampleRate = binary.LittleEndian.Uint32(pageData[headPos+12 : headPos+16])
					foundOpusHead = true
				}
			}
		}
		if granulePos != 0 {
			lastGranule = granulePos
		}
		i += pageSize
	}

	if sampleRate == 0 {
		sampleRate = 48000
	}
	if lastGranule > uint64(preSkip) {
		duration = uint32(math.Ceil(float64(lastGranule-uint64(preSkip)) / float64(sampleRate)))
	} else {
		duration = uint32(len(data) / 2000)
	}
	if duration < 1 {
		duration = 1
	} else if duration > 300 {
		duration = 300
	}
	return duration, placeholderWaveform(duration), nil
}

func placeholderWaveform(duration uint32) []byte {
	const waveformLength = 64
	waveform := make([]byte, waveformLength)
	rng := rand.New(rand.NewSource(int64(duration)))
	baseAmplitude := 35.0
	d := int(duration)
	if d > 120 {
		d = 120
	}
	frequencyFactor := float64(d) / 30.0
	for i := range waveform {
		pos := float64(i) / float64(waveformLength)
		val := baseAmplitude * math.Sin(pos*math.Pi*frequencyFactor*8)
		val += (baseAmplitude / 2) * math.Sin(pos*math.Pi*frequencyFactor*16)
		val += (rng.Float64() - 0.5) * 15
		fadeInOut := math.Sin(pos * math.Pi)
		val = val*(0.7+0.3*fadeInOut) + 50
		if val < 0 {
			val = 0
		} else if val > 100 {
			val = 100
		}
		waveform[i] = byte(val)
	}
	return waveform
}

func waMediaTypeFromCategory(mediaType string) (whatsmeow.MediaType, error) {
	switch mediaType {
	case "image", "sticker":
		return whatsmeow.MediaImage, nil
	case "video":
		return whatsmeow.MediaVideo, nil
	case "audio":
		return whatsmeow.MediaAudio, nil
	case "document":
		return whatsmeow.MediaDocument, nil
	default:
		return "", fmt.Errorf("unsupported media type: %s", mediaType)
	}
}

// writeWholeFile puts data at path only once all of it is on disk, so a stop or a full disk never
// leaves half a file that looks downloaded.
func writeWholeFile(path string, data []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".download-*") // owner only
	if err != nil {
		return err
	}
	defer os.Remove(f.Name()) // already gone once renamed
	_, err = f.Write(data)
	if err = errors.Join(err, f.Sync(), f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

// savedUnderSenderName finds a file saved under the name the sender gave it. Two messages can
// share that name, so it counts only when the bytes are this message's.
func savedUnderSenderName(chatDir, filename string, sha []byte) (string, string, bool) {
	name := outboundFileName(filename)
	if len(sha) == 0 || validateStorePathComponent("filename", name) != nil || !filepath.IsLocal(name) {
		return "", "", false
	}
	path := filepath.Join(chatDir, name)
	data, err := os.ReadFile(path)
	if err != nil {
		return "", "", false
	}
	sum := sha256.Sum256(data)
	return path, name, bytes.Equal(sum[:], sha)
}

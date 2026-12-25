package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"go.mau.fi/whatsmeow"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

const (
	defaultHistoryCount      = 50
	maxHistoryCount          = 500
	groupRequestTimeout      = 30 * time.Second
	maxGroupNameRunes        = 100
	maxGroupMembersPerReq    = 256
)

var bareGroupMemberRe = regexp.MustCompile(`^[0-9]{6,20}$`)

var groupParticipantActions = map[string]whatsmeow.ParticipantChange{
	"add":     whatsmeow.ParticipantChangeAdd,
	"remove":  whatsmeow.ParticipantChangeRemove,
	"promote": whatsmeow.ParticipantChangePromote,
	"demote":  whatsmeow.ParticipantChangeDemote,
}

func clampHistoryCount(n int) int {
	switch {
	case n <= 0:
		return defaultHistoryCount
	case n > maxHistoryCount:
		return maxHistoryCount
	default:
		return n
	}
}

func reactionTargets(sender, lid types.JID, clearing bool) []types.JID {
	sender = sender.ToNonAD()
	if sender.Server != types.DefaultUserServer || lid.IsEmpty() {
		return []types.JID{sender}
	}
	lid = lid.ToNonAD()
	if lid.Server != types.HiddenUserServer || lid.User == "" || lid.User == sender.User {
		return []types.JID{sender}
	}
	if !clearing {
		return []types.JID{lid}
	}
	return []types.JID{lid, sender}
}

func parseGroupJID(raw string) (types.JID, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return types.JID{}, fmt.Errorf("jid is required")
	}
	jid, err := types.ParseJID(raw)
	if err != nil {
		return types.JID{}, fmt.Errorf("invalid jid: %v", err)
	}
	if jid.Server != types.GroupServer || jid.User == "" {
		return types.JID{}, fmt.Errorf("%q is not a group JID (expected ...@g.us)", raw)
	}
	return jid, nil
}

func validateGroupName(raw string) (string, error) {
	name := strings.TrimSpace(raw)
	if name == "" {
		return "", fmt.Errorf("name is required")
	}
	if n := utf8.RuneCountInString(name); n > maxGroupNameRunes {
		return "", fmt.Errorf("name is %d characters; the limit is %d", n, maxGroupNameRunes)
	}
	return name, nil
}

func validateGroupMembers(raw []string, allowEmpty bool) ([]string, error) {
	if len(raw) == 0 && !allowEmpty {
		return nil, fmt.Errorf("participants are required")
	}
	if len(raw) > maxGroupMembersPerReq {
		return nil, fmt.Errorf("too many participants (%d); the limit is %d per request", len(raw), maxGroupMembersPerReq)
	}
	seen := make(map[string]bool, len(raw))
	members := make([]string, 0, len(raw))
	for _, entry := range raw {
		entry = strings.TrimSpace(entry)
		var canonical string
		switch {
		case bareGroupMemberRe.MatchString(entry):
			canonical = entry
		case strings.Contains(entry, "@"):
			jid, err := types.ParseJID(entry)
			if err != nil || jid.User == "" || (jid.Server != types.DefaultUserServer && jid.Server != types.HiddenUserServer) {
				return nil, fmt.Errorf("invalid participant %q: expected a phone number or a user JID", entry)
			}
			canonical = jid.ToNonAD().String()
		default:
			return nil, fmt.Errorf("invalid participant %q: expected digits with country code and no +, or a user JID", entry)
		}
		if !seen[canonical] {
			seen[canonical] = true
			members = append(members, canonical)
		}
	}
	return members, nil
}

func parseStoredSender(sender string) (types.JID, error) {
	if !strings.Contains(sender, "@") {
		sender += "@" + types.DefaultUserServer
	}
	return types.ParseJID(sender)
}

func parseAnyTime(raw string) time.Time {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}
	}
	for _, layout := range []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02 15:04:05 -0700 MST",
		"2006-01-02 15:04:05.999999999 -0700 MST",
		"2006-01-02 15:04:05.999999999-07:00",
		"2006-01-02T15:04:05.999999999-07:00",
	} {
		if t, err := time.Parse(layout, raw); err == nil {
			return t
		}
	}
	return time.Time{}
}

func resolveRecipientJID(client *whatsmeow.Client, recipient string) (types.JID, error) {
	var recipientJID types.JID
	var err error
	if strings.Contains(recipient, "@") {
		recipientJID, err = types.ParseJID(recipient)
		if err != nil {
			return types.JID{}, fmt.Errorf("error parsing JID: %v", err)
		}
	} else {
		recipientJID = types.JID{User: recipient, Server: types.DefaultUserServer}
	}
	if recipientJID.Server == types.DefaultUserServer && client != nil && client.Store != nil && client.Store.LIDs != nil {
		ctx := context.Background()
		if lid, lidErr := client.Store.LIDs.GetLIDForPN(ctx, recipientJID); lidErr == nil && !lid.IsEmpty() {
			return lid, nil
		}
		if client.IsConnected() {
			if info, infoErr := client.GetUserInfo(ctx, []types.JID{recipientJID}); infoErr == nil {
				if userInfo, ok := info[recipientJID]; ok && !userInfo.LID.IsEmpty() {
					return userInfo.LID, nil
				}
			}
		}
	}
	return recipientJID, nil
}

func resolveUserJID(client *whatsmeow.Client, j, alt types.JID) types.JID {
	j = j.ToNonAD()
	if j.Server != types.HiddenUserServer {
		return j
	}
	if !alt.IsEmpty() && alt.Server == types.DefaultUserServer {
		return alt.ToNonAD()
	}
	if client != nil && client.Store != nil && client.Store.LIDs != nil {
		if pn, err := client.Store.LIDs.GetPNForLID(context.Background(), j); err == nil && !pn.IsEmpty() {
			return pn.ToNonAD()
		}
	}
	return j
}

func resolveLIDChat(client *whatsmeow.Client, chat, senderAlt, recipientAlt types.JID, isFromMe bool) types.JID {
	chat = chat.ToNonAD()
	if chat.Server != types.HiddenUserServer {
		return chat
	}
	alt := senderAlt
	if isFromMe {
		alt = recipientAlt
	}
	return resolveUserJID(client, chat, alt)
}

func resolveMentionJIDs(client *whatsmeow.Client, mentions []string) []string {
	var resolved []string
	for _, mention := range mentions {
		var jid types.JID
		if strings.Contains(mention, "@") {
			parsed, err := types.ParseJID(mention)
			if err != nil {
				continue
			}
			jid = parsed
		} else {
			jid = types.JID{User: mention, Server: types.DefaultUserServer}
		}
		resolved = append(resolved, jid.String())
		if jid.Server == types.DefaultUserServer && client != nil && client.Store != nil && client.Store.LIDs != nil {
			if lid, err := client.Store.LIDs.GetLIDForPN(context.Background(), jid); err == nil && !lid.IsEmpty() {
				resolved = append(resolved, lid.String())
			}
		}
	}
	return resolved
}

func unwrapMessageContent(msg *waProto.Message) *waProto.Message {
	if msg == nil {
		return nil
	}
	return (&events.Message{RawMessage: msg}).UnwrapRaw().Message
}

func extractTextContent(msg *waProto.Message) string {
	msg = unwrapMessageContent(msg)
	if msg == nil {
		return ""
	}
	if text := msg.GetConversation(); text != "" {
		return text
	}
	if extendedText := msg.GetExtendedTextMessage(); extendedText != nil {
		return extendedText.GetText()
	}
	if img := msg.GetImageMessage(); img != nil {
		return img.GetCaption()
	}
	if vid := msg.GetVideoMessage(); vid != nil {
		return vid.GetCaption()
	}
	if doc := msg.GetDocumentMessage(); doc != nil {
		return doc.GetCaption()
	}
	if contact := msg.GetContactMessage(); contact != nil {
		if body := formatContactContent(contact.GetDisplayName(), contact.GetVcard()); body != "" {
			return "📇 " + body
		}
	}
	if contacts := msg.GetContactsArrayMessage(); contacts != nil {
		var names []string
		for _, c := range contacts.GetContacts() {
			if body := formatContactContent(c.GetDisplayName(), c.GetVcard()); body != "" {
				names = append(names, body)
			}
		}
		if len(names) > 0 {
			return fmt.Sprintf("📇 %d contacts shared: %s", len(names), strings.Join(names, "; "))
		}
	}
	if tpl := msg.GetTemplateMessage(); tpl != nil && tpl.GetHydratedTemplate() != nil {
		if t := tpl.GetHydratedTemplate().GetHydratedContentText(); t != "" {
			return t
		}
	}
	if btn := msg.GetButtonsMessage(); btn != nil {
		if t := btn.GetContentText(); t != "" {
			return t
		}
		if t := btn.GetText(); t != "" {
			return t
		}
	}
	if ia := msg.GetInteractiveMessage(); ia != nil && ia.GetBody() != nil {
		if t := ia.GetBody().GetText(); t != "" {
			return t
		}
	}
	if lst := msg.GetListMessage(); lst != nil {
		if t := lst.GetDescription(); t != "" {
			return t
		}
	}
	if br := msg.GetButtonsResponseMessage(); br != nil {
		if t := br.GetSelectedDisplayText(); t != "" {
			return t
		}
	}
	if tbr := msg.GetTemplateButtonReplyMessage(); tbr != nil {
		if t := tbr.GetSelectedDisplayText(); t != "" {
			return t
		}
	}
	return ""
}

// formatContactContent is a shared card as searchable text: the name and every phone number. The
// card is the only copy there is. "" when it has neither.
func formatContactContent(displayName, vcard string) string {
	phones := extractVCardPhones(vcard)
	if len(phones) > 0 {
		return fmt.Sprintf("%s (%s)", displayName, strings.Join(phones, ", "))
	}
	return displayName
}

// extractVCardPhones returns every TEL value. iPhone cards group properties ("item1.TEL"), long
// lines are folded, and some values are "tel:+44..." URIs.
func extractVCardPhones(vcard string) []string {
	var phones []string
	vcard = strings.NewReplacer("\r\n ", "", "\r\n\t", "", "\n ", "", "\n\t", "").Replace(vcard)
	for _, line := range strings.Split(vcard, "\n") {
		line = strings.TrimSpace(line)
		prop := line
		if i := strings.IndexAny(prop, ";:"); i != -1 {
			prop = prop[:i]
		}
		prop = prop[strings.LastIndex(prop, ".")+1:]
		if i := strings.LastIndex(line, ":"); i != -1 && strings.EqualFold(prop, "TEL") {
			if phone := strings.TrimSpace(line[i+1:]); phone != "" {
				phones = append(phones, phone)
			}
		}
	}
	return phones
}

func extractQuotedMessageInfo(msg *waProto.Message) (quotedMessageID, quotedSender, quotedContent string) {
	msg = unwrapMessageContent(msg)
	if msg == nil {
		return "", "", ""
	}
	var ctx *waProto.ContextInfo
	switch {
	case msg.GetExtendedTextMessage() != nil:
		ctx = msg.GetExtendedTextMessage().GetContextInfo()
	case msg.GetImageMessage() != nil:
		ctx = msg.GetImageMessage().GetContextInfo()
	case msg.GetVideoMessage() != nil:
		ctx = msg.GetVideoMessage().GetContextInfo()
	case msg.GetDocumentMessage() != nil:
		ctx = msg.GetDocumentMessage().GetContextInfo()
	case msg.GetAudioMessage() != nil:
		ctx = msg.GetAudioMessage().GetContextInfo()
	case msg.GetContactMessage() != nil:
		ctx = msg.GetContactMessage().GetContextInfo()
	case msg.GetContactsArrayMessage() != nil:
		ctx = msg.GetContactsArrayMessage().GetContextInfo()
	case msg.GetStickerMessage() != nil:
		ctx = msg.GetStickerMessage().GetContextInfo()
	}
	if ctx == nil || ctx.GetStanzaID() == "" {
		return "", "", ""
	}
	quotedContent = extractTextContent(ctx.GetQuotedMessage())
	return ctx.GetStanzaID(), ctx.GetParticipant(), quotedContent
}

func extractMentionedJIDs(msg *waProto.Message) []string {
	msg = unwrapMessageContent(msg)
	if msg == nil {
		return nil
	}
	var ctx *waProto.ContextInfo
	switch {
	case msg.GetExtendedTextMessage() != nil:
		ctx = msg.GetExtendedTextMessage().GetContextInfo()
	case msg.GetImageMessage() != nil:
		ctx = msg.GetImageMessage().GetContextInfo()
	case msg.GetVideoMessage() != nil:
		ctx = msg.GetVideoMessage().GetContextInfo()
	case msg.GetDocumentMessage() != nil:
		ctx = msg.GetDocumentMessage().GetContextInfo()
	case msg.GetAudioMessage() != nil:
		ctx = msg.GetAudioMessage().GetContextInfo()
	case msg.GetContactMessage() != nil:
		ctx = msg.GetContactMessage().GetContextInfo()
	case msg.GetContactsArrayMessage() != nil:
		ctx = msg.GetContactsArrayMessage().GetContextInfo()
	}
	if ctx == nil {
		return nil
	}
	return ctx.GetMentionedJID()
}

func applyEphemeral(msg *waProto.Message, expiration uint32, settingTimestamp int64) {
	if msg == nil || expiration == 0 {
		return
	}
	mode := &waProto.DisappearingMode{
		Initiator: waProto.DisappearingMode_CHANGED_IN_CHAT.Enum(),
	}
	merge := func(existing *waProto.ContextInfo) *waProto.ContextInfo {
		if existing == nil {
			existing = &waProto.ContextInfo{}
		}
		existing.Expiration = proto.Uint32(expiration)
		existing.EphemeralSettingTimestamp = proto.Int64(settingTimestamp)
		existing.DisappearingMode = mode
		return existing
	}
	switch {
	case msg.ExtendedTextMessage != nil:
		msg.ExtendedTextMessage.ContextInfo = merge(msg.ExtendedTextMessage.ContextInfo)
	case msg.ImageMessage != nil:
		msg.ImageMessage.ContextInfo = merge(msg.ImageMessage.ContextInfo)
	case msg.VideoMessage != nil:
		msg.VideoMessage.ContextInfo = merge(msg.VideoMessage.ContextInfo)
	case msg.DocumentMessage != nil:
		msg.DocumentMessage.ContextInfo = merge(msg.DocumentMessage.ContextInfo)
	case msg.AudioMessage != nil:
		msg.AudioMessage.ContextInfo = merge(msg.AudioMessage.ContextInfo)
	case msg.Conversation != nil:
		text := *msg.Conversation
		msg.Conversation = nil
		msg.ExtendedTextMessage = &waProto.ExtendedTextMessage{
			Text:        proto.String(text),
			ContextInfo: merge(nil),
		}
	}
}

// Action request structs.

type sendPayload struct {
	Recipient                 string   `json:"recipient"`
	Message                   string   `json:"message"`
	MediaPath                 string   `json:"media_path"`
	MediaRoots                []string `json:"media_roots"`
	QuotedMessageID           string   `json:"quoted_message_id"`
	QuotedSenderJID           string   `json:"quoted_sender_jid"`
	QuotedContent             string   `json:"quoted_content"`
	Mentions                  []string `json:"mentions"`
	EphemeralExpiration       uint32   `json:"ephemeral_expiration"`
	EphemeralSettingTimestamp int64    `json:"ephemeral_setting_timestamp"`
}

func (e *Engine) handleSend(payload string) string {
	var req sendPayload
	if err := json.Unmarshal([]byte(payload), &req); err != nil {
		return marshalJSON(map[string]any{"success": false, "message": "invalid send payload: " + err.Error()})
	}
	if req.Recipient == "" {
		return marshalJSON(map[string]any{"success": false, "message": "recipient is required"})
	}
	if req.Message == "" && req.MediaPath == "" {
		return marshalJSON(map[string]any{"success": false, "message": "message or media_path is required"})
	}
	if req.Message != "" && internalProtocolReason(req.Message) != "" {
		return marshalJSON(map[string]any{"success": false, "message": "outbound blocked: internal protocol", "blocked": true})
	}

	roots := e.mediaRoots
	if len(req.MediaRoots) > 0 {
		resolved, err := resolveMediaRoots(req.MediaRoots)
		if err != nil {
			return marshalJSON(map[string]any{"success": false, "message": err.Error()})
		}
		roots = resolved
	}
	resolvedMediaPath := ""
	if req.MediaPath != "" {
		var err error
		resolvedMediaPath, err = validateMediaPath(req.MediaPath, roots)
		if err != nil {
			return marshalJSON(map[string]any{"success": false, "message": err.Error(), "blocked": true})
		}
	}

	client := e.client()
	if client == nil || !client.IsConnected() {
		return marshalJSON(map[string]any{"success": false, "message": "Not connected to WhatsApp"})
	}

	storageJID := types.JID{User: req.Recipient, Server: types.DefaultUserServer}
	if strings.Contains(req.Recipient, "@") {
		parsed, err := types.ParseJID(req.Recipient)
		if err != nil {
			return marshalJSON(map[string]any{"success": false, "message": "Error parsing JID: " + err.Error()})
		}
		storageJID = parsed
	}
	recipientJID, err := resolveRecipientJID(client, req.Recipient)
	if err != nil {
		return marshalJSON(map[string]any{"success": false, "message": err.Error()})
	}

	mentionedJIDs := resolveMentionJIDs(client, req.Mentions)
	msg := &waProto.Message{}
	var upload whatsmeow.UploadResponse
	var outMediaType, outFilename string

	if resolvedMediaPath != "" {
		mediaData, err := os.ReadFile(resolvedMediaPath)
		if err != nil {
			return marshalJSON(map[string]any{"success": false, "message": "Error reading media file: " + err.Error()})
		}
		mediaType, mimeType, category := classifyMediaPath(resolvedMediaPath)
		outMediaType = category
		outFilename = outboundFileName(resolvedMediaPath)
		upload, err = client.Upload(context.Background(), mediaData, mediaType)
		if err != nil {
			return marshalJSON(map[string]any{"success": false, "message": "Error uploading media: " + err.Error()})
		}
		switch mediaType {
		case whatsmeow.MediaImage:
			msg.ImageMessage = &waProto.ImageMessage{
				Caption: proto.String(req.Message), Mimetype: proto.String(mimeType),
				URL: &upload.URL, DirectPath: &upload.DirectPath,
				MediaKey: upload.MediaKey, FileEncSHA256: upload.FileEncSHA256,
				FileSHA256: upload.FileSHA256, FileLength: &upload.FileLength,
			}
		case whatsmeow.MediaAudio:
			var seconds uint32 = 30
			var waveform []byte
			if strings.Contains(mimeType, "ogg") {
				s, wf, err := analyzeOggOpus(mediaData)
				if err != nil {
					return marshalJSON(map[string]any{"success": false, "message": "Failed to analyze Ogg Opus file: " + err.Error()})
				}
				seconds, waveform = s, wf
			}
			msg.AudioMessage = &waProto.AudioMessage{
				Mimetype: proto.String(mimeType),
				URL: &upload.URL, DirectPath: &upload.DirectPath,
				MediaKey: upload.MediaKey, FileEncSHA256: upload.FileEncSHA256,
				FileSHA256: upload.FileSHA256, FileLength: &upload.FileLength,
				Seconds: proto.Uint32(seconds), PTT: proto.Bool(true), Waveform: waveform,
			}
		case whatsmeow.MediaVideo:
			msg.VideoMessage = &waProto.VideoMessage{
				Caption: proto.String(req.Message), Mimetype: proto.String(mimeType),
				URL: &upload.URL, DirectPath: &upload.DirectPath,
				MediaKey: upload.MediaKey, FileEncSHA256: upload.FileEncSHA256,
				FileSHA256: upload.FileSHA256, FileLength: &upload.FileLength,
			}
		default:
			msg.DocumentMessage = &waProto.DocumentMessage{
				Title: proto.String(outFilename), FileName: proto.String(outFilename),
				Caption: proto.String(req.Message), Mimetype: proto.String(mimeType),
				URL: &upload.URL, DirectPath: &upload.DirectPath,
				MediaKey: upload.MediaKey, FileEncSHA256: upload.FileEncSHA256,
				FileSHA256: upload.FileSHA256, FileLength: &upload.FileLength,
			}
		}
		if len(mentionedJIDs) > 0 || req.QuotedMessageID != "" {
			ctx := &waProto.ContextInfo{MentionedJID: mentionedJIDs}
			if req.QuotedMessageID != "" {
				ctx.StanzaID = proto.String(req.QuotedMessageID)
				ctx.Participant = proto.String(req.QuotedSenderJID)
				ctx.QuotedMessage = &waProto.Message{Conversation: proto.String(req.QuotedContent)}
			}
			switch {
			case msg.ImageMessage != nil:
				msg.ImageMessage.ContextInfo = ctx
			case msg.VideoMessage != nil:
				msg.VideoMessage.ContextInfo = ctx
			case msg.DocumentMessage != nil:
				msg.DocumentMessage.ContextInfo = ctx
			case msg.AudioMessage != nil:
				msg.AudioMessage.ContextInfo = ctx
			}
		}
	} else if req.QuotedMessageID != "" || len(mentionedJIDs) > 0 {
		ctx := &waProto.ContextInfo{MentionedJID: mentionedJIDs}
		if req.QuotedMessageID != "" {
			ctx.StanzaID = proto.String(req.QuotedMessageID)
			ctx.Participant = proto.String(req.QuotedSenderJID)
			ctx.QuotedMessage = &waProto.Message{Conversation: proto.String(req.QuotedContent)}
		}
		msg.ExtendedTextMessage = &waProto.ExtendedTextMessage{
			Text:        proto.String(req.Message),
			ContextInfo: ctx,
		}
	} else {
		msg.Conversation = proto.String(req.Message)
	}

	if req.EphemeralExpiration > 0 {
		applyEphemeral(msg, req.EphemeralExpiration, req.EphemeralSettingTimestamp)
	}

	resp, err := e.sendMessage(client, recipientJID, msg)
	if err != nil {
		return marshalJSON(map[string]any{"success": false, "message": sendFailureMessage(err)})
	}
	ts := resp.Timestamp
	if ts.IsZero() {
		ts = time.Now().UTC()
	}
	senderUser := ""
	if client.Store != nil && client.Store.ID != nil {
		senderUser = client.Store.ID.User
	}
	chatJID := resolveUserJID(client, storageJID, types.EmptyJID).String()
	out := map[string]any{
		"success":   true,
		"message":   fmt.Sprintf("Message sent to %s", req.Recipient),
		"id":        resp.ID,
		"chat_jid":  chatJID,
		"sender":    senderUser,
		"timestamp": ts.UTC().Format(time.RFC3339),
	}
	if outMediaType != "" {
		out["media_type"] = outMediaType
		out["filename"] = outFilename
		out["url"] = upload.URL
		out["media_key"] = upload.MediaKey
		out["file_sha256"] = upload.FileSHA256
		out["file_enc_sha256"] = upload.FileEncSHA256
		out["file_length"] = upload.FileLength
	}
	return marshalJSON(out)
}

func (e *Engine) handleMarkRead(payload string) string {
	var req struct {
		MessageIDs []string `json:"message_ids"`
		ChatJID    string   `json:"chat_jid"`
		SenderJID  string   `json:"sender_jid"`
		Timestamp  string   `json:"timestamp"`
	}
	if err := json.Unmarshal([]byte(payload), &req); err != nil {
		return marshalJSON(map[string]any{"success": false, "message": "invalid mark_read payload: " + err.Error()})
	}
	if req.ChatJID == "" || len(req.MessageIDs) == 0 {
		return marshalJSON(map[string]any{"success": false, "message": "chat_jid and message_ids are required"})
	}
	ids := make([]types.MessageID, len(req.MessageIDs))
	for i, id := range req.MessageIDs {
		if strings.TrimSpace(id) == "" {
			return marshalJSON(map[string]any{"success": false, "message": "message_ids must not contain empty values"})
		}
		ids[i] = types.MessageID(id)
	}
	chatJID, err := types.ParseJID(req.ChatJID)
	if err != nil || chatJID.User == "" || chatJID.Server == "" {
		return marshalJSON(map[string]any{"success": false, "message": "invalid chat_jid"})
	}
	senderJID := types.EmptyJID
	if req.SenderJID != "" {
		if strings.Contains(req.SenderJID, "@") {
			senderJID, err = types.ParseJID(req.SenderJID)
		} else {
			senderJID = types.NewJID(strings.TrimSpace(req.SenderJID), types.DefaultUserServer)
		}
		if err != nil || senderJID.User == "" || senderJID.Server == "" {
			return marshalJSON(map[string]any{"success": false, "message": "invalid sender_jid"})
		}
	} else if chatJID.Server == types.GroupServer {
		return marshalJSON(map[string]any{"success": false, "message": "sender_jid is required for group read receipts"})
	}
	readAt := time.Now().UTC()
	if req.Timestamp != "" {
		readAt, err = time.Parse(time.RFC3339, req.Timestamp)
		if err != nil {
			return marshalJSON(map[string]any{"success": false, "message": "timestamp must be RFC 3339"})
		}
	}
	client := e.client()
	if client == nil || !client.IsConnected() {
		return marshalJSON(map[string]any{"success": false, "message": "WhatsApp client is not connected"})
	}
	if resolved, err := resolveRecipientJID(client, req.ChatJID); err == nil && !resolved.IsEmpty() {
		chatJID = resolved
	}
	if req.SenderJID != "" {
		if resolved, err := resolveRecipientJID(client, req.SenderJID); err == nil && !resolved.IsEmpty() {
			senderJID = resolved
		}
	}
	if err := client.MarkRead(context.Background(), ids, readAt, chatJID, senderJID); err != nil {
		return marshalJSON(map[string]any{"success": false, "message": err.Error()})
	}
	return marshalJSON(map[string]any{"success": true, "message": "Messages marked as read"})
}

func (e *Engine) handleReact(payload string) string {
	var req struct {
		Recipient string  `json:"recipient"`
		MessageID string  `json:"message_id"`
		FromMe    bool    `json:"from_me"`
		SenderJID string  `json:"sender_jid"`
		Emoji     *string `json:"emoji"`
	}
	if err := json.Unmarshal([]byte(payload), &req); err != nil || req.Recipient == "" || req.MessageID == "" || req.Emoji == nil {
		return marshalJSON(map[string]any{"error": "recipient, message_id, and emoji are required"})
	}
	chatJID, err := types.ParseJID(req.Recipient)
	if err != nil {
		return marshalJSON(map[string]any{"error": "Invalid recipient JID: " + err.Error()})
	}
	client := e.client()
	if client == nil || !client.IsConnected() {
		return marshalJSON(map[string]any{"error": "Not connected to WhatsApp"})
	}
	var senderJID types.JID
	switch {
	case req.FromMe:
		if client.Store == nil || client.Store.ID == nil {
			return marshalJSON(map[string]any{"error": "Not logged in"})
		}
		senderJID = *client.Store.ID
	case req.SenderJID != "":
		if senderJID, err = types.ParseJID(req.SenderJID); err != nil || senderJID.User == "" || senderJID.Server == "" {
			return marshalJSON(map[string]any{"error": "Invalid sender_jid"})
		}
	default:
		if chatJID.Server == types.GroupServer {
			return marshalJSON(map[string]any{"error": "sender_jid is required for group reactions when from_me is false"})
		}
		senderJID = chatJID
	}
	targets := []types.JID{senderJID}
	if client.Store != nil && client.Store.LIDs != nil {
		if lid, err := client.Store.LIDs.GetLIDForPN(context.Background(), senderJID); err == nil {
			targets = reactionTargets(senderJID, lid, *req.Emoji == "")
		}
	}
	var lastErr error
	sent := 0
	for _, participant := range targets {
		msg := client.BuildReaction(chatJID, participant, req.MessageID, *req.Emoji)
		if _, err := e.sendMessage(client, chatJID, msg); err != nil {
			lastErr = err
			continue
		}
		sent++
	}
	if sent == 0 {
		msg := "react failed"
		if lastErr != nil {
			msg = lastErr.Error()
		}
		return marshalJSON(map[string]any{"error": msg})
	}
	return marshalJSON(map[string]any{"ok": true})
}

func (e *Engine) handleDownload(payload string) string {
	var req struct {
		MessageID     string `json:"message_id"`
		ChatJID       string `json:"chat_jid"`
		MediaType     string `json:"media_type"`
		URL           string `json:"url"`
		MediaKey      []byte `json:"media_key"`
		FileSHA256    []byte `json:"file_sha256"`
		FileEncSHA256 []byte `json:"file_enc_sha256"`
		FileLength    uint64 `json:"file_length"`
		Filename      string `json:"filename"`
		Timestamp     string `json:"timestamp"`
		Sender        string `json:"sender"`
		IsFromMe      bool   `json:"is_from_me"`
	}
	if err := json.Unmarshal([]byte(payload), &req); err != nil {
		return marshalJSON(map[string]any{"success": false, "message": "invalid download payload: " + err.Error()})
	}
	if req.MessageID == "" || req.ChatJID == "" || req.MediaType == "" {
		return marshalJSON(map[string]any{"success": false, "message": "message_id, chat_jid, and media_type are required"})
	}
	ts := parseAnyTime(req.Timestamp)
	chatDir, localPath, filename, err := mediaDownloadStorePaths(e.cfg.StoreDir, req.ChatJID, req.MediaType, req.MessageID, ts)
	if err != nil {
		return marshalJSON(map[string]any{"success": false, "message": err.Error()})
	}
	if err := os.MkdirAll(chatDir, 0o700); err != nil {
		return marshalJSON(map[string]any{"success": false, "message": "failed to create chat directory: " + err.Error()})
	}
	_, statErr := os.Stat(localPath)
	if statErr != nil {
		if path, name, ok := savedUnderSenderName(chatDir, req.Filename, req.FileSHA256); ok {
			localPath, filename, statErr = path, name, nil
		}
	}
	if statErr == nil {
		return marshalJSON(map[string]any{
			"success":    true,
			"message":    "Media already downloaded",
			"media_type": req.MediaType,
			"filename":   filename,
			"path":       localPath,
		})
	}
	if !hasCompleteMediaInfo(req.URL, req.MediaKey, req.FileSHA256, req.FileEncSHA256, req.FileLength) {
		return marshalJSON(map[string]any{"success": false, "message": "incomplete media information for download"})
	}
	waType, err := waMediaTypeFromCategory(req.MediaType)
	if err != nil {
		return marshalJSON(map[string]any{"success": false, "message": err.Error()})
	}
	client := e.client()
	if client == nil || !client.IsConnected() {
		return marshalJSON(map[string]any{"success": false, "message": "Not connected to WhatsApp"})
	}
	downloader := &MediaDownloader{
		URL:           req.URL,
		DirectPath:    extractDirectPathFromURL(req.URL),
		MediaKey:      req.MediaKey,
		FileLength:    req.FileLength,
		FileSHA256:    req.FileSHA256,
		FileEncSHA256: req.FileEncSHA256,
		MediaType:     waType,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Second)
	defer cancel()
	data, refreshedURL, err := downloadWithRefresh(ctx, downloader,
		func(ctx context.Context, m *MediaDownloader) ([]byte, error) {
			return client.Download(ctx, m)
		},
		func(ctx context.Context) (string, error) {
			chat, err := types.ParseJID(req.ChatJID)
			if err != nil {
				return "", err
			}
			participant := types.EmptyJID
			if req.Sender != "" {
				participant, err = parseStoredSender(req.Sender)
				if err != nil {
					return "", err
				}
			}
			info := &types.MessageInfo{
				MessageSource: types.MessageSource{
					Chat:     chat,
					Sender:   participant,
					IsFromMe: req.IsFromMe,
					IsGroup:  chat.Server == types.GroupServer,
				},
				ID:        req.MessageID,
				Timestamp: ts,
			}
			return e.mediaRefresh.request(ctx, info, req.MediaKey, client.SendMediaRetryReceipt)
		},
	)
	if err != nil {
		// A renewed link is kept even when the download then fails, as the old bridge did.
		return marshalJSON(map[string]any{"success": false, "message": "failed to download media: " + err.Error(), "refreshed_url": refreshedURL})
	}
	if err := os.WriteFile(localPath, data, 0o600); err != nil {
		return marshalJSON(map[string]any{"success": false, "message": "failed to save media file: " + err.Error()})
	}
	out := map[string]any{
		"success":    true,
		"message":    "Media downloaded",
		"media_type": req.MediaType,
		"filename":   filename,
		"path":       localPath,
	}
	if refreshedURL != "" {
		out["refreshed_url"] = refreshedURL
	}
	return marshalJSON(out)
}

func (e *Engine) handleTyping(payload string) string {
	var req struct {
		Recipient string `json:"recipient"`
		IsTyping  bool   `json:"is_typing"`
	}
	if err := json.Unmarshal([]byte(payload), &req); err != nil || req.Recipient == "" {
		return marshalJSON(map[string]any{"success": false, "message": "recipient is required"})
	}
	var jid types.JID
	var err error
	if strings.Contains(req.Recipient, "@") {
		jid, err = types.ParseJID(req.Recipient)
		if err != nil {
			return marshalJSON(map[string]any{"success": false, "message": "Error parsing JID: " + err.Error()})
		}
	} else {
		jid = types.JID{User: req.Recipient, Server: types.DefaultUserServer}
	}
	client := e.client()
	if client == nil || !client.IsConnected() {
		return marshalJSON(map[string]any{"success": false, "message": "Not connected to WhatsApp"})
	}
	state := types.ChatPresencePaused
	if req.IsTyping {
		state = types.ChatPresenceComposing
	}
	if err := client.SendChatPresence(context.Background(), jid, state, types.ChatPresenceMediaText); err != nil {
		return marshalJSON(map[string]any{"success": false, "message": "Failed to send typing indicator: " + err.Error()})
	}
	return marshalJSON(map[string]any{"success": true, "message": fmt.Sprintf("Typing indicator set to %v", req.IsTyping)})
}

func (e *Engine) handleHistory(payload string) string {
	var req struct {
		ChatJID         string `json:"chat_jid"`
		OldestMsgID     string `json:"oldest_msg_id"`
		OldestFromMe    bool   `json:"oldest_from_me"`
		OldestTimestamp string `json:"oldest_timestamp"`
		Count           int    `json:"count"`
	}
	if err := json.Unmarshal([]byte(payload), &req); err != nil {
		return marshalJSON(map[string]any{"success": false, "message": "invalid history payload: " + err.Error()})
	}
	if req.ChatJID == "" || req.OldestMsgID == "" {
		return marshalJSON(map[string]any{"success": false, "message": "chat_jid and oldest_msg_id are required"})
	}
	ts := parseAnyTime(req.OldestTimestamp)
	if ts.IsZero() {
		return marshalJSON(map[string]any{"success": false, "message": "oldest_timestamp must be a valid timestamp"})
	}
	client := e.client()
	if client == nil || !client.IsConnected() {
		return marshalJSON(map[string]any{"success": false, "message": "Not connected to WhatsApp"})
	}
	if client.Store == nil || client.Store.ID == nil {
		return marshalJSON(map[string]any{"success": false, "message": "Client is not paired"})
	}
	chatJID, err := types.ParseJID(req.ChatJID)
	if err != nil {
		return marshalJSON(map[string]any{"success": false, "message": "Invalid chat_jid: " + err.Error()})
	}
	count := clampHistoryCount(req.Count)
	info := types.MessageInfo{
		MessageSource: types.MessageSource{Chat: chatJID, IsFromMe: req.OldestFromMe},
		ID:            req.OldestMsgID,
		Timestamp:     ts,
	}
	msg := client.BuildHistorySyncRequest(&info, count)
	if msg == nil {
		return marshalJSON(map[string]any{"success": false, "message": "Failed to build history sync request"})
	}
	if _, err := e.boundedSend(func(ctx context.Context) (whatsmeow.SendResponse, error) {
		return client.SendPeerMessage(ctx, msg)
	}); err != nil {
		return marshalJSON(map[string]any{"success": false, "message": "Failed to send history request: " + err.Error()})
	}
	return marshalJSON(map[string]any{
		"success": true,
		"message": fmt.Sprintf("Requested up to %d messages older than %s for %s.", count, ts.UTC().Format(time.RFC3339), req.ChatJID),
	})
}

func (e *Engine) handleEdit(payload string) string {
	var req struct {
		ChatJID   string `json:"chat_jid"`
		MessageID string `json:"message_id"`
		Text      string `json:"text"`
	}
	if err := json.Unmarshal([]byte(payload), &req); err != nil || req.ChatJID == "" || req.MessageID == "" || strings.TrimSpace(req.Text) == "" {
		return marshalJSON(map[string]any{"error": "chat_jid, message_id, and text are required"})
	}
	if internalProtocolReason(req.Text) != "" {
		return marshalJSON(map[string]any{"error": "outbound blocked: internal protocol"})
	}
	chatJID, err := types.ParseJID(req.ChatJID)
	if err != nil {
		return marshalJSON(map[string]any{"error": "Invalid chat_jid: " + err.Error()})
	}
	chatJID = chatJID.ToNonAD()
	client := e.client()
	if client == nil || !client.IsConnected() {
		return marshalJSON(map[string]any{"error": "Not connected to WhatsApp"})
	}
	target := chatJID
	if chatJID.Server == types.DefaultUserServer {
		if resolved, err := resolveRecipientJID(client, chatJID.String()); err == nil {
			target = resolved
		}
	}
	msg := client.BuildEdit(target, req.MessageID, &waProto.Message{Conversation: proto.String(req.Text)})
	resp, err := e.sendMessage(client, target, msg)
	if err != nil {
		return marshalJSON(map[string]any{"error": err.Error()})
	}
	ts := resp.Timestamp
	if ts.IsZero() {
		ts = time.Now().UTC()
	}
	return marshalJSON(map[string]any{"ok": true, "timestamp": ts.UTC().Format(time.RFC3339)})
}

func (e *Engine) handleRevoke(payload string) string {
	var req struct {
		ChatJID   string `json:"chat_jid"`
		MessageID string `json:"message_id"`
	}
	if err := json.Unmarshal([]byte(payload), &req); err != nil || req.ChatJID == "" || req.MessageID == "" {
		return marshalJSON(map[string]any{"error": "chat_jid and message_id are required"})
	}
	chatJID, err := types.ParseJID(req.ChatJID)
	if err != nil {
		return marshalJSON(map[string]any{"error": "Invalid chat_jid: " + err.Error()})
	}
	chatJID = chatJID.ToNonAD()
	client := e.client()
	if client == nil || !client.IsConnected() {
		return marshalJSON(map[string]any{"error": "Not connected to WhatsApp"})
	}
	target := chatJID
	if chatJID.Server == types.DefaultUserServer {
		if resolved, err := resolveRecipientJID(client, chatJID.String()); err == nil {
			target = resolved
		}
	}
	msg := client.BuildRevoke(target, types.EmptyJID, req.MessageID)
	resp, err := e.sendMessage(client, target, msg)
	if err != nil {
		return marshalJSON(map[string]any{"error": err.Error()})
	}
	ts := resp.Timestamp
	if ts.IsZero() {
		ts = time.Now().UTC()
	}
	return marshalJSON(map[string]any{"ok": true, "timestamp": ts.UTC().Format(time.RFC3339)})
}

func (e *Engine) handleGroupProfile(payload string) string {
	var req struct {
		ChatJID   string `json:"chat_jid"`
		SenderJID string `json:"sender_jid"`
	}
	if err := json.Unmarshal([]byte(payload), &req); err != nil || req.ChatJID == "" {
		return marshalJSON(map[string]any{"error": "chat_jid is required"})
	}
	group, err := parseGroupJID(req.ChatJID)
	if err != nil {
		return marshalJSON(map[string]any{"error": err.Error()})
	}
	client := e.client()
	if client == nil || !client.IsConnected() {
		return marshalJSON(map[string]any{"error": "Not connected to WhatsApp"})
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	target := group
	var params *whatsmeow.GetProfilePictureParams
	if req.SenderJID != "" {
		member, err := parseStoredSender(req.SenderJID)
		if err != nil || (member.Server != types.DefaultUserServer && member.Server != types.HiddenUserServer) {
			return marshalJSON(map[string]any{"error": "invalid sender_jid"})
		}
		info, err := client.GetGroupInfo(ctx, group)
		if err != nil || info == nil {
			return marshalJSON(map[string]any{"error": "Group unavailable"})
		}
		present := false
		for _, p := range info.Participants {
			if member.ToNonAD() == p.JID.ToNonAD() || member.ToNonAD() == p.PhoneNumber.ToNonAD() || member.ToNonAD() == p.LID.ToNonAD() {
				present = true
				break
			}
		}
		if !present {
			return marshalJSON(map[string]any{"error": "Current group member required"})
		}
		target = member
		params = &whatsmeow.GetProfilePictureParams{CommonGID: group}
	}
	picture, picErr := client.GetProfilePictureInfo(ctx, target, params)
	photoURL := ""
	if picErr == nil && picture != nil {
		photoURL = picture.URL
	}
	return marshalJSON(map[string]any{"picture_url": photoURL, "photo_available": photoURL != ""})
}

type groupMemberResult struct {
	JID   string `json:"jid"`
	Error int    `json:"error"`
}

func (e *Engine) handleGroupCreate(payload string) string {
	var req struct {
		Name         string   `json:"name"`
		Participants []string `json:"participants"`
	}
	if err := json.Unmarshal([]byte(payload), &req); err != nil {
		return marshalJSON(map[string]any{"error": "Invalid request format"})
	}
	name, err := validateGroupName(req.Name)
	if err != nil {
		return marshalJSON(map[string]any{"error": err.Error()})
	}
	if internalProtocolReason(name) != "" {
		return marshalJSON(map[string]any{"error": "outbound blocked: internal protocol"})
	}
	members, err := validateGroupMembers(req.Participants, true)
	if err != nil {
		return marshalJSON(map[string]any{"error": err.Error()})
	}
	client := e.client()
	if client == nil || !client.IsConnected() || !client.IsLoggedIn() {
		return marshalJSON(map[string]any{"error": "Not connected to WhatsApp"})
	}
	jids := make([]types.JID, 0, len(members))
	for _, m := range members {
		jid, err := resolveRecipientJID(client, m)
		if err != nil {
			return marshalJSON(map[string]any{"error": fmt.Sprintf("invalid participant %q: %v", m, err)})
		}
		jids = append(jids, jid)
	}
	ctx, cancel := context.WithTimeout(context.Background(), groupRequestTimeout)
	defer cancel()
	info, err := client.CreateGroup(ctx, whatsmeow.ReqCreateGroup{Name: name, Participants: jids})
	if err == nil && info == nil {
		err = fmt.Errorf("WhatsApp returned no group")
	}
	if err != nil {
		return marshalJSON(map[string]any{"error": err.Error()})
	}
	failed := []groupMemberResult{}
	for _, p := range info.Participants {
		if p.Error != 0 {
			failed = append(failed, groupMemberResult{JID: p.JID.String(), Error: p.Error})
		}
	}
	return marshalJSON(map[string]any{"jid": info.JID.String(), "failed": failed})
}

func (e *Engine) handleGroupParticipants(payload string) string {
	var req struct {
		JID          string   `json:"jid"`
		Action       string   `json:"action"`
		Participants []string `json:"participants"`
	}
	if err := json.Unmarshal([]byte(payload), &req); err != nil {
		return marshalJSON(map[string]any{"error": "Invalid request format"})
	}
	action := strings.ToLower(strings.TrimSpace(req.Action))
	change, known := groupParticipantActions[action]
	if !known {
		return marshalJSON(map[string]any{"error": "action must be add, remove, promote or demote"})
	}
	group, err := parseGroupJID(req.JID)
	if err != nil {
		return marshalJSON(map[string]any{"error": err.Error()})
	}
	members, err := validateGroupMembers(req.Participants, false)
	if err != nil {
		return marshalJSON(map[string]any{"error": err.Error()})
	}
	client := e.client()
	if client == nil || !client.IsConnected() || !client.IsLoggedIn() {
		return marshalJSON(map[string]any{"error": "Not connected to WhatsApp"})
	}
	jids := make([]types.JID, 0, len(members))
	for _, m := range members {
		jid, err := resolveRecipientJID(client, m)
		if err != nil {
			return marshalJSON(map[string]any{"error": fmt.Sprintf("invalid participant %q: %v", m, err)})
		}
		jids = append(jids, jid)
	}
	ctx, cancel := context.WithTimeout(context.Background(), groupRequestTimeout)
	defer cancel()
	changed, err := client.UpdateGroupParticipants(ctx, group, jids, change)
	if err != nil {
		return marshalJSON(map[string]any{"error": err.Error()})
	}
	results := make([]groupMemberResult, 0, len(changed))
	refused := 0
	for _, p := range changed {
		results = append(results, groupMemberResult{JID: p.JID.String(), Error: p.Error})
		if p.Error != 0 {
			refused++
		}
	}
	return marshalJSON(map[string]any{"ok": refused == 0, "results": results})
}

func (e *Engine) handleGroupName(payload string) string {
	var req struct {
		JID  string `json:"jid"`
		Name string `json:"name"`
	}
	if err := json.Unmarshal([]byte(payload), &req); err != nil {
		return marshalJSON(map[string]any{"error": "Invalid request format"})
	}
	group, err := parseGroupJID(req.JID)
	if err != nil {
		return marshalJSON(map[string]any{"error": err.Error()})
	}
	name, err := validateGroupName(req.Name)
	if err != nil {
		return marshalJSON(map[string]any{"error": err.Error()})
	}
	if internalProtocolReason(name) != "" {
		return marshalJSON(map[string]any{"error": "outbound blocked: internal protocol"})
	}
	client := e.client()
	if client == nil || !client.IsConnected() || !client.IsLoggedIn() {
		return marshalJSON(map[string]any{"error": "Not connected to WhatsApp"})
	}
	ctx, cancel := context.WithTimeout(context.Background(), groupRequestTimeout)
	defer cancel()
	if err := client.SetGroupName(ctx, group, name); err != nil {
		return marshalJSON(map[string]any{"error": err.Error()})
	}
	return marshalJSON(map[string]any{"ok": true, "jid": group.String(), "name": name})
}

func (e *Engine) handleResolveLID(payload string) string {
	var req struct {
		JID string `json:"jid"`
	}
	if err := json.Unmarshal([]byte(payload), &req); err != nil || strings.TrimSpace(req.JID) == "" {
		return errJSON("jid is required")
	}
	client := e.client()
	if client == nil {
		return errJSON("client not initialized")
	}
	jid, err := resolveRecipientJID(client, strings.TrimSpace(req.JID))
	if err != nil {
		return errJSON(err.Error())
	}
	lid := ""
	if jid.Server == types.HiddenUserServer {
		lid = jid.String()
	}
	return marshalJSON(map[string]any{"ok": true, "jid": req.JID, "lid": lid, "resolved": jid.String()})
}

func (e *Engine) handleResolvePN(payload string) string {
	var req struct {
		LID string `json:"lid"`
	}
	if err := json.Unmarshal([]byte(payload), &req); err != nil || strings.TrimSpace(req.LID) == "" {
		return errJSON("lid is required")
	}
	parsed, err := types.ParseJID(strings.TrimSpace(req.LID))
	if err != nil {
		return errJSON("invalid lid: " + err.Error())
	}
	client := e.client()
	if client == nil {
		return errJSON("client not initialized")
	}
	pn := resolveUserJID(client, parsed, types.EmptyJID)
	pnStr := ""
	if pn.Server == types.DefaultUserServer {
		pnStr = pn.String()
	}
	return marshalJSON(map[string]any{"ok": true, "lid": req.LID, "pn": pnStr, "resolved": pn.String()})
}

// sendLimit starts when it is this send's turn. whatsmeow waits 75s for the server's answer
// and, if the socket dropped first, waits for the resend's answer with no limit at all while
// holding the lock every other send needs.
var sendLimit = 90 * time.Second

func (e *Engine) boundedSend(run func(context.Context) (whatsmeow.SendResponse, error)) (whatsmeow.SendResponse, error) {
	e.sendMu.Lock()
	defer e.sendMu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), sendLimit)
	defer cancel()
	return run(ctx)
}

func (e *Engine) sendMessage(client *whatsmeow.Client, to types.JID, msg *waProto.Message) (whatsmeow.SendResponse, error) {
	return e.boundedSend(func(ctx context.Context) (whatsmeow.SendResponse, error) {
		return client.SendMessage(ctx, to, msg)
	})
}

// sendFailureMessage says when a failed send may still have reached the recipient, so that
// the caller looks before sending it a second time.
func sendFailureMessage(err error) string {
	var gone *whatsmeow.DisconnectedError
	// An unwrapped ErrIQTimedOut is the retry of a frame already sent; lookups made before
	// sending wrap it.
	if errors.Is(err, whatsmeow.ErrMessageTimedOut) || err == whatsmeow.ErrIQTimedOut ||
		errors.Is(err, context.DeadlineExceeded) || // our own limit: it may be out already
		(errors.As(err, &gone) && strings.HasPrefix(gone.Action, "message send")) { // or "(retry)"
		return "Delivery unknown: WhatsApp did not confirm the message, but it may have arrived. " +
			"Check the chat before sending it again (" + err.Error() + ")"
	}
	return "Error sending message: " + err.Error()
}

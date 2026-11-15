package orchestrator

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"image"
	_ "image/gif"  // register the GIF decoder for image.DecodeConfig
	_ "image/jpeg" // register the JPEG decoder for image.DecodeConfig
	_ "image/png"  // register the PNG decoder for image.DecodeConfig
	"mime"
	"strings"
	"time"

	"github.com/fayusohenson/multica-substrate/internal/multicaclient"
	"github.com/fayusohenson/multica-substrate/internal/substrate"
)

// Attachment handling limits (spec §4.2): images go into the prompt inline,
// other files are downloaded by the actor from Multica through the egress
// gateway, and anything over the limits is named as unavailable.
const (
	maxImageSidePx     = 8000
	maxImageTotalBytes = 4_500_000
	maxFileBytes       = 5_000_000
)

// The per-actor task-token Secret the egress rule for MULTICA_SERVER_URL
// references (spec §5.2). The bridge rewrites its value at run boundaries and
// never hands the token into the sandbox. Its name and key come from
// substrate.TaskTokenCredentialRef so setup and the runtime agree.
const (
	taskTokenClearTimeout = 5 * time.Second
)

// BuildPromptAttachments turns a task's attachments into prompt blocks. Images
// within the limits become Markdown data-URI blocks; other files within the
// size limit become a download instruction; everything else (deleted,
// refused, oversized, unreadable) is named as unavailable in the prompt. The
// run proceeds regardless: only context cancellation returns early.
func (o *Orchestrator) BuildPromptAttachments(ctx context.Context, task multicaclient.Task) string {
	var images, downloads, unavailable []string
	imageBytes := 0

	for _, att := range task.Attachments {
		name := attachmentDisplayName(att.Filename, att.ID)

		ref := att
		if attachmentNeedsMetadata(ref) {
			resolved, err := o.Multica.GetAttachment(ctx, task, att.ID)
			if err != nil {
				unavailable = append(unavailable, name)
				continue
			}
			if resolved.ID == "" {
				resolved.ID = att.ID
			}
			if strings.TrimSpace(resolved.Filename) == "" {
				resolved.Filename = att.Filename
			}
			if strings.TrimSpace(resolved.ContentType) == "" {
				resolved.ContentType = att.ContentType
			}
			ref = resolved
		}

		mediaType := attachmentImageMediaType(ref.ContentType)
		if mediaType == "" {
			if ref.SizeBytes > maxFileBytes {
				unavailable = append(unavailable, name)
				continue
			}
			if strings.TrimSpace(ref.DownloadURL) == "" {
				unavailable = append(unavailable, name)
				continue
			}
			downloads = append(downloads, attachmentDownloadBlock(name, ref))
			continue
		}

		data, err := o.Multica.FetchAttachment(ctx, task, ref)
		if err != nil {
			unavailable = append(unavailable, name)
			continue
		}
		width, height, ok := attachmentImageSize(mediaType, data)
		if !ok || width <= 0 || height <= 0 {
			unavailable = append(unavailable, name)
			continue
		}
		if width > maxImageSidePx || height > maxImageSidePx {
			unavailable = append(unavailable, name)
			continue
		}
		encoded := base64.StdEncoding.EncodeToString(data)
		// The budget counts the raw image bytes, not their base64 expansion:
		// the decoded payload is the actual image the actor receives.
		if imageBytes+len(data) > maxImageTotalBytes {
			unavailable = append(unavailable, name)
			continue
		}
		imageBytes += len(data)
		images = append(images, fmt.Sprintf("![%s](data:%s;base64,%s)", name, mediaType, encoded))
	}

	if err := ctx.Err(); err != nil {
		return ""
	}
	if len(images) == 0 && len(downloads) == 0 && len(unavailable) == 0 {
		return ""
	}

	var b strings.Builder
	b.WriteString("Attachments:")
	if len(images) > 0 {
		b.WriteString("\n\nImages (embedded below):")
		for _, img := range images {
			b.WriteString("\n\n" + img)
		}
	}
	if len(downloads) > 0 {
		b.WriteString("\n\nFiles to download (use the task credential the bridge injects; never print it):")
		for _, d := range downloads {
			b.WriteString("\n" + d)
		}
	}
	if len(unavailable) > 0 {
		b.WriteString("\n\nUnavailable attachments: " + strings.Join(unavailable, ", "))
	}
	return b.String()
}

// RotateTaskToken writes the run's Multica task credential into the per-actor
// Secret the egress rule resolves. It runs before the actor can fetch any
// attachment, so the actor never sees the token itself. The error text never
// includes the token.
func (o *Orchestrator) RotateTaskToken(ctx context.Context, actorName string, task multicaclient.Task) error {
	if o.Credentials == nil {
		// No credential store in this deployment (unit tests): nothing to
		// rotate, and attachment downloads simply cannot authenticate.
		return nil
	}
	if strings.TrimSpace(actorName) == "" {
		return errors.New("orchestrator: rotate task token: actor name is empty")
	}
	if strings.TrimSpace(task.AuthToken) == "" {
		return fmt.Errorf("orchestrator: rotate task token for actor %q: task credential is empty", actorName)
	}
	ref := substrate.TaskTokenCredentialRef(o.Cfg.Substrate.CredentialNamespace, actorName)
	if err := o.Credentials.EnsureSecret(ctx, ref.Namespace, ref.Secret, ref.Key, task.AuthToken); err != nil {
		return fmt.Errorf("orchestrator: rotate task token for actor %q: %w", actorName, err)
	}
	return nil
}

// ClearTaskToken blanks the per-actor Secret at run end so the credential
// expires with the run. The error text never includes the token.
func (o *Orchestrator) ClearTaskToken(ctx context.Context, actorName string) error {
	if o.Credentials == nil {
		return nil
	}
	if strings.TrimSpace(actorName) == "" {
		return errors.New("orchestrator: clear task token: actor name is empty")
	}
	ref := substrate.TaskTokenCredentialRef(o.Cfg.Substrate.CredentialNamespace, actorName)
	if err := o.Credentials.EnsureSecret(ctx, ref.Namespace, ref.Secret, ref.Key, ""); err != nil {
		return fmt.Errorf("orchestrator: clear task token for actor %q: %w", actorName, err)
	}
	return nil
}

// deleteTaskTokenSecret best-effort deletes the per-actor task-token Secret
// once the actor itself is gone: a leftover Secret would accumulate forever.
// It runs detached so a cancelled caller still revokes the credential.
func (o *Orchestrator) deleteTaskTokenSecret(ctx context.Context, actorName string) {
	if o.Credentials == nil || strings.TrimSpace(actorName) == "" {
		return
	}
	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), taskTokenClearTimeout)
	defer cancel()
	ref := substrate.TaskTokenCredentialRef(o.Cfg.Substrate.CredentialNamespace, actorName)
	if err := o.Credentials.DeleteSecret(dctx, ref.Namespace, ref.Secret); err != nil && !errors.Is(err, substrate.ErrNotFound) {
		o.logger.Warn("delete task token secret failed", "actor", actorName, "error", err)
	}
}

// attachmentNeedsMetadata reports whether a claim ref must be resolved through
// GET /api/attachments/{id} before it can be classified or downloaded. Chat
// claims carry only id + filename; hydrated issue attachments carry everything.
func attachmentNeedsMetadata(ref multicaclient.AttachmentRef) bool {
	return ref.NeedsMetadata ||
		strings.TrimSpace(ref.DownloadURL) == "" ||
		strings.TrimSpace(ref.ContentType) == "" ||
		ref.SizeBytes <= 0
}

// attachmentImageMediaType returns the normalized media type when the
// attachment is one of the image formats the prompt can embed inline.
func attachmentImageMediaType(contentType string) string {
	contentType = strings.TrimSpace(contentType)
	mediaType, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		mediaType = strings.ToLower(strings.TrimSpace(strings.Split(contentType, ";")[0]))
	}
	switch mediaType {
	case "image/png", "image/gif", "image/jpeg", "image/webp":
		return mediaType
	}
	return ""
}

func attachmentDownloadBlock(displayName string, ref multicaclient.AttachmentRef) string {
	contentType := sanitizeAttachmentContentType(ref.ContentType)
	size := "unknown size"
	if ref.SizeBytes > 0 {
		size = fmt.Sprintf("%d bytes", ref.SizeBytes)
	}
	return fmt.Sprintf("- %s (%s, %s): download it from %s with the task credential",
		displayName, contentType, size, attachmentPromptToken(ref.DownloadURL))
}

// sanitizeAttachmentContentType reduces a remote content type to a short token
// so it cannot inject prompt instructions or break the download bullet. Only
// A-Za-z0-9 plus ./+- survive; the result is capped at 100 characters.
func sanitizeAttachmentContentType(contentType string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(contentType) {
		if (r >= 'A' && r <= 'Z') || (r >= 'a' && r <= 'z') ||
			(r >= '0' && r <= '9') || r == '.' || r == '/' || r == '+' || r == '-' {
			b.WriteRune(r)
			if b.Len() >= 100 {
				break
			}
		}
	}
	if b.Len() == 0 {
		return "unknown"
	}
	return b.String()
}

// attachmentDisplayName renders an attachment name as prompt data: it can never
// close a Markdown link, start code, or add a line.
func attachmentDisplayName(filename, fallback string) string {
	return attachmentNameEscaper.Replace(attachmentRawName(filename, fallback))
}

func attachmentRawName(filename, fallback string) string {
	name := strings.TrimSpace(filename)
	if name == "" {
		name = strings.TrimSpace(fallback)
	}
	if name == "" {
		name = "attachment"
	}
	return name
}

var attachmentNameEscaper = strings.NewReplacer(
	"\\", "\\\\",
	"[", "\\[",
	"]", "\\]",
	"`", "\\`",
	"\r\n", " ",
	"\r", " ",
	"\n", " ",
)

// attachmentPromptEscaper strips newlines and code spans from a URL used in a
// one-line prompt bullet. Hoisted so it is built once, not per call.
var attachmentPromptEscaper = strings.NewReplacer(
	"\r\n", "",
	"\r", "",
	"\n", "",
	"`", "'",
)

// attachmentPromptToken sanitizes a URL for a one-line prompt bullet.
func attachmentPromptToken(s string) string {
	return attachmentPromptEscaper.Replace(strings.TrimSpace(s))
}

// attachmentImageSize reads pixel dimensions from the image header. The
// standard library has no WebP decoder, so WebP RIFF headers are parsed
// locally (VP8, VP8L, VP8X).
func attachmentImageSize(mediaType string, data []byte) (int, int, bool) {
	if mediaType == "image/webp" {
		return webpImageSize(data)
	}
	cfg, _, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil {
		return 0, 0, false
	}
	return cfg.Width, cfg.Height, true
}

func webpImageSize(data []byte) (int, int, bool) {
	if len(data) < 16 || string(data[0:4]) != "RIFF" || string(data[8:12]) != "WEBP" {
		return 0, 0, false
	}
	switch string(data[12:16]) {
	case "VP8 ":
		// Lossy: 3-byte frame tag, 3-byte start code, then 14-bit dimensions.
		if len(data) < 30 {
			return 0, 0, false
		}
		if data[23] != 0x9d || data[24] != 0x01 || data[25] != 0x2a {
			return 0, 0, false
		}
		return int(binary.LittleEndian.Uint16(data[26:28]) & 0x3fff),
			int(binary.LittleEndian.Uint16(data[28:30]) & 0x3fff), true
	case "VP8L":
		// Lossless: signature byte 0x2f then packed 14-bit dimensions. The
		// minimal header is 25 bytes, deliberately below the lossy minimum.
		if len(data) < 25 {
			return 0, 0, false
		}
		if data[20] != 0x2f {
			return 0, 0, false
		}
		bits := binary.LittleEndian.Uint32(data[21:25])
		return int(bits&0x3fff) + 1, int(bits>>14&0x3fff) + 1, true
	case "VP8X":
		// Extended: 1-byte flags, 3 reserved bytes, then 24-bit dimensions.
		if len(data) < 30 {
			return 0, 0, false
		}
		width := int(data[24]) | int(data[25])<<8 | int(data[26])<<16
		height := int(data[27]) | int(data[28])<<8 | int(data[29])<<16
		return width + 1, height + 1, true
	}
	return 0, 0, false
}

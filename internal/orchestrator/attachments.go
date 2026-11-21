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

	"github.com/fayusohenson/multica-ax/internal/kube"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
)

// Attachment limits: images are embedded in the prompt, other files are
// downloaded by the actor through the egress gateway, and anything over the
// limits is listed as unavailable.
const (
	maxImageSidePx     = 8000
	maxImageTotalBytes = 4_500_000
	maxFileBytes       = 5_000_000
)

const taskTokenClearTimeout = 5 * time.Second

// buildPromptAttachments renders a task's attachments as prompt blocks:
// images within the limits are embedded as data URIs, other files within the
// size limit become download instructions, and the rest are named as
// unavailable. It returns "" once ctx is done.
func (o *Orchestrator) buildPromptAttachments(ctx context.Context, task multicaclient.Task) string {
	var images, downloads, unavailable []string
	imageBytes := 0

	for _, att := range task.Attachments {
		name := attachmentDisplayName(att.Filename, att.ID)

		ref := att
		if attachmentNeedsMetadata(ref) {
			resolved, err := o.multica.GetAttachment(ctx, task, att.ID)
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
			if ref.SizeBytes > maxFileBytes || strings.TrimSpace(ref.DownloadURL) == "" {
				unavailable = append(unavailable, name)
				continue
			}
			downloads = append(downloads, attachmentDownloadBlock(name, ref))
			continue
		}

		data, err := o.multica.FetchAttachment(ctx, task, ref)
		if err != nil {
			unavailable = append(unavailable, name)
			continue
		}
		width, height, ok := attachmentImageSize(mediaType, data)
		// The byte budget counts raw image bytes, not their base64 expansion.
		if !ok || width <= 0 || height <= 0 || width > maxImageSidePx || height > maxImageSidePx ||
			imageBytes+len(data) > maxImageTotalBytes {
			unavailable = append(unavailable, name)
			continue
		}
		imageBytes += len(data)
		images = append(images, fmt.Sprintf("![%s](data:%s;base64,%s)", name, mediaType, base64.StdEncoding.EncodeToString(data)))
	}

	if ctx.Err() != nil || len(task.Attachments) == 0 {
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

// rotateTaskToken writes the run's task credential into the per-task Secret
// the egress gateway injects, before the actor can fetch anything; the actor
// never sees the token. Errors never include the token.
func (o *Orchestrator) rotateTaskToken(ctx context.Context, actorName string, task multicaclient.Task) error {
	if strings.TrimSpace(actorName) == "" {
		return errors.New("orchestrator: rotate task token: actor name is empty")
	}
	if strings.TrimSpace(task.AuthToken) == "" {
		return fmt.Errorf("orchestrator: rotate task token for actor %q: task credential is empty", actorName)
	}
	ref := kube.TaskTokenCredentialRef(o.cfg.Credentials.Namespace, actorName)
	if err := o.credentials.EnsureSecret(ctx, ref.Namespace, ref.Secret, ref.Key, task.AuthToken); err != nil {
		return fmt.Errorf("orchestrator: rotate task token for actor %q: %w", actorName, err)
	}
	return nil
}

// clearTaskToken blanks the per-task Secret at run end so the credential
// expires with the run. A Secret deleted with its task is not recreated.
func (o *Orchestrator) clearTaskToken(ctx context.Context, actorName string) error {
	if strings.TrimSpace(actorName) == "" {
		return errors.New("orchestrator: clear task token: actor name is empty")
	}
	ref := kube.TaskTokenCredentialRef(o.cfg.Credentials.Namespace, actorName)
	if _, err := o.credentials.GetSecret(ctx, ref.Namespace, ref.Secret, ref.Key); errors.Is(err, kube.ErrNotFound) {
		return nil
	}
	if err := o.credentials.EnsureSecret(ctx, ref.Namespace, ref.Secret, ref.Key, ""); err != nil {
		return fmt.Errorf("orchestrator: clear task token for actor %q: %w", actorName, err)
	}
	return nil
}

// deleteTaskTokenSecret best-effort deletes the per-task token Secret once the
// task is deleted, on a detached context so a cancelled caller still revokes it.
func (o *Orchestrator) deleteTaskTokenSecret(ctx context.Context, actorName string) {
	if strings.TrimSpace(actorName) == "" {
		return
	}
	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), taskTokenClearTimeout)
	defer cancel()
	ref := kube.TaskTokenCredentialRef(o.cfg.Credentials.Namespace, actorName)
	if err := o.credentials.DeleteSecret(dctx, ref.Namespace, ref.Secret); err != nil && !errors.Is(err, kube.ErrNotFound) {
		o.logger.Warn("delete task token secret failed", "actor", actorName, "error", err)
	}
}

// attachmentNeedsMetadata reports whether a claim ref must be resolved via
// GetAttachment first: chat claims carry only id and filename.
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
		before, _, _ := strings.Cut(contentType, ";")
		mediaType = strings.ToLower(strings.TrimSpace(before))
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
		displayName, contentType, size, attachmentURLEscaper.Replace(strings.TrimSpace(ref.DownloadURL)))
}

// sanitizeAttachmentContentType reduces a remote content type to at most 100
// characters of A-Za-z0-9 and ./+- so it cannot inject prompt instructions.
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

// attachmentDisplayName renders an attachment name as prompt data that can
// never close a Markdown link, start code, or add a line.
func attachmentDisplayName(filename, fallback string) string {
	name := strings.TrimSpace(filename)
	if name == "" {
		name = strings.TrimSpace(fallback)
	}
	if name == "" {
		name = "attachment"
	}
	return attachmentNameEscaper.Replace(name)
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

// attachmentURLEscaper keeps a URL on one prompt line and out of code spans.
var attachmentURLEscaper = strings.NewReplacer(
	"\r\n", "",
	"\r", "",
	"\n", "",
	"`", "'",
)

// attachmentImageSize reads pixel dimensions from the image header. The
// standard library has no WebP decoder, so WebP headers are parsed here.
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

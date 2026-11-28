package orchestrator

import (
	"bytes"
	"context"
	"encoding/binary"
	"image"
	_ "image/gif"  // register the GIF decoder for image.DecodeConfig
	_ "image/jpeg" // register the JPEG decoder for image.DecodeConfig
	_ "image/png"  // register the PNG decoder for image.DecodeConfig
	"mime"
	"strings"

	"github.com/fayusohenson/multica-ax/internal/multicaclient"
	"github.com/fayusohenson/multica-ax/internal/prompt"
)

// Attachment limits: images are embedded in the prompt, other files are
// downloaded by the actor through the egress gateway, and anything over the
// limits is listed as unavailable.
const (
	maxImageSidePx     = 8000
	maxImageTotalBytes = 4_500_000
	maxFileBytes       = 5_000_000
)

// buildPromptAttachments renders a task's attachments as prompt blocks:
// images within the limits are embedded as data URIs, other files within the
// size limit become download instructions, and the rest are named as
// unavailable. It returns "" once ctx is done.
func (o *Orchestrator) buildPromptAttachments(ctx context.Context, task multicaclient.Task) string {
	var images, downloads, unavailable []string
	imageBytes := 0

	for _, att := range task.Attachments {
		name := prompt.AttachmentName(att.Filename, att.ID)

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
			downloads = append(downloads, prompt.DownloadAttachment(name, ref.ContentType, ref.SizeBytes, ref.DownloadURL))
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
		images = append(images, prompt.ImageAttachment(name, mediaType, data))
	}

	if ctx.Err() != nil || len(task.Attachments) == 0 {
		return ""
	}

	return prompt.Attachments(images, downloads, unavailable)
}

// attachmentNeedsMetadata reports whether a ref must be resolved via
// GetAttachment first: chat claims carry no download URL or size.
func attachmentNeedsMetadata(ref multicaclient.AttachmentRef) bool {
	return strings.TrimSpace(ref.DownloadURL) == "" ||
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

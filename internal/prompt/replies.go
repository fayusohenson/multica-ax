package prompt

import (
	"encoding/base64"
	"fmt"
	"strconv"
	"strings"
)

// RuntimeNotices names configured items a run does not get.
func RuntimeNotices(notices []string) string {
	if len(notices) == 0 {
		return ""
	}
	return "Multica runtime notices (these configured items were not made available to this run):\n- " +
		strings.Join(notices, "\n- ")
}

// AttachmentName renders an attachment name as prompt data that can never
// close a Markdown link, start code, or add a line.
func AttachmentName(filename, fallback string) string {
	name := strings.TrimSpace(filename)
	if name == "" {
		name = strings.TrimSpace(fallback)
	}
	if name == "" {
		name = "attachment"
	}
	return inertMarkdown(oneLineEscaper.Replace(name))
}

var oneLineEscaper = strings.NewReplacer(
	"\\", "\\\\",
	"\r\n", " ",
	"\r", " ",
	"\n", " ",
)

func inertMarkdown(s string) string { return inertMarkdownEscaper.Replace(s) }

var inertMarkdownEscaper = strings.NewReplacer("`", "\\`", "[", "\\[", "]", "\\]")

// ImageAttachment embeds an image as a data URI; name is an AttachmentName.
func ImageAttachment(name, mediaType string, data []byte) string {
	return fmt.Sprintf("![%s](data:%s;base64,%s)", name, mediaType, base64.StdEncoding.EncodeToString(data))
}

// DownloadAttachment tells the agent where to download a file; name is an
// AttachmentName and size is in bytes, 0 when unknown.
func DownloadAttachment(name, contentType string, size int64, url string) string {
	sizeText := "unknown size"
	if size > 0 {
		sizeText = fmt.Sprintf("%d bytes", size)
	}
	return fmt.Sprintf("- %s (%s, %s): download it from %s with the task credential",
		name, sanitizeContentType(contentType), sizeText, urlEscaper.Replace(strings.TrimSpace(url)))
}

// sanitizeContentType keeps a remote content type from injecting prompt
// instructions.
func sanitizeContentType(contentType string) string {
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

var urlEscaper = strings.NewReplacer(
	"\r\n", "",
	"\r", "",
	"\n", "",
	"`", "'",
)

// Attachments lists a task's embedded images, files to download and
// unavailable attachment names.
func Attachments(images, downloads, unavailable []string) string {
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

// FileNotice names one agent file that was not attached to the reply.
type FileNotice struct {
	Name, Reason string
}

// WithFileNotices appends notices for agent files not attached to reply.
func WithFileNotices(reply string, notices []FileNotice) string {
	if len(notices) == 0 {
		return reply
	}
	var b strings.Builder
	b.WriteString(reply)
	if strings.TrimSpace(reply) != "" {
		b.WriteString("\n\n")
	}
	b.WriteString("Files not attached:")
	for _, n := range notices {
		fmt.Fprintf(&b, "\n- %s: %s", inertMarkdown(strconv.Quote(n.Name)), n.Reason)
	}
	return b.String()
}

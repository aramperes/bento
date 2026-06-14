package io

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"mime/quotedprintable"
	"net/mail"
	"net/textproto"
	"strings"

	"github.com/warpstreamlabs/bento/public/service"
)

func mimeDecodeProcSpec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Beta().
		Categories("Parsing").
		Summary("Parses a raw MIME email message and expands it into a batch of messages, one per MIME part.").
		Description(`
Walks the MIME tree recursively and emits one output message for each leaf
part (text bodies, HTML bodies, attachments, inline images, etc.). Multipart
container parts (` + "`multipart/mixed`" + `, ` + "`multipart/alternative`" + `,
` + "`multipart/related`" + `, etc.) are unwrapped transparently.

Each output message body contains the **decoded** bytes of the part — base64
and quoted-printable transfer encodings are decoded automatically.

### Metadata

The following metadata fields are set on every output message:

- ` + "`mime_part_type`" + ` — ` + "`body`" + ` or ` + "`attachment`" + `.
- ` + "`mime_content_type`" + ` — the media type, e.g. ` + "`text/plain`" + ` or ` + "`application/pdf`" + `.

Additional fields are set when present:

- ` + "`mime_charset`" + ` — character set from the Content-Type params.
- ` + "`mime_filename`" + ` — filename from Content-Disposition or Content-Type ` + "`name`" + ` param.
- ` + "`mime_disposition`" + ` — Content-Disposition value (` + "`inline`" + ` or ` + "`attachment`" + `).
- ` + "`mime_content_id`" + ` — Content-Id header, present on inline embedded parts.

A part is classified as ` + "`attachment`" + ` when its Content-Disposition is
` + "`attachment`" + `, or when it is ` + "`inline`" + ` but carries a filename (e.g. an embedded
image referenced from an HTML body). Everything else is classified as ` + "`body`" + `.
`)
}

func init() {
	err := service.RegisterProcessor(
		"mime_decode", mimeDecodeProcSpec(),
		func(_ *service.ParsedConfig, _ *service.Resources) (service.Processor, error) {
			return &mimeDecodeProc{}, nil
		},
	)
	if err != nil {
		panic(err)
	}
}

type mimeDecodeProc struct{}

func (p *mimeDecodeProc) Process(_ context.Context, msg *service.Message) (service.MessageBatch, error) {
	raw, err := msg.AsBytes()
	if err != nil {
		return nil, err
	}

	parsed, err := mail.ReadMessage(bytes.NewReader(raw))
	if err != nil {
		return nil, fmt.Errorf("parsing MIME message: %w", err)
	}

	var parts service.MessageBatch
	if err := walkMIMEPart(msg, parsed.Header, parsed.Body, &parts); err != nil {
		return nil, err
	}
	if len(parts) == 0 {
		return service.MessageBatch{msg.Copy()}, nil
	}
	return parts, nil
}

func (p *mimeDecodeProc) Close(_ context.Context) error { return nil }

// headerGetter is satisfied by both mail.Header and textproto.MIMEHeader.
type headerGetter interface {
	Get(key string) string
}

func walkMIMEPart(origin *service.Message, hdr headerGetter, body io.Reader, out *service.MessageBatch) error {
	ct := hdr.Get("Content-Type")
	if ct == "" {
		ct = "text/plain"
	}

	mediaType, params, err := mime.ParseMediaType(ct)
	if err != nil {
		// Unparseable content-type: emit as a plain body part.
		return emitLeaf(origin, "text/plain", map[string]string{}, hdr, body, out)
	}

	if strings.HasPrefix(mediaType, "multipart/") {
		mr := multipart.NewReader(body, params["boundary"])
		for {
			part, err := mr.NextPart()
			if err == io.EOF {
				break
			}
			if err != nil {
				return fmt.Errorf("reading multipart: %w", err)
			}
			if err := walkMIMEPart(origin, textproto.MIMEHeader(part.Header), part, out); err != nil {
				return err
			}
		}
		return nil
	}

	return emitLeaf(origin, mediaType, params, hdr, body, out)
}

func emitLeaf(origin *service.Message, mediaType string, ctParams map[string]string, hdr headerGetter, body io.Reader, out *service.MessageBatch) error {
	data, err := decodeMIMETransfer(hdr.Get("Content-Transfer-Encoding"), body)
	if err != nil {
		return fmt.Errorf("decoding %s part: %w", mediaType, err)
	}

	m := origin.Copy()
	m.SetBytes(data)
	m.MetaSet("mime_content_type", mediaType)

	if charset := ctParams["charset"]; charset != "" {
		m.MetaSet("mime_charset", charset)
	}

	disposition, dispParams, _ := mime.ParseMediaType(hdr.Get("Content-Disposition"))

	filename := dispParams["filename"]
	if filename == "" {
		filename = ctParams["name"]
	}

	partType := "body"
	if disposition == "attachment" || (disposition == "inline" && filename != "") {
		partType = "attachment"
	}
	m.MetaSet("mime_part_type", partType)

	if filename != "" {
		m.MetaSet("mime_filename", filename)
	}
	// Always set mime_disposition (even to "") so mime_encode can distinguish
	// "original had no Content-Disposition header" from "new part with no metadata".
	m.MetaSet("mime_disposition", disposition)
	if cid := hdr.Get("Content-Id"); cid != "" {
		m.MetaSet("mime_content_id", strings.Trim(cid, "<>"))
	}

	*out = append(*out, m)
	return nil
}

func decodeMIMETransfer(enc string, r io.Reader) ([]byte, error) {
	switch strings.ToLower(strings.TrimSpace(enc)) {
	case "base64":
		// base64 mail data may contain line breaks; strip whitespace via a decoder
		return io.ReadAll(base64.NewDecoder(base64.StdEncoding, newBase64LineStripper(r)))
	case "quoted-printable":
		return io.ReadAll(quotedprintable.NewReader(r))
	default:
		return io.ReadAll(r)
	}
}

// base64LineStripper strips CR/LF from a base64-encoded MIME body so that
// encoding/base64 (which does not tolerate whitespace) can decode it.
type base64LineStripper struct{ r io.Reader }

func newBase64LineStripper(r io.Reader) io.Reader { return &base64LineStripper{r: r} }

func (s *base64LineStripper) Read(p []byte) (int, error) {
	tmp := make([]byte, len(p))
	n, err := s.r.Read(tmp)
	j := 0
	for i := 0; i < n; i++ {
		if tmp[i] != '\r' && tmp[i] != '\n' {
			p[j] = tmp[i]
			j++
		}
	}
	return j, err
}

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
	"net/textproto"
	"strings"

	"github.com/warpstreamlabs/bento/public/service"
)

const mimeEncodeFieldContentType = "content_type"

const (
	mimeEncodeFieldFrom               = "from"
	mimeEncodeFieldTo                 = "to"
	mimeEncodeFieldCc                 = "cc"
	mimeEncodeFieldSubject            = "subject"
	mimeEncodeFieldDate               = "date"
	mimeEncodeFieldMessageID          = "message_id"
	mimeEncodeFieldHeaders            = "headers"
	mimeEncodeFieldContentDisposition = "content_disposition"
)

func mimeEncodeProcSpec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Beta().
		Categories("Parsing").
		Summary("Assembles a batch of MIME parts back into a single raw MIME email message.").
		Description(`
The inverse of ` + "`mime_decode`" + `. Takes a batch where each message is a decoded
MIME part carrying metadata set by ` + "`mime_decode`" + ` and reassembles them into a
single RFC 5322 / MIME email.

### Part ordering and multipart type

Parts are written in batch order. When the batch contains more than one part the
output uses a ` + "`multipart/<content_type>`" + ` envelope. A single-part batch produces
a simple (non-multipart) message.

### Transfer encoding

- ` + "`text/*`" + ` parts are encoded with ` + "`quoted-printable`" + `.
- All other parts are encoded with ` + "`base64`" + `.

### Mail headers

The following RFC 5322 headers are written to the output message when the
corresponding metadata key is present on the first message in the batch:

| Metadata key        | Header       |
|---------------------|--------------|
| ` + "`mime_from`" + `       | ` + "`From`" + `         |
| ` + "`mime_to`" + `         | ` + "`To`" + `           |
| ` + "`mime_cc`" + `         | ` + "`Cc`" + `           |
| ` + "`mime_subject`" + `    | ` + "`Subject`" + `      |
| ` + "`mime_date`" + `       | ` + "`Date`" + `         |
| ` + "`mime_message_id`" + ` | ` + "`Message-Id`" + `   |

These are populated automatically when the original message was received via
the ` + "`smtp_server`" + ` input and split with ` + "`mime_decode`" + `.
`).
		Field(
			service.NewStringEnumField(mimeEncodeFieldContentType, "mixed", "alternative", "related").
				Description("The `multipart/` subtype used for the outer envelope when the batch contains more than one part.").
				Default("mixed"),
		).
		Field(service.NewInterpolatedStringField(mimeEncodeFieldFrom).
			Description("Value for the `From` header. Supports interpolation. Set to an empty string to omit.").
			Default(`${! meta("mime_from").or("") }`)).
		Field(service.NewInterpolatedStringField(mimeEncodeFieldTo).
			Description("Value for the `To` header. Supports interpolation. Set to an empty string to omit.").
			Default(`${! meta("mime_to").or("") }`)).
		Field(service.NewInterpolatedStringField(mimeEncodeFieldCc).
			Description("Value for the `Cc` header. Supports interpolation. Set to an empty string to omit.").
			Default(`${! meta("mime_cc").or("") }`)).
		Field(service.NewInterpolatedStringField(mimeEncodeFieldSubject).
			Description("Value for the `Subject` header. Supports interpolation. Set to an empty string to omit.").
			Default(`${! meta("mime_subject").or("") }`)).
		Field(service.NewInterpolatedStringField(mimeEncodeFieldDate).
			Description("Value for the `Date` header. Supports interpolation. Set to an empty string to omit.").
			Default(`${! meta("mime_date").or("") }`)).
		Field(service.NewInterpolatedStringField(mimeEncodeFieldMessageID).
			Description("Value for the `Message-Id` header. Supports interpolation. Set to an empty string to omit.").
			Default(`${! meta("mime_message_id").or("") }`)).
		Field(service.NewInterpolatedStringMapField(mimeEncodeFieldHeaders).
			Description("An optional map of additional RFC 5322 headers to include in the output message. Keys are header names, values support interpolation. Headers are written after the standard fields.").
			Default(map[string]any{})).
		Field(service.NewInterpolatedStringField(mimeEncodeFieldContentDisposition).
			Description("Value for the `Content-Disposition` header written on each part. Supports interpolation evaluated per-part. Set to an empty string to omit the header.").
			Default(`${! meta("mime_disposition").or("") }`))
}

func init() {
	err := service.RegisterBatchProcessor(
		"mime_encode", mimeEncodeProcSpec(),
		func(conf *service.ParsedConfig, _ *service.Resources) (service.BatchProcessor, error) {
			return newMIMEEncodeFromParsed(conf)
		},
	)
	if err != nil {
		panic(err)
	}
}

type mimeEncodeProc struct {
	contentType        string
	headers            [6]*service.InterpolatedString // From, To, Cc, Subject, Date, Message-Id
	extraHeaders       map[string]*service.InterpolatedString
	contentDisposition *service.InterpolatedString
}

func newMIMEEncodeFromParsed(conf *service.ParsedConfig) (*mimeEncodeProc, error) {
	ct, err := conf.FieldString(mimeEncodeFieldContentType)
	if err != nil {
		return nil, err
	}
	p := &mimeEncodeProc{contentType: ct}
	for i, field := range []string{
		mimeEncodeFieldFrom, mimeEncodeFieldTo, mimeEncodeFieldCc,
		mimeEncodeFieldSubject, mimeEncodeFieldDate, mimeEncodeFieldMessageID,
	} {
		if p.headers[i], err = conf.FieldInterpolatedString(field); err != nil {
			return nil, err
		}
	}
	if p.extraHeaders, err = conf.FieldInterpolatedStringMap(mimeEncodeFieldHeaders); err != nil {
		return nil, err
	}
	if p.contentDisposition, err = conf.FieldInterpolatedString(mimeEncodeFieldContentDisposition); err != nil {
		return nil, err
	}
	return p, nil
}

func (p *mimeEncodeProc) ProcessBatch(_ context.Context, batch service.MessageBatch) ([]service.MessageBatch, error) {
	if len(batch) == 0 {
		return nil, nil
	}
	result, err := p.encodeBatch(batch)
	if err != nil {
		return nil, err
	}
	return []service.MessageBatch{{result}}, nil
}

func (p *mimeEncodeProc) Close(_ context.Context) error { return nil }

func (p *mimeEncodeProc) encodeBatch(batch service.MessageBatch) (*service.Message, error) {
	var buf bytes.Buffer
	first := batch[0]

	// RFC 5322 top-level headers evaluated against the first part.
	for i, name := range []string{"From", "To", "Cc", "Subject", "Date", "Message-Id"} {
		v, err := p.headers[i].TryString(first)
		if err != nil {
			return nil, fmt.Errorf("evaluating %s header: %w", name, err)
		}
		if v != "" {
			fmt.Fprintf(&buf, "%s: %s\r\n", name, v)
		}
	}
	buf.WriteString("MIME-Version: 1.0\r\n")

	for name, expr := range p.extraHeaders {
		v, err := expr.TryString(first)
		if err != nil {
			return nil, fmt.Errorf("evaluating header %s: %w", name, err)
		}
		if v != "" {
			fmt.Fprintf(&buf, "%s: %s\r\n", name, v)
		}
	}

	if len(batch) == 1 {
		if err := writeMIMESinglePart(p, &buf, batch[0]); err != nil {
			return nil, err
		}
	} else {
		if err := p.writeMIMEMultipart(&buf, batch); err != nil {
			return nil, err
		}
	}

	result := first.Copy()
	result.SetBytes(buf.Bytes())
	return result, nil
}

// writeMIMESinglePart writes part headers + encoded body directly into buf
// with no multipart envelope.
func writeMIMESinglePart(p *mimeEncodeProc, buf *bytes.Buffer, msg *service.Message) error {
	hdr := buildMIMEPartHeader(p, msg)
	for _, key := range []string{"Content-Type", "Content-Transfer-Encoding", "Content-Disposition", "Content-Id"} {
		if v := hdr.Get(key); v != "" {
			fmt.Fprintf(buf, "%s: %s\r\n", key, v)
		}
	}
	buf.WriteString("\r\n")
	data, err := msg.AsBytes()
	if err != nil {
		return err
	}
	return writeMIMEEncoded(hdr.Get("Content-Transfer-Encoding"), data, buf)
}

// writeMIMEMultipart writes a multipart/<contentType> envelope containing one
// sub-part per message in the batch.
func (p *mimeEncodeProc) writeMIMEMultipart(buf *bytes.Buffer, batch service.MessageBatch) error {
	var bodyBuf bytes.Buffer
	mw := multipart.NewWriter(&bodyBuf)

	for _, msg := range batch {
		hdr := buildMIMEPartHeader(p, msg)
		pw, err := mw.CreatePart(hdr)
		if err != nil {
			return fmt.Errorf("creating MIME part: %w", err)
		}
		data, err := msg.AsBytes()
		if err != nil {
			return err
		}
		if err := writeMIMEEncoded(hdr.Get("Content-Transfer-Encoding"), data, pw); err != nil {
			return fmt.Errorf("encoding MIME part: %w", err)
		}
	}
	if err := mw.Close(); err != nil {
		return err
	}

	ct := mime.FormatMediaType("multipart/"+p.contentType, map[string]string{"boundary": mw.Boundary()})
	fmt.Fprintf(buf, "Content-Type: %s\r\n\r\n", ct)
	buf.Write(bodyBuf.Bytes())
	return nil
}

// buildMIMEPartHeader constructs the MIME part headers from the message metadata
// set by mime_decode.
func buildMIMEPartHeader(p *mimeEncodeProc, msg *service.Message) textproto.MIMEHeader {
	hdr := textproto.MIMEHeader{}

	// Content-Type (with charset and name params)
	ct, _ := msg.MetaGet("mime_content_type")
	if ct == "" {
		ct = "text/plain"
	}
	ctParams := map[string]string{}
	if charset, ok := msg.MetaGet("mime_charset"); ok && charset != "" {
		ctParams["charset"] = charset
	}
	if name, ok := msg.MetaGet("mime_filename"); ok && name != "" {
		ctParams["name"] = name
	}
	if len(ctParams) > 0 {
		if formatted := mime.FormatMediaType(ct, ctParams); formatted != "" {
			ct = formatted
		}
	}
	hdr.Set("Content-Type", ct)

	// Content-Transfer-Encoding derived from media type
	hdr.Set("Content-Transfer-Encoding", mimeTransferEncoding(ct))

	// Content-Disposition — evaluated from the content_disposition config field.
	disp, _ := p.contentDisposition.TryString(msg)
	if disp != "" {
		v := disp
		if fn, ok := msg.MetaGet("mime_filename"); ok && fn != "" {
			// mime.FormatMediaType only accepts type/subtype tokens, so use a dummy
			// type to get correctly quoted/encoded parameter syntax, then extract
			// the "; key=value" suffix.
			result := mime.FormatMediaType("a/b", map[string]string{"filename": fn})
			if idx := strings.Index(result, ";"); idx >= 0 {
				v = disp + result[idx:]
			} else {
				v = disp + `; filename="` + fn + `"`
			}
		}
		hdr.Set("Content-Disposition", v)
	}

	// Content-Id (re-wrap with angle brackets)
	if cid, ok := msg.MetaGet("mime_content_id"); ok && cid != "" {
		hdr.Set("Content-Id", "<"+cid+">")
	}

	return hdr
}

// mimeTransferEncoding returns quoted-printable for text/* parts and base64
// for everything else.
func mimeTransferEncoding(contentType string) string {
	mediaType, _, _ := mime.ParseMediaType(contentType)
	if strings.HasPrefix(mediaType, "text/") {
		return "quoted-printable"
	}
	return "base64"
}

// writeMIMEEncoded writes data to w using the given Content-Transfer-Encoding.
func writeMIMEEncoded(enc string, data []byte, w io.Writer) error {
	switch enc {
	case "quoted-printable":
		qpw := quotedprintable.NewWriter(w)
		if _, err := qpw.Write(data); err != nil {
			return err
		}
		return qpw.Close()
	case "base64":
		return writeMIMEBase64(data, w)
	default:
		_, err := w.Write(data)
		return err
	}
}

// writeMIMEBase64 encodes data as base64 with CRLF-terminated 76-char lines
// per RFC 2045.
func writeMIMEBase64(data []byte, w io.Writer) error {
	const lineLen = 76
	enc := base64.StdEncoding.EncodeToString(data)
	for len(enc) > lineLen {
		if _, err := io.WriteString(w, enc[:lineLen]+"\r\n"); err != nil {
			return err
		}
		enc = enc[lineLen:]
	}
	if len(enc) > 0 {
		_, err := io.WriteString(w, enc+"\r\n")
		return err
	}
	return nil
}

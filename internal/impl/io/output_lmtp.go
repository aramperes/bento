package io

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"strings"
	"time"

	gosmtp "github.com/emersion/go-smtp"

	"github.com/warpstreamlabs/bento/public/service"
)

const (
	lmtpFieldAddress = "address"
	lmtpFieldNetwork = "network"
	lmtpFieldFrom    = "from"
	lmtpFieldTo      = "to"
	lmtpFieldTimeout = "timeout"
)

func lmtpOutputSpec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Beta().
		Categories("Network").
		Summary("Delivers messages to an LMTP server (such as Dovecot) as raw MIME email.").
		Description(`
Each message body is sent verbatim as the MIME email data. The envelope sender
and recipients are resolved per-message using [interpolation functions](/docs/configuration/interpolation#bloblang-queries), making it straightforward to forward mail received via the ` + "`smtp_server`" + ` input.

### Forwarding from smtp_server

When used together with the ` + "`smtp_server`" + ` input the envelope metadata is
available out of the box:

` + "```yaml" + `
input:
  smtp_server:
    address: ":25"
    domain: mail.example.com

output:
  lmtp:
    address: "dovecot:24"
    from: "${! @smtp_from }"
    to: "${! @smtp_to }"
` + "```" + `

The ` + "`to`" + ` field is evaluated to a string and then split on newlines, which
matches the format used by the ` + "`smtp_server`" + ` input when it stores multiple
envelope recipients in the ` + "`smtp_to`" + ` metadata field.
`).
		Fields(
			service.NewStringField(lmtpFieldNetwork).
				Description("Network type for the connection, either `tcp` or `unix`.").
				Default("tcp"),
			service.NewStringField(lmtpFieldAddress).
				Description("Address of the LMTP server. For `tcp` this is `host:port`; for `unix` it is the socket file path.").
				Examples("dovecot:24", "/var/run/dovecot/lmtp").
				Default("localhost:24"),
			service.NewInterpolatedStringField(lmtpFieldFrom).
				Description("Envelope sender address. Supports interpolation.").
				Default(`${! @smtp_from }`),
			service.NewInterpolatedStringField(lmtpFieldTo).
				Description("Newline-separated envelope recipient addresses. Supports interpolation.").
				Default(`${! @smtp_to }`),
			service.NewDurationField(lmtpFieldTimeout).
				Description("Dial timeout for connecting to the LMTP server.").
				Default("10s"),
		)
}

func init() {
	err := service.RegisterOutput(
		"lmtp", lmtpOutputSpec(),
		func(conf *service.ParsedConfig, mgr *service.Resources) (service.Output, int, error) {
			w, err := newLMTPOutputFromParsed(conf, mgr)
			if err != nil {
				return nil, 0, err
			}
			return w, 1, nil
		},
	)
	if err != nil {
		panic(err)
	}
}

type lmtpOutput struct {
	log     *service.Logger
	network string
	address string
	from    *service.InterpolatedString
	to      *service.InterpolatedString
	timeout time.Duration
}

func newLMTPOutputFromParsed(conf *service.ParsedConfig, mgr *service.Resources) (*lmtpOutput, error) {
	w := &lmtpOutput{
		log: mgr.Logger(),
	}

	var err error
	if w.network, err = conf.FieldString(lmtpFieldNetwork); err != nil {
		return nil, err
	}
	if w.address, err = conf.FieldString(lmtpFieldAddress); err != nil {
		return nil, err
	}
	if w.from, err = conf.FieldInterpolatedString(lmtpFieldFrom); err != nil {
		return nil, err
	}
	if w.to, err = conf.FieldInterpolatedString(lmtpFieldTo); err != nil {
		return nil, err
	}
	if w.timeout, err = conf.FieldDuration(lmtpFieldTimeout); err != nil {
		return nil, err
	}
	return w, nil
}

func (w *lmtpOutput) Connect(_ context.Context) error {
	// LMTP connections are per-delivery; nothing to do here.
	return nil
}

func (w *lmtpOutput) Write(ctx context.Context, msg *service.Message) error {
	fromStr, err := w.from.TryString(msg)
	if err != nil {
		return fmt.Errorf("evaluating 'from': %w", err)
	}

	toStr, err := w.to.TryString(msg)
	if err != nil {
		return fmt.Errorf("evaluating 'to': %w", err)
	}

	// Recipients are stored newline-separated (matching smtp_server output).
	var recipients []string
	for _, r := range strings.Split(toStr, "\n") {
		if r = strings.TrimSpace(r); r != "" {
			recipients = append(recipients, r)
		}
	}
	if len(recipients) == 0 {
		return fmt.Errorf("no recipients resolved from 'to' field")
	}

	data, err := msg.AsBytes()
	if err != nil {
		return fmt.Errorf("reading message bytes: %w", err)
	}

	return w.deliver(ctx, fromStr, recipients, data)
}

func (w *lmtpOutput) deliver(ctx context.Context, from string, to []string, data []byte) error {
	dialer := &net.Dialer{Timeout: w.timeout}
	conn, err := dialer.DialContext(ctx, w.network, w.address)
	if err != nil {
		return fmt.Errorf("dial %s %s: %w", w.network, w.address, err)
	}

	c := gosmtp.NewClientLMTP(conn)
	defer func() { _ = c.Close() }()

	if err := c.SendMail(from, to, bytes.NewReader(data)); err != nil {
		return fmt.Errorf("lmtp send: %w", err)
	}

	if err := c.Quit(); err != nil {
		// QUIT errors are non-fatal; log and continue.
		w.log.Debugf("LMTP QUIT error (non-fatal): %v", err)
	}
	return nil
}

func (w *lmtpOutput) Close(_ context.Context) error {
	return nil
}

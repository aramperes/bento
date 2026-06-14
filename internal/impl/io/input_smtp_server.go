package io

import (
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net/mail"
	"strings"
	"sync"

	"github.com/Jeffail/shutdown"
	gosmtp "github.com/emersion/go-smtp"

	"github.com/warpstreamlabs/bento/public/service"
)

const (
	smtpSrvFieldAddress         = "address"
	smtpSrvFieldDomain          = "domain"
	smtpSrvFieldMaxMessageBytes = "max_message_bytes"
	smtpSrvFieldMaxRecipients   = "max_recipients"
	smtpSrvFieldTLS             = "tls"
	smtpSrvFieldTLSCertFile     = "cert_file"
	smtpSrvFieldTLSKeyFile      = "key_file"
)

func smtpServerInputSpec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Beta().
		Categories("Network").
		Summary("Starts an SMTP server and emits each received email as a message.").
		Description(`
The raw MIME message (including all headers and attachments) is set as the
message body. Common envelope and MIME header fields are also extracted into
message metadata.

### Metadata

The following metadata fields are populated for each message:

- ` + "`smtp_from`" + ` - The envelope MAIL FROM address.
- ` + "`smtp_to`" + ` - Newline-separated list of envelope RCPT TO addresses.
- ` + "`mime_from`" + ` - The MIME ` + "`From`" + ` header value, if present.
- ` + "`mime_to`" + ` - The MIME ` + "`To`" + ` header value, if present.
- ` + "`mime_cc`" + ` - The MIME ` + "`Cc`" + ` header value, if present.
- ` + "`mime_subject`" + ` - The MIME ` + "`Subject`" + ` header value, if present.
- ` + "`mime_date`" + ` - The MIME ` + "`Date`" + ` header value, if present.
- ` + "`mime_message_id`" + ` - The MIME ` + "`Message-Id`" + ` header value, if present.
`).
		Fields(
			service.NewStringField(smtpSrvFieldAddress).
				Description("The address to listen on.").
				Default(":25"),
			service.NewStringField(smtpSrvFieldDomain).
				Description("The SMTP domain name advertised by the server in its greeting.").
				Default("localhost"),
			service.NewIntField(smtpSrvFieldMaxMessageBytes).
				Description("Maximum allowed message size in bytes.").
				Default(10*1024*1024),
			service.NewIntField(smtpSrvFieldMaxRecipients).
				Description("Maximum number of recipients per message.").
				Default(50),
			service.NewObjectField(smtpSrvFieldTLS,
				service.NewStringField(smtpSrvFieldTLSCertFile).
					Description("Path to the PEM-encoded TLS certificate file. When set together with `key_file`, STARTTLS is offered.").
					Optional(),
				service.NewStringField(smtpSrvFieldTLSKeyFile).
					Description("Path to the PEM-encoded TLS private key file.").
					Optional(),
			).
				Description("Optional TLS configuration for STARTTLS support.").
				Optional(),
			service.NewAutoRetryNacksToggleField(),
		)
}

func init() {
	err := service.RegisterBatchInput(
		"smtp_server", smtpServerInputSpec(),
		func(conf *service.ParsedConfig, mgr *service.Resources) (service.BatchInput, error) {
			i, err := newSMTPServerInputFromParsed(conf, mgr)
			if err != nil {
				return nil, err
			}
			return service.AutoRetryNacksBatchedToggled(conf, i)
		},
	)
	if err != nil {
		panic(err)
	}
}

// smtpMail holds the data captured from a single SMTP transaction.
type smtpMail struct {
	from string
	to   []string
	data []byte
}

type smtpServerInput struct {
	log     *service.Logger
	address string
	domain  string
	maxMsg  int64
	maxRcpt int

	tlsCertFile string
	tlsKeyFile  string

	mails   chan smtpMail
	shutSig *shutdown.Signaller

	mu     sync.Mutex
	server *gosmtp.Server
}

func newSMTPServerInputFromParsed(conf *service.ParsedConfig, mgr *service.Resources) (*smtpServerInput, error) {
	i := &smtpServerInput{
		log:     mgr.Logger(),
		mails:   make(chan smtpMail, 64),
		shutSig: shutdown.NewSignaller(),
	}

	var err error
	if i.address, err = conf.FieldString(smtpSrvFieldAddress); err != nil {
		return nil, err
	}
	if i.domain, err = conf.FieldString(smtpSrvFieldDomain); err != nil {
		return nil, err
	}
	maxMsg, err := conf.FieldInt(smtpSrvFieldMaxMessageBytes)
	if err != nil {
		return nil, err
	}
	i.maxMsg = int64(maxMsg)
	if i.maxRcpt, err = conf.FieldInt(smtpSrvFieldMaxRecipients); err != nil {
		return nil, err
	}

	tlsNS := conf.Namespace(smtpSrvFieldTLS)
	i.tlsCertFile, _ = tlsNS.FieldString(smtpSrvFieldTLSCertFile)
	i.tlsKeyFile, _ = tlsNS.FieldString(smtpSrvFieldTLSKeyFile)

	return i, nil
}

func (s *smtpServerInput) Connect(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.server != nil {
		return nil
	}

	backend := &smtpBackend{input: s}
	srv := gosmtp.NewServer(backend)
	srv.Addr = s.address
	srv.Domain = s.domain
	srv.MaxMessageBytes = s.maxMsg
	srv.MaxRecipients = s.maxRcpt

	if s.tlsCertFile != "" && s.tlsKeyFile != "" {
		cert, err := tls.LoadX509KeyPair(s.tlsCertFile, s.tlsKeyFile)
		if err != nil {
			return fmt.Errorf("loading TLS key pair: %w", err)
		}
		srv.TLSConfig = &tls.Config{
			Certificates: []tls.Certificate{cert},
		}
	} else {
		srv.AllowInsecureAuth = true
	}

	s.server = srv

	go func() {
		if err := srv.ListenAndServe(); err != nil {
			// ListenAndServe returns when the server is closed; log only
			// unexpected errors.
			select {
			case <-s.shutSig.SoftStopChan():
				// expected shutdown
			default:
				s.log.Errorf("SMTP server error: %v", err)
			}
		}
		close(s.mails)
		s.shutSig.TriggerHasStopped()
	}()

	s.log.Infof("SMTP server listening on %s (domain=%s)", s.address, s.domain)
	return nil
}

func (s *smtpServerInput) ReadBatch(ctx context.Context) (service.MessageBatch, service.AckFunc, error) {
	select {
	case m, open := <-s.mails:
		if !open {
			return nil, nil, service.ErrEndOfInput
		}
		msg := buildSMTPMessage(m)
		return service.MessageBatch{msg}, func(ctx context.Context, err error) error {
			return nil
		}, nil
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	}
}

func (s *smtpServerInput) Close(ctx context.Context) error {
	s.shutSig.TriggerSoftStop()

	s.mu.Lock()
	srv := s.server
	s.mu.Unlock()

	if srv != nil {
		_ = srv.Close()
	}

	select {
	case <-s.shutSig.HasStoppedChan():
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}

// buildSMTPMessage converts a captured SMTP transaction into a Bento message,
// setting metadata from both envelope and MIME headers.
func buildSMTPMessage(m smtpMail) *service.Message {
	msg := service.NewMessage(m.data)

	msg.MetaSet("smtp_from", m.from)
	msg.MetaSet("smtp_to", strings.Join(m.to, "\n"))

	if parsed, err := mail.ReadMessage(bytes.NewReader(m.data)); err == nil {
		h := parsed.Header
		setIfPresent := func(metaKey, headerKey string) {
			if v := h.Get(headerKey); v != "" {
				msg.MetaSet(metaKey, v)
			}
		}
		setIfPresent("mime_from", "From")
		setIfPresent("mime_to", "To")
		setIfPresent("mime_cc", "Cc")
		setIfPresent("mime_subject", "Subject")
		setIfPresent("mime_date", "Date")
		setIfPresent("mime_message_id", "Message-Id")
	}

	return msg
}

// --- go-smtp backend/session ---

type smtpBackend struct {
	input *smtpServerInput
}

func (b *smtpBackend) NewSession(_ *gosmtp.Conn) (gosmtp.Session, error) {
	return &smtpSession{input: b.input}, nil
}

type smtpSession struct {
	input *smtpServerInput
	from  string
	to    []string
}

func (s *smtpSession) Mail(from string, _ *gosmtp.MailOptions) error {
	s.from = from
	return nil
}

func (s *smtpSession) Rcpt(to string, _ *gosmtp.RcptOptions) error {
	s.to = append(s.to, to)
	return nil
}

func (s *smtpSession) Data(r io.Reader) error {
	data, err := io.ReadAll(r)
	if err != nil {
		return fmt.Errorf("reading message data: %w", err)
	}

	m := smtpMail{
		from: s.from,
		to:   s.to,
		data: data,
	}

	select {
	case s.input.mails <- m:
		return nil
	case <-s.input.shutSig.SoftStopChan():
		return fmt.Errorf("server shutting down")
	}
}

func (s *smtpSession) Reset() {
	s.from = ""
	s.to = nil
}

func (s *smtpSession) Logout() error {
	return nil
}

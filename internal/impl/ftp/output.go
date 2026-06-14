package ftp

import (
	"bytes"
	"context"
	"fmt"
	"path"
	"strings"
	"sync"
	"time"

	goftp "github.com/jlaffaye/ftp"

	"github.com/warpstreamlabs/bento/public/service"
)

const (
	foFieldAddress   = "address"
	foFieldUsername  = "username"
	foFieldPassword  = "password"
	foFieldPassive   = "passive"
	foFieldTimeout   = "timeout"
	foFieldPath      = "path"
	foFieldCodec     = "codec"
	foFieldDotRename = "dot_rename"
)

func ftpOutputSpec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Beta().
		Categories("Network").
		Summary(`Writes messages as files to an FTP server.`).
		Description(`Passive mode (PASV/EPSV) is used by default. Use function interpolation on the `+"`path`"+` field to write each message to a different file.` + service.OutputPerformanceDocs(true, false)).
		Fields(
			service.NewStringField(foFieldAddress).
				Description("The address (`host:port`) of the FTP server to connect to.").
				Example("ftp.example.com:21"),
			service.NewStringField(foFieldUsername).
				Description("The username for authentication.").
				Default("anonymous"),
			service.NewStringField(foFieldPassword).
				Description("The password for authentication.").
				Secret().
				Default(""),
			service.NewBoolField(foFieldPassive).
				Description("Use passive transfer mode. When `true` (default) EPSV is attempted first, falling back to PASV. When `false` only PASV is used.").
				Default(true),
			service.NewDurationField(foFieldTimeout).
				Description("Dial and command timeout.").
				Default("30s"),
			service.NewInterpolatedStringField(foFieldPath).
				Description("The path on the FTP server to write each message to."),
			service.NewStringAnnotatedEnumField(foFieldCodec, map[string]string{
				"all-bytes": "Writes each message as a complete file, overwriting any existing content.",
				"append":    "Appends each message to the file without any delimiter.",
				"lines":     "Appends each message followed by a line break.",
				"delim:x":   "Appends each message followed by a custom delimiter.",
			}).
				Description("How message bytes are written to the file.").
				LintRule("").
				Examples("lines", "delim:\t").
				Default("all-bytes"),
			service.NewBoolField(foFieldDotRename).
				Description("If `true`, each file is first uploaded with a `.` prepended to its base name and then renamed to the final path once the upload is complete. This prevents readers from picking up partial files.").
				Default(false),
			service.NewOutputMaxInFlightField(),
		)
}

func init() {
	err := service.RegisterOutput("ftp", ftpOutputSpec(), func(conf *service.ParsedConfig, mgr *service.Resources) (out service.Output, maxInFlight int, err error) {
		if maxInFlight, err = conf.FieldMaxInFlight(); err != nil {
			return
		}
		out, err = newFTPWriterFromParsed(conf, mgr)
		return
	})
	if err != nil {
		panic(err)
	}
}

//------------------------------------------------------------------------------

type ftpWriter struct {
	log *service.Logger

	address   string
	username  string
	password  string
	passive   bool
	timeout   time.Duration
	path      *service.InterpolatedString
	suffixFn  codecSuffixFn
	append    bool
	dotRename bool

	mu   sync.Mutex
	conn *goftp.ServerConn
	// For append mode: keep track of current open path so we can buffer and re-stor.
	appendPath string
	appendBuf  []byte
}

type codecSuffixFn func(data []byte) ([]byte, bool)

func getCodecSuffix(codec string) (codecSuffixFn, bool, error) {
	switch codec {
	case "all-bytes":
		return func([]byte) ([]byte, bool) { return nil, false }, false, nil
	case "append":
		return customDelim(""), true, nil
	case "lines":
		return customDelim("\n"), true, nil
	}
	if after, ok := strings.CutPrefix(codec, "delim:"); ok {
		if after == "" {
			return nil, false, fmt.Errorf("delim codec requires a non-empty delimiter")
		}
		return customDelim(after), true, nil
	}
	return nil, false, fmt.Errorf("unrecognised codec: %v", codec)
}

func customDelim(suffix string) codecSuffixFn {
	b := []byte(suffix)
	return func(data []byte) ([]byte, bool) {
		if len(b) == 0 {
			return nil, false
		}
		if !bytes.HasSuffix(data, b) {
			return b, true
		}
		return nil, false
	}
}

func newFTPWriterFromParsed(conf *service.ParsedConfig, mgr *service.Resources) (w *ftpWriter, err error) {
	w = &ftpWriter{log: mgr.Logger()}

	if w.address, err = conf.FieldString(foFieldAddress); err != nil {
		return
	}
	if w.username, err = conf.FieldString(foFieldUsername); err != nil {
		return
	}
	if w.password, err = conf.FieldString(foFieldPassword); err != nil {
		return
	}
	if w.passive, err = conf.FieldBool(foFieldPassive); err != nil {
		return
	}
	if w.timeout, err = conf.FieldDuration(foFieldTimeout); err != nil {
		return
	}
	if w.path, err = conf.FieldInterpolatedString(foFieldPath); err != nil {
		return
	}
	var codecStr string
	if codecStr, err = conf.FieldString(foFieldCodec); err != nil {
		return
	}
	if w.suffixFn, w.append, err = getCodecSuffix(codecStr); err != nil {
		return
	}
	if w.dotRename, err = conf.FieldBool(foFieldDotRename); err != nil {
		return
	}
	return
}

func (w *ftpWriter) Connect(ctx context.Context) (err error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.conn != nil {
		return nil
	}
	w.conn, err = dial(w.address, w.username, w.password, w.passive, w.timeout)
	return
}

func (w *ftpWriter) Write(ctx context.Context, msg *service.Message) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.conn == nil {
		return service.ErrNotConnected
	}

	filePath, err := w.path.TryString(msg)
	if err != nil {
		return fmt.Errorf("path interpolation: %w", err)
	}

	data, err := msg.AsBytes()
	if err != nil {
		return err
	}

	suffix, addSuffix := w.suffixFn(data)
	if addSuffix {
		data = append(data, suffix...)
	}

	if !w.append {
		// Overwrite mode: ensure parent dir exists then stor.
		if mkErr := w.mkdirAll(path.Dir(filePath)); mkErr != nil {
			return mkErr
		}
		uploadPath := filePath
		if w.dotRename {
			uploadPath = path.Join(path.Dir(filePath), "."+path.Base(filePath))
		}
		if storErr := w.conn.Stor(uploadPath, bytes.NewReader(data)); storErr != nil {
			_ = w.conn.Quit()
			w.conn = nil
			return fmt.Errorf("stor %v: %w", uploadPath, storErr)
		}
		if w.dotRename {
			if renErr := w.conn.Rename(uploadPath, filePath); renErr != nil {
				_ = w.conn.Quit()
				w.conn = nil
				return fmt.Errorf("rename %v -> %v: %w", uploadPath, filePath, renErr)
			}
		}
		return nil
	}

	// Append mode: download existing, concatenate, re-upload.
	if filePath != w.appendPath {
		// Flush any previous append buffer.
		if err := w.flushAppend(); err != nil {
			return err
		}
		// Load existing content.
		if resp, rErr := w.conn.Retr(filePath); rErr == nil {
			existing := new(bytes.Buffer)
			_, _ = existing.ReadFrom(resp)
			_ = resp.Close()
			w.appendBuf = existing.Bytes()
		}
		w.appendPath = filePath
	}

	w.appendBuf = append(w.appendBuf, data...)
	return nil
}

// flushAppend uploads the buffered append content for the current path.
func (w *ftpWriter) flushAppend() error {
	if w.appendPath == "" || len(w.appendBuf) == 0 {
		return nil
	}
	if mkErr := w.mkdirAll(path.Dir(w.appendPath)); mkErr != nil {
		return mkErr
	}
	uploadPath := w.appendPath
	if w.dotRename {
		uploadPath = path.Join(path.Dir(w.appendPath), "."+path.Base(w.appendPath))
	}
	if err := w.conn.Stor(uploadPath, bytes.NewReader(w.appendBuf)); err != nil {
		_ = w.conn.Quit()
		w.conn = nil
		return fmt.Errorf("stor %v: %w", uploadPath, err)
	}
	if w.dotRename {
		if err := w.conn.Rename(uploadPath, w.appendPath); err != nil {
			_ = w.conn.Quit()
			w.conn = nil
			return fmt.Errorf("rename %v -> %v: %w", uploadPath, w.appendPath, err)
		}
	}
	w.appendBuf = nil
	w.appendPath = ""
	return nil
}

func (w *ftpWriter) mkdirAll(dir string) error {
	if dir == "." || dir == "/" {
		return nil
	}
	// Attempt to create; FTP has no MkdirAll, so walk the tree.
	parts := strings.Split(strings.TrimPrefix(dir, "/"), "/")
	cur := ""
	if strings.HasPrefix(dir, "/") {
		cur = "/"
	}
	for _, p := range parts {
		if p == "" {
			continue
		}
		if cur == "/" {
			cur = "/" + p
		} else {
			cur = path.Join(cur, p)
		}
		// MakeDir returns an error if the dir already exists on most servers; ignore it.
		_ = w.conn.MakeDir(cur)
	}
	return nil
}

func (w *ftpWriter) Close(ctx context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.conn == nil {
		return nil
	}
	_ = w.flushAppend()
	if err := w.conn.Quit(); err != nil {
		w.log.With("error", err).Error("Failed to quit FTP connection")
	}
	w.conn = nil
	return nil
}

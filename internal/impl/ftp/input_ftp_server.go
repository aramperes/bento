package ftp

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"strings"
	"sync"
	"time"

	ftpserver "github.com/fclairamb/ftpserverlib"
	"github.com/spf13/afero"

	"github.com/warpstreamlabs/bento/public/service"
)

const (
	ftpsFieldAddress          = "address"
	ftpsFieldBanner           = "banner"
	ftpsFieldUsers            = "users"
	ftpsFieldUsersUsername    = "username"
	ftpsFieldUsersPassword    = "password"
	ftpsFieldPassivePortRange = "passive_port_range"
	ftpsFieldPassivePortStart = "start"
	ftpsFieldPassivePortEnd   = "end"
	ftpsFieldPassivePublicIP  = "passive_public_ip"
	ftpsFieldDotRename        = "dot_rename"
	ftpsFieldListingRetention = "listing_retention"
	ftpsFieldTLS              = "tls"
	ftpsFieldTLSCertFile      = "cert_file"
	ftpsFieldTLSKeyFile       = "key_file"
)

func ftpServerInputSpec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Beta().
		Categories("Network").
		Summary(`Accepts file uploads over FTP and emits each upload as a message.`).
		Description(`Starts an FTP server that accepts file uploads (STOR). Each completed upload
is emitted as a Bento message containing the raw file bytes. Reading files
from the server is denied; directory listing is allowed.

## Dot-rename

When ` + "`dot_rename`" + ` is ` + "`true`" + `, files whose base name begins with ` + "`.`" + ` are held
in memory until the client renames them to a name without the leading dot.
This supports atomic-upload patterns used by rsync and similar tools.
If the dot file is deleted before being renamed the buffered data is discarded.

## Directory listing

Uploaded files remain visible in directory listings for the duration set by
` + "`listing_retention`" + ` (default ` + "`1m`" + `). This gives FTP clients the appearance of a
normal server without persisting anything to disk.

## Metadata

Each message has the following metadata fields:

` + "```" + `
- ftp_path         full upload path, e.g. /data/report.csv
- ftp_filename     base name, e.g. report.csv
- ftp_client_addr  remote address of the uploading client
` + "```").
		Fields(
			service.NewStringField(ftpsFieldAddress).
				Description("The address to listen on.").
				Default(":2121"),
			service.NewStringField(ftpsFieldBanner).
				Description("FTP server banner message sent to connecting clients.").
				Default("Bento FTP Server"),
			service.NewObjectListField(ftpsFieldUsers,
				service.NewStringField(ftpsFieldUsersUsername).
					Description("The username."),
				service.NewStringField(ftpsFieldUsersPassword).
					Description("The password.").
					Secret().
					Default(""),
			).
				Description("Users allowed to connect. At least one entry is required."),
			service.NewStringField(ftpsFieldPassivePublicIP).
				Description("Public IP address to advertise in PASV responses. Required when the server is behind NAT.").
				Default("").
				Advanced(),
			service.NewObjectField(ftpsFieldPassivePortRange,
				service.NewIntField(ftpsFieldPassivePortStart).
					Description("Start of the passive port range.").
					Default(0),
				service.NewIntField(ftpsFieldPassivePortEnd).
					Description("End of the passive port range.").
					Default(0),
			).
				Description("Optional port range for passive (PASV/EPSV) data connections. When both fields are 0 a random port is used.").
				Advanced(),
			service.NewBoolField(ftpsFieldDotRename).
				Description("When `true`, files whose base name begins with `.` are buffered and only emitted once the client renames them to a name without the leading dot. Deletions of dot files discard the buffered data.").
				Default(false),
			service.NewDurationField(ftpsFieldListingRetention).
				Description("How long uploaded files remain visible in directory listings.").
				Default("1m"),
			service.NewObjectField(ftpsFieldTLS,
				service.NewStringField(ftpsFieldTLSCertFile).
					Description("Path to the TLS certificate file (PEM).").
					Default(""),
				service.NewStringField(ftpsFieldTLSKeyFile).
					Description("Path to the TLS private key file (PEM).").
					Default(""),
			).
				Description("Optional TLS configuration for FTPS (AUTH TLS). Leave cert_file and key_file empty to disable TLS.").
				Advanced(),
			service.NewAutoRetryNacksToggleField(),
		)
}

func init() {
	err := service.RegisterBatchInput("ftp_server", ftpServerInputSpec(), func(conf *service.ParsedConfig, mgr *service.Resources) (service.BatchInput, error) {
		r, err := newFTPServerInputFromParsed(conf, mgr)
		if err != nil {
			return nil, err
		}
		return service.AutoRetryNacksBatchedToggled(conf, r)
	})
	if err != nil {
		panic(err)
	}
}

//------------------------------------------------------------------------------
// Input struct

type ftpServerUser struct {
	Username string
	Password string
}

type ftpServerInput struct {
	log   *service.Logger
	state *ftpServerState
	srv   *ftpserver.FtpServer

	address          string
	banner           string
	users            []ftpServerUser
	passivePortStart int
	passivePortEnd   int
	passivePublicIP  string
	dotRename        bool
	listingRetention time.Duration
	certFile         string
	keyFile          string

	startOnce sync.Once
	stopOnce  sync.Once
}

func newFTPServerInputFromParsed(conf *service.ParsedConfig, mgr *service.Resources) (*ftpServerInput, error) {
	r := &ftpServerInput{log: mgr.Logger()}
	var err error

	if r.address, err = conf.FieldString(ftpsFieldAddress); err != nil {
		return nil, err
	}
	if r.banner, err = conf.FieldString(ftpsFieldBanner); err != nil {
		return nil, err
	}
	if r.passivePublicIP, err = conf.FieldString(ftpsFieldPassivePublicIP); err != nil {
		return nil, err
	}
	if r.dotRename, err = conf.FieldBool(ftpsFieldDotRename); err != nil {
		return nil, err
	}
	if r.listingRetention, err = conf.FieldDuration(ftpsFieldListingRetention); err != nil {
		return nil, err
	}

	userList, err := conf.FieldObjectList(ftpsFieldUsers)
	if err != nil {
		return nil, err
	}
	for _, u := range userList {
		username, uerr := u.FieldString(ftpsFieldUsersUsername)
		if uerr != nil {
			return nil, uerr
		}
		password, _ := u.FieldString(ftpsFieldUsersPassword)
		r.users = append(r.users, ftpServerUser{Username: username, Password: password})
	}
	if len(r.users) == 0 {
		return nil, errors.New("ftp_server: at least one user must be configured")
	}

	pRange := conf.Namespace(ftpsFieldPassivePortRange)
	if r.passivePortStart, err = pRange.FieldInt(ftpsFieldPassivePortStart); err != nil {
		return nil, err
	}
	if r.passivePortEnd, err = pRange.FieldInt(ftpsFieldPassivePortEnd); err != nil {
		return nil, err
	}

	tlsConf := conf.Namespace(ftpsFieldTLS)
	if r.certFile, err = tlsConf.FieldString(ftpsFieldTLSCertFile); err != nil {
		return nil, err
	}
	if r.keyFile, err = tlsConf.FieldString(ftpsFieldTLSKeyFile); err != nil {
		return nil, err
	}

	r.state = &ftpServerState{
		msgCh:            make(chan *service.Message, 64),
		closeCh:          make(chan struct{}),
		log:              mgr.Logger(),
		dotRename:        r.dotRename,
		listingRetention: r.listingRetention,
		dirs:             map[string]bool{"/": true},
		files:            make(map[string]*ftpSrvFileEntry),
		pending:          make(map[string][]byte),
	}

	r.srv = ftpserver.NewFtpServer(&ftpMainDriver{input: r})
	return r, nil
}

func (r *ftpServerInput) Connect(ctx context.Context) error {
	var startErr error
	r.startOnce.Do(func() {
		if err := r.srv.Listen(); err != nil {
			startErr = fmt.Errorf("ftp_server listen: %w", err)
			return
		}
		go func() {
			if err := r.srv.Serve(); err != nil && !errors.Is(err, io.EOF) {
				r.log.Errorf("FTP server error: %v", err)
			}
		}()
		go r.state.gcLoop(r.state.closeCh)
		r.log.Infof("FTP server listening on %s", r.address)
	})
	return startErr
}

func (r *ftpServerInput) ReadBatch(ctx context.Context) (service.MessageBatch, service.AckFunc, error) {
	select {
	case msg := <-r.state.msgCh:
		return service.MessageBatch{msg}, func(ctx context.Context, err error) error { return nil }, nil
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	}
}

func (r *ftpServerInput) Close(ctx context.Context) error {
	r.stopOnce.Do(func() {
		close(r.state.closeCh)
		_ = r.srv.Stop()
	})
	return nil
}

//------------------------------------------------------------------------------
// Shared state

type ftpSrvFileEntry struct {
	size     int64
	uploaded time.Time
}

type ftpServerState struct {
	mu               sync.Mutex
	msgCh            chan *service.Message
	closeCh          chan struct{}
	log              *service.Logger
	dotRename        bool
	listingRetention time.Duration

	dirs    map[string]bool
	files   map[string]*ftpSrvFileEntry
	pending map[string][]byte // dotpath → data waiting for rename
}

func (s *ftpServerState) emitMessage(filePath string, data []byte, clientAddr string) {
	msg := service.NewMessage(data)
	msg.MetaSetMut("ftp_path", filePath)
	msg.MetaSetMut("ftp_filename", path.Base(filePath))
	if clientAddr != "" {
		msg.MetaSetMut("ftp_client_addr", clientAddr)
	}

	s.mu.Lock()
	s.files[filePath] = &ftpSrvFileEntry{size: int64(len(data)), uploaded: time.Now()}
	s.mu.Unlock()

	select {
	case s.msgCh <- msg:
	case <-s.closeCh:
	}
}

func (s *ftpServerState) gcLoop(done <-chan struct{}) {
	t := time.NewTicker(30 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			cutoff := time.Now().Add(-s.listingRetention)
			s.mu.Lock()
			for p, e := range s.files {
				if e.uploaded.Before(cutoff) {
					delete(s.files, p)
				}
			}
			s.mu.Unlock()
		case <-done:
			return
		}
	}
}

//------------------------------------------------------------------------------
// MainDriver

type ftpMainDriver struct {
	input *ftpServerInput
}

func (d *ftpMainDriver) GetSettings() (*ftpserver.Settings, error) {
	s := &ftpserver.Settings{
		ListenAddr:             d.input.address,
		Banner:                 d.input.banner,
		DisableActiveMode:      true,
		DisableASCIIConversion: true,
		DisableSite:            true,
		DefaultTransferType:    ftpserver.TransferTypeBinary,
	}
	if d.input.passivePublicIP != "" {
		s.PublicHost = d.input.passivePublicIP
	}
	if d.input.passivePortStart > 0 && d.input.passivePortEnd > 0 {
		s.PassiveTransferPortRange = ftpserver.PortRange{
			Start: d.input.passivePortStart,
			End:   d.input.passivePortEnd,
		}
	}
	return s, nil
}

func (d *ftpMainDriver) ClientConnected(cc ftpserver.ClientContext) (string, error) {
	d.input.log.Debugf("FTP client connected: %s", cc.RemoteAddr())
	return d.input.banner, nil
}

func (d *ftpMainDriver) ClientDisconnected(cc ftpserver.ClientContext) {
	d.input.log.Debugf("FTP client disconnected: %s", cc.RemoteAddr())
}

var errFTPSrvAuthFailed = errors.New("invalid username or password")

func (d *ftpMainDriver) AuthUser(cc ftpserver.ClientContext, user, pass string) (ftpserver.ClientDriver, error) {
	for _, u := range d.input.users {
		if u.Username == user && u.Password == pass {
			return &ftpSrvClientDriver{
				state:      d.input.state,
				clientAddr: cc.RemoteAddr().String(),
			}, nil
		}
	}
	return nil, errFTPSrvAuthFailed
}

var errFTPSrvNoTLS = errors.New("TLS not configured")

func (d *ftpMainDriver) GetTLSConfig() (*tls.Config, error) {
	if d.input.certFile == "" || d.input.keyFile == "" {
		return nil, errFTPSrvNoTLS
	}
	cert, err := tls.LoadX509KeyPair(d.input.certFile, d.input.keyFile)
	if err != nil {
		return nil, fmt.Errorf("load TLS keypair: %w", err)
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
	}, nil
}

//------------------------------------------------------------------------------
// ClientDriver — implements ftpserver.ClientDriver (afero.Fs) plus extensions

type ftpSrvClientDriver struct {
	state      *ftpServerState
	clientAddr string
}

// afero.Fs — stubs for operations we don't support or delegate to extensions.
func (d *ftpSrvClientDriver) Name() string { return "ftp_server" }
func (d *ftpSrvClientDriver) Create(name string) (afero.File, error) {
	return nil, os.ErrPermission
}
func (d *ftpSrvClientDriver) Open(name string) (afero.File, error) {
	return nil, os.ErrPermission
}
func (d *ftpSrvClientDriver) OpenFile(_ string, _ int, _ os.FileMode) (afero.File, error) {
	return nil, os.ErrPermission
}
func (d *ftpSrvClientDriver) Chmod(_ string, _ os.FileMode) error       { return nil }
func (d *ftpSrvClientDriver) Chown(_ string, _, _ int) error            { return nil }
func (d *ftpSrvClientDriver) Chtimes(_ string, _, _ time.Time) error    { return nil }
func (d *ftpSrvClientDriver) RemoveAll(name string) error               { return d.Remove(name) }

func (d *ftpSrvClientDriver) Stat(name string) (os.FileInfo, error) {
	name = path.Clean(name)
	d.state.mu.Lock()
	defer d.state.mu.Unlock()

	if d.state.dirs[name] {
		return &ftpSrvDirInfo{name: path.Base(name)}, nil
	}
	if e, ok := d.state.files[name]; ok {
		return &ftpSrvFileInfo{name: path.Base(name), size: e.size, mod: e.uploaded}, nil
	}
	if _, ok := d.state.pending[name]; ok {
		return &ftpSrvFileInfo{name: path.Base(name)}, nil
	}
	return nil, os.ErrNotExist
}

func (d *ftpSrvClientDriver) Mkdir(name string, _ os.FileMode) error {
	name = path.Clean(name)
	d.state.mu.Lock()
	d.state.dirs[name] = true
	d.state.mu.Unlock()
	return nil
}

func (d *ftpSrvClientDriver) MkdirAll(name string, _ os.FileMode) error {
	p := "/"
	for _, part := range strings.Split(strings.TrimPrefix(path.Clean(name), "/"), "/") {
		if part == "" {
			continue
		}
		p = path.Join(p, part)
		d.state.mu.Lock()
		d.state.dirs[p] = true
		d.state.mu.Unlock()
	}
	return nil
}

func (d *ftpSrvClientDriver) Remove(name string) error {
	name = path.Clean(name)
	d.state.mu.Lock()
	defer d.state.mu.Unlock()

	if d.state.dotRename && strings.HasPrefix(path.Base(name), ".") {
		delete(d.state.pending, name)
	}
	delete(d.state.files, name)
	delete(d.state.dirs, name)
	return nil
}

func (d *ftpSrvClientDriver) Rename(oldname, newname string) error {
	oldname = path.Clean(oldname)
	newname = path.Clean(newname)

	d.state.mu.Lock()

	if d.state.dotRename && strings.HasPrefix(path.Base(oldname), ".") {
		data, ok := d.state.pending[oldname]
		if ok {
			delete(d.state.pending, oldname)
			delete(d.state.files, oldname)
			d.state.mu.Unlock()
			d.state.emitMessage(newname, data, d.clientAddr)
			return nil
		}
	}

	// Non-dot rename: move entries.
	if e, ok := d.state.files[oldname]; ok {
		delete(d.state.files, oldname)
		d.state.files[newname] = e
	}
	if d.state.dirs[oldname] {
		delete(d.state.dirs, oldname)
		d.state.dirs[newname] = true
	}

	d.state.mu.Unlock()
	return nil
}

// ClientDriverExtentionFileTransfer — intercepts STOR/RETR.
func (d *ftpSrvClientDriver) GetHandle(name string, flags int, _ int64) (ftpserver.FileTransfer, error) {
	name = path.Clean(name)

	if flags == os.O_RDONLY {
		return nil, fmt.Errorf("%w: reading files is not supported on this server", os.ErrPermission)
	}

	// Auto-create parent directory so CWD/LIST works for the upload path.
	if parentDir := path.Dir(name); parentDir != "" && parentDir != "." {
		d.state.mu.Lock()
		d.state.dirs[parentDir] = true
		d.state.mu.Unlock()
	}

	return &ftpSrvUploadHandle{
		path:       name,
		state:      d.state,
		clientAddr: d.clientAddr,
	}, nil
}

// ClientDriverExtensionFileList — directory listing.
func (d *ftpSrvClientDriver) ReadDir(name string) ([]os.FileInfo, error) {
	name = path.Clean(name)

	d.state.mu.Lock()
	defer d.state.mu.Unlock()

	if !d.state.dirs[name] {
		return nil, os.ErrNotExist
	}

	var entries []os.FileInfo
	seen := make(map[string]bool)

	// Sub-directories.
	for dir := range d.state.dirs {
		if dir == "/" || dir == name {
			continue
		}
		if path.Dir(dir) == name {
			base := path.Base(dir)
			if !seen[base] {
				seen[base] = true
				entries = append(entries, &ftpSrvDirInfo{name: base})
			}
		}
	}

	// Recently uploaded files.
	for filePath, e := range d.state.files {
		if path.Dir(filePath) == name {
			entries = append(entries, &ftpSrvFileInfo{
				name: path.Base(filePath),
				size: e.size,
				mod:  e.uploaded,
			})
		}
	}

	return entries, nil
}

//------------------------------------------------------------------------------
// Upload handle — implements ftpserver.FileTransfer + FileTransferError

type ftpSrvUploadHandle struct {
	mu         sync.Mutex
	path       string
	buf        bytes.Buffer
	state      *ftpServerState
	clientAddr string
	txErr      error
	closed     bool
}

func (h *ftpSrvUploadHandle) Read(p []byte) (int, error) { return 0, io.EOF }

func (h *ftpSrvUploadHandle) Write(p []byte) (int, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.buf.Write(p)
}

// Seek is required by the FileTransfer interface (for REST command support).
// We accept any seek but only use the data written after it.
func (h *ftpSrvUploadHandle) Seek(offset int64, _ int) (int64, error) {
	return offset, nil
}

// TransferError is called before Close when the transfer was interrupted.
func (h *ftpSrvUploadHandle) TransferError(err error) {
	h.mu.Lock()
	h.txErr = err
	h.mu.Unlock()
}

func (h *ftpSrvUploadHandle) Close() error {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil
	}
	h.closed = true
	txErr := h.txErr
	data := make([]byte, h.buf.Len())
	copy(data, h.buf.Bytes())
	h.mu.Unlock()

	if txErr != nil {
		// Transfer was interrupted — clean up any in-progress state.
		h.state.mu.Lock()
		delete(h.state.pending, h.path)
		delete(h.state.files, h.path)
		h.state.mu.Unlock()
		return nil
	}

	isDot := h.state.dotRename && strings.HasPrefix(path.Base(h.path), ".")
	if isDot {
		h.state.mu.Lock()
		h.state.pending[h.path] = data
		h.state.files[h.path] = &ftpSrvFileEntry{size: int64(len(data)), uploaded: time.Now()}
		h.state.mu.Unlock()
	} else {
		h.state.emitMessage(h.path, data, h.clientAddr)
	}

	return nil
}

//------------------------------------------------------------------------------
// os.FileInfo implementations

type ftpSrvDirInfo struct{ name string }

func (d *ftpSrvDirInfo) Name() string       { return d.name }
func (d *ftpSrvDirInfo) Size() int64        { return 4096 }
func (d *ftpSrvDirInfo) Mode() os.FileMode  { return os.ModeDir | 0o755 }
func (d *ftpSrvDirInfo) ModTime() time.Time { return time.Time{} }
func (d *ftpSrvDirInfo) IsDir() bool        { return true }
func (d *ftpSrvDirInfo) Sys() any           { return nil }

type ftpSrvFileInfo struct {
	name string
	size int64
	mod  time.Time
}

func (f *ftpSrvFileInfo) Name() string       { return f.name }
func (f *ftpSrvFileInfo) Size() int64        { return f.size }
func (f *ftpSrvFileInfo) Mode() os.FileMode  { return 0o644 }
func (f *ftpSrvFileInfo) ModTime() time.Time { return f.mod }
func (f *ftpSrvFileInfo) IsDir() bool        { return false }
func (f *ftpSrvFileInfo) Sys() any           { return nil }

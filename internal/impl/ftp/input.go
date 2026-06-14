package ftp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"
	"sync"
	"time"

	goftp "github.com/jlaffaye/ftp"

	"github.com/warpstreamlabs/bento/public/service"
	"github.com/warpstreamlabs/bento/public/service/codec"
)

const (
	fiFieldAddress             = "address"
	fiFieldUsername            = "username"
	fiFieldPassword            = "password"
	fiFieldPassive             = "passive"
	fiFieldTimeout             = "timeout"
	fiFieldPaths               = "paths"
	fiFieldIgnorePrefix        = "ignore_prefix"
	fiFieldIgnoreSuffix        = "ignore_suffix"
	fiFieldDeleteOnFinish      = "delete_on_finish"
	fiFieldWatcher             = "watcher"
	fiFieldWatcherEnabled      = "enabled"
	fiFieldWatcherMinimumAge   = "minimum_age"
	fiFieldWatcherPollInterval = "poll_interval"
	fiFieldWatcherCache        = "cache"
)

func ftpInputSpec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Beta().
		Categories("Network").
		Summary(`Consumes files from an FTP server.`).
		Description(`
Downloads files from an FTP server. Passive mode (PASV/EPSV) is used by default,
which is compatible with most firewalls and NAT environments. Set `+"`passive`"+` to
`+"`false`"+` to disable EPSV and restrict to PASV only.

## Metadata

This input adds the following metadata fields to each message:

`+"```"+`
- ftp_path
`+"```"+`

You can access these metadata fields using [function interpolation](/docs/configuration/interpolation#bloblang-queries).`).
		Fields(
			service.NewStringField(fiFieldAddress).
				Description("The address (`host:port`) of the FTP server to connect to.").
				Example("ftp.example.com:21"),
			service.NewStringField(fiFieldUsername).
				Description("The username for authentication.").
				Default("anonymous"),
			service.NewStringField(fiFieldPassword).
				Description("The password for authentication.").
				Secret().
				Default(""),
			service.NewBoolField(fiFieldPassive).
				Description("Use passive transfer mode. When `true` (default) EPSV is attempted first, falling back to PASV. When `false` only PASV is used.").
				Default(true),
			service.NewDurationField(fiFieldTimeout).
				Description("Dial and command timeout.").
				Default("30s"),
			service.NewStringListField(fiFieldPaths).
				Description("A list of paths to consume sequentially. Glob patterns are supported (e.g. `/data/*.csv`)."),
			service.NewStringField(fiFieldIgnorePrefix).
				Description("If non-empty, files whose base name starts with this prefix are skipped.").
				Default(""),
			service.NewStringField(fiFieldIgnoreSuffix).
				Description("If non-empty, files whose base name ends with this suffix are skipped.").
				Default(""),
			service.NewAutoRetryNacksToggleField(),
		).
		Fields(codec.DeprecatedCodecFields("to_the_end")...).
		Fields(
			service.NewBoolField(fiFieldDeleteOnFinish).
				Description("Whether to delete files from the server once they are processed.").
				Advanced().
				Default(false),
			service.NewObjectField(fiFieldWatcher,
				service.NewBoolField(fiFieldWatcherEnabled).
					Description("Whether file watching is enabled.").
					Default(false),
				service.NewDurationField(fiFieldWatcherMinimumAge).
					Description("The minimum period of time since a file was last updated before attempting to consume it.").
					Default("1s").
					Examples("10s", "1m", "10m"),
				service.NewDurationField(fiFieldWatcherPollInterval).
					Description("The interval between each scan of the target paths for new files.").
					Default("1s").
					Examples("100ms", "1s"),
				service.NewStringField(fiFieldWatcherCache).
					Description("A [cache resource](/docs/components/caches/about) for storing the paths of files already consumed.").
					Default(""),
			).Description("An optional mode where the input periodically scans the target paths for new files."),
		)
}

func init() {
	err := service.RegisterBatchInput("ftp_client", ftpInputSpec(), func(conf *service.ParsedConfig, mgr *service.Resources) (service.BatchInput, error) {
		r, err := newFTPReaderFromParsed(conf, mgr)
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

type ftpReader struct {
	log *service.Logger
	mgr *service.Resources

	// Config
	address        string
	username       string
	password       string
	passive        bool
	timeout        time.Duration
	paths          []string
	ignorePrefix   string
	ignoreSuffix   string
	scannerCtor    codec.DeprecatedFallbackCodec
	deleteOnFinish bool

	watcherEnabled      bool
	watcherCache        string
	watcherPollInterval time.Duration
	watcherMinAge       time.Duration

	// State
	mu           sync.Mutex
	conn         *goftp.ServerConn
	scanner      codec.DeprecatedFallbackStream
	currentPath  string
	pathProvider ftpPathProvider
}

func newFTPReaderFromParsed(conf *service.ParsedConfig, mgr *service.Resources) (r *ftpReader, err error) {
	r = &ftpReader{
		log: mgr.Logger(),
		mgr: mgr,
	}
	if r.address, err = conf.FieldString(fiFieldAddress); err != nil {
		return
	}
	if r.username, err = conf.FieldString(fiFieldUsername); err != nil {
		return
	}
	if r.password, err = conf.FieldString(fiFieldPassword); err != nil {
		return
	}
	if r.passive, err = conf.FieldBool(fiFieldPassive); err != nil {
		return
	}
	if r.timeout, err = conf.FieldDuration(fiFieldTimeout); err != nil {
		return
	}
	if r.paths, err = conf.FieldStringList(fiFieldPaths); err != nil {
		return
	}
	if r.ignorePrefix, err = conf.FieldString(fiFieldIgnorePrefix); err != nil {
		return
	}
	if r.ignoreSuffix, err = conf.FieldString(fiFieldIgnoreSuffix); err != nil {
		return
	}
	if r.scannerCtor, err = codec.DeprecatedCodecFromParsed(conf); err != nil {
		return
	}
	if r.deleteOnFinish, err = conf.FieldBool(fiFieldDeleteOnFinish); err != nil {
		return
	}

	wConf := conf.Namespace(fiFieldWatcher)
	if r.watcherEnabled, _ = wConf.FieldBool(fiFieldWatcherEnabled); r.watcherEnabled {
		if r.watcherCache, err = wConf.FieldString(fiFieldWatcherCache); err != nil {
			return
		}
		if r.watcherPollInterval, err = wConf.FieldDuration(fiFieldWatcherPollInterval); err != nil {
			return
		}
		if r.watcherMinAge, err = wConf.FieldDuration(fiFieldWatcherMinimumAge); err != nil {
			return
		}
		if !mgr.HasCache(r.watcherCache) {
			return nil, fmt.Errorf("cache resource '%v' was not found", r.watcherCache)
		}
	}
	return
}

func (r *ftpReader) Connect(ctx context.Context) (err error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.scanner != nil {
		return nil
	}

	if r.conn == nil {
		if r.conn, err = dial(r.address, r.username, r.password, r.passive, r.timeout); err != nil {
			return
		}
	}

	if r.pathProvider == nil {
		if r.pathProvider, err = r.newPathProvider(ctx); err != nil {
			return
		}
	}

	var nextPath string
	var resp *goftp.Response
	for {
		nextPath, err = r.pathProvider.Next(ctx, r.conn)
		if err != nil {
			if errors.Is(err, errFTPEndOfPaths) {
				err = service.ErrEndOfInput
			}
			return
		}

		resp, err = r.conn.Retr(nextPath)
		if err != nil {
			r.log.With("path", nextPath, "err", err.Error()).Warn("Unable to retrieve file, skipping")
			_ = r.pathProvider.Ack(ctx, nextPath, err)
			// Reconnect if the control connection dropped.
			if r.conn != nil {
				_ = r.conn.Quit()
				r.conn = nil
			}
			if r.conn, err = dial(r.address, r.username, r.password, r.passive, r.timeout); err != nil {
				return
			}
			continue
		}
		break
	}

	details := service.NewScannerSourceDetails()
	details.SetName(nextPath)

	if r.scanner, err = r.scannerCtor.Create(resp, func(ctx context.Context, aErr error) error {
		_ = resp.Close()
		_ = r.pathProvider.Ack(ctx, nextPath, aErr)
		if aErr != nil {
			return nil
		}
		if r.deleteOnFinish {
			r.mu.Lock()
			conn := r.conn
			r.mu.Unlock()
			if conn == nil {
				var delConn *goftp.ServerConn
				if delConn, err = dial(r.address, r.username, r.password, r.passive, r.timeout); err != nil {
					return fmt.Errorf("obtain connection for delete: %w", err)
				}
				defer func() { _ = delConn.Quit() }()
				conn = delConn
			}
			if delErr := conn.Delete(nextPath); delErr != nil {
				return fmt.Errorf("delete %v: %w", nextPath, delErr)
			}
		}
		return nil
	}, details); err != nil {
		_ = resp.Close()
		_ = r.pathProvider.Ack(ctx, nextPath, err)
		return
	}

	r.currentPath = nextPath
	r.log.Debugf("Consuming from file '%v'", nextPath)
	return
}

func (r *ftpReader) ReadBatch(ctx context.Context) (service.MessageBatch, service.AckFunc, error) {
	r.mu.Lock()
	scanner := r.scanner
	currentPath := r.currentPath
	r.mu.Unlock()

	if scanner == nil {
		return nil, nil, service.ErrNotConnected
	}

	parts, codecAckFn, err := scanner.NextBatch(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		_ = scanner.Close(ctx)
		r.mu.Lock()
		if r.currentPath == currentPath {
			r.scanner = nil
			r.currentPath = ""
		}
		r.mu.Unlock()
		if errors.Is(err, io.EOF) {
			err = service.ErrNotConnected
		}
		return nil, nil, err
	}

	for _, part := range parts {
		part.MetaSetMut("ftp_path", currentPath)
	}

	return parts, func(ctx context.Context, res error) error {
		return codecAckFn(ctx, res)
	}, nil
}

func (r *ftpReader) Close(ctx context.Context) error {
	r.mu.Lock()
	scanner := r.scanner
	r.scanner = nil
	conn := r.conn
	r.conn = nil
	r.paths = nil
	r.mu.Unlock()

	if scanner != nil {
		if err := scanner.Close(ctx); err != nil {
			r.log.With("error", err).Warn("Failed to close consumed file")
		}
	}
	if conn != nil {
		if err := conn.Quit(); err != nil {
			r.log.With("error", err).Error("Failed to quit FTP connection")
		}
	}
	return nil
}

//------------------------------------------------------------------------------
// Path providers

var errFTPEndOfPaths = errors.New("end of paths")

type ftpPathProvider interface {
	Next(context.Context, *goftp.ServerConn) (string, error)
	Ack(context.Context, string, error) error
}

func ftpGlob(conn *goftp.ServerConn, pattern string) ([]string, error) {
	dir := path.Dir(pattern)
	entries, err := conn.NameList(dir)
	if err != nil {
		return nil, err
	}

	var matches []string
	for _, entry := range entries {
		// NameList may return bare names or full paths depending on server.
		fullPath := entry
		if !strings.HasPrefix(entry, "/") {
			fullPath = path.Join(dir, entry)
		}
		matched, err := path.Match(pattern, fullPath)
		if err != nil {
			return nil, err
		}
		if matched {
			matches = append(matches, fullPath)
		}
		// Also try matching against the bare name in case the server returned full paths.
		if !matched {
			if matched2, _ := path.Match(path.Base(pattern), path.Base(fullPath)); matched2 {
				matches = append(matches, fullPath)
			}
		}
	}
	return matches, nil
}

type staticFTPPathProvider struct {
	paths []string
}

func (s *staticFTPPathProvider) Next(_ context.Context, _ *goftp.ServerConn) (string, error) {
	if len(s.paths) == 0 {
		return "", errFTPEndOfPaths
	}
	next := s.paths[0]
	s.paths = s.paths[1:]
	return next, nil
}

func (s *staticFTPPathProvider) Ack(context.Context, string, error) error { return nil }

type watcherFTPPathProvider struct {
	mgr          *service.Resources
	cacheName    string
	pollInterval time.Duration
	minAge       time.Duration
	targetPaths  []string
	ignorePrefix string
	ignoreSuffix string

	expandedPaths []string
	nextPoll      time.Time
	followUpPoll  bool
}

func (w *watcherFTPPathProvider) Next(ctx context.Context, conn *goftp.ServerConn) (string, error) {
	if len(w.expandedPaths) > 0 {
		next := w.expandedPaths[0]
		w.expandedPaths = w.expandedPaths[1:]
		return next, nil
	}

	if waitFor := time.Until(w.nextPoll); waitFor > 0 {
		w.nextPoll = time.Now().Add(w.pollInterval)
		select {
		case <-time.After(waitFor):
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}

	if cerr := w.mgr.AccessCache(ctx, w.cacheName, func(cache service.Cache) {
		for _, p := range w.targetPaths {
			paths, err := ftpGlob(conn, p)
			if err != nil {
				w.mgr.Logger().With("error", err, "path", p).Warn("Failed to scan files from path")
				continue
			}
			for _, filePath := range paths {
				base := path.Base(filePath)
				if w.ignorePrefix != "" && strings.HasPrefix(base, w.ignorePrefix) {
					continue
				}
				if w.ignoreSuffix != "" && strings.HasSuffix(base, w.ignoreSuffix) {
					continue
				}
				// Check min-age via LIST.
				entries, lerr := conn.List(path.Dir(filePath))
				if lerr == nil {
					for _, e := range entries {
						if path.Base(e.Name) == path.Base(filePath) || e.Name == filePath {
							if time.Since(e.Time) < w.minAge {
								goto skipFile
							}
							break
						}
					}
				}

				if v, err := cache.Get(ctx, filePath); errors.Is(err, service.ErrKeyNotFound) || (!w.followUpPoll && string(v) == "!") {
					w.expandedPaths = append(w.expandedPaths, filePath)
					if err = cache.Set(ctx, filePath, []byte("!"), nil); err != nil {
						w.mgr.Logger().With("error", err, "path", filePath).Warn("Failed to mark path as pending")
					}
				}
			skipFile:
			}
		}
	}); cerr != nil {
		return "", fmt.Errorf("error obtaining cache: %v", cerr)
	}

	w.followUpPoll = true
	return w.Next(ctx, conn)
}

func (w *watcherFTPPathProvider) Ack(ctx context.Context, name string, err error) (outErr error) {
	if cerr := w.mgr.AccessCache(ctx, w.cacheName, func(cache service.Cache) {
		if err == nil {
			outErr = cache.Set(ctx, name, []byte("@"), nil)
		} else {
			_ = cache.Delete(ctx, name)
		}
	}); cerr != nil {
		outErr = cerr
	}
	return
}

func (r *ftpReader) newPathProvider(ctx context.Context) (ftpPathProvider, error) {
	if !r.watcherEnabled {
		var filepaths []string
		for _, p := range r.paths {
			paths, err := ftpGlob(r.conn, p)
			if err != nil {
				r.log.Warnf("Failed to scan files from path %v: %v", p, err)
				continue
			}
			for _, fp := range paths {
				base := path.Base(fp)
				if r.ignorePrefix != "" && strings.HasPrefix(base, r.ignorePrefix) {
					continue
				}
				if r.ignoreSuffix != "" && strings.HasSuffix(base, r.ignoreSuffix) {
					continue
				}
				filepaths = append(filepaths, fp)
			}
		}
		return &staticFTPPathProvider{paths: filepaths}, nil
	}

	return &watcherFTPPathProvider{
		mgr:          r.mgr,
		cacheName:    r.watcherCache,
		pollInterval: r.watcherPollInterval,
		minAge:       r.watcherMinAge,
		targetPaths:  r.paths,
		ignorePrefix: r.ignorePrefix,
		ignoreSuffix: r.ignoreSuffix,
	}, nil
}

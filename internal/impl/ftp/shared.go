package ftp

import (
	"fmt"
	"time"

	goftp "github.com/jlaffaye/ftp"
)

func dial(address, username, password string, passive bool, timeout time.Duration) (*goftp.ServerConn, error) {
	opts := []goftp.DialOption{
		goftp.DialWithTimeout(timeout),
	}
	if !passive {
		// Disable EPSV (extended passive) and fall back to PASV only.
		// The library always uses passive mode; this option affects whether
		// EPSV is attempted before PASV.
		opts = append(opts, goftp.DialWithDisabledEPSV(true))
	}

	conn, err := goftp.Dial(address, opts...)
	if err != nil {
		return nil, fmt.Errorf("dial %s: %w", address, err)
	}

	if err := conn.Login(username, password); err != nil {
		_ = conn.Quit()
		return nil, fmt.Errorf("login: %w", err)
	}

	return conn, nil
}

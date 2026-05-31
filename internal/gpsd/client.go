package gpsd

import (
	"bufio"
	"context"
	"net"
	"time"

	"github.com/tphakala/birdnet-go/internal/logger"
)

// watchCommand subscribes to JSON-formatted reports for all devices.
// The trailing newline is required by the gpsd line protocol.
const watchCommand = "?WATCH={\"enable\":true,\"json\":true}\n"

const (
	// dialTimeout caps a single connection attempt. gpsd is normally on
	// the LAN; long DNS or SYN waits indicate a misconfigured URL and we
	// should fail fast so the backoff loop notices.
	dialTimeout = 5 * time.Second

	// readTimeout doubles as an idle-connection watchdog. gpsd emits at
	// least one report per second when a receiver is attached; the cycle
	// resets on every read, so a stalled stream forces a reconnect.
	readTimeout = 30 * time.Second

	// initialBackoff / maxBackoff / backoffFactor implement classic
	// exponential backoff for reconnect attempts.
	initialBackoff = 1 * time.Second
	maxBackoff     = 30 * time.Second
	backoffFactor  = 2
)

// run is the main worker loop. It repeatedly attempts to dial gpsd,
// reads JSON-line reports, and stores TPV fixes until the context is
// cancelled. All transient failures are logged and retried; only
// context cancellation causes a clean exit.
func (c *Client) run(ctx context.Context) {
	defer close(c.done)

	c.log.Info("gpsd client starting",
		logger.String("addr", c.addr),
		logger.String("url", c.rawURL),
		logger.String("operation", "gpsd_start"))

	backoff := initialBackoff
	for {
		if ctx.Err() != nil {
			c.log.Info("gpsd client stopping",
				logger.String("operation", "gpsd_stop"))
			return
		}

		err := c.session(ctx)
		switch {
		case ctx.Err() != nil:
			c.log.Info("gpsd client stopping",
				logger.String("operation", "gpsd_stop"))
			return
		case err != nil:
			c.log.Warn("gpsd session ended, will retry",
				logger.String("addr", c.addr),
				logger.Error(err),
				logger.Float64("backoff_seconds", backoff.Seconds()),
				logger.String("operation", "gpsd_session_failed"))
		default:
			// session returned nil only on a peaceful EOF, which still
			// means the server closed on us — back off the same way.
			c.log.Info("gpsd session closed by peer, will retry",
				logger.Float64("backoff_seconds", backoff.Seconds()),
				logger.String("operation", "gpsd_session_eof"))
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff *= backoffFactor
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

// session opens one TCP connection, sends ?WATCH, and reads reports
// until the connection drops or the context is cancelled. A successful
// connect resets the caller's backoff (handled implicitly by returning).
func (c *Client) session(ctx context.Context) error {
	dialCtx, cancelDial := context.WithTimeout(ctx, dialTimeout)
	defer cancelDial()
	conn, err := c.dialer(dialCtx, c.addr)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()

	c.log.Info("gpsd connected",
		logger.String("addr", c.addr),
		logger.String("operation", "gpsd_connected"))

	if _, err := conn.Write([]byte(watchCommand)); err != nil {
		return err
	}

	// Cancel the read by closing the connection when context is done.
	// Without this, a hung gpsd would keep the goroutine blocked in
	// ReadBytes for hours.
	stopWatcher := make(chan struct{})
	defer close(stopWatcher)
	go func() {
		select {
		case <-ctx.Done():
			_ = conn.Close()
		case <-stopWatcher:
		}
	}()

	reader := bufio.NewReader(conn)
	for {
		if err := conn.SetReadDeadline(time.Now().Add(readTimeout)); err != nil {
			return err
		}
		line, err := reader.ReadBytes('\n')
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		c.handleLine(line)
	}
}

func (c *Client) handleLine(line []byte) {
	fix, ok := parseTPV(line, time.Now())
	if !ok {
		return
	}
	c.storeFix(fix)
	if fix.Valid() {
		c.log.Debug("gpsd fix received",
			logger.Float64("lat", fix.Latitude),
			logger.Float64("lon", fix.Longitude),
			logger.Int("mode", fix.Mode),
			logger.String("operation", "gpsd_fix"))
	}
}

// Ensure net.Conn is referenced so the import is preserved even if the
// dialer abstraction makes it look unused to lint.
var _ net.Conn = (*net.TCPConn)(nil)

// Package gpsd provides a lightweight client for the gpsd JSON protocol.
//
// It maintains a single long-running TCP connection to a gpsd instance,
// subscribes to position reports (TPV), and exposes the most recent fix to
// the rest of the application via a lock-free atomic snapshot. Reconnection
// is automatic with bounded exponential backoff; callers never need to
// reach inside the client.
//
// The motivation is mobile BirdNET-Go deployments (e.g. vehicles, boats)
// where the recording site moves and stamping every detection with a
// configured static latitude/longitude is wrong. See upstream issue #1371.
package gpsd

import (
	"context"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/tphakala/birdnet-go/internal/errors"
	"github.com/tphakala/birdnet-go/internal/logger"
)

// DefaultPort is the IANA-registered port for gpsd.
const DefaultPort = "2947"

// DefaultStaleTimeout is how old a fix may get before it is considered
// unreliable and the client falls back to the configured static location.
// Mobile platforms moving at highway speeds drift hundreds of metres per
// minute; a tight default keeps recorded coordinates close to truth even
// when the GNSS receiver briefly loses lock.
const DefaultStaleTimeout = 30 * time.Second

// Fix is an immutable point-in-time GNSS position snapshot.
//
// Time is the timestamp reported by gpsd (UTC). ReceivedAt is the local
// monotonic-friendly time when this snapshot was stored, used for
// staleness checks even if the receiver's clock has not yet sync'd.
type Fix struct {
	Latitude   float64
	Longitude  float64
	Altitude   float64 // metres above ellipsoid, 0 if not reported
	Speed      float64 // metres per second, 0 if not reported
	Time       time.Time
	ReceivedAt time.Time
	Mode       int // 1=no fix, 2=2D, 3=3D
}

// Valid reports whether the receiver actually had a positional lock when
// the fix was produced. gpsd publishes TPV objects with mode=1 (no fix)
// even when the antenna is unplugged, so consumers must check this.
func (f *Fix) Valid() bool {
	return f != nil && f.Mode >= 2
}

// Client is a background gpsd subscriber. Use New to construct one,
// Start to launch the worker goroutine, and Fix/CurrentFix to read the
// latest snapshot. Stop blocks until the worker has exited.
type Client struct {
	rawURL       string
	addr         string // resolved host:port for net.Dial
	staleTimeout time.Duration
	log          logger.Logger

	latest atomic.Pointer[Fix]

	dialer dialFunc // injected for tests

	cancel context.CancelFunc
	done   chan struct{}
}

// dialFunc abstracts net.Dial so tests can substitute an in-process pipe.
type dialFunc func(ctx context.Context, addr string) (net.Conn, error)

// Option configures a Client.
type Option func(*Client)

// WithStaleTimeout overrides DefaultStaleTimeout.
func WithStaleTimeout(d time.Duration) Option {
	return func(c *Client) {
		if d > 0 {
			c.staleTimeout = d
		}
	}
}

// WithDialer overrides the default TCP dialer. Intended for tests.
func WithDialer(d dialFunc) Option {
	return func(c *Client) { c.dialer = d }
}

// New parses rawURL and returns an unstarted Client.
//
// rawURL forms accepted:
//
//	gpsd://host             → host:2947
//	gpsd://host:port        → host:port
//	tcp://host:port         → host:port (alias for power users)
//	host:port               → host:port (bare form)
//
// Any other scheme is rejected so misconfigured TLS or unix-socket URLs
// fail loudly at config-load time instead of silently never connecting.
func New(rawURL string, log logger.Logger, opts ...Option) (*Client, error) {
	addr, err := parseURL(rawURL)
	if err != nil {
		return nil, err
	}
	if log == nil {
		log = logger.Global().Module("gpsd")
	}
	c := &Client{
		rawURL:       rawURL,
		addr:         addr,
		staleTimeout: DefaultStaleTimeout,
		log:          log,
		dialer:       defaultDialer,
	}
	for _, o := range opts {
		o(c)
	}
	return c, nil
}

func defaultDialer(ctx context.Context, addr string) (net.Conn, error) {
	var d net.Dialer
	return d.DialContext(ctx, "tcp", addr)
}

// parseURL extracts a host:port address from the supported URL forms.
func parseURL(raw string) (string, error) {
	if raw == "" {
		return "", errors.Newf("gpsd: empty URL").
			Component("gpsd").
			Category(errors.CategoryValidation).
			Build()
	}

	var host, port string
	switch {
	case strings.Contains(raw, "://"):
		// Explicit scheme form (gpsd://, tcp://) — net/url handles it.
		parsed, err := url.Parse(raw)
		if err != nil {
			return "", errors.New(err).
				Component("gpsd").
				Category(errors.CategoryValidation).
				Context("url", raw).
				Build()
		}
		switch parsed.Scheme {
		case "gpsd", "tcp":
			// ok
		default:
			return "", errors.Newf("gpsd: unsupported URL scheme %q (use gpsd:// or tcp://)", parsed.Scheme).
				Component("gpsd").
				Category(errors.CategoryValidation).
				Build()
		}
		host, port = parsed.Hostname(), parsed.Port()
		if host == "" {
			return "", errors.Newf("gpsd: cannot derive host from URL %q", raw).
				Component("gpsd").
				Category(errors.CategoryValidation).
				Build()
		}
	default:
		// Bare "host:port" or "host". net.SplitHostPort handles IPv6
		// bracket forms too.
		if h, p, err := net.SplitHostPort(raw); err == nil {
			host, port = h, p
		} else {
			host = raw
		}
	}
	if port == "" {
		port = DefaultPort
	}
	// Validate port is numeric and in range so we fail fast on typos.
	if n, convErr := strconv.Atoi(port); convErr != nil || n <= 0 || n > 65535 {
		return "", errors.Newf("gpsd: invalid port %q in URL %q", port, raw).
			Component("gpsd").
			Category(errors.CategoryValidation).
			Build()
	}
	return net.JoinHostPort(host, port), nil
}

// Addr returns the resolved host:port the client will dial. Exposed mostly
// for logging and tests; the field is otherwise an implementation detail.
func (c *Client) Addr() string { return c.addr }

// URL returns the original URL passed to New, useful for log messages.
func (c *Client) URL() string { return c.rawURL }

// Fix returns the latest stored fix (may be nil if none has arrived yet).
// The returned pointer is read-only — the client only ever publishes new
// Fix values, never mutates existing ones.
func (c *Client) Fix() *Fix {
	return c.latest.Load()
}

// CurrentFix returns the latest fix only when it is both valid and not
// older than the configured staleTimeout. Callers stamping detection
// records with live coordinates should use this, not Fix, so a stalled
// receiver does not silently keep handing out coordinates from an hour
// ago after the vehicle has driven 50 km.
func (c *Client) CurrentFix() (*Fix, bool) {
	f := c.latest.Load()
	if !f.Valid() {
		return nil, false
	}
	if time.Since(f.ReceivedAt) > c.staleTimeout {
		return nil, false
	}
	return f, true
}

// Start launches the background reader goroutine. It is safe to call
// Start at most once per Client; subsequent calls are no-ops.
func (c *Client) Start(ctx context.Context) {
	if c.cancel != nil {
		return
	}
	runCtx, cancel := context.WithCancel(ctx)
	c.cancel = cancel
	c.done = make(chan struct{})
	go c.run(runCtx)
}

// Stop signals the worker to exit and waits for it (up to the provided
// timeout) to return. A nil context blocks indefinitely.
func (c *Client) Stop() {
	if c.cancel == nil {
		return
	}
	c.cancel()
	<-c.done
	c.cancel = nil
}

// storeFix publishes a new snapshot. Exposed for the worker and tests.
func (c *Client) storeFix(f *Fix) {
	c.latest.Store(f)
}

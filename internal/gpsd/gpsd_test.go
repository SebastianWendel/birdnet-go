package gpsd

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseURL(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		in      string
		want    string
		wantErr bool
	}{
		{"explicit scheme + port", "gpsd://10.70.0.1:2947", "10.70.0.1:2947", false},
		{"explicit scheme no port", "gpsd://gps.local", "gps.local:2947", false},
		{"tcp alias", "tcp://127.0.0.1:9000", "127.0.0.1:9000", false},
		{"bare host:port", "127.0.0.1:2947", "127.0.0.1:2947", false},
		{"ipv6", "gpsd://[::1]:2947", "[::1]:2947", false},
		{"empty", "", "", true},
		{"bad scheme", "http://10.0.0.1:2947", "", true},
		{"bad port", "gpsd://host:notanumber", "", true},
		{"port out of range", "gpsd://host:99999", "", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := parseURL(tc.in)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestParseTPV(t *testing.T) {
	t.Parallel()

	now := time.Date(2025, 5, 31, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name  string
		input string
		valid bool
		check func(t *testing.T, f *Fix)
	}{
		{
			name:  "3D fix",
			input: `{"class":"TPV","mode":3,"time":"2025-05-31T12:00:00Z","lat":53.55,"lon":9.99,"altHAE":15.2,"speed":1.4}`,
			valid: true,
			check: func(t *testing.T, f *Fix) {
				t.Helper()
				assert.InDelta(t, 53.55, f.Latitude, 0.001)
				assert.InDelta(t, 9.99, f.Longitude, 0.001)
				assert.InDelta(t, 15.2, f.Altitude, 0.001)
				assert.InDelta(t, 1.4, f.Speed, 0.001)
				assert.Equal(t, 3, f.Mode)
				assert.True(t, f.Valid())
			},
		},
		{
			name:  "no-fix mode 1 is parsed but not Valid",
			input: `{"class":"TPV","mode":1,"time":"2025-05-31T12:00:00Z"}`,
			valid: true,
			check: func(t *testing.T, f *Fix) {
				t.Helper()
				assert.Equal(t, 1, f.Mode)
				assert.False(t, f.Valid())
			},
		},
		{
			name:  "SKY object ignored",
			input: `{"class":"SKY","tag":""}`,
			valid: false,
		},
		{
			name:  "garbage",
			input: `not json`,
			valid: false,
		},
		{
			name:  "altMSL fallback",
			input: `{"class":"TPV","mode":3,"lat":1.0,"lon":2.0,"altMSL":42.0}`,
			valid: true,
			check: func(t *testing.T, f *Fix) {
				t.Helper()
				assert.InDelta(t, 42.0, f.Altitude, 0.001)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f, ok := parseTPV([]byte(tc.input), now)
			assert.Equal(t, tc.valid, ok)
			if tc.check != nil && ok {
				tc.check(t, f)
				assert.Equal(t, now, f.ReceivedAt)
			}
		})
	}
}

func TestFixValid(t *testing.T) {
	t.Parallel()
	assert.False(t, (*Fix)(nil).Valid())
	assert.False(t, (&Fix{Mode: 1}).Valid())
	assert.True(t, (&Fix{Mode: 2}).Valid())
	assert.True(t, (&Fix{Mode: 3}).Valid())
}

func TestClientCurrentFixHonoursStaleness(t *testing.T) {
	t.Parallel()

	c, err := New("gpsd://127.0.0.1:2947", nil, WithStaleTimeout(50*time.Millisecond))
	require.NoError(t, err)

	// No fix yet → not available.
	if _, ok := c.CurrentFix(); ok {
		t.Fatalf("expected no fix before any data")
	}

	c.storeFix(&Fix{Mode: 3, Latitude: 1, Longitude: 2, ReceivedAt: time.Now()})
	f, ok := c.CurrentFix()
	require.True(t, ok)
	assert.InDelta(t, 1.0, f.Latitude, 0.0001)

	// Backdate beyond staleness.
	c.storeFix(&Fix{Mode: 3, Latitude: 1, Longitude: 2, ReceivedAt: time.Now().Add(-1 * time.Hour)})
	_, ok = c.CurrentFix()
	assert.False(t, ok, "stale fix must be suppressed")

	// Invalid mode → suppressed even when fresh.
	c.storeFix(&Fix{Mode: 1, ReceivedAt: time.Now()})
	_, ok = c.CurrentFix()
	assert.False(t, ok)
}

// TestClientEndToEndOverPipe spins up an in-process "gpsd" using net.Pipe
// and asserts the worker consumes a TPV report and exposes the fix.
func TestClientEndToEndOverPipe(t *testing.T) {
	t.Parallel()

	serverConn, clientConn := net.Pipe()

	c, err := New("gpsd://test.invalid:2947", nil,
		WithStaleTimeout(5*time.Second),
		WithDialer(func(_ context.Context, _ string) (net.Conn, error) {
			return clientConn, nil
		}),
	)
	require.NoError(t, err)

	// Drain the ?WATCH command and reply with one TPV report, then close
	// so the worker triggers backoff (we never let it reconnect).
	served := make(chan struct{})
	go func() {
		defer close(served)
		buf := make([]byte, 256)
		_, _ = serverConn.Read(buf) // ?WATCH={...}\n
		_, _ = serverConn.Write([]byte(`{"class":"TPV","mode":3,"lat":53.55,"lon":9.99}` + "\n"))
		// Hold the connection open briefly so the client reads the line
		// before EOF triggers backoff.
		time.Sleep(50 * time.Millisecond)
		_ = serverConn.Close()
	}()

	ctx, cancel := context.WithCancel(context.Background())
	c.Start(ctx)
	t.Cleanup(func() { cancel(); c.Stop() })

	<-served
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if f, ok := c.CurrentFix(); ok && f.Latitude != 0 {
			assert.InDelta(t, 53.55, f.Latitude, 0.001)
			assert.InDelta(t, 9.99, f.Longitude, 0.001)
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("worker never published a fix")
}

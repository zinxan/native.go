// Package nativewatch reports errors from Go web servers to NativeWatch.
package nativewatch

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

const version = "0.1.0"

// Config describes one Web project. Key is the private Server key.
type Config struct {
	Key, URL, Release, Environment string
	// CaptureRequests counts one additional event per completed HTTP request.
	CaptureRequests bool
}

// FromEnv reads server-side settings. The application is responsible for loading any .env file.
func FromEnv() (*Client, error) {
	return New(Config{
		Key: os.Getenv("NATIVEWATCH_KEY"), URL: os.Getenv("NATIVEWATCH_URL"),
		Release: os.Getenv("NATIVEWATCH_RELEASE"), Environment: os.Getenv("NATIVEWATCH_ENVIRONMENT"),
		CaptureRequests: os.Getenv("NATIVEWATCH_CAPTURE_REQUESTS") == "true",
	})
}

// Client is safe for concurrent use. Share one per application and close it at shutdown.
type Client struct {
	config  Config
	queue   chan delivery
	done    chan struct{}
	mu      sync.RWMutex
	flushes sync.WaitGroup
	closed  bool
	dropped atomic.Uint64
	report  Report
}

// Report holds cumulative counts since the client started. Each submission is counted once.
type Report struct {
	Accepted, Rejected, Failed, Dropped uint64
}

// New starts a bounded background sender. Only loopback destinations may use plain HTTP.
func New(config Config) (*Client, error) {
	if config.Key == "" || strings.IndexFunc(config.Key, func(r rune) bool { return r < 33 || r > 126 }) != -1 {
		return nil, errors.New("nativewatch: a valid Server key is required")
	}
	if config.URL == "" {
		config.URL = "https://native.watch"
	}
	if config.Environment == "" {
		config.Environment = "production"
	}
	if utf8.RuneCountInString(config.Environment) > 64 || utf8.RuneCountInString(config.Release) > 255 {
		return nil, errors.New("nativewatch: invalid environment or release length")
	}

	base, err := url.Parse(config.URL)
	if err != nil || base.Hostname() == "" || base.User != nil || base.RawQuery != "" || base.ForceQuery || strings.Contains(config.URL, "#") {
		return nil, errors.New("nativewatch: invalid ingest URL")
	}
	local := strings.EqualFold(base.Hostname(), "localhost") || base.Hostname() == "127.0.0.1" || base.Hostname() == "::1"
	if base.Scheme != "https" && !(base.Scheme == "http" && local) {
		return nil, errors.New("nativewatch: use HTTPS for remote ingestion")
	}
	config.URL = strings.TrimRight(base.String(), "/")
	c := &Client{config: config, queue: make(chan delivery, 128), done: make(chan struct{})}
	go c.run(&http.Client{
		Timeout:       5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	})
	return c, nil
}

func (c *Client) enqueue(d delivery) error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.closed {
		return errors.New("nativewatch: client closed")
	}
	select {
	case c.queue <- d:
		return nil
	default:
		c.dropped.Add(1)
		return errors.New("nativewatch: delivery queue full")
	}
}

// Flush waits for the worker to finish earlier submissions. Check the report for rejections.
func (c *Client) Flush(ctx context.Context) (Report, error) {
	snapshot := make(chan Report, 1)
	c.mu.RLock()
	if c.closed {
		c.mu.RUnlock()
		return c.wait(ctx)
	}
	// Register before releasing the lock. A full queue must never block Close
	// or a handler trying to report another error.
	c.flushes.Add(1)
	c.mu.RUnlock()
	defer c.flushes.Done()
	select {
	case c.queue <- delivery{snapshot: snapshot}:
	case <-ctx.Done():
		return Report{}, ctx.Err()
	}
	select {
	case report := <-snapshot:
		return report, nil
	case <-ctx.Done():
		return Report{}, ctx.Err()
	}
}

// Close stops accepting work and waits for queued events. A timed out wait does not cancel delivery.
func (c *Client) Close(ctx context.Context) (Report, error) {
	c.mu.Lock()
	if !c.closed {
		c.closed = true
		go func() {
			c.flushes.Wait()
			close(c.queue)
		}()
	}
	c.mu.Unlock()
	return c.wait(ctx)
}

func (c *Client) wait(ctx context.Context) (Report, error) {
	select {
	case <-c.done:
		return c.report, nil
	case <-ctx.Done():
		return Report{}, ctx.Err()
	}
}

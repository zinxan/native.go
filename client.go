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
	"time"
	"unicode/utf8"
)

const version = "0.1.2"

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
	config           Config
	events, requests *worker
	mu               sync.RWMutex
	flushes          sync.WaitGroup
	closed           bool
}

// Report holds cumulative counts since the client started. Each event is counted once, including entries in a batch.
type Report struct {
	Accepted, Rejected, Failed, Dropped uint64
}

// New starts bounded background delivery. Only loopback destinations may use plain HTTP.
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
	client := &http.Client{
		Timeout:       5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	c := &Client{config: config}
	c.events = c.startWorker(client)
	if config.CaptureRequests {
		c.requests = c.startWorker(client)
	}
	return c, nil
}

func (c *Client) enqueue(w *worker, item job) error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.closed {
		return errors.New("nativewatch: client closed")
	}
	select {
	case w.queue <- item:
		return nil
	default:
		w.dropped.Add(1)
		return errors.New("nativewatch: delivery queue full")
	}
}

// Flush waits for earlier events, including any partial batch. Check the report for rejections.
func (c *Client) Flush(ctx context.Context) (Report, error) {
	c.mu.RLock()
	closed := c.closed
	if !closed {
		// Register before releasing the lock. A full queue must never block Close
		// or a handler trying to report another error.
		c.flushes.Add(1)
		defer c.flushes.Done()
	}
	c.mu.RUnlock()
	return c.wait(ctx, closed)
}

// Close stops accepting work and waits for queued events. A timed out wait does not cancel delivery.
func (c *Client) Close(ctx context.Context) (Report, error) {
	c.mu.Lock()
	if !c.closed {
		c.closed = true
		go func() {
			c.flushes.Wait()
			close(c.events.queue)
			if c.requests != nil {
				close(c.requests.queue)
			}
		}()
	}
	c.mu.Unlock()
	return c.wait(ctx, true)
}

func (c *Client) wait(ctx context.Context, closed bool) (Report, error) {
	var total Report
	for _, w := range []*worker{c.events, c.requests} {
		if w == nil {
			continue
		}
		report, err := w.wait(ctx, closed)
		if err != nil {
			return Report{}, err
		}
		total.Accepted += report.Accepted
		total.Rejected += report.Rejected
		total.Failed += report.Failed
		total.Dropped += report.Dropped
	}
	return total, nil
}

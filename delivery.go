package nativewatch

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type delivery struct {
	id       string
	body     []byte
	activity bool
	snapshot chan Report
}

type outcome int

const (
	accepted outcome = iota
	rejected
	failed
	retry
)

func (c *Client) run(httpClient *http.Client) {
	defer close(c.done)
	var resume time.Time
	for item := range c.queue {
		c.report.Dropped = c.dropped.Load()
		if item.snapshot != nil {
			item.snapshot <- c.report
			continue
		}

		status := failed
		for attempt := 0; attempt < 2; attempt++ {
			// Keep long throttles off the network without blocking shutdown for minutes.
			if delay := time.Until(resume); delay > 2*time.Second {
				break
			} else if delay > 0 {
				time.Sleep(delay)
			}
			var delay time.Duration
			status, delay = c.send(httpClient, item)
			if status != retry {
				break
			}
			resume = time.Now().Add(delay)
		}
		switch status {
		case accepted:
			c.report.Accepted++
		case rejected:
			c.report.Rejected++
		default:
			c.report.Failed++
		}
	}
	c.report.Dropped = c.dropped.Load()
}

func (c *Client) send(client *http.Client, item delivery) (outcome, time.Duration) {
	path := "/api/v1/occurrences"
	if item.activity {
		path = "/api/v1/activities"
	}
	req, err := http.NewRequest(http.MethodPost, c.config.URL+path, bytes.NewReader(item.body))
	if err != nil {
		return failed, 0
	}
	req.Header.Set("X-NativeWatch-Key", c.config.Key)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "nativewatch-go/"+version)
	res, err := client.Do(req)
	if err != nil {
		return retry, 250 * time.Millisecond
	}
	defer res.Body.Close()

	var receipt struct {
		ID       string `json:"id"`
		Code     string `json:"code"`
		Accepted int    `json:"accepted"`
	}
	body, err := io.ReadAll(io.LimitReader(res.Body, 8192))
	valid := err == nil && json.Unmarshal(body, &receipt) == nil
	switch {
	case res.StatusCode == http.StatusAccepted:
		if valid && ((item.activity && receipt.Accepted == 1) || (!item.activity && receipt.ID == item.id)) {
			return accepted, 0
		}
		return failed, 0
	case res.StatusCode == http.StatusTooManyRequests && valid && receipt.Code == "event_quota_exceeded":
		return rejected, 0
	case res.StatusCode == http.StatusTooManyRequests || res.StatusCode == http.StatusRequestTimeout || res.StatusCode >= 500:
		return retry, retryAfter(res.Header.Get("Retry-After"))
	default:
		return rejected, 0
	}
}

func retryAfter(value string) time.Duration {
	const maxThrottle = 24 * time.Hour
	value = strings.TrimSpace(value)
	if seconds, err := strconv.ParseUint(value, 10, 64); err == nil {
		return time.Duration(min(seconds, uint64(maxThrottle/time.Second))) * time.Second
	}
	if date, err := http.ParseTime(value); err == nil {
		return min(maxThrottle, max(0, time.Until(date)))
	}
	return 250 * time.Millisecond
}

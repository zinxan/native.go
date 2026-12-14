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
	id      string
	body    []byte
	entries int
}

type outcome int

const (
	accepted outcome = iota
	rejected
	failed
	retry
)

// Each worker has its own backoff so throttling a batch never delays an error.
func (w *worker) deliver(item delivery) {
	status := failed
	for attempt := 0; attempt < 2; attempt++ {
		if delay := time.Until(w.resume); delay > 2*time.Second {
			break
		} else if delay > 0 {
			time.Sleep(delay)
		}
		var delay time.Duration
		status, delay = w.client.send(w.httpClient, item)
		if status != retry {
			break
		}
		w.resume = time.Now().Add(delay)
	}
	count := uint64(max(1, item.entries))
	switch status {
	case accepted:
		w.report.Accepted += count
	case rejected:
		w.report.Rejected += count
	default:
		w.report.Failed += count
	}
}

func (c *Client) send(client *http.Client, item delivery) (outcome, time.Duration) {
	path := "/api/v1/occurrences"
	if item.entries > 0 {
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
		if valid && ((item.entries > 0 && receipt.Accepted == item.entries) || (item.entries == 0 && receipt.ID == item.id)) {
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

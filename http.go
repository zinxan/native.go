package nativewatch

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/felixge/httpsnoop"
	"github.com/google/uuid"
)

type requestState struct{ reported atomic.Bool }

// Middleware reports panics and unhandled 5xx responses without changing the response.
// Wrap the ServeMux to include its route templates. Panics keep propagating.
func (c *Client) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		state := &requestState{}
		r = r.WithContext(context.WithValue(r.Context(), c, state))
		defer func() {
			if value := recover(); value != nil {
				if value != http.ErrAbortHandler {
					c.capture(r, 0, event{Level: Fatal, Exception: &exception{
						Type: "Go panic", Value: c.clean(fmt.Sprint(value), 8192), Frames: stack(),
					}})
				}
				panic(value)
			}
		}()
		m := httpsnoop.CaptureMetrics(next, w, r)
		if m.Code >= 500 && m.Code < 600 && !state.reported.Load() {
			info := requestDetails(r, m.Code)
			c.capture(r, m.Code, event{Level: Error, Exception: &exception{
				Type: fmt.Sprintf("HTTP %d", m.Code), Value: strings.TrimSpace(info.Method + " " + info.Route),
			}})
		}
		if c.config.CaptureRequests {
			c.recordRequest(r, m)
		}
	})
}

// Use a registered template, never the incoming URL, path parameters, address or headers.
func requestDetails(r *http.Request, status int) *requestInfo {
	route := ""
	if i := strings.IndexByte(r.Pattern, '/'); i >= 0 {
		route = limit(r.Pattern[i:], 1024)
	}
	return &requestInfo{Method: limit(r.Method, 32), Route: route, Status: status}
}

type requestActivity struct {
	Signal     string    `json:"signal"`
	Name       string    `json:"name"`
	Status     string    `json:"status"`
	Duration   int64     `json:"duration_ms"`
	OccurredAt time.Time `json:"occurred_at"`
	Attributes struct {
		Path string `json:"path,omitempty"`
	} `json:"attributes"`
}

func (c *Client) recordRequest(r *http.Request, m httpsnoop.Metrics) {
	info := requestDetails(r, m.Code)
	entry := requestActivity{
		Signal: "requests", Name: info.Method, Status: strconv.Itoa(m.Code),
		Duration: m.Duration.Milliseconds(), OccurredAt: time.Now().UTC(),
	}
	entry.Attributes.Path = info.Route
	id := uuid.NewString()
	body, err := json.Marshal(struct {
		BatchID string            `json:"batch_id"`
		Entries []requestActivity `json:"entries"`
	}{id, []requestActivity{entry}})
	if err == nil {
		c.enqueue(delivery{id: id, body: body, activity: true})
	}
}

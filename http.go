package nativewatch

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/felixge/httpsnoop"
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
			kind := fmt.Sprintf("HTTP %d", m.Code)
			label := strings.TrimSpace(r.Method + " " + routeTemplate(r, m.Code))
			// Match ordinary frameless exceptions, preserving even digits in a registered route.
			group := label
			if len(group) > 255 {
				group = fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(label)))
			}
			c.capture(r, m.Code, event{
				Level: Error, Fingerprint: []string{kind, group},
				Exception: &exception{Type: kind, Value: c.clean(label, 1024)},
			})
		}
		if c.config.CaptureRequests {
			c.recordRequest(r, m)
		}
	})
}

// Use a registered template, never the incoming URL, path parameters, address or headers.
func routeTemplate(r *http.Request, status int) string {
	// ServeMux may set Pattern to the concrete redirect target for CONNECT.
	if r.Method == http.MethodConnect && status >= 300 && status < 400 {
		return ""
	}
	if i := strings.IndexByte(r.Pattern, '/'); i >= 0 {
		return r.Pattern[i:]
	}
	return ""
}

func requestDetails(r *http.Request, status int) *requestInfo {
	return &requestInfo{Method: limit(r.Method, 32), Route: limit(routeTemplate(r, status), 1024), Status: status}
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
	c.enqueue(c.requests, job{activity: &entry})
}

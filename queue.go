package nativewatch

import (
	"context"
	"encoding/json"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
)

type worker struct {
	client     *Client
	httpClient *http.Client
	queue      chan job
	done       chan struct{}
	dropped    atomic.Uint64
	report     Report
	resume     time.Time
}

type job struct {
	event    delivery
	activity *requestActivity
	snapshot chan Report
}

func (c *Client) startWorker(client *http.Client) *worker {
	w := &worker{
		client: c, httpClient: client,
		queue: make(chan job, 128), done: make(chan struct{}),
	}
	go w.run()
	return w
}

func (w *worker) wait(ctx context.Context, closed bool) (Report, error) {
	if closed {
		select {
		case <-w.done:
			return w.report, nil
		case <-ctx.Done():
			return Report{}, ctx.Err()
		}
	}
	snapshot := make(chan Report, 1)
	select {
	case w.queue <- job{snapshot: snapshot}:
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

func (w *worker) run() {
	defer close(w.done)
	for item := range w.queue {
		if item.activity != nil {
			item.snapshot = w.sendBatch(*item.activity)
		} else if item.snapshot == nil {
			w.deliver(item.event)
		}
		if item.snapshot != nil {
			w.report.Dropped = w.dropped.Load()
			item.snapshot <- w.report
		}
	}
	w.report.Dropped = w.dropped.Load()
}

// A flush or shutdown seals the batch immediately. The receipt counts entries,
// and a retry reuses the exact same batch ID and payload.
func (w *worker) sendBatch(first requestActivity) chan Report {
	timer := time.NewTimer(100 * time.Millisecond)
	defer timer.Stop()
	entries := []requestActivity{first}
	var snapshot chan Report
collect:
	for len(entries) < 64 {
		select {
		case next, ok := <-w.queue:
			if !ok || next.snapshot != nil {
				snapshot = next.snapshot
				break collect
			}
			entries = append(entries, *next.activity)
		case <-timer.C:
			break collect
		}
	}

	body, err := json.Marshal(struct {
		BatchID      string            `json:"batch_id"`
		AllowPartial bool              `json:"allow_partial"`
		Entries      []requestActivity `json:"entries"`
	}{BatchID: uuid.NewString(), AllowPartial: true, Entries: entries})
	if err != nil {
		w.report.Failed += uint64(len(entries))
	} else {
		w.deliver(delivery{body: body, entries: len(entries)})
	}
	return snapshot
}

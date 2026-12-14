package nativewatch

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"path"
	"runtime"
	"runtime/debug"
	"strings"
	"time"

	"github.com/google/uuid"
)

// Level is the severity of a reported message.
type Level string

const (
	Debug   Level = "debug"
	Info    Level = "info"
	Warning Level = "warning"
	Error   Level = "error"
	Fatal   Level = "fatal"
)

type event struct {
	ID          string       `json:"event_id"`
	Timestamp   time.Time    `json:"timestamp"`
	Platform    string       `json:"platform"`
	SDK         sdk          `json:"sdk"`
	Level       Level        `json:"level"`
	Environment string       `json:"environment"`
	Release     string       `json:"release,omitempty"`
	Context     eventContext `json:"context"`
	Message     string       `json:"message,omitempty"`
	Exception   *exception   `json:"exception,omitempty"`
	Fingerprint []string     `json:"fingerprint,omitempty"`
}

type sdk struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

type eventContext struct {
	OS      system       `json:"os"`
	Runtime language     `json:"runtime"`
	Request *requestInfo `json:"request,omitempty"`
}

type system struct {
	Name string `json:"name"`
	Arch string `json:"arch"`
}

type language struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

type requestInfo struct {
	Method string `json:"method"`
	Route  string `json:"route,omitempty"`
	Status int    `json:"status,omitempty"`
}

type exception struct {
	Type   string  `json:"type"`
	Value  string  `json:"value"`
	Frames []frame `json:"frames,omitempty"`
}

type frame struct {
	File     string `json:"file"`
	Line     int    `json:"line"`
	Function string `json:"function"`
	InApp    bool   `json:"in_app"`
}

// CaptureMessage queues a diagnostic and returns its event ID. Pass nil outside a request.
func (c *Client) CaptureMessage(r *http.Request, message string, level Level) (string, error) {
	if strings.TrimSpace(message) == "" {
		return "", errors.New("nativewatch: message is empty")
	}
	switch level {
	case Debug, Info, Warning, Error, Fatal:
		return c.capture(r, 0, event{Level: level, Message: c.clean(message, 8192)})
	default:
		return "", errors.New("nativewatch: invalid level")
	}
}

// CaptureError reports a handled error and records the stack at this call site.
// Passing the handler's request suppresses its generic 5xx report.
func (c *Client) CaptureError(r *http.Request, err error) (string, error) {
	if err == nil {
		return "", errors.New("nativewatch: error is nil")
	}
	return c.capture(r, 0, event{Level: Error, Exception: &exception{
		Type: limit(fmt.Sprintf("%T", err), 255), Value: c.clean(fmt.Sprint(err), 8192), Frames: stack(),
	}})
}

func (c *Client) capture(r *http.Request, status int, e event) (string, error) {
	e.ID = uuid.NewString()
	e.Timestamp = time.Now().UTC()
	e.SDK = sdk{"zinxan/native-go", version}
	e.Platform = "web"
	e.Environment = c.config.Environment
	e.Release = c.config.Release
	e.Context = eventContext{
		OS:      system{osName(), runtime.GOARCH},
		Runtime: language{"Go", runtime.Version()},
	}
	if r != nil {
		e.Context.Request = requestDetails(r, status)
	}
	body, err := json.Marshal(e)
	if err != nil {
		return "", err
	}
	if r != nil && (e.Level == Error || e.Level == Fatal) {
		if state, ok := r.Context().Value(c).(*requestState); ok {
			state.reported.Store(true)
		}
	}
	if err = c.enqueue(c.events, job{event: delivery{id: e.ID, body: body}}); err != nil {
		return "", err
	}
	return e.ID, nil
}

var mainModule = func() string {
	if info, ok := debug.ReadBuildInfo(); ok {
		return info.Main.Path
	}
	return ""
}()

// Symbol names keep their package path with -trimpath and across operating systems.
func applicationFrame(function string) bool {
	name := strings.ReplaceAll(function, "%2e", ".")
	return strings.HasPrefix(name, "main.") || (mainModule != "" &&
		(strings.HasPrefix(name, mainModule+"/") || strings.HasPrefix(name, mainModule+".")))
}

func stack() []frame {
	// Inline frames can encode dots in the package path more than once.
	_, file, _, _ := runtime.Caller(0)
	sdkDir := path.Dir(file)
	var pcs [64]uintptr
	n := runtime.Callers(2, pcs[:])
	trace := runtime.CallersFrames(pcs[:n])
	var frames []frame
	for more := true; more && len(frames) < 32; {
		var f runtime.Frame
		f, more = trace.Next()
		if f.File == "" || path.Dir(f.File) == sdkDir ||
			strings.HasPrefix(f.Function, "runtime.") || strings.HasPrefix(f.Function, "github.com/felixge/httpsnoop.") {
			continue
		}
		// Never transmit a build machine's absolute source directories.
		frames = append(frames, frame{limit(path.Base(f.File), 1024), max(0, f.Line), limit(f.Function, 255), applicationFrame(f.Function)})
	}
	return frames
}

func osName() string {
	switch runtime.GOOS {
	case "linux":
		return "Linux"
	case "darwin":
		return "macOS"
	case "windows":
		return "Windows"
	default:
		return runtime.GOOS
	}
}

func (c *Client) clean(value string, size int) string {
	return limit(strings.ReplaceAll(value, c.config.Key, "[filtered]"), size)
}

func limit(s string, size int) string {
	if len(s) <= size {
		return s
	}
	for i := range s {
		if size == 0 {
			return s[:i]
		}
		size--
	}
	return s
}

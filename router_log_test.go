package stdapi

import (
	"bytes"
	"net/http/httptest"
	"regexp"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/convox/logger"
	"github.com/pkg/errors"
)

type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

var accessLine = regexp.MustCompile(`response=(\d+)`)

func loggedResponse(t *testing.T, log string) int {
	t.Helper()

	m := accessLine.FindAllStringSubmatch(log, -1)
	if len(m) != 1 {
		t.Fatalf("want one access line, got %q", log)
	}

	code, err := strconv.Atoi(m[0][1])
	if err != nil {
		t.Fatal(err)
	}

	return code
}

func TestAccessLogMatchesResponseStatus(t *testing.T) {
	tests := []struct {
		name string
		fn   HandlerFunc
		want int
	}{
		{"api error", func(c *Context) error {
			return Errorf(409, "conflict")
		}, 409},
		{"plain error", func(c *Context) error {
			return errors.New("broken")
		}, 500},
		{"wrapped api error", func(c *Context) error {
			return errors.WithStack(Errorf(404, "missing"))
		}, 404},
		{"written status", func(c *Context) error {
			c.Response().WriteHeader(201)
			return nil
		}, 201},
		{"nothing written", func(c *Context) error {
			return nil
		}, 200},
		{"written status then error", func(c *Context) error {
			c.Response().WriteHeader(202)
			return Errorf(409, "conflict")
		}, 202},
		{"body then error", func(c *Context) error {
			if err := c.RenderText("partial"); err != nil {
				return err
			}
			return Errorf(409, "conflict")
		}, 200},
		{"flush then error", func(c *Context) error {
			c.Response().Flush()
			return errors.New("broken")
		}, 200},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var log logBuffer

			s := New("test", "test")
			s.Logger = logger.NewWriter("", &log)
			s.Route("GET", "/", tt.fn)

			rec := httptest.NewRecorder()
			s.ServeHTTP(rec, httptest.NewRequest("GET", "/", nil))

			if got := loggedResponse(t, log.String()); got != tt.want || got != rec.Code {
				t.Fatalf("logged response=%d, want %d, client got %d", got, tt.want, rec.Code)
			}
		})
	}
}

func TestWebsocketAccessLog(t *testing.T) {
	tests := []struct {
		name   string
		fn     HandlerFunc
		want   int
		drains bool
	}{
		{"rejected before the stream", func(c *Context) error {
			return Errorf(403, "forbidden")
		}, 403, false},
		{"error after writing", func(c *Context) error {
			if _, err := c.Write([]byte("hello\n")); err != nil {
				return err
			}
			return errors.New("connection closed")
		}, 200, true},
		{"error after taking the socket", func(c *Context) error {
			c.Websocket()
			return errors.New("connection closed")
		}, 200, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var log logBuffer

			s := New("test", "test")
			s.Logger = logger.NewWriter("", &log)
			s.Route("SOCKET", "/stream", tt.fn)

			closed := make(chan struct{})

			ts := httptest.NewUnstartedServer(s)
			ts.Listener = &closeSignalListener{Listener: ts.Listener, closed: closed}
			ts.Start()
			defer ts.Close()

			ws := dialSocket(t, ts, 0)

			if _, err := readStream(ws, nil); err != nil {
				t.Fatal(err)
			}

			if got := loggedResponse(t, log.String()); got != tt.want {
				t.Fatalf("logged response=%d, want %d", got, tt.want)
			}

			_ = ws.Close()

			if tt.drains {
				expectClosed(t, closed, 2*time.Second)
			}
		})
	}
}

func TestResponseCodeIgnoresImplicitStatus(t *testing.T) {
	w := &Response{ResponseWriter: httptest.NewRecorder()}

	if _, err := w.Write([]byte("body")); err != nil {
		t.Fatal(err)
	}

	f := &Response{ResponseWriter: httptest.NewRecorder()}
	f.Flush()

	if w.Code() != 0 || f.Code() != 0 {
		t.Fatalf("Code() = %d after Write, %d after Flush", w.Code(), f.Code())
	}
}

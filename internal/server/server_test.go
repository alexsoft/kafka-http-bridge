package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// fakeProducer is a test double for the Producer interface.
type fakeProducer struct {
	gotTopic   string
	gotKey     []byte
	gotValue   []byte
	produceErr error
	readyErr   error
}

func (f *fakeProducer) Produce(ctx context.Context, topic string, key, value []byte) (int32, int64, error) {
	f.gotTopic = topic
	f.gotKey = key
	f.gotValue = value
	if f.produceErr != nil {
		return 0, 0, f.produceErr
	}
	return 7, 42, nil
}

func (f *fakeProducer) Ready(ctx context.Context) error { return f.readyErr }

func newTestServer(p Producer) *Server {
	return New(p, slog.New(slog.NewTextHandler(io.Discard, nil)), 1<<20)
}

func TestProduceSuccess(t *testing.T) {
	fp := &fakeProducer{}
	srv := newTestServer(fp)

	req := httptest.NewRequest(http.MethodPost, "/topics/orders/messages", strings.NewReader("hello-body"))
	req.Header.Set("X-Kafka-Key", "order-1")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	var resp struct {
		Topic     string `json:"topic"`
		Partition int32  `json:"partition"`
		Offset    int64  `json:"offset"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if resp.Topic != "orders" || resp.Partition != 7 || resp.Offset != 42 {
		t.Errorf("resp = %+v", resp)
	}
	if fp.gotTopic != "orders" {
		t.Errorf("gotTopic = %q", fp.gotTopic)
	}
	if string(fp.gotKey) != "order-1" {
		t.Errorf("gotKey = %q", fp.gotKey)
	}
	if string(fp.gotValue) != "hello-body" {
		t.Errorf("gotValue = %q", fp.gotValue)
	}
}

func TestProduceNoKeyMeansNilKey(t *testing.T) {
	fp := &fakeProducer{}
	srv := newTestServer(fp)

	req := httptest.NewRequest(http.MethodPost, "/topics/orders/messages", strings.NewReader("x"))
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if fp.gotKey != nil {
		t.Errorf("gotKey = %v, want nil", fp.gotKey)
	}
}

func TestProduceEmptyTopic(t *testing.T) {
	fp := &fakeProducer{}
	srv := newTestServer(fp)

	// The router cannot produce an empty {topic} segment, so call the handler
	// directly with the path value explicitly set to "" to exercise the guard.
	req := httptest.NewRequest(http.MethodPost, "/topics//messages", strings.NewReader("x"))
	req.SetPathValue("topic", "")
	rec := httptest.NewRecorder()
	srv.handleProduce(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
}

func TestProduceValidTopicNames(t *testing.T) {
	cases := map[string]string{
		"all legal chars": "Orders_v2.eu-west-1",
		"max length":      strings.Repeat("a", 249),
		"leading dot":     ".internal",
		"three dots":      "...",
	}
	for name, topic := range cases {
		t.Run(name, func(t *testing.T) {
			fp := &fakeProducer{}
			srv := newTestServer(fp)

			req := httptest.NewRequest(http.MethodPost, "/topics/"+topic+"/messages", strings.NewReader("x"))
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
			}
			if fp.gotTopic != topic {
				t.Errorf("gotTopic = %q, want %q", fp.gotTopic, topic)
			}
		})
	}
}

func TestProduceInvalidTopicNames(t *testing.T) {
	// Paths are percent-encoded; the handler sees the decoded topic.
	cases := map[string]string{
		"too long":          strings.Repeat("a", 250),
		"far too long":      strings.Repeat("a", 40<<10), // would overflow an int16 length prefix
		"space":             "a%20b",
		"slash":             "a%2Fb",
		"colon":             "a:b",
		"non-ascii":         "caf%C3%A9",
		"single dot":        "%2E",
		"double dot":        "%2E%2E",
		"control character": "a%00b",
	}
	for name, path := range cases {
		t.Run(name, func(t *testing.T) {
			fp := &fakeProducer{}
			srv := newTestServer(fp)

			req := httptest.NewRequest(http.MethodPost, "/topics/"+path+"/messages", strings.NewReader("x"))
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)

			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400", rec.Code)
			}
			if fp.gotTopic != "" {
				t.Errorf("producer was called with topic %q, want no produce", fp.gotTopic)
			}
		})
	}
}

func TestProduceProducerError(t *testing.T) {
	fp := &fakeProducer{produceErr: errors.New("broker down")}
	srv := newTestServer(fp)

	req := httptest.NewRequest(http.MethodPost, "/topics/orders/messages", strings.NewReader("x"))
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", rec.Code)
	}
}

func TestProduceBodyTooLarge(t *testing.T) {
	fp := &fakeProducer{}
	srv := New(fp, slog.New(slog.NewTextHandler(io.Discard, nil)), 10)

	req := httptest.NewRequest(http.MethodPost, "/topics/orders/messages", strings.NewReader("this body is definitely longer than ten bytes"))
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413; body=%s", rec.Code, rec.Body.String())
	}
	if fp.gotValue != nil {
		t.Errorf("producer was called with %q, want no produce on oversized body", fp.gotValue)
	}
}

func TestProduceErrorMapping(t *testing.T) {
	cases := []struct {
		name     string
		err      error
		wantCode int
	}{
		{"unknown topic", kerr.UnknownTopicOrPartition, http.StatusNotFound},
		{"message too large", kerr.MessageTooLarge, http.StatusRequestEntityTooLarge},
		{"deadline exceeded", context.DeadlineExceeded, http.StatusGatewayTimeout},
		// KAFKA_PRODUCE_TIMEOUT expiring surfaces as kgo.ErrRecordTimeout, not
		// context.DeadlineExceeded; franz-go wraps the last retry error with it.
		{"record timeout", kgo.ErrRecordTimeout, http.StatusGatewayTimeout},
		{"record timeout after retries", fmt.Errorf("%w, last err: %w", kgo.ErrRecordTimeout, kerr.NotEnoughReplicas), http.StatusGatewayTimeout},
		// Timing out while retrying a missing topic is still the client's mistake.
		{"record timeout on unknown topic", fmt.Errorf("%w, last err: %w", kgo.ErrRecordTimeout, kerr.UnknownTopicOrPartition), http.StatusNotFound},
		{"generic failure", errors.New("broker down"), http.StatusBadGateway},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := newTestServer(&fakeProducer{produceErr: tc.err})
			req := httptest.NewRequest(http.MethodPost, "/topics/orders/messages", strings.NewReader("x"))
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)
			if rec.Code != tc.wantCode {
				t.Fatalf("status = %d, want %d; body=%s", rec.Code, tc.wantCode, rec.Body.String())
			}
		})
	}
}

func TestHealth(t *testing.T) {
	srv := newTestServer(&fakeProducer{})
	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("unmarshal body: %v", err)
	}
	if body["status"] != "ok" {
		t.Errorf("body[\"status\"] = %q, want \"ok\"", body["status"])
	}
}

func TestReady(t *testing.T) {
	t.Run("ready", func(t *testing.T) {
		srv := newTestServer(&fakeProducer{})
		req := httptest.NewRequest(http.MethodGet, "/ready", nil)
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		var body map[string]string
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("unmarshal body: %v", err)
		}
		if body["status"] != "ready" {
			t.Errorf("body[\"status\"] = %q, want \"ready\"", body["status"])
		}
	})
	t.Run("not ready", func(t *testing.T) {
		srv := newTestServer(&fakeProducer{readyErr: errors.New("no kafka")})
		req := httptest.NewRequest(http.MethodGet, "/ready", nil)
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503", rec.Code)
		}
	})
}

// Responses the router generates itself (no route matched) must be JSON like
// every other error, not net/http's plain-text defaults.
func TestRouterErrorsAreJSON(t *testing.T) {
	cases := []struct {
		name      string
		method    string
		target    string
		wantCode  int
		wantError string
		wantAllow string
		wantLoc   string
	}{
		{"unknown path", http.MethodGet, "/nope", http.StatusNotFound, "not found", "", ""},
		{"trailing slash", http.MethodPost, "/topics/orders/messages/", http.StatusNotFound, "not found", "", ""},
		{"wrong method on produce", http.MethodGet, "/topics/orders/messages", http.StatusMethodNotAllowed, "method not allowed", "POST", ""},
		{"wrong method on health", http.MethodPost, "/health", http.StatusMethodNotAllowed, "method not allowed", "GET, HEAD", ""},
		// ServeMux redirects unclean paths to their cleaned form, whether or not
		// the cleaned path matches a route.
		{"unclean path to a route", http.MethodGet, "//health", http.StatusTemporaryRedirect, "temporary redirect", "", "/health"},
		{"unclean path to no route", http.MethodPost, "/topics//messages", http.StatusTemporaryRedirect, "temporary redirect", "", "/topics/messages"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := newTestServer(&fakeProducer{})
			req := httptest.NewRequest(tc.method, tc.target, nil)
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)

			if rec.Code != tc.wantCode {
				t.Fatalf("status = %d, want %d; body=%s", rec.Code, tc.wantCode, rec.Body.String())
			}
			if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
				t.Errorf("Content-Type = %q, want application/json", ct)
			}
			if got := rec.Header().Get("Allow"); got != tc.wantAllow {
				t.Errorf("Allow = %q, want %q", got, tc.wantAllow)
			}
			if got := rec.Header().Get("Location"); got != tc.wantLoc {
				t.Errorf("Location = %q, want %q", got, tc.wantLoc)
			}
			var body map[string]string
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
				t.Fatalf("body is not JSON: %v; body=%q", err, rec.Body.String())
			}
			if body["error"] != tc.wantError {
				t.Errorf("error = %q, want %q", body["error"], tc.wantError)
			}
		})
	}
}

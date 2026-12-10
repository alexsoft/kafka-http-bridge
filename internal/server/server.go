// Package server provides the HTTP API for the Kafka bridge.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"regexp"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Producer is the subset of Kafka behavior the HTTP layer depends on.
type Producer interface {
	Produce(ctx context.Context, topic string, key, value []byte) (partition int32, offset int64, err error)
	Ready(ctx context.Context) error
}

// Server holds dependencies for the HTTP handlers.
type Server struct {
	producer     Producer
	logger       *slog.Logger
	maxBodyBytes int64
}

// New constructs a Server. maxBodyBytes caps the request body size; larger
// requests are rejected with 413 before anything is sent to Kafka.
func New(p Producer, logger *slog.Logger, maxBodyBytes int64) *Server {
	return &Server{producer: p, logger: logger, maxBodyBytes: maxBodyBytes}
}

// Handler returns the configured HTTP router.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /topics/{topic}/messages", s.handleProduce)
	mux.HandleFunc("GET /health", s.handleHealth)
	mux.HandleFunc("GET /ready", s.handleReady)
	return mux
}

type produceResponse struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	Offset    int64  `json:"offset"`
}

type errorResponse struct {
	Error string `json:"error"`
}

func (s *Server) handleProduce(w http.ResponseWriter, r *http.Request) {
	topic := r.PathValue("topic")
	if msg := validateTopic(topic); msg != "" {
		writeError(w, http.StatusBadRequest, msg)
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, s.maxBodyBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, "request body exceeds limit")
			return
		}
		writeError(w, http.StatusBadRequest, "failed to read request body")
		return
	}

	var key []byte
	if k := r.Header.Get("X-Kafka-Key"); k != "" {
		key = []byte(k)
	}

	partition, offset, err := s.producer.Produce(r.Context(), topic, key, body)
	if err != nil {
		s.logger.Error("produce failed", "topic", topic, "err", err)
		status, msg := produceErrorStatus(err)
		writeError(w, status, msg)
		return
	}

	writeJSON(w, http.StatusOK, produceResponse{Topic: topic, Partition: partition, Offset: offset})
}

// maxTopicLen is Kafka's topic name length limit.
const maxTopicLen = 249

// legalTopicName is Kafka's legal character set for topic names.
var legalTopicName = regexp.MustCompile(`^[a-zA-Z0-9._-]+$`)

// validateTopic applies Kafka's own topic naming rules (1–249 chars from
// [a-zA-Z0-9._-], not "." or "..") and returns a client-facing message, or ""
// if the name is valid. It must never be stricter than Kafka, or it would
// reject topics that exist. Checking here, before the name reaches the Kafka
// client, also keeps unbounded user input out of the wire protocol, where
// strings carry an int16 length prefix.
func validateTopic(topic string) string {
	switch {
	case topic == "":
		return "topic must not be empty"
	case len(topic) > maxTopicLen:
		return "topic name exceeds 249 characters"
	case topic == "." || topic == "..":
		return `topic name must not be "." or ".."`
	case !legalTopicName.MatchString(topic):
		return "topic name may only contain ASCII letters, digits, '.', '_' and '-'"
	}
	return ""
}

// produceErrorStatus maps a produce failure to an HTTP status and message so
// client mistakes (typo'd topic, oversized message) are distinguishable from a
// genuinely unavailable cluster. The message keeps the underlying detail to aid
// debugging on this internal service.
func produceErrorStatus(err error) (int, string) {
	switch {
	case errors.Is(err, kerr.UnknownTopicOrPartition):
		return http.StatusNotFound, "unknown topic or partition: " + err.Error()
	case errors.Is(err, kerr.MessageTooLarge):
		return http.StatusRequestEntityTooLarge, "message too large: " + err.Error()
	// KAFKA_PRODUCE_TIMEOUT expiring fails the record with kgo.ErrRecordTimeout
	// (wrapping the last retry error, if any), not context.DeadlineExceeded.
	// Checked after the cases above so a timeout while retrying an unknown
	// topic still reports the more actionable 404.
	case errors.Is(err, kgo.ErrRecordTimeout), errors.Is(err, context.DeadlineExceeded):
		return http.StatusGatewayTimeout, "produce timed out: " + err.Error()
	default:
		return http.StatusBadGateway, "failed to produce message: " + err.Error()
	}
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	if err := s.producer.Ready(r.Context()); err != nil {
		writeError(w, http.StatusServiceUnavailable, "kafka not ready: "+err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, errorResponse{Error: msg})
}

// Package api exposes a Broker over HTTP + JSON.
//
//	POST /queues/{queue}/jobs      enqueue
//	POST /queues/{queue}/lease     lease (long-poll with wait_ms)
//	GET  /queues/{queue}/dead      list dead-letter jobs
//	GET  /jobs/{id}                inspect a job
//	POST /jobs/{id}/ack            finish a leased job
//	POST /jobs/{id}/nack           fail a leased job
//	POST /jobs/{id}/requeue        retry a dead job
//	GET  /stats                    counts per queue
//	GET  /healthz                  liveness
package api

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/akshatgupta15/queueforge/internal/queue"
)

const (
	maxBody           = 1 << 20 // 1 MiB per request
	maxLease          = 100
	maxWait           = 30 * time.Second
	defaultVisibility = 30 * time.Second
)

type Server struct{ b *queue.Broker }

func New(b *queue.Broker) http.Handler {
	s := &Server{b: b}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /queues/{queue}/jobs", s.enqueue)
	mux.HandleFunc("POST /queues/{queue}/lease", s.lease)
	mux.HandleFunc("GET /queues/{queue}/dead", s.dead)
	mux.HandleFunc("GET /jobs/{id}", s.get)
	mux.HandleFunc("POST /jobs/{id}/ack", s.ack)
	mux.HandleFunc("POST /jobs/{id}/nack", s.nack)
	mux.HandleFunc("POST /jobs/{id}/requeue", s.requeue)
	mux.HandleFunc("GET /stats", s.stats)
	mux.HandleFunc("GET /healthz", s.healthz)
	return mux
}

type enqueueReq struct {
	Payload     json.RawMessage `json:"payload"`
	Priority    int             `json:"priority"`
	DelayMS     int64           `json:"delay_ms"`
	MaxAttempts int             `json:"max_attempts"`
}

func (s *Server) enqueue(w http.ResponseWriter, r *http.Request) {
	var req enqueueReq
	if !decode(w, r, &req) {
		return
	}
	if req.DelayMS < 0 || req.MaxAttempts < 0 {
		writeErr(w, http.StatusBadRequest, "delay_ms and max_attempts must not be negative")
		return
	}
	job, err := s.b.Enqueue(r.PathValue("queue"), req.Payload, queue.EnqueueOptions{
		Priority:    req.Priority,
		Delay:       time.Duration(req.DelayMS) * time.Millisecond,
		MaxAttempts: req.MaxAttempts,
	})
	if err != nil {
		writeBrokerErr(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, job)
}

type leaseReq struct {
	Max          int   `json:"max"`
	VisibilityMS int64 `json:"visibility_ms"`
	WaitMS       int64 `json:"wait_ms"`
}

func (s *Server) lease(w http.ResponseWriter, r *http.Request) {
	var req leaseReq
	if !decode(w, r, &req) {
		return
	}
	n := min(max(req.Max, 1), maxLease)
	vis := time.Duration(req.VisibilityMS) * time.Millisecond
	if vis <= 0 {
		vis = defaultVisibility
	}
	wait := min(max(time.Duration(req.WaitMS)*time.Millisecond, 0), maxWait)

	jobs, err := s.b.LeaseWait(r.Context(), r.PathValue("queue"), n, vis, wait)
	if err != nil && r.Context().Err() == nil {
		writeBrokerErr(w, err)
		return
	}
	if jobs == nil {
		jobs = []queue.Job{} // encode as [] rather than null
	}
	writeJSON(w, http.StatusOK, map[string]any{"jobs": jobs})
}

type settleReq struct {
	LeaseToken string `json:"lease_token"`
	Error      string `json:"error"`
}

func (s *Server) ack(w http.ResponseWriter, r *http.Request) {
	var req settleReq
	if !decode(w, r, &req) {
		return
	}
	if err := s.b.Ack(r.PathValue("id"), req.LeaseToken); err != nil {
		writeBrokerErr(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) nack(w http.ResponseWriter, r *http.Request) {
	var req settleReq
	if !decode(w, r, &req) {
		return
	}
	if err := s.b.Nack(r.PathValue("id"), req.LeaseToken, req.Error); err != nil {
		writeBrokerErr(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) requeue(w http.ResponseWriter, r *http.Request) {
	if err := s.b.Requeue(r.PathValue("id")); err != nil {
		writeBrokerErr(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) get(w http.ResponseWriter, r *http.Request) {
	job, err := s.b.Get(r.PathValue("id"))
	if err != nil {
		writeBrokerErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (s *Server) dead(w http.ResponseWriter, r *http.Request) {
	jobs := s.b.Dead(r.PathValue("queue"))
	if jobs == nil {
		jobs = []queue.Job{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"jobs": jobs})
}

func (s *Server) stats(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.b.Stats())
}

func (s *Server) healthz(w http.ResponseWriter, r *http.Request) {
	if err := s.b.StoreErr(); err != nil {
		writeErr(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// decode reads a JSON body. An empty body is allowed and leaves v as is.
func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxBody)
	err := json.NewDecoder(r.Body).Decode(v)
	if err != nil && !errors.Is(err, io.EOF) {
		writeErr(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return false
	}
	return true
}

func writeBrokerErr(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, queue.ErrNotFound):
		writeErr(w, http.StatusNotFound, err.Error())
	case errors.Is(err, queue.ErrLeaseLost), errors.Is(err, queue.ErrNotDead):
		writeErr(w, http.StatusConflict, err.Error())
	case errors.Is(err, queue.ErrInvalid):
		writeErr(w, http.StatusBadRequest, err.Error())
	default:
		writeErr(w, http.StatusInternalServerError, err.Error())
	}
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

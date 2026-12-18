// Package client talks to a QueueForge server and runs workers.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
)

// ErrLeaseLost means the server no longer considers us the job's owner,
// usually because the lease expired and the job was handed to someone else.
var ErrLeaseLost = errors.New("lease lost")

// Job is the wire form of a job. It mirrors the server's type on purpose:
// the server's is in an internal package, and a client should only depend
// on the JSON contract.
type Job struct {
	ID          string          `json:"id"`
	Queue       string          `json:"queue"`
	Payload     json.RawMessage `json:"payload"`
	Priority    int             `json:"priority"`
	Attempts    int             `json:"attempts"`
	MaxAttempts int             `json:"max_attempts"`
	LeaseToken  string          `json:"lease_token"`
	LeaseUntil  time.Time       `json:"lease_until"`
	LastError   string          `json:"last_error"`
}

type EnqueueOptions struct {
	Priority    int
	Delay       time.Duration
	MaxAttempts int
}

type Client struct {
	base string
	http *http.Client
}

func New(baseURL string) *Client {
	return &Client{base: strings.TrimRight(baseURL, "/"), http: &http.Client{}}
}

func (c *Client) Enqueue(ctx context.Context, queue string, payload any, o EnqueueOptions) (Job, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return Job{}, err
	}
	body := map[string]any{
		"payload":      json.RawMessage(raw),
		"priority":     o.Priority,
		"delay_ms":     o.Delay.Milliseconds(),
		"max_attempts": o.MaxAttempts,
	}
	var job Job
	err = c.do(ctx, "/queues/"+queue+"/jobs", body, &job)
	return job, err
}

// Lease asks for up to max jobs, waiting up to wait for one to show up.
func (c *Client) Lease(ctx context.Context, queue string, max int, visibility, wait time.Duration) ([]Job, error) {
	body := map[string]any{
		"max":           max,
		"visibility_ms": visibility.Milliseconds(),
		"wait_ms":       wait.Milliseconds(),
	}
	var resp struct {
		Jobs []Job `json:"jobs"`
	}
	err := c.do(ctx, "/queues/"+queue+"/lease", body, &resp)
	return resp.Jobs, err
}

func (c *Client) Ack(ctx context.Context, j Job) error {
	return c.do(ctx, "/jobs/"+j.ID+"/ack", map[string]string{"lease_token": j.LeaseToken}, nil)
}

func (c *Client) Nack(ctx context.Context, j Job, reason string) error {
	return c.do(ctx, "/jobs/"+j.ID+"/nack", map[string]string{"lease_token": j.LeaseToken, "error": reason}, nil)
}

// do POSTs body as JSON and decodes the response into out (if non-nil).
func (c *Client) do(ctx context.Context, path string, body, out any) error {
	buf, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+path, bytes.NewReader(buf))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusConflict {
		return ErrLeaseLost
	}
	if resp.StatusCode >= 300 {
		var e struct {
			Error string `json:"error"`
		}
		json.NewDecoder(resp.Body).Decode(&e)
		return fmt.Errorf("queueforge: %s %s: %d %s", http.MethodPost, path, resp.StatusCode, e.Error)
	}
	if out == nil {
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

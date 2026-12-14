// Package journal persists broker state as an append-only log of JSON lines.
//
// Each line is either {"op":"put","job":{...}} (the job's latest state) or
// {"op":"del","id":"..."}. Replaying the file from the top and keeping the
// last record per ID rebuilds the live jobs. On Open the file is compacted:
// rewritten with one "put" per live job, so it doesn't grow forever.
package journal

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"

	"github.com/akshatgupta15/queueforge/internal/queue"
)

type record struct {
	Op  string     `json:"op"`
	Job *queue.Job `json:"job,omitempty"`
	ID  string     `json:"id,omitempty"`
}

// Journal implements queue.Store on top of a single file.
type Journal struct {
	mu   sync.Mutex
	f    *os.File
	sync bool
}

// Open replays the journal at path (creating it if missing), compacts it,
// and returns the live jobs to hand to Broker.Restore.
//
// With syncWrites, every record is fsynced before the call returns: it
// survives power loss, but each write waits for the disk. Without it, records
// reach the OS page cache, which survives a process crash but not a power cut.
func Open(path string, syncWrites bool) (*Journal, []*queue.Job, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, nil, err
	}
	live, err := replay(path)
	if err != nil {
		return nil, nil, err
	}
	jobs := make([]*queue.Job, 0, len(live))
	for _, j := range live {
		jobs = append(jobs, j)
	}
	sort.Slice(jobs, func(i, k int) bool { return jobs[i].Seq < jobs[k].Seq })

	if err := compact(path, jobs); err != nil {
		return nil, nil, err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, nil, err
	}
	return &Journal{f: f, sync: syncWrites}, jobs, nil
}

func (j *Journal) Put(job *queue.Job) error { return j.append(record{Op: "put", Job: job}) }

func (j *Journal) Delete(id string) error { return j.append(record{Op: "del", ID: id}) }

func (j *Journal) Close() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.f.Sync(); err != nil {
		j.f.Close()
		return err
	}
	return j.f.Close()
}

func (j *Journal) append(r record) error {
	line, err := json.Marshal(r)
	if err != nil {
		return err
	}
	line = append(line, '\n')

	j.mu.Lock()
	defer j.mu.Unlock()
	// One Write call per record: with O_APPEND the line lands in one piece
	// at the end of the file.
	if _, err := j.f.Write(line); err != nil {
		return err
	}
	if j.sync {
		return j.f.Sync()
	}
	return nil
}

// replay reads every record and returns the latest state of each live job.
func replay(path string) (map[string]*queue.Job, error) {
	live := make(map[string]*queue.Job)
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return live, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()

	r := bufio.NewReader(f)
	for lineNo := 1; ; lineNo++ {
		line, err := r.ReadBytes('\n')
		if errors.Is(err, io.EOF) {
			// A last line without '\n' is a write torn by a crash: the
			// caller never got a success for it, so dropping it is safe.
			return live, nil
		}
		if err != nil {
			return nil, err
		}
		var rec record
		if err := json.Unmarshal(line, &rec); err != nil {
			return nil, fmt.Errorf("journal %s line %d: %w", path, lineNo, err)
		}
		switch {
		case rec.Op == "put" && rec.Job != nil:
			live[rec.Job.ID] = rec.Job
		case rec.Op == "del":
			delete(live, rec.ID)
		default:
			return nil, fmt.Errorf("journal %s line %d: unknown record", path, lineNo)
		}
	}
}

// compact atomically replaces the journal with one "put" per live job:
// write a temp file, fsync it, then rename it over the old one. A crash at
// any point leaves either the old file or the new one, never half of each.
func compact(path string, jobs []*queue.Job) error {
	tmp := path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	w := bufio.NewWriter(f)
	enc := json.NewEncoder(w)
	for _, job := range jobs {
		if err := enc.Encode(record{Op: "put", Job: job}); err != nil {
			f.Close()
			return err
		}
	}
	if err := w.Flush(); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

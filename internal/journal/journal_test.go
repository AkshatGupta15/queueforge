package journal

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/akshatgupta15/queueforge/internal/queue"
)

// open starts a broker backed by the journal at path, as the server does.
func open(t *testing.T, path string) (*queue.Broker, *Journal) {
	t.Helper()
	j, jobs, err := Open(path, false)
	if err != nil {
		t.Fatal(err)
	}
	b := queue.New(queue.Options{Store: j})
	b.Restore(jobs)
	return b, j
}

func TestStateSurvivesRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "qf.journal")
	b, j := open(t, path)

	done, _ := b.Enqueue("img", []byte(`{"n":1}`), queue.EnqueueOptions{})
	busy, _ := b.Enqueue("img", []byte(`{"n":2}`), queue.EnqueueOptions{})
	waiting, _ := b.Enqueue("img", []byte(`{"n":3}`), queue.EnqueueOptions{Priority: -1})

	leased, _ := b.Lease("img", 2, time.Minute) // takes done + busy
	if err := b.Ack(done.ID, leased[0].LeaseToken); err != nil {
		t.Fatal(err)
	}
	j.Close() // "crash" and restart

	b, j = open(t, path)
	defer j.Close()

	if _, err := b.Get(done.ID); err == nil {
		t.Error("acked job came back after restart")
	}
	got, err := b.Get(busy.ID)
	if err != nil || got.State != queue.StateLeased || got.LeaseToken != leased[1].LeaseToken {
		t.Errorf("leased job not restored with its lease: %+v, %v", got, err)
	}
	next, _ := b.Lease("img", 1, time.Minute)
	if len(next) != 1 || next[0].ID != waiting.ID || string(next[0].Payload) != `{"n":3}` {
		t.Errorf("pending job not restored: %+v", next)
	}
}

func TestTornLastLineIsIgnored(t *testing.T) {
	path := filepath.Join(t.TempDir(), "qf.journal")
	b, j := open(t, path)
	kept, _ := b.Enqueue("img", nil, queue.EnqueueOptions{})
	j.Close()

	// Simulate a crash in the middle of writing the next record.
	f, _ := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	f.WriteString(`{"op":"put","job":{"id":"half`)
	f.Close()

	b, j = open(t, path)
	defer j.Close()
	if _, err := b.Get(kept.ID); err != nil {
		t.Fatalf("complete record lost: %v", err)
	}
	if s := b.Stats().Queues["img"]; s.Ready != 1 {
		t.Fatalf("want exactly 1 job after recovery, got %+v", s)
	}
}

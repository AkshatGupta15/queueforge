package queue

import "container/heap"

// jobHeap is a binary heap of jobs ordered by a less function.
// It implements heap.Interface; use the push/pop/peek helpers below.
type jobHeap struct {
	jobs []*Job
	less func(a, b *Job) bool
}

func (h *jobHeap) Len() int           { return len(h.jobs) }
func (h *jobHeap) Less(i, j int) bool { return h.less(h.jobs[i], h.jobs[j]) }
func (h *jobHeap) Swap(i, j int)      { h.jobs[i], h.jobs[j] = h.jobs[j], h.jobs[i] }
func (h *jobHeap) Push(x any)         { h.jobs = append(h.jobs, x.(*Job)) }
func (h *jobHeap) Pop() any {
	n := len(h.jobs)
	j := h.jobs[n-1]
	h.jobs[n-1] = nil // let the GC reclaim it
	h.jobs = h.jobs[:n-1]
	return j
}

func (h *jobHeap) push(j *Job) { heap.Push(h, j) }
func (h *jobHeap) pop() *Job   { return heap.Pop(h).(*Job) }
func (h *jobHeap) peek() *Job  { return h.jobs[0] }

// newReadyHeap orders runnable jobs: higher priority first, then FIFO.
func newReadyHeap() *jobHeap {
	return &jobHeap{less: func(a, b *Job) bool {
		if a.Priority != b.Priority {
			return a.Priority > b.Priority
		}
		return a.Seq < b.Seq
	}}
}

// newDelayHeap orders jobs that are waiting for their RunAt: earliest first.
func newDelayHeap() *jobHeap {
	return &jobHeap{less: func(a, b *Job) bool {
		if !a.RunAt.Equal(b.RunAt) {
			return a.RunAt.Before(b.RunAt)
		}
		return a.Seq < b.Seq
	}}
}

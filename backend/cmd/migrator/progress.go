package main

import (
	"fmt"
	"log"
	"strconv"
	"sync/atomic"
	"time"
)

const progressInterval = 3 * time.Second

type progress struct {
	name    string
	total   int64
	started time.Time

	done   atomic.Int64 // batches that succeeded (or were empty)
	failed atomic.Int64 // batches that failed or were skipped
	rows   atomic.Int64 // rows copied so far
}

func (p *progress) begin(name string, totalBatches int) {
	p.name = name
	p.total = int64(totalBatches)
	p.started = time.Now()
	p.done.Store(0)
	p.failed.Store(0)
	p.rows.Store(0)
	log.Printf("[%s] starting: %d batches", name, totalBatches)
}

func (p *progress) line() string {
	done, failed := p.done.Load(), p.failed.Load()
	processed := done + failed
	elapsed := time.Since(p.started)
	rows := p.rows.Load()

	pct := 100.0
	if p.total > 0 {
		pct = float64(processed) / float64(p.total) * 100
	}

	rate := 0.0
	if s := elapsed.Seconds(); s > 0 {
		rate = float64(rows) / s
	}

	eta := "--"
	if processed > 0 && processed < p.total {
		remaining := time.Duration(float64(elapsed) / float64(processed) * float64(p.total-processed))
		eta = remaining.Round(time.Second).String()
	}

	return fmt.Sprintf(
		"[%s] %d/%d batches (%.1f%%) | %s rows | %d failed | %s rows/s | elapsed %s | ETA %s",
		p.name, processed, p.total, pct, commas(rows), failed, commas(int64(rate)), elapsed.Round(time.Second), eta,
	)
}

// watch prints a status line every interval. Call the returned stop func when the work is finished; it prints one last line.
func (p *progress) watch(interval time.Duration) (stop func()) {
	quit := make(chan struct{})
	finished := make(chan struct{})

	go func() {
		defer close(finished)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				log.Print(p.line())
			case <-quit:
				return
			}
		}
	}()

	return func() {
		close(quit)
		<-finished
		log.Print(p.line())
	}
}

func commas(n int64) string {
	s := strconv.FormatInt(n, 10)
	neg := ""
	if n < 0 {
		neg, s = "-", s[1:]
	}
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return neg + s
}

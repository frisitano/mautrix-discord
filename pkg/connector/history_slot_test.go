package connector

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestBusyHistoryRequestWaitsForCancellation(t *testing.T) {
	d := &DiscordClient{}
	release, err := d.acquireHistorySlot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	_, err = d.queueHistoryJob(ctx, nil, nil)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("final channel failed immediately behind previous channel: %v", err)
	}
}
func TestHistorySlotHandsOffAndBoundsWaiters(t *testing.T) {
	d := &DiscordClient{}
	release, err := d.acquireHistorySlot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	acquired := make(chan func(), 1)
	failed := make(chan error, 1)
	go func() {
		r, e := d.acquireHistorySlot(ctx)
		if e != nil {
			failed <- e
		} else {
			acquired <- r
		}
	}()
	deadline := time.Now().Add(time.Second)
	for !historyHasWaiter(d) && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if !historyHasWaiter(d) {
		t.Fatal("second request did not wait")
	}
	if _, e := d.acquireHistorySlot(ctx); e == nil {
		t.Fatal("unbounded waiters admitted")
	}
	release()
	release()
	select {
	case r := <-acquired:
		r()
	case e := <-failed:
		t.Fatal(e)
	case <-ctx.Done():
		t.Fatal("next channel never acquired slot")
	}
	if historyIsBusy(d) {
		t.Fatal("slot leaked")
	}
}
func TestHistoryCancelledWaitNeverAcquiresSDKSlot(t *testing.T) {
	d := &DiscordClient{}
	release, e := d.acquireHistorySlot(context.Background())
	if e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, e = d.acquireHistorySlot(ctx); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	release()
	next, e := d.acquireHistorySlot(context.Background())
	if e != nil {
		t.Fatal(e)
	}
	next()
	if historyIsBusy(d) {
		t.Fatal("cancelled waiter leaked admission")
	}
}

func historyHasWaiter(d *DiscordClient) bool {
	d.historyJobMu.Lock()
	defer d.historyJobMu.Unlock()
	return d.historyJobWaiter != nil
}
func historyIsBusy(d *DiscordClient) bool {
	d.historyJobMu.Lock()
	defer d.historyJobMu.Unlock()
	return d.historyJobBusy || d.historyJobWaiter != nil
}

func TestHistorySlotCancellationAtGrantDoesNotLeak(t *testing.T) {
	for range 100 {
		d := &DiscordClient{}
		first, e := d.acquireHistorySlot(context.Background())
		if e != nil {
			t.Fatal(e)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			release, e := d.acquireHistorySlot(ctx)
			if e == nil {
				release()
			}
		}()
		deadline := time.Now().Add(time.Second)
		for !historyHasWaiter(d) && time.Now().Before(deadline) {
			time.Sleep(time.Microsecond)
		}
		if !historyHasWaiter(d) {
			t.Fatal("waiter absent")
		}
		go first()
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("cancel/grant stuck")
		}
		deadline = time.Now().Add(time.Second)
		for historyIsBusy(d) && time.Now().Before(deadline) {
			time.Sleep(time.Microsecond)
		}
		if historyIsBusy(d) {
			t.Fatal("cancelled grant leaked SDK slot")
		}
	}
}

package connector

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type readinessTransport func(*http.Request) (*http.Response, error)

func (f readinessTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type readinessBody struct {
	left   int
	read   int
	closed bool
}

func (b *readinessBody) Read(p []byte) (int, error) {
	if b.left == 0 {
		return 0, io.EOF
	}
	n := min(len(p), b.left)
	b.left -= n
	b.read += n
	return n, nil
}
func (b *readinessBody) Close() error { b.closed = true; return nil }
func TestReadinessAssetBounds(t *testing.T) {
	for _, advertised := range []bool{false, true} {
		body := &readinessBody{left: 2 * maxAssetBytes}
		client := &http.Client{Transport: readinessTransport(func(r *http.Request) (*http.Response, error) {
			length := int64(-1)
			if advertised {
				length = int64(body.left)
			}
			return &http.Response{StatusCode: 200, Header: make(http.Header), ContentLength: length, Body: body, Request: r}, nil
		})}
		if _, err := httpGet(context.Background(), client, "https://audit.invalid/avatar", "avatar"); err == nil {
			t.Fatal("oversized asset accepted")
		}
		if !body.closed || body.read > maxAssetBytes+1 || advertised && body.read != 0 {
			t.Fatalf("body read %d closed %v", body.read, body.closed)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	client := &http.Client{Transport: readinessTransport(func(r *http.Request) (*http.Response, error) { <-r.Context().Done(); return nil, r.Context().Err() })}
	if _, err := httpGet(ctx, client, "https://audit.invalid/avatar", "avatar"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}
func TestReadinessQueueBackpressureAndCoalescing(t *testing.T) {
	started := make(chan struct{}, 1)
	var calls atomic.Int64
	q := newDiscordWorkQueue(context.Background(), func(ctx context.Context, w queuedDiscordEvent) {
		calls.Add(1)
		select {
		case started <- struct{}{}:
		default:
		}
		<-ctx.Done()
	})
	defer q.cancel()
	if !q.submit("same", queuedDiscordEvent{event: 1}) {
		t.Fatal("initial enqueue")
	}
	<-started
	for i := 0; i < 64; i++ {
		if !q.submit("same", queuedDiscordEvent{event: i}) {
			t.Fatal("enqueue")
		}
	}
	blocked := make(chan bool, 1)
	go func() { blocked <- q.submit("same", queuedDiscordEvent{event: 65}) }()
	select {
	case <-blocked:
		t.Fatal("queue did not apply backpressure")
	case <-time.After(20 * time.Millisecond):
	}
	q.cancel()
	select {
	case <-blocked:
	case <-time.After(time.Second):
		t.Fatal("cancel did not unblock producer")
	}
	if calls.Load() != 1 {
		t.Fatal("unexpected unbounded workers")
	}
	q2 := newDiscordWorkQueue(context.Background(), func(ctx context.Context, w queuedDiscordEvent) {
		select {
		case started <- struct{}{}:
		default:
		}
		<-ctx.Done()
	})
	defer q2.cancel()
	_ = q2.submit("guild", queuedDiscordEvent{event: 1, guild: "g"})
	<-started
	for i := 0; i < 1000; i++ {
		_ = q2.submit("guild", queuedDiscordEvent{event: i, guild: "g"})
	}
	queued := 0
	for _, ch := range q2.queues {
		queued += len(ch)
	}
	if queued != 1 {
		t.Fatalf("coalescing queued %d", queued)
	}
}
func TestReadinessQueueByteBudget(t *testing.T) {
	entered := make(chan struct{}, 1)
	q := newDiscordWorkQueue(context.Background(), func(ctx context.Context, w queuedDiscordEvent) { entered <- struct{}{}; <-ctx.Done() })
	defer q.cancel()
	large := strings.Repeat("x", 20<<20)
	_ = q.submit("large", queuedDiscordEvent{event: large})
	<-entered
	blocked := make(chan bool, 1)
	go func() { blocked <- q.submit("large", queuedDiscordEvent{event: large}) }()
	select {
	case <-blocked:
		t.Fatal("byte budget not enforced")
	case <-time.After(30 * time.Millisecond):
	}
	q.cancel()
	select {
	case <-blocked:
	case <-time.After(time.Second):
		t.Fatal("byte wait survived cancellation")
	}
}

func TestReadinessMetadataCoalescesAndCancels(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	entered := make(chan string, 4)
	release := make(chan struct{})
	q := newDiscordMetadataQueue(ctx, func(ctx context.Context, key string) {
		entered <- key
		select {
		case <-release:
		case <-ctx.Done():
		}
	})
	defer q.cancel()
	q.add("first")
	if <-entered != "first" {
		t.Fatal("first job")
	}
	for i := 0; i < 1000; i++ {
		q.add("same")
	}
	q.mu.Lock()
	n := len(q.dirty)
	q.mu.Unlock()
	if n != 1 {
		t.Fatalf("uncoalesced %d", n)
	}
	for i := 0; i < 300; i++ {
		q.add(fmt.Sprintf("guild%d", i))
	}
	q.mu.Lock()
	full, n := q.full, len(q.dirty)
	q.mu.Unlock()
	if !full || n != 0 {
		t.Fatalf("full=%v dirty=%d", full, n)
	}
	release <- struct{}{}
	if <-entered != "" {
		t.Fatal("overflow must reconcile current full state")
	}
	cancel()
}

func TestReadinessRecoveryGenerationRejectsStaleCommit(t *testing.T) {
	d := &DiscordClient{recoveryGeneration: 3}
	called := false
	if d.commitRecovery(2, func() error { called = true; return nil }) == nil || called {
		t.Fatal("stale commit executed")
	}
	if err := d.commitRecovery(3, func() error { called = true; return nil }); err != nil || !called {
		t.Fatal(err)
	}
}

func TestReadinessMultipartRetryPreservesIndexes(t *testing.T) {
	room := networkid.PortalKey{ID: "20", Receiver: "1"}
	msg := &bridgev2.BackfillMessage{ConvertedMessage: &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{{ID: "text"}, {ID: "attachment"}}}}
	retry, err := missingRecoveryMessage(room, msg, []*database.Message{{PartID: "text", Room: room, MXID: "$text"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(retry.Parts) != 1 || retry.Parts[0].ID != "attachment" || retry.Parts[0].Extra["fi.mau.discord.part_index"] != 1 {
		t.Fatalf("wrong retry %#v", retry.Parts)
	}
	if len(msg.Parts) != 2 || msg.Parts[1].Extra != nil {
		t.Fatal("original conversion mutated")
	}
	if _, err = missingRecoveryMessage(room, msg, []*database.Message{{PartID: "text", Room: room, MXID: "~fake:failed"}}); err == nil {
		t.Fatal("fake row accepted as real part")
	}
	if _, err = missingRecoveryMessage(room, msg, []*database.Message{{PartID: "text", Room: networkid.PortalKey{ID: "other"}, MXID: "$text"}}); err == nil {
		t.Fatal("cross-portal mapping accepted")
	}
}

func TestReadinessFailedAdmissionKeepsPredecessorCursor(t *testing.T) {
	d := threadFixture(t, true)
	ctx := context.Background()
	_, err := d.connector.DB.Exec(ctx, `CREATE TABLE message(bridge_id TEXT,room_id TEXT,room_receiver TEXT,id TEXT,mxid TEXT)`)
	if err != nil {
		t.Fatal(err)
	}
	br := &bridgev2.Bridge{ID: "fixture", DB: &database.Database{Database: d.connector.DB.Database}}
	d.UserLogin.Bridge = br
	p := &bridgev2.Portal{Bridge: br, Portal: &database.Portal{PortalKey: networkid.PortalKey{ID: "20", Receiver: "1"}}}
	_, err = d.connector.DB.Exec(ctx, `INSERT INTO message VALUES('fixture','20','1','50','$50'); INSERT INTO discord_recovery(user_login_id,channel_id,anchor,dirty) VALUES('1','20','50',false)`)
	if err != nil {
		t.Fatal(err)
	}
	// 51 is admitted but fails to persist; 52 subsequently succeeds.
	if err = d.markRecoveryDirty(ctx, p); err != nil {
		t.Fatal(err)
	}
	_, err = d.connector.DB.Exec(ctx, `INSERT INTO message VALUES('fixture','20','1','52','$52')`)
	if err != nil {
		t.Fatal(err)
	}
	if err = d.markRecoveryDirty(ctx, p); err != nil {
		t.Fatal(err)
	}
	var anchor string
	var dirty bool
	var revision int64
	if err = d.connector.DB.QueryRow(ctx, `SELECT anchor,dirty,revision FROM discord_recovery`).Scan(&anchor, &dirty, &revision); err != nil {
		t.Fatal(err)
	}
	if anchor != "50" || !dirty || revision != 2 {
		t.Fatalf("lost failure boundary: %s %v %d", anchor, dirty, revision)
	}
	// Pretend the caller has now verified every part of the fetched prefix.
	if !errors.Is(d.saveRecoveryCursor(ctx, p, "50", "52", 1, true), errRecoveryBusy) {
		t.Fatal("newer admission was declared clean")
	}
	if err = d.connector.DB.QueryRow(ctx, `SELECT anchor,dirty FROM discord_recovery`).Scan(&anchor, &dirty); err != nil || anchor != "52" || !dirty {
		t.Fatal("verified prefix failed to progress conservatively")
	}
	// Continuous newer admissions on every page must not pin the old prefix.
	for page := 0; page < 3; page++ {
		if err = d.markRecoveryDirty(ctx, p); err != nil {
			t.Fatal(err)
		}
		next := fmt.Sprint(100 + page*50)
		if !errors.Is(d.saveRecoveryCursor(ctx, p, anchor, next, int64(2+page), true), errRecoveryBusy) {
			t.Fatal("busy completion not retained")
		}
		if err = d.connector.DB.QueryRow(ctx, `SELECT anchor,dirty FROM discord_recovery`).Scan(&anchor, &dirty); err != nil || anchor != next || !dirty {
			t.Fatal("busy prefix stalled")
		}
	}
	if err = d.saveRecoveryCursor(ctx, p, anchor, anchor, 5, true); err != nil {
		t.Fatal(err)
	}
}

func TestHistoryLivePredecessorIsScopedToChannelAndEpoch(t *testing.T) {
	d := &DiscordClient{}
	epoch, before := d.captureHistoryLive("20", "100")
	if epoch == "" || before != "" {
		t.Fatal("bad initial epoch")
	}
	next, before := d.captureHistoryLive("20", "101")
	if next != epoch || before != "100" {
		t.Fatal("lost predecessor")
	}
	_, before = d.captureHistoryLive("30", "200")
	if before != "" {
		t.Fatal("cross-channel predecessor")
	}
	d.recoveryMu.Lock()
	d.recoveryGeneration++
	d.recoveryMu.Unlock()
	next, before = d.captureHistoryLive("20", "102")
	if next == epoch || before != "" {
		t.Fatal("reconnect reused old proof")
	}
}

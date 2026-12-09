package jsconsumer

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func bindCfg(stream string) Config {
	return Config{Stream: stream, Durable: "d", Name: "bindconsumer", SpanName: testCfg.SpanName, BindOnly: true}
}

func bindStream(t *testing.T, js jetstream.JetStream, name, subject string) {
	t.Helper()
	if _, err := js.CreateStream(context.Background(), jetstream.StreamConfig{Name: name, Subjects: []string{subject}}); err != nil {
		t.Fatalf("create stream: %v", err)
	}
}

func bindPublish(t *testing.T, js jetstream.JetStream, subject string, payloads ...string) {
	t.Helper()
	for _, p := range payloads {
		if _, err := js.Publish(context.Background(), subject, []byte(p)); err != nil {
			t.Fatalf("publish %q: %v", p, err)
		}
	}
}

// bindCollect acks every delivery and forwards its payload.
func bindCollect(t *testing.T) (chan string, func(context.Context, jetstream.Msg)) {
	t.Helper()
	got := make(chan string, 32)
	return got, func(_ context.Context, m jetstream.Msg) {
		if err := m.Ack(); err != nil {
			t.Errorf("ack: %v", err)
		}
		got <- string(m.Data())
	}
}

func bindExpect(t *testing.T, got <-chan string, want ...string) {
	t.Helper()
	for _, w := range want {
		select {
		case g := <-got:
			if g != w {
				t.Fatalf("delivered %q, want %q", g, w)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for %q", w)
		}
	}
}

func bindExpectNone(t *testing.T, got <-chan string) {
	t.Helper()
	select {
	case g := <-got:
		t.Fatalf("unexpected delivery %q", g)
	case <-time.After(300 * time.Millisecond):
	}
}

func storedConfig(t *testing.T, js jetstream.JetStream, stream string) jetstream.ConsumerConfig {
	t.Helper()
	cons, err := js.Consumer(context.Background(), stream, "d")
	if err != nil {
		t.Fatalf("lookup %s/d: %v", stream, err)
	}
	return cons.CachedInfo().Config
}

// TestBindOnlyPreservesConfiguredStartPosition: the caller picked where the
// durable starts (here: from sequence 3). Binding must neither move it nor
// rewrite any other field of the stored config.
func TestBindOnlyPreservesConfiguredStartPosition(t *testing.T) {
	nc, js := runTestEnv(t)
	bindStream(t, js, "bind_pos", "bind.pos")
	bindPublish(t, js, "bind.pos", "one", "two", "three", "four")
	ctx := context.Background()
	if _, err := js.CreateConsumer(ctx, "bind_pos", jetstream.ConsumerConfig{
		Durable: "d", AckPolicy: jetstream.AckExplicitPolicy, AckWait: 17 * time.Second, MaxDeliver: 5,
		BackOff:       []time.Duration{time.Second, 2 * time.Second},
		FilterSubject: "bind.pos", DeliverPolicy: jetstream.DeliverByStartSequencePolicy, OptStartSeq: 3,
	}); err != nil {
		t.Fatalf("create durable: %v", err)
	}
	before := storedConfig(t, js, "bind_pos")

	got, onMsg := bindCollect(t)
	r, err := Start(ctx, nc, bindCfg("bind_pos"), onMsg)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer r.Stop()
	bindExpect(t, got, "three", "four")
	bindExpectNone(t, got)

	if after := storedConfig(t, js, "bind_pos"); !reflect.DeepEqual(before, after) {
		t.Errorf("stored config changed by binding:\n before %+v\n after  %+v", before, after)
	}
}

// TestBindOnlyResumesFromSavedCursor: a second bind picks up after what the
// first one acked, rather than replaying from the durable's start policy.
func TestBindOnlyResumesFromSavedCursor(t *testing.T) {
	nc, js := runTestEnv(t)
	bindStream(t, js, "bind_cur", "bind.cur")
	bindPublish(t, js, "bind.cur", "a", "b")
	ctx := context.Background()
	if _, err := js.CreateConsumer(ctx, "bind_cur", jetstream.ConsumerConfig{
		Durable: "d", AckPolicy: jetstream.AckExplicitPolicy, FilterSubject: "bind.cur",
	}); err != nil {
		t.Fatalf("create durable: %v", err)
	}

	got, onMsg := bindCollect(t)
	r, err := Start(ctx, nc, bindCfg("bind_cur"), onMsg)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	bindExpect(t, got, "a", "b")
	// Acks are asynchronous; wait for the server to record both.
	deadline := time.Now().Add(5 * time.Second)
	for {
		cons, err := js.Consumer(ctx, "bind_cur", "d")
		if err != nil {
			t.Fatal(err)
		}
		if cons.CachedInfo().AckFloor.Stream == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("server never recorded the acks")
		}
		time.Sleep(10 * time.Millisecond)
	}
	r.Stop()

	bindPublish(t, js, "bind.cur", "c")
	r2, err := Start(ctx, nc, bindCfg("bind_cur"), onMsg)
	if err != nil {
		t.Fatalf("second Start: %v", err)
	}
	defer r2.Stop()
	bindExpect(t, got, "c")
	bindExpectNone(t, got)
}

// TestBindOnlyMissingDurable: Start reports it clearly and creates nothing;
// Run waits on its backoff without creating it, and binds once the caller
// provisions it, picking up the position the caller chose.
func TestBindOnlyMissingDurable(t *testing.T) {
	compressRunRetries(t)
	nc, js := runTestEnv(t)
	bindStream(t, js, "bind_miss", "bind.miss")
	bindPublish(t, js, "bind.miss", "old")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	_, err := Start(ctx, nc, bindCfg("bind_miss"), func(context.Context, jetstream.Msg) {})
	if !errors.Is(err, jetstream.ErrConsumerNotFound) || !strings.Contains(err.Error(), "bind_miss/d") {
		t.Fatalf("Start err = %v, want ErrConsumerNotFound naming bind_miss/d", err)
	}

	got, onMsg := bindCollect(t)
	done := make(chan error, 1)
	go func() { done <- Run(ctx, nc, bindCfg("bind_miss"), onMsg) }()

	time.Sleep(200 * time.Millisecond) // several failed attempts
	if _, err := js.Consumer(ctx, "bind_miss", "d"); !errors.Is(err, jetstream.ErrConsumerNotFound) {
		t.Fatalf("durable exists after Run attempts (err = %v): bind-only must not create it", err)
	}

	if _, err := js.CreateConsumer(ctx, "bind_miss", jetstream.ConsumerConfig{
		Durable: "d", AckPolicy: jetstream.AckExplicitPolicy, FilterSubject: "bind.miss",
		DeliverPolicy: jetstream.DeliverNewPolicy,
	}); err != nil {
		t.Fatalf("create durable: %v", err)
	}
	bindPublish(t, js, "bind.miss", "new")
	bindExpect(t, got, "new")

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run returned %v on cancel, want nil", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after ctx cancel")
	}
}

// TestBindOnlyRunRebindsAfterDurableDeleted: the supervision path is the same
// as for a created durable, but the replacement must come from the caller.
func TestBindOnlyRunRebindsAfterDurableDeleted(t *testing.T) {
	compressRunRetries(t)
	nc, js := runTestEnv(t)
	bindStream(t, js, "bind_del", "bind.del")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mk := func(policy jetstream.DeliverPolicy) {
		t.Helper()
		if _, err := js.CreateConsumer(ctx, "bind_del", jetstream.ConsumerConfig{
			Durable: "d", AckPolicy: jetstream.AckExplicitPolicy, FilterSubject: "bind.del", DeliverPolicy: policy,
		}); err != nil {
			t.Fatalf("create durable: %v", err)
		}
	}
	mk(jetstream.DeliverAllPolicy)
	got, onMsg := bindCollect(t)
	done := make(chan error, 1)
	go func() { done <- Run(ctx, nc, bindCfg("bind_del"), onMsg) }()

	bindPublish(t, js, "bind.del", "1")
	bindExpect(t, got, "1")
	if err := js.DeleteConsumer(ctx, "bind_del", "d"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	if _, err := js.Consumer(ctx, "bind_del", "d"); !errors.Is(err, jetstream.ErrConsumerNotFound) {
		t.Fatalf("durable recreated by Run (err = %v)", err)
	}
	// The replacement is the caller's to define: new-only, so "1" is not replayed.
	mk(jetstream.DeliverNewPolicy)
	bindPublish(t, js, "bind.del", "2")
	bindExpect(t, got, "2")
	cancel()
	<-done
}

// TestBindOnlyValidatesStoredConfig: the retry cross-check reads the durable's
// own MaxDeliver, not anything on the Config; a mismatch is permanent, so Run
// returns it instead of retrying.
func TestBindOnlyValidatesStoredConfig(t *testing.T) {
	nc, js := runTestEnv(t)
	bindStream(t, js, "bind_val", "bind.val")
	ctx := context.Background()
	if _, err := js.CreateConsumer(ctx, "bind_val", jetstream.ConsumerConfig{
		Durable: "d", AckPolicy: jetstream.AckExplicitPolicy, MaxDeliver: 3, FilterSubject: "bind.val",
	}); err != nil {
		t.Fatalf("create durable: %v", err)
	}
	retry, _ := newTestRetry(t, func(c *RetryConfig) { c.MaxDeliver = 6 })
	cfg := bindCfg("bind_val")
	cfg.Retry = retry
	err := Run(ctx, nc, cfg, func(context.Context, jetstream.Msg) {})
	if err == nil || !strings.Contains(err.Error(), "bound durable bind_val/d has 3") {
		t.Fatalf("Run err = %v, want a Retry MaxDeliver mismatch against the stored 3", err)
	}
}

func TestBindOnlyRejectsCreationFields(t *testing.T) {
	nc, _ := runTestEnv(t)
	for name, mutate := range map[string]func(*Config){
		"FilterSubject":     func(c *Config) { c.FilterSubject = "x" },
		"FilterSubjects":    func(c *Config) { c.FilterSubjects = []string{"x"} },
		"AckWait":           func(c *Config) { c.AckWait = time.Second },
		"MaxDeliver":        func(c *Config) { c.MaxDeliver = 3 },
		"InactiveThreshold": func(c *Config) { c.InactiveThreshold = time.Minute },
		"MaxAckPending":     func(c *Config) { c.MaxAckPending = 10 },
		"BackOff":           func(c *Config) { c.BackOff = []time.Duration{time.Second} },
		"KeepInProgress":    func(c *Config) { c.KeepInProgress = true },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := bindCfg("s")
			mutate(&cfg)
			onMsg := func(context.Context, jetstream.Msg) {}
			if err := Run(context.Background(), nc, cfg, onMsg); err == nil || !strings.Contains(err.Error(), "BindOnly") || !strings.Contains(err.Error(), name) {
				t.Fatalf("Run err = %v, want an immediate BindOnly error naming %s", err, name)
			}
		})
	}
}

// TestBindOnlyRejectsUnsuitableConsumers: bind-only needs an existing named
// durable pull consumer with explicit acks. Each rejection is permanent, so
// Run returns it instead of retrying, and the consumer is left as it was.
func TestBindOnlyRejectsUnsuitableConsumers(t *testing.T) {
	nc, js := runTestEnv(t)
	bindStream(t, js, "bind_rej", "bind.rej")
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		cfg     jetstream.ConsumerConfig
		wantErr string
		push    bool
	}{
		{"AckNone", jetstream.ConsumerConfig{Durable: "d", AckPolicy: jetstream.AckNonePolicy}, "requires AckExplicit", false},
		{"AckAll", jetstream.ConsumerConfig{Durable: "d", AckPolicy: jetstream.AckAllPolicy}, "requires AckExplicit", false},
		{"ephemeral", jetstream.ConsumerConfig{Name: "d", AckPolicy: jetstream.AckExplicitPolicy, InactiveThreshold: time.Minute}, "not a durable", false},
		{"push", jetstream.ConsumerConfig{Durable: "d", AckPolicy: jetstream.AckExplicitPolicy, DeliverSubject: "deliver.push"}, "not a pull consumer", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stream := "bind_rej_" + tc.name
			bindStream(t, js, stream, "bind.rej."+tc.name)
			if _, err := js.CreateConsumer(ctx, stream, tc.cfg); err != nil {
				t.Fatalf("create consumer: %v", err)
			}
			// The client refuses to even hand back a push consumer, so its
			// config can only be compared for the others.
			var before jetstream.ConsumerConfig
			if !tc.push {
				before = storedConfig(t, js, stream)
			}
			onMsg := func(context.Context, jetstream.Msg) {}

			if _, err := Start(ctx, nc, bindCfg(stream), onMsg); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("Start err = %v, want one containing %q", err, tc.wantErr)
			}
			runCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			if err := Run(runCtx, nc, bindCfg(stream), onMsg); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("Run err = %v, want an immediate error containing %q", err, tc.wantErr)
			}
			if tc.push {
				return
			}
			if after := storedConfig(t, js, stream); !reflect.DeepEqual(before, after) {
				t.Errorf("stored config changed:\n before %+v\n after  %+v", before, after)
			}
		})
	}
}

func TestBindOnlyRequiresDurableName(t *testing.T) {
	nc, _ := runTestEnv(t)
	cfg := bindCfg("s")
	cfg.Durable = ""
	if err := Run(context.Background(), nc, cfg, func(context.Context, jetstream.Msg) {}); err == nil || !strings.Contains(err.Error(), "Durable is required") {
		t.Fatalf("Run err = %v, want Durable-required error", err)
	}
}

// exampleValidator is the generic rule the tests (and README) use: the durable
// must filter on one expected subject and cap its deliveries.
func exampleValidator(subject string) func(jetstream.ConsumerConfig) error {
	return func(c jetstream.ConsumerConfig) error {
		if c.FilterSubject != subject {
			return fmt.Errorf("filter subject is %q, want %q", c.FilterSubject, subject)
		}
		if c.MaxDeliver <= 0 || c.MaxDeliver > 5 {
			return fmt.Errorf("max deliver is %d, want 1..5", c.MaxDeliver)
		}
		return nil
	}
}

func bindDurable(t *testing.T, js jetstream.JetStream, stream, filter string, maxDeliver int) {
	t.Helper()
	if _, err := js.CreateConsumer(context.Background(), stream, jetstream.ConsumerConfig{
		Durable: "d", AckPolicy: jetstream.AckExplicitPolicy, FilterSubject: filter,
		MaxDeliver: maxDeliver,
	}); err != nil {
		t.Fatalf("create durable: %v", err)
	}
}

// TestBindValidatorRejectsInitialConfig: an invalid durable is returned from
// Start and Run, and nothing, not even the backlog, reaches the handler.
func TestBindValidatorRejectsInitialConfig(t *testing.T) {
	nc, js := runTestEnv(t)
	bindStream(t, js, "bind_v1", "bind.v1.>")
	bindPublish(t, js, "bind.v1.ok", "backlog")
	bindDurable(t, js, "bind_v1", "bind.v1.other", 3)
	before := storedConfig(t, js, "bind_v1")

	got, onMsg := bindCollect(t)
	cfg := bindCfg("bind_v1")
	cfg.BindValidator = exampleValidator("bind.v1.ok")
	ctx := context.Background()

	if _, err := Start(ctx, nc, cfg, onMsg); err == nil || !strings.Contains(err.Error(), "rejected by BindValidator") || !strings.Contains(err.Error(), "filter subject") {
		t.Fatalf("Start err = %v, want the validator's filter error", err)
	}
	runCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := Run(runCtx, nc, cfg, onMsg); err == nil || !strings.Contains(err.Error(), "rejected by BindValidator") {
		t.Fatalf("Run err = %v, want an immediate validator error", err)
	}
	bindPublish(t, js, "bind.v1.other", "live")
	bindExpectNone(t, got)
	if after := storedConfig(t, js, "bind_v1"); !reflect.DeepEqual(before, after) {
		t.Errorf("stored config changed:\n before %+v\n after  %+v", before, after)
	}
}

// TestBindValidatorRunsOnRebind: the first durable passes; after it is deleted
// and replaced with one that violates the delivery limit, the rebind is
// refused, Run returns the error, and the replacement's messages are never
// delivered.
func TestBindValidatorRunsOnRebind(t *testing.T) {
	compressRunRetries(t)
	nc, js := runTestEnv(t)
	bindStream(t, js, "bind_v2", "bind.v2")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	bindDurable(t, js, "bind_v2", "bind.v2", 3)

	got, onMsg := bindCollect(t)
	cfg := bindCfg("bind_v2")
	cfg.BindValidator = exampleValidator("bind.v2")
	done := make(chan error, 1)
	go func() { done <- Run(ctx, nc, cfg, onMsg) }()

	bindPublish(t, js, "bind.v2", "valid")
	bindExpect(t, got, "valid")

	if err := js.DeleteConsumer(ctx, "bind_v2", "d"); err != nil {
		t.Fatal(err)
	}
	bindDurable(t, js, "bind_v2", "bind.v2", 100) // over the limit
	bindPublish(t, js, "bind.v2", "after")

	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "max deliver is 100") {
			t.Fatalf("Run err = %v, want the validator's delivery-limit error", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return the rebind validation error")
	}
	// DeliverAll on the replacement would replay "valid" and "after" had it
	// been consumed.
	bindExpectNone(t, got)
}

func TestBindValidatorPassesAndRequiresBindOnly(t *testing.T) {
	nc, js := runTestEnv(t)
	bindStream(t, js, "bind_v3", "bind.v3")
	bindDurable(t, js, "bind_v3", "bind.v3", 3)
	bindPublish(t, js, "bind.v3", "ok")
	got, onMsg := bindCollect(t)
	var seen jetstream.ConsumerConfig
	cfg := bindCfg("bind_v3")
	cfg.BindValidator = func(c jetstream.ConsumerConfig) error { seen = c; return exampleValidator("bind.v3")(c) }
	r, err := Start(context.Background(), nc, cfg, onMsg)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer r.Stop()
	bindExpect(t, got, "ok")
	if seen.Durable != "d" || seen.MaxDeliver != 3 {
		t.Errorf("validator saw %+v, want the stored durable d with MaxDeliver 3", seen)
	}

	cfg.BindOnly = false
	if err := Run(context.Background(), nc, cfg, onMsg); err == nil || !strings.Contains(err.Error(), "BindValidator requires BindOnly") {
		t.Fatalf("Run err = %v, want BindValidator-requires-BindOnly", err)
	}
}

// TestBindValidatorErrorsArePermanent: an error wrapping a transient sentinel
// is still the caller's verdict on the durable, so Run returns it at once
// rather than retrying; and the config it was handed is a deep copy.
func TestBindValidatorErrorsArePermanent(t *testing.T) {
	compressRunRetries(t)
	nc, js := runTestEnv(t)
	bindStream(t, js, "bind_v4", "bind.v4")
	if _, err := js.CreateConsumer(context.Background(), "bind_v4", jetstream.ConsumerConfig{
		Durable: "d", AckPolicy: jetstream.AckExplicitPolicy, FilterSubject: "bind.v4",
		Metadata: map[string]string{"owner": "provisioner"},
	}); err != nil {
		t.Fatalf("create durable: %v", err)
	}
	cfg := bindCfg("bind_v4")
	attempts := 0
	cfg.BindValidator = func(c jetstream.ConsumerConfig) error {
		attempts++
		c.Metadata["owner"] = "mutated" // must not leak into the client's cache
		return fmt.Errorf("check: %w", nats.ErrTimeout)
	}
	runCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := Run(runCtx, nc, cfg, func(context.Context, jetstream.Msg) {})
	if !errors.Is(err, nats.ErrTimeout) || !strings.Contains(err.Error(), "rejected by BindValidator") {
		t.Fatalf("Run err = %v, want the validator's wrapped timeout returned", err)
	}
	if attempts != 1 {
		t.Errorf("validator ran %d times, want 1 (no retry)", attempts)
	}
	if got := storedConfig(t, js, "bind_v4").Metadata["owner"]; got != "provisioner" {
		t.Errorf("stored metadata owner = %q, want provisioner", got)
	}
	if isRetryableStartError(&bindValidationError{fmt.Errorf("x: %w", nats.ErrTimeout)}) {
		t.Error("a validation error classified as retryable")
	}
}

// TestBindValidatorIsNotAtomicWithReplacement pins the documented boundary:
// the validator sees the config the lookup returned, and JetStream pulls by
// name, so a durable replaced after the lookup is consumed without ever being
// validated. If this starts failing because the replacement IS rejected, the
// boundary has moved and the BindValidator docs must move with it.
func TestBindValidatorIsNotAtomicWithReplacement(t *testing.T) {
	nc, js := runTestEnv(t)
	bindStream(t, js, "bind_v5", "bind.v5")
	ctx := context.Background()
	bindDurable(t, js, "bind_v5", "bind.v5", 3) // valid at lookup time

	got, onMsg := bindCollect(t)
	var seen []int
	cfg := bindCfg("bind_v5")
	cfg.BindValidator = func(c jetstream.ConsumerConfig) error {
		seen = append(seen, c.MaxDeliver)
		if err := exampleValidator("bind.v5")(c); err != nil {
			return err
		}
		// The window between the lookup and the first pull: replace the durable
		// with one this very validator would reject.
		if len(seen) == 1 {
			if err := js.DeleteConsumer(ctx, "bind_v5", "d"); err != nil {
				t.Errorf("delete: %v", err)
			}
			bindDurable(t, js, "bind_v5", "bind.v5", 100)
			bindPublish(t, js, "bind.v5", "to-replacement")
		}
		return nil
	}
	r, err := Start(ctx, nc, cfg, onMsg)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer r.Stop()

	bindExpect(t, got, "to-replacement")
	if len(seen) != 1 || seen[0] != 3 {
		t.Errorf("validator saw MaxDeliver %v, want exactly the lookup's [3]", seen)
	}
	if got := storedConfig(t, js, "bind_v5").MaxDeliver; got != 100 {
		t.Errorf("consumed durable has MaxDeliver %d, want the unvalidated replacement's 100", got)
	}
}

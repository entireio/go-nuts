// Package jsconsumer is the durable JetStream pull-consumer scaffold shared by
// Entire's decode-and-dispatch consumers. Each of those used to hand-roll the
// same lifecycle: jetstream.New → CreateOrUpdateConsumer (durable, explicit
// ack, bounded ack-wait, bounded MaxDeliver, filter subject) → Consume → stop
// on context cancel; and the same per-message prologue: open a consumer span
// (re-parented across the NATS hop), decode the payload, and Term on a decode
// error.
//
// This package owns exactly that scaffold and nothing else. Each consumer
// keeps its OWN event type, business dispatch, metrics, and log lines — Start
// takes the consumer's message callback, and Process invokes the consumer's
// handle with the decoded event and the live span. The handler owns the
// message's terminal disposition (Ack/Nak/Term); Process never touches a
// message that decoded.
//
// The scaffold also owns the handler's context, and with it the shape of a
// graceful shutdown (COR-2224): cancelling the consumer's context stops the
// pull loop but leaves an in-flight handler running on a context that
// survives the cancellation for a bounded drain window (Config.DrainWindow),
// so a rollout or scale-down lets the work finish instead of failing it with
// context.Canceled and — on a final delivery — discarding it as poison. See
// [Start] for the sequence and [Runner.Stop] for its steps.
//
// The one exception to "disposition stays with the handler" is [Retry], the
// scaffold's optional single retry mechanism: the redelivery ladder and the
// dead-letter capture it terminates into (ENT-1535). A handler that
// configures one calls [Retry.Settle] instead of picking a disposition
// itself. The consumer has exactly one redelivery scheduler and it is the
// SERVER's: the durable's BackOff ladder, or its AckWait when no ladder is
// set. Retry disposes of nothing on the retry path, so that schedule is the
// one that runs — see [Retry] for why a plain Nak would skip it entirely.
//
// [FloorMonitor] is the separate, advisory half: it polls the durable's ack
// floor and reports how long it has been stalled. Hand it to a Retry and it
// becomes the floor-age circuit breaker — which does NOT identify the message
// pinning the floor, because consumer info does not carry that: it acts on a
// conjunction of independently true facts, so it may quarantine a message that
// was failing alongside the blocker rather than being it (bounded to one per
// stall window, and the copy is replayable — see [Retry]). Use the monitor
// alone and it is just the health signal, leaving the quarantine decision to
// the adopter.
//
// Lifted from entire-api's internal/jsconsumer (COR-929), folding in the
// module's shutdown classification ([nuts.IsShutdownFetchErr] gates the
// consume-error log so a drain during rollout isn't reported as a fault,
// COR-923) and an optional [natsmsg.KeepInProgress] heartbeat for consumers
// whose handlers legitimately outrun AckWait.
package jsconsumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/entireio/go-nuts"
	"github.com/entireio/go-nuts/natsmsg"
)

const (
	// DefaultAckWait is how long JetStream waits for an ack before redelivery
	// when Config.AckWait is zero — comfortably longer than an RPC round-trip
	// plus a DB upsert, short enough that a stuck message redelivers promptly.
	DefaultAckWait = 30 * time.Second
	// DefaultMaxDeliver caps redelivery before JetStream stops redelivering a
	// message when Config.MaxDeliver is zero.
	DefaultMaxDeliver = 8
	// DefaultDrainWindow is how long an in-flight handler may keep running
	// after the consumer's context is cancelled, when Config.DrainWindow is
	// zero. Sized to fit under Kubernetes' default 30s termination grace with
	// the connection drain and telemetry flush that follow it, and under
	// [nuts.DefaultJoinTimeout] so a [nuts.ShutdownGroup] on defaults joins
	// the window itself; what a handler does AFTER its context is cancelled
	// (a detached dead-letter capture, say) is outside both budgets.
	// Deployments with a longer grace raise it explicitly — and raise the join
	// timeout with it.
	DefaultDrainWindow = 10 * time.Second
)

// Config describes the durable consumer to create and how to trace/log it. The
// filter is given as either FilterSubject (single) or FilterSubjects (multi),
// mirroring jetstream.ConsumerConfig, so a migrated consumer preserves its
// existing on-server filter form exactly.
type Config struct {
	Stream         string        // JetStream stream to bind (must already exist)
	Durable        string        // durable consumer name, stable across restarts
	FilterSubject  string        // set this OR FilterSubjects
	FilterSubjects []string      // set this OR FilterSubject
	AckWait        time.Duration // 0 → DefaultAckWait (see EffectiveAckWait)
	MaxDeliver     int           // 0 → DefaultMaxDeliver (see EffectiveMaxDeliver)
	SpanName       string        // per-message consumer span name (e.g. "repolifecycle.consume")
	Name           string        // short consumer name, used as the log prefix

	// InactiveThreshold mirrors jetstream.ConsumerConfig.InactiveThreshold:
	// how long the durable may go without an active subscription before the
	// server deletes it; zero means never (the JetStream default for
	// durables) UNLESS the stream sets ConsumerLimits.InactiveThreshold — see
	// the note below. Consumers on interest-retention streams set this so a
	// decommissioned durable stops pinning every message it would have
	// received, instead of holding them until the stream's MaxAge.
	InactiveThreshold time.Duration

	// MaxAckPending mirrors jetstream.ConsumerConfig.MaxAckPending: the
	// server-side cap on deliveries outstanding un-acked across ALL replicas
	// sharing the durable; zero uses the server default (1000), or the stream's
	// ConsumerLimits.MaxAckPending when it sets one — see the note below.
	// Distinct from MaxMessages below, which caps only this process's
	// client-side buffer.
	//
	// # Stream ConsumerLimits fill in both zeros
	//
	// A stream may carry ConsumerLimits, and the server applies them to any
	// consumer that left the matching field zero. So on such a stream neither
	// zero above means what it says: this scaffold's consumers inherit the
	// STREAM's MaxAckPending instead of 1000, and — the consequential one — an
	// InactiveThreshold instead of never, which gives the durable a deletion
	// timer nobody here asked for. A durable deleted that way is recreated from
	// the stream's DeliverPolicy (all, by default) and replays the retained
	// backlog, so the cost of the surprise is a replay, not just a gap.
	//
	// Set both explicitly on a stream with ConsumerLimits, and read the
	// durable's STORED config rather than assuming either field above is what is
	// running. Requests that leave them unset are also what pedantic-mode
	// clients reject outright (NACK's controller drives fleet Consumer CRs that
	// way), so a config this scaffold applies quietly can fail to reconcile in
	// the cluster. Measured in internal/brokersemantics
	// (TestStreamConsumerLimitsAreInheritedBySilentConsumers).
	MaxAckPending int

	// BackOff mirrors jetstream.ConsumerConfig.BackOff: the redelivery
	// ladder, one delay per redelivery, applied in place of AckWait. The
	// server owns redelivery — this is the one schedule, and [Retry] defers to
	// it by leaving a failed delivery untouched rather than running a
	// competing one client-side. JetStream
	// repeats the last rung once the array runs out, so a short list under a
	// larger MaxDeliver is not a short ladder.
	//
	// Setting it alongside Retry is the intended combination. Its coherence —
	// total time to the dead-letter branch, agreement with AckWait, rung count
	// against MaxDeliver — is checked at Start through [Schedule], the same
	// function fleet CI runs over a rendered NACK Consumer CR.
	//
	// Leaving it nil is a choice, not a default: the broker still redelivers,
	// on AckWait, so the effective ladder becomes AckWait repeated up to
	// MaxDeliver. [Schedule] models it that way and holds it to the same
	// bounds, which is usually how an unset BackOff gets caught — an AckWait
	// sized for one RPC makes a fast, tight retry loop, and one sized for a
	// slow handler makes a very long one.
	//
	// Start always sends this value to CreateOrUpdateConsumer, so a nil also
	// CLEARS any ladder already on the durable. A consumer whose ladder is
	// managed declaratively therefore cannot just omit it here — that erases
	// the managed ladder on every start. Such a consumer sets BindOnly, which
	// skips consumer creation and validates against the stored ladder instead.
	BackOff []time.Duration

	// Retry is where this consumer's retries END: dead-letter capture, then
	// settle, plus — when its RetryConfig names a FloorMonitor — the
	// experimental floor-age circuit breaker. It does NOT schedule
	// redelivery; BackOff above does. When set, [Process] dead-letters an
	// undecodable payload instead of Terming it, and the whole schedule
	// (ladder, AckWait, MaxDeliver, and this Retry's expectations of them) is
	// validated together at Start. Its MaxDeliver must equal
	// EffectiveMaxDeliver().
	//
	// Handlers reach it through the closure they build, and call
	// [Retry.Settle] as their one disposition for a failed delivery. Nil
	// leaves disposition entirely to the handler, as before.
	Retry *Retry

	// FloorMonitor runs the durable's ack-floor health signal: [Start] polls
	// it and [Runner.Stop] joins that poll. Set it to publish the stall as a
	// gauge, or to drive a quarantine rule of your own, without adopting the
	// library's automatic breaker.
	//
	// Leave it nil when Retry already carries the monitor — Start uses that
	// one. Naming two different monitors is a Start error: one durable has one
	// ack floor, and one poll loop should read it.
	FloorMonitor *FloorMonitor

	// BindOnly consumes from an EXISTING durable without creating it or
	// touching its broker configuration: [Start] and [Run] look the durable up
	// by Stream and Durable and attach to it, and never call
	// CreateOrUpdateConsumer. The caller (a provisioning step, a declarative
	// controller, an operator) owns the durable's whole config, including where
	// it starts reading (DeliverPolicy, OptStartSeq, ...), which an
	// already-created durable keeps across restarts. Off by default, so
	// existing callers keep creating/updating their durable exactly as before.
	//
	// The durable's STORED config, not this Config, is what the retry
	// validation reads: its BackOff, AckWait and MaxDeliver are checked with
	// [Schedule] (against the stream's max age too) and against Retry's
	// MaxDeliver. For the same reason the fields that describe a durable to be
	// created — FilterSubject(s), AckWait, MaxDeliver, InactiveThreshold,
	// MaxAckPending, BackOff — must be left unset: they would be silently
	// ignored, so setting one is a config error. KeepInProgress is rejected too,
	// because [Process] sizes its heartbeat from Config.AckWait and has no
	// way to see the stored one.
	//
	// The durable must be a named pull consumer with AckPolicy AckExplicit —
	// what the created path always makes. A push consumer is refused by the
	// nats.go client; an ephemeral, AckNone or AckAll consumer is a permanent
	// Start/Run error, because those policies lack the per-message
	// ack/nak/term and redelivery this package's handlers and [Retry] rely on.
	//
	// A durable that does not exist yet fails Start with an error wrapping
	// [jetstream.ErrConsumerNotFound]; [Run] treats it as retryable — like a
	// missing stream — and binds, with its usual backoff, once the durable
	// appears. A durable deleted under a running loop is recovered the same way.
	// A durable whose stored config fails validation is a permanent error.
	// These checks run at bind and rebind only; see BindValidator, "When it
	// runs".
	BindOnly bool

	// BindValidator, with BindOnly, is the caller's own check of the durable's
	// stored config — a required filter, a delivery limit, anything this package
	// cannot know. It runs on every bind, the first and each rebind [Run] makes
	// after the loop closes or the durable was deleted and re-provisioned,
	// after the built-in checks and before any message is consumed. It gets a
	// deep copy of the stored [jetstream.ConsumerConfig] (slices, map and
	// pointer fields included), so the callback may keep or modify it without
	// affecting this package. A non-nil error stops that bind with nothing
	// delivered to the handler. [Start] returns it. [Run] returns it too,
	// always — a durable that fails the caller's own rules is not expected to
	// fix itself under a retry loop, so even an error wrapping something [Run]
	// would otherwise retry (a timeout, say) is permanent here. Only the broker
	// lookup keeps its retry behavior. Setting it without BindOnly is a config
	// error, since the create path has no stored config to check.
	//
	// # What it validates
	//
	// The config the bind LOOKUP returned, and no more. JetStream pulls by
	// consumer name, not by an identity of one particular durable, so the check
	// cannot be atomic with consumption: a durable deleted and recreated under
	// the same name between the lookup and the first pull is consumed
	// unvalidated, and the same applies at any later moment to a replacement the
	// running loop has not yet noticed. Callers that need strict validation must
	// stop the workers before replacing a durable, or provision a new name for
	// the changed configuration and roll the workers onto it.
	//
	// # When it runs
	//
	// At bind and rebind only — the first bind, and each one [Run] makes after
	// the loop closes. It does not run again while a worker is consuming: an
	// in-place edit of the durable (a consumer update that changes MaxDeliver,
	// BackOff, AckWait or the filter, as a declarative controller applies it)
	// does not close the loop, so it takes effect under a running worker that
	// has not re-validated it. The same holds for the built-in Retry and
	// Schedule checks. Operators must stop bound workers before changing or
	// replacing a durable; detecting drift at runtime is not provided.
	BindValidator func(stored jetstream.ConsumerConfig) error

	// Tracer opens the per-message consumer span; nil uses the global OTel
	// tracer provider.
	Tracer trace.Tracer
	// Logger receives the scaffold's own log lines (decode-term warnings,
	// consume errors); nil uses slog.Default.
	Logger *slog.Logger

	// KeepInProgress runs a natsmsg.KeepInProgress heartbeat while handle
	// executes, for handlers that legitimately outrun AckWait. The extension
	// is capped, so a wedged handler still redelivers — see
	// natsmsg.KeepInProgress. The heartbeat stops when handle returns; a tick
	// racing the handler's own terminal Ack/Nak/Term is a client-side no-op
	// (nats.go marks the message disposed locally) that halts the heartbeat.
	//
	// Setting this forces the prefetch to one message (see MaxMessages): the
	// heartbeat extends only the delivery the handler holds, so anything
	// buffered behind a long handler would exhaust its AckWait unextended.
	KeepInProgress bool

	// MaxMessages caps how many deliveries the consume loop buffers
	// client-side (jetstream.PullMaxMessages); 0 uses the nats.go default
	// (500). AckWait runs from server delivery into that buffer, not from
	// callback dispatch, and callbacks run serially — so a consumer whose
	// handler can approach AckWait should keep this small or queued
	// deliveries expire and redeliver concurrently to other replicas.
	// KeepInProgress forces it to 1; setting both to conflicting values is a
	// Start error.
	MaxMessages int

	// DrainWindow bounds how long an in-flight handler keeps running after
	// the context given to [Start] or [Run] is cancelled, before the handler's
	// own context is cancelled too. Zero means [DefaultDrainWindow]; negative
	// is a Start error. See [Start] for the shutdown sequence it governs.
	//
	// Size it to the handler's longest honest run, under the process's
	// termination budget: the pod's grace period less the connection drain
	// and telemetry flush that follow it. A window the handler never fills
	// costs nothing — shutdown proceeds the moment the handler returns; one it
	// regularly overruns is logged at Warn on expiry, which is the signal to
	// re-size by. A [nuts.ShutdownGroup] joining this consumer needs a join
	// timeout longer than the window (nuts.WithJoinTimeout), or a handler that
	// uses the whole window is reported as a join timeout.
	//
	// A window longer than AckWait buys nothing without KeepInProgress: once
	// AckWait expires the broker redelivers the in-flight message to another
	// replica whatever this one is still doing with it, so the useful window
	// is bounded by the delivery's own lease.
	//
	// Each Runner drains its own handler for its own window. A process with
	// several consumers must Stop them concurrently (a [nuts.ShutdownGroup]
	// does), not one after another, or its shutdown is the SUM of the windows.
	DrainWindow time.Duration
}

// EffectiveDrainWindow is the drain window actually applied: Config.DrainWindow,
// or DefaultDrainWindow when zero.
func (c Config) EffectiveDrainWindow() time.Duration {
	if c.DrainWindow == 0 {
		return DefaultDrainWindow
	}
	return c.DrainWindow
}

// EffectiveAckWait is the AckWait this Config applies to a durable it creates:
// Config.AckWait, or DefaultAckWait when zero. Use it — not the raw field —
// anywhere the real value matters, e.g. wiring a natsmsg.KeepInProgress
// heartbeat by hand (a zero ackWait there is a no-op).
//
// It is a client-side value computed from this Config only. With BindOnly the
// creation fields must be unset, so it always returns DefaultAckWait whatever
// the bound durable stores; it does NOT report the broker's setting.
func (c Config) EffectiveAckWait() time.Duration {
	if c.AckWait == 0 {
		return DefaultAckWait
	}
	return c.AckWait
}

// EffectiveMaxDeliver is the MaxDeliver this Config applies to a durable it
// creates: Config.MaxDeliver, or DefaultMaxDeliver when zero. Use it — not
// the raw field — when building a backoff.Policy for this consumer's
// messages: the two packages read zero differently (here it means "default
// to DefaultMaxDeliver"; on the policy it means unlimited redeliveries, the
// jetstream.ConsumerConfig semantics), so passing a zero Config.MaxDeliver
// through verbatim would make TermOnExhaustion never fire on the broker's
// real final delivery and orphan work-queue messages (COR-762).
//
// It is a client-side value computed from this Config only. With BindOnly the
// creation fields must be unset, so it always returns DefaultMaxDeliver
// whatever the bound durable stores; it does NOT report the broker's setting,
// and must not feed a backoff.Policy there. Give the policy its own MaxDeliver
// and have [Config.BindValidator] require the stored value to equal it (a
// [Retry] does this check for itself at bind).
func (c Config) EffectiveMaxDeliver() int {
	if c.MaxDeliver == 0 {
		return DefaultMaxDeliver
	}
	return c.MaxDeliver
}

// validate rejects the configuration errors no retry can fix; shared by
// [Start] (one-shot) and [Run] (supervised, which must fail fast on these
// rather than retry them forever).
func (c Config) validate(nc *nats.Conn, onMsg func(context.Context, jetstream.Msg)) error {
	if c.KeepInProgress && c.MaxMessages > 1 {
		return fmt.Errorf("jsconsumer(%s): KeepInProgress requires MaxMessages <= 1: the heartbeat extends only the in-flight delivery, so %d buffered messages would exhaust AckWait behind a long handler", c.Name, c.MaxMessages)
	}
	if c.Stream == "" {
		return fmt.Errorf("jsconsumer(%s): Stream is required", c.Name)
	}
	if c.Durable == "" {
		// CreateOrUpdateConsumer accepts an empty durable and silently makes
		// an ephemeral, server-named consumer — losing the stable
		// resume-across-restarts behavior this scaffold promises.
		return fmt.Errorf("jsconsumer(%s): Durable is required", c.Name)
	}
	if onMsg == nil {
		return fmt.Errorf("jsconsumer(%s): onMsg is required", c.Name)
	}
	if c.FilterSubject != "" && len(c.FilterSubjects) != 0 {
		return fmt.Errorf("jsconsumer(%s): set FilterSubject or FilterSubjects, not both", c.Name)
	}
	for i, subject := range c.FilterSubjects {
		if subject == "" {
			return fmt.Errorf("jsconsumer(%s): FilterSubjects[%d] is empty", c.Name, i)
		}
	}
	if c.AckWait < 0 {
		return fmt.Errorf("jsconsumer(%s): AckWait must not be negative", c.Name)
	}
	if c.MaxDeliver < -1 {
		return fmt.Errorf("jsconsumer(%s): MaxDeliver must be -1 (unlimited), 0 (default), or positive", c.Name)
	}
	if c.MaxMessages < 0 {
		return fmt.Errorf("jsconsumer(%s): MaxMessages must not be negative", c.Name)
	}
	if c.MaxAckPending < -1 {
		return fmt.Errorf("jsconsumer(%s): MaxAckPending must be -1 (unlimited), 0 (server or stream ConsumerLimits default), or positive", c.Name)
	}
	if c.InactiveThreshold < 0 {
		return fmt.Errorf("jsconsumer(%s): InactiveThreshold must not be negative", c.Name)
	}
	if c.DrainWindow < 0 {
		return fmt.Errorf("jsconsumer(%s): DrainWindow must not be negative (0 means DefaultDrainWindow)", c.Name)
	}
	if c.FloorMonitor != nil && c.Retry != nil && c.Retry.Monitor() != nil && c.FloorMonitor != c.Retry.Monitor() {
		return fmt.Errorf("jsconsumer(%s): %w", c.Name, errMonitorConflict)
	}
	if c.BindValidator != nil && !c.BindOnly {
		return fmt.Errorf("jsconsumer(%s): BindValidator requires BindOnly: the create path has no stored config to validate", c.Name)
	}
	if c.BindOnly {
		// Nothing below can be judged here: the schedule lives on the durable
		// and is checked once it has been fetched (see bind).
		if err := c.validateBindOnly(); err != nil {
			return err
		}
		if nc == nil {
			return fmt.Errorf("jsconsumer(%s): nil nats conn", c.Name)
		}
		return nil
	}
	if c.Retry != nil && c.Retry.MaxDeliver() != c.EffectiveMaxDeliver() {
		// A policy that disagrees with the broker either never reaches its
		// terminal branch or reaches it early (COR-762) — and with Retry the
		// terminal branch is the DLQ capture, so the disagreement is a lost
		// message rather than a late one.
		return fmt.Errorf("jsconsumer(%s): Retry MaxDeliver is %d but the consumer's is %d: they must match or the dead-letter branch misses the broker's final delivery", c.Name, c.Retry.MaxDeliver(), c.EffectiveMaxDeliver())
	}
	// The whole retry schedule — the server's ladder plus whatever the Retry
	// expects of it — is checked in one place, by the same function fleet CI
	// runs over a rendered Consumer CR and bind-only mode runs
	// against the durable's live config. See [Schedule].
	//
	// Only for a consumer that opted into one of them. A durable that carries
	// neither a Retry nor a ladder has nothing here to be coherent about, and
	// must not acquire a new way to fail at startup because this package grew
	// a validator. It runs AFTER the cross-check above so a genuine
	// MaxDeliver mismatch reports as itself rather than as generic
	// incoherence.
	if c.Retry != nil || len(c.BackOff) > 0 {
		if err := c.schedule().Err(); err != nil {
			return fmt.Errorf("jsconsumer(%s): %w", c.Name, err)
		}
	}
	if nc == nil {
		return fmt.Errorf("jsconsumer(%s): nil nats conn", c.Name)
	}
	return nil
}

// validateBindOnly rejects the settings that describe a durable to create. In
// bind-only mode the broker's config is the only one in force, so a value here
// would be silently ignored, or worse, believed.
func (c Config) validateBindOnly() error {
	var set []string
	add := func(name string, isSet bool) {
		if isSet {
			set = append(set, name)
		}
	}
	add("FilterSubject", c.FilterSubject != "")
	add("FilterSubjects", len(c.FilterSubjects) != 0)
	add("AckWait", c.AckWait != 0)
	add("MaxDeliver", c.MaxDeliver != 0)
	add("InactiveThreshold", c.InactiveThreshold != 0)
	add("MaxAckPending", c.MaxAckPending != 0)
	add("BackOff", len(c.BackOff) != 0)
	if len(set) > 0 {
		return fmt.Errorf("jsconsumer(%s): BindOnly uses the durable's stored config, so %s must be unset", c.Name, strings.Join(set, ", "))
	}
	if c.KeepInProgress {
		return fmt.Errorf("jsconsumer(%s): KeepInProgress is not supported with BindOnly: the heartbeat is sized from Config.AckWait, which BindOnly leaves unset", c.Name)
	}
	return nil
}

// floorMonitor is the single monitor this consumer polls: the one named on
// the Config, or the one its Retry carries. validate has already rejected two
// different ones.
func (c Config) floorMonitor() *FloorMonitor {
	if c.FloorMonitor != nil {
		return c.FloorMonitor
	}
	if c.Retry != nil {
		return c.Retry.Monitor()
	}
	return nil
}

// schedule is this consumer's retry timing as plain values: the server ladder
// it runs, and the client-side expectations its Retry holds about that ladder.
func (c Config) schedule() Schedule {
	return c.scheduleFor(c.BackOff, c.EffectiveMaxDeliver(), c.EffectiveAckWait())
}

// scheduleFor is [Config.schedule] over a given ladder, cap and AckWait: the
// Config's own for a durable this package creates, the stored ones for a
// durable it only binds.
func (c Config) scheduleFor(backOff []time.Duration, maxDeliver int, ackWait time.Duration) Schedule {
	s := Schedule{
		ServerBackOff: backOff,
		MaxDeliver:    max(maxDeliver, 0), // unlimited reads as "no terminal branch"
		AckWait:       ackWait,
	}
	if c.Retry != nil {
		exp := c.Retry.expectations()
		s.CaptureReserve, s.MaxTimeToDeadLetter = exp.CaptureReserve, exp.MaxTimeToDeadLetter
		s.RecoverBy, s.FloorAge = exp.RecoverBy, exp.FloorAge
	}
	return s
}

// checkAgainstStream re-runs the schedule check with the stream's retention
// filled in, which [Config.validate] cannot know: a ladder that outlives
// max_age never reaches its own dead-letter branch, because the stream
// discards the message first. That is silent data loss dressed as a retry
// policy, and it is only visible with both halves in hand.
//
// A stream this cannot read is an error, not a pass. That distinction is the
// whole value of the check: it exists to stop a consumer whose ladder outlives
// retention from starting, so answering "fine" whenever the retention is
// unknown removes the protection in exactly the case where nothing else
// supplies it. Reading the stream and creating the consumer are separate
// JetStream API subjects ($JS.API.STREAM.INFO.> and $JS.API.CONSUMER.>), so a
// credential can be able to do the second and not the first — and then a
// swallowed error means the invalid ladder starts and the source expires the
// message before capture, which is the ENT-1492 loss this check promises to
// prevent.
//
// The legitimate case still rides out, but through the classifier rather than
// through a blanket pass: a stream that does not exist yet — the
// declarative-provisioning race — surfaces as [jetstream.ErrStreamNotFound],
// which [isRetryableStartError] already treats as retryable, so [Run] keeps
// waiting for the stream to appear exactly as before. A denied
// STREAM.INFO publish gets no reply and times out, which is retryable too: the
// consumer never starts, [Run] logs the failure on every attempt, and the safe
// outcome is a consumer that is loudly absent rather than quietly unchecked.
func (c Config) checkAgainstStream(ctx context.Context, js jetstream.JetStream) error {
	if c.Retry == nil && len(c.BackOff) == 0 {
		return nil
	}
	return c.checkScheduleAgainstStream(ctx, js, c.schedule())
}

// checkScheduleAgainstStream is the retention half of [Config.checkAgainstStream]
// for an already-built schedule.
func (c Config) checkScheduleAgainstStream(ctx context.Context, js jetstream.JetStream, sched Schedule) error {
	// js.Stream fetches STREAM.INFO to build the handle, so the config is
	// already in hand — a second Info call would be one more round trip and one
	// more failure mode on the startup path.
	stream, err := js.Stream(ctx, c.Stream)
	if err != nil {
		return fmt.Errorf("jsconsumer(%s): read stream %q to check the ladder against its retention: %w", c.Name, c.Stream, err)
	}
	info := stream.CachedInfo()
	if info == nil {
		return fmt.Errorf("jsconsumer(%s): stream %q returned no config to check the ladder against its retention", c.Name, c.Stream)
	}
	sched.StreamMaxAge = info.Config.MaxAge
	if err := sched.Err(); err != nil {
		return fmt.Errorf("jsconsumer(%s): %w", c.Name, err)
	}
	return nil
}

func (c Config) tracer() trace.Tracer {
	if c.Tracer == nil {
		return otel.Tracer("github.com/entireio/go-nuts/jsconsumer")
	}
	return c.Tracer
}

func (c Config) logger() *slog.Logger {
	if c.Logger == nil {
		return slog.Default()
	}
	return c.Logger
}

// isShutdownConsumeErr reports whether a consume error is the benign result
// of the connection going away during shutdown. [nuts.IsShutdownFetchErr]
// covers the core nats.go sentinels, but the jetstream consume loop surfaces
// its OWN [jetstream.ErrConnectionClosed] — a distinct value that wraps
// neither — so it must be matched separately or a clean rollout drain still
// logs a warning (the COR-923 noise this suppression exists to remove). As
// with the root classifier, it is only "clean" when ctx is already done; a
// mid-run connection loss is a genuine fault worth logging.
func isShutdownConsumeErr(ctx context.Context, err error) bool {
	return nuts.IsShutdownFetchErr(ctx, err) ||
		(ctx.Err() != nil && errors.Is(err, jetstream.ErrConnectionClosed))
}

// Runner is a live consume loop. Stop drains it and is idempotent.
type Runner struct {
	cc jetstream.ConsumeContext
	// handlerCtx is the context every onMsg call receives: the parent's
	// values without its cancellation, cancelled by Stop once the loop has
	// wound down or the drain window has elapsed, whichever comes first.
	handlerCtx     context.Context
	cancelHandlers context.CancelFunc
	drainWindow    time.Duration
	logger         *slog.Logger
	name           string
	// inFlight is set for the duration of an onMsg call, so the drain-window
	// expiry is logged only when there was a handler to cancel.
	inFlight atomic.Bool
	// closed is cc.Closed(), captured while the subscription is live (the
	// same channel is returned on every call, so capturing once avoids any
	// post-Stop race) — it closes when the consume loop has fully wound
	// down, including an in-flight handler.
	closed <-chan struct{}
	// watcherDone closes when Start's context-cancellation watcher exits. It is
	// intentionally internal: callers synchronize on Stop, while tests pin that
	// an explicit Stop does not retain a goroutine until the parent context ends.
	watcherDone <-chan struct{}
	// pollDone closes when the Config.Retry ack-floor poll exits; nil when no
	// breaker is armed. Stop joins it, so the connection the poll reads
	// through is safe to drain the moment Stop returns.
	pollDone <-chan struct{}
	stop     sync.Once
}

// Stop drains the consume loop and blocks until it has fully wound down, so a
// caller may tear down what handlers use (stores, publishers, the NATS
// connection) the moment it returns: the stop-pulling → drain → cancel → join
// → drain-connection ordering (COR-923, COR-2224). In order:
//
//  1. no further deliveries are dispatched (buffered ones are dropped
//     client-side and redeliver on AckWait to a surviving replica);
//  2. an in-flight handler keeps running on its still-live context for up to
//     Config.DrainWindow;
//  3. if it is still running when the window elapses, its context is
//     cancelled and the expiry logged at Warn;
//  4. Stop then waits for the handler to return — a handler that ignores its
//     context is waited on indefinitely, as before — and cancels the handler
//     context regardless, releasing anything forked on it.
//
// Safe on a nil or never-Started Runner, idempotent, and safe for concurrent
// use — an explicit Stop can race the context-cancel stop armed by Start, and
// every caller returns once the loop is down. Must not be called from inside
// the handler; it would deadlock waiting on itself.
func (r *Runner) Stop() {
	if r == nil || r.cc == nil {
		return
	}
	r.stop.Do(func() {
		r.cc.Stop()
		if windowElapsed(r.closed, r.drainWindow) {
			// Only a handler can hold the loop open past the window on a
			// healthy connection; the other way (a connection drained
			// underneath us, against the documented ordering) has nothing to
			// cancel and is not this log line's story. Logged on the handler
			// context while it is still live, so the line carries whatever
			// the parent put on it.
			if r.inFlight.Load() {
				r.logger.WarnContext(r.handlerCtx, r.name+": drain window elapsed; cancelling in-flight handler",
					slog.Duration("drain_window", r.drainWindow))
			}
			r.cancelHandlers()
		}
		<-r.closed
		r.cancelHandlers()
	})
	<-r.closed
	if r.pollDone != nil {
		<-r.pollDone
	}
}

// windowElapsed waits for done or the window and reports whether the window
// won. When both are ready together it prefers done: a handler that returned
// inside the window must not be cancelled or reported for it.
func windowElapsed(done <-chan struct{}, window time.Duration) bool {
	timer := time.NewTimer(window)
	defer timer.Stop()
	select {
	case <-done:
		return false
	case <-timer.C:
		select {
		case <-done:
			return false
		default:
			return true
		}
	}
}

// bind attaches to the existing durable and validates the retry schedule
// against what the broker actually stores for it. It creates and updates
// nothing.
func (c Config) bind(ctx context.Context, js jetstream.JetStream) (jetstream.Consumer, error) {
	cons, err := js.Consumer(ctx, c.Stream, c.Durable)
	if err != nil {
		return nil, fmt.Errorf("jsconsumer(%s): bind consumer %s/%s: %w", c.Name, c.Stream, c.Durable, err)
	}
	info := cons.CachedInfo()
	if info == nil {
		return nil, fmt.Errorf("jsconsumer(%s): consumer %s/%s returned no config to validate", c.Name, c.Stream, c.Durable)
	}
	stored := info.Config
	// Retry, redelivery and per-message disposition only mean something on a
	// named durable with explicit acks. js.Consumer also finds ephemerals (by
	// their server-assigned name), which die with their subscription, and
	// AckNone/AckAll have no per-message Nak/Term/redelivery. Push consumers
	// are refused by the client itself.
	if stored.Durable == "" {
		return nil, fmt.Errorf("jsconsumer(%s): consumer %s/%s is not a durable (ephemeral consumers are not resumable): BindOnly requires a named durable", c.Name, c.Stream, c.Durable)
	}
	if stored.AckPolicy != jetstream.AckExplicitPolicy {
		return nil, fmt.Errorf("jsconsumer(%s): durable %s/%s has AckPolicy %s: BindOnly requires AckExplicit, since AckNone and AckAll have no per-message ack, nak or redelivery", c.Name, c.Stream, c.Durable, stored.AckPolicy)
	}
	// Same two checks validate runs for a created durable, over the stored
	// values: the cross-check first so a MaxDeliver mismatch reports as itself.
	if c.Retry != nil && c.Retry.MaxDeliver() != stored.MaxDeliver {
		return nil, fmt.Errorf("jsconsumer(%s): Retry MaxDeliver is %d but the bound durable %s/%s has %d: they must match or the dead-letter branch misses the broker's final delivery", c.Name, c.Retry.MaxDeliver(), c.Stream, c.Durable, stored.MaxDeliver)
	}
	if c.Retry != nil || len(stored.BackOff) > 0 {
		sched := c.scheduleFor(stored.BackOff, stored.MaxDeliver, stored.AckWait)
		if err := sched.Err(); err != nil {
			return nil, fmt.Errorf("jsconsumer(%s): bound durable %s/%s: %w", c.Name, c.Stream, c.Durable, err)
		}
		if err := c.checkScheduleAgainstStream(ctx, js, sched); err != nil {
			return nil, err
		}
	}
	if c.BindValidator != nil {
		if err := c.BindValidator(cloneConsumerConfig(stored)); err != nil {
			return nil, &bindValidationError{fmt.Errorf("jsconsumer(%s): bound durable %s/%s rejected by BindValidator: %w", c.Name, c.Stream, c.Durable, err)}
		}
	}
	return cons, nil
}

// bindValidationError marks a [Config.BindValidator] rejection so
// [isRetryableStartError] can refuse it whatever the callback wrapped.
type bindValidationError struct{ error }

func (e *bindValidationError) Unwrap() error { return e.error }

// cloneConsumerConfig copies every reference field of c, so a caller holding
// the result shares no memory with the consumer info the client cached.
func cloneConsumerConfig(c jetstream.ConsumerConfig) jetstream.ConsumerConfig {
	c.BackOff = slices.Clone(c.BackOff)
	c.FilterSubjects = slices.Clone(c.FilterSubjects)
	c.PriorityGroups = slices.Clone(c.PriorityGroups)
	c.Metadata = maps.Clone(c.Metadata)
	if c.OptStartTime != nil {
		t := *c.OptStartTime
		c.OptStartTime = &t
	}
	if c.PauseUntil != nil {
		t := *c.PauseUntil
		c.PauseUntil = &t
	}
	return c
}

// createConsumer is the original path: check the ladder against the stream,
// then create or update the durable from the Config.
func (c Config) createConsumer(ctx context.Context, js jetstream.JetStream) (jetstream.Consumer, error) {
	if err := c.checkAgainstStream(ctx, js); err != nil {
		return nil, err
	}
	cons, err := js.CreateOrUpdateConsumer(ctx, c.Stream, jetstream.ConsumerConfig{
		Durable:           c.Durable,
		AckPolicy:         jetstream.AckExplicitPolicy,
		AckWait:           c.EffectiveAckWait(),
		MaxDeliver:        c.EffectiveMaxDeliver(),
		FilterSubject:     c.FilterSubject,
		FilterSubjects:    c.FilterSubjects,
		InactiveThreshold: c.InactiveThreshold,
		MaxAckPending:     c.MaxAckPending,
		// Always sent, so an update carries it — and so a nil CLEARS whatever
		// ladder the durable had, leaving AckWait as the schedule. That is
		// why a declaratively-managed ladder cannot simply be omitted here:
		// see Config.BackOff.
		BackOff: c.BackOff,
	})
	if err != nil {
		return nil, fmt.Errorf("jsconsumer(%s): create consumer %s/%s: %w", c.Name, c.Stream, c.Durable, err)
	}
	return cons, nil
}

// Start creates/updates the durable consumer on nc and begins delivering
// messages to onMsg, returning a Runner that drains and Stops when ctx is
// cancelled. The stream must already exist (provisioned declaratively);
// callers whose cells opt in per-stream gate Start behind that opt-in so a
// cell without the stream doesn't error at CreateOrUpdateConsumer.
//
// With Config.BindOnly it instead binds to a durable that must already exist
// and leaves its configuration untouched; everything after that — delivery,
// handler context, shutdown — is identical.
//
// # The handler context
//
// onMsg receives a context derived from ctx by [context.WithoutCancel] — the
// same values (trace baggage, loggers), none of the cancellation. Cancelling
// ctx stops the pull loop; it does not fail the handler. The handler's context
// is cancelled only when the loop has wound down or Config.DrainWindow has
// elapsed with the handler still running, in that order of preference (see
// [Runner.Stop]). Before this (COR-2224) every consumer closed over the
// process signal context, so a SIGTERM failed every in-flight handler with
// context.Canceled in the same instant, and "waiting for the in-flight
// handler" meant waiting for that fast failure; on a final delivery the
// failure then read as poison and the message was Termed or dead-lettered.
//
// Two obligations follow for the handler. It must USE the context it is
// given — a callback of the shape func(_ context.Context, m) { handle(ctx, m) }
// with the captured process context compiles and keeps the old
// cancel-everything behaviour exactly; migrate by replacing that captured
// context with the one passed in. And it must HONOUR it, since it is what
// bounds shutdown once the window is spent. Pass it (or a context derived
// from it) to the disposition too: [backoff.IsInterrupted] is how NakOrTerm
// and [Retry.Settle] tell a drain from a failed attempt.
//
// The whole shutdown sequence for a process built on this package is
// therefore: cancel the consumers' context → each loop stops pulling → in-flight
// handlers finish inside their drain window → handler contexts are cancelled →
// Stop/Run return → [nuts.Drain] the connections. [nuts.ShutdownGroup] runs
// exactly that, provided its join timeout exceeds the longest drain window.
//
// Consume errors are logged at Warn, except a drain/close during shutdown —
// both the core nats.go sentinels ([nuts.IsShutdownFetchErr]) and jetstream's
// own connection-closed error — which is a clean exit rather than a fault.
func Start(ctx context.Context, nc *nats.Conn, cfg Config, onMsg func(context.Context, jetstream.Msg)) (*Runner, error) {
	if err := cfg.validate(nc, onMsg); err != nil {
		return nil, err
	}
	js, err := jetstream.New(nc)
	if err != nil {
		return nil, fmt.Errorf("jsconsumer(%s): jetstream.New: %w", cfg.Name, err)
	}
	var cons jetstream.Consumer
	if cfg.BindOnly {
		cons, err = cfg.bind(ctx, js)
		if err != nil {
			return nil, err
		}
	} else {
		cons, err = cfg.createConsumer(ctx, js)
		if err != nil {
			return nil, err
		}
	}
	consumeOpts := []jetstream.PullConsumeOpt{jetstream.ConsumeErrHandler(func(_ jetstream.ConsumeContext, cerr error) {
		if isShutdownConsumeErr(ctx, cerr) {
			return
		}
		cfg.logger().WarnContext(ctx, cfg.Name+": consume error", slog.Any("error", cerr))
	})}
	switch {
	case cfg.KeepInProgress:
		consumeOpts = append(consumeOpts, jetstream.PullMaxMessages(1))
	case cfg.MaxMessages > 0:
		consumeOpts = append(consumeOpts, jetstream.PullMaxMessages(cfg.MaxMessages))
	}
	// Detached from ctx's cancellation, not from its values; cancelled by
	// Stop (window expiry or wind-down), never by the parent directly.
	handlerCtx, cancelHandlers := context.WithCancel(context.WithoutCancel(ctx))
	r := &Runner{
		handlerCtx:     handlerCtx,
		cancelHandlers: cancelHandlers,
		drainWindow:    cfg.EffectiveDrainWindow(),
		logger:         cfg.logger(),
		name:           cfg.Name,
	}
	cc, err := cons.Consume(func(m jetstream.Msg) {
		r.inFlight.Store(true)
		defer r.inFlight.Store(false)
		onMsg(handlerCtx, m)
	}, consumeOpts...)
	if err != nil {
		cancelHandlers()
		return nil, fmt.Errorf("jsconsumer(%s): consume %s: %w", cfg.Name, cfg.Stream, err)
	}
	watcherDone := make(chan struct{})
	r.cc, r.closed, r.watcherDone = cc, cc.Closed(), watcherDone
	if cfg.Retry != nil {
		cfg.Retry.attach(cfg.Name, cfg.logger())
	}
	if mon := cfg.floorMonitor(); mon != nil {
		mon.attach(cons, cfg.Name, cfg.logger())
		pollDone := make(chan struct{})
		r.pollDone = pollDone
		go func() {
			defer close(pollDone)
			// On the handler context, not ctx: the floor reading has to stay
			// fresh for a Settle inside the drain window, and the poll already
			// stops on r.closed, so nothing outlives the loop.
			mon.pollFloor(handlerCtx, r.closed)
		}()
	}
	go func() {
		defer close(watcherDone)
		select {
		case <-ctx.Done():
		case <-r.closed:
			// The loop closed on its own (consumer deleted on the server,
			// subscription invalidated). Nothing is in flight, but the
			// detached handler context is still live, and the parent's
			// cancellation can no longer reach it — Stop releases it, and
			// returns at once here because the loop is already down.
		}
		r.Stop()
	}()
	return r, nil
}

// isRetryableStartError classifies the narrow set of failures that can become
// healthy without changing Config or replacing nc. Everything else returns to
// the owner so a bad deployment cannot stay alive indefinitely with no
// consumer. Unknown server-side 5xx responses are retried, except known
// permanent JetStream configuration/account errors whose API happens to use a
// 5xx status.
func isRetryableStartError(err error) bool {
	var bve *bindValidationError
	if errors.As(err, &bve) {
		return false
	}
	if errors.Is(err, jetstream.ErrStreamNotFound) ||
		errors.Is(err, jetstream.ErrConsumerNotFound) ||
		errors.Is(err, nats.ErrNoResponders) ||
		errors.Is(err, nats.ErrTimeout) ||
		errors.Is(err, nats.ErrDisconnected) {
		return true
	}

	var jsErr jetstream.JetStreamError
	if !errors.As(err, &jsErr) || jsErr.APIError() == nil {
		return false
	}
	apiErr := jsErr.APIError()
	switch apiErr.ErrorCode { //nolint:exhaustive // unrecognized 5xx codes are deliberately retryable; all other unknown codes fail closed
	case jetstream.JSErrCodeBadRequest,
		jetstream.JSErrCodeConsumerCreate,
		jetstream.JSErrCodeConsumerNameExists,
		jetstream.JSErrCodeMaximumConsumersLimit,
		jetstream.JSErrCodeJetStreamNotEnabledForAccount,
		jetstream.JSErrCodeJetStreamNotEnabled,
		jetstream.JSErrCodeConsumerAlreadyExists,
		jetstream.JSErrCodeDuplicateFilterSubjects,
		jetstream.JSErrCodeOverlappingFilterSubjects,
		jetstream.JSErrCodeConsumerEmptyFilter,
		jetstream.JSErrCodeConsumerExists:
		return false
	default:
		return apiErr.Code >= 500
	}
}

// Retry envelope for [Run]'s supervision: exponential from runRetryInitial
// doubling to runRetryMax, reset once a consume loop survives longer than the
// max. Package vars (not consts) so tests can compress the schedule.
var (
	runRetryInitial = time.Second
	runRetryMax     = 30 * time.Second
)

// Run supervises the consume loop [Start] builds. Where Start is one-shot —
// an error at consumer creation is returned, and a consume loop that closes
// underneath the caller (consumer deleted on the server, subscription
// invalidated) stays closed — Run retries both with exponential backoff
// (runRetryInitial doubling to runRetryMax, reset after a loop that outlives
// the max). In particular a stream that is not provisioned yet at boot — the
// declarative-provisioning race — is a retry, not a crash.
//
// Run blocks until ctx is cancelled, then drains the live loop — an in-flight
// handler finishes inside Config.DrainWindow before its context is cancelled,
// see [Runner.Stop] — and returns only once it has, so it composes with the
// cancel → drain → join → drain-connection shutdown ordering as the body of a
// supervised goroutine:
//
//	g.Go(func(ctx context.Context) {
//		if err := jsconsumer.Run(ctx, nc, cfg, onMsg); err != nil {
//			log.Error("consumer config rejected", "error", err)
//		}
//	})
//
// Local configuration errors and permanent server responses (invalid consumer
// configuration, authorization/account setup) can never succeed on retry and
// are returned immediately. A missing declarative stream, temporary transport
// failure, or unknown server-side 5xx response remains supervised. A nil return
// means a clean, ctx-driven exit.
func Run(ctx context.Context, nc *nats.Conn, cfg Config, onMsg func(context.Context, jetstream.Msg)) error {
	if err := cfg.validate(nc, onMsg); err != nil {
		return err
	}
	delay := runRetryInitial
	for {
		// Each attempt gets a child context so the cancel-watcher goroutine
		// Start arms is released when the attempt dies, instead of one
		// accumulating per recreate for the life of the process.
		attemptCtx, cancelAttempt := context.WithCancel(ctx)
		r, err := Start(attemptCtx, nc, cfg, onMsg)
		if err != nil {
			cancelAttempt()
			if ctx.Err() != nil {
				return nil //nolint:nilerr // a Start error during shutdown is a clean, ctx-driven exit, not a fault to report
			}
			if !isRetryableStartError(err) {
				return err
			}
			cfg.logger().WarnContext(ctx, cfg.Name+": start consumer failed; retrying",
				slog.Any("error", err), slog.Duration("retry_in", delay))
		} else {
			started := time.Now()
			select {
			case <-ctx.Done():
				r.Stop()
				cancelAttempt()
				return nil
			case <-r.closed:
				// Join before recreating, not just cancel: the attempt's
				// ack-floor poll may still be in an in-flight consumer-info
				// request against the OLD consumer, and the next Start attaches
				// the same monitor to a new one. Without the join that reply
				// can land after the reattach and overwrite fresh state with
				// stale. Stop is cheap here — the loop has already closed.
				r.Stop()
				cancelAttempt()
				if ctx.Err() != nil {
					return nil //nolint:nilerr // the loop closing during shutdown is the expected wind-down, not a fault
				}
				// A loop that ran long enough to be called healthy earns a
				// fresh envelope; a flapping one keeps escalating.
				if time.Since(started) >= runRetryMax {
					delay = runRetryInitial
				}
				cfg.logger().WarnContext(ctx, cfg.Name+": consume loop closed; recreating",
					slog.Duration("retry_in", delay))
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(delay):
		}
		delay = min(delay*2, runRetryMax)
	}
}

// Process runs the per-message prologue shared by every consumer: open the
// consumer span (re-parented to the producer across the NATS hop), decode the
// payload, and on a decode error record it, log "<Name>: decode <Stream>;
// term", invoke onUndecodable (so the caller bumps its own drop metric with
// its own attributes), and Term the message — a poison payload won't decode on
// redelivery. On success it invokes handle with the span-enriched context, the
// live span (for RecordError/SetStatus on the business error paths), the
// message, and the decoded event; with Config.KeepInProgress set, an AckWait
// heartbeat runs for the duration of handle.
//
// Callers wire Process as the func they pass to Start AND the entry point
// their tests drive, so the decode-or-term path is exercised the same way in
// production and tests.
func Process[E any](
	ctx context.Context,
	msg jetstream.Msg,
	cfg Config,
	decode func([]byte) (E, error),
	handle func(ctx context.Context, span trace.Span, msg jetstream.Msg, ev E),
	onUndecodable func(ctx context.Context),
) {
	ctx, span := natsmsg.StartConsumerSpan(ctx, cfg.tracer(), msg, cfg.SpanName)
	defer span.End()

	ev, err := decode(msg.Data())
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "decode")
		disposition := "term"
		if cfg.Retry != nil {
			disposition = "dead-letter"
		}
		cfg.logger().WarnContext(ctx, cfg.Name+": decode "+cfg.Stream+"; "+disposition,
			slog.Any("error", err), slog.String("subject", msg.Subject()))
		if onUndecodable != nil {
			onUndecodable(ctx)
		}
		if cfg.Retry != nil {
			// Same terminal effect as the Term below, but the payload
			// survives: a bare Term settles the message perfectly well, it
			// just leaves no trace of what was discarded — the last
			// drop-without-a-record surface in this scaffold, and a Retry is
			// exactly the capture path that closes it.
			if _, dlErr := cfg.Retry.DeadLetter(ctx, msg, "undecodable: "+err.Error()); dlErr != nil {
				cfg.logger().WarnContext(ctx, cfg.Name+": dead-letter undecodable failed", slog.Any("error", dlErr))
			}
			return
		}
		if termErr := msg.Term(); termErr != nil {
			cfg.logger().WarnContext(ctx, cfg.Name+": term failed", slog.Any("error", termErr))
		}
		return
	}
	if cfg.KeepInProgress {
		stop := natsmsg.KeepInProgress(msg.InProgress, cfg.EffectiveAckWait())
		defer stop()
	}
	handle(ctx, span, msg, ev)
}

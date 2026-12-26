// Token bucket of relay/src/ApRelay/Bucket.hs. Spec and proof.
// Hand written model. The Haskell code uses floating point seconds;
// here amounts are milli-bytes (bytes times 1000) and times are ms.
// Not modelled: the second charge of a small packet to the main bucket.
// One step: a packet of sizeBytes arrives at time nowMs.
// The step returns the new bucket and a delay in ms.
// The producer lane sleeps that long before it sends.
// Debt is kept in full: tokens may go far below zero when packets
// arrive back to back. No debt is forgiven. The delay of each step
// is big enough to cover the missing tokens at the given rate.
// Over a whole trace, the total admitted size is at most the burst
// plus the rate times the span up to the last delivery time.
//
// Status: verified with Dafny 4.11.0 (dafny verify, 0 errors).

datatype Bucket = Bucket(
  rate: nat,          // counted bytes per second, must be > 0
  burst: nat,         // max tokens, in bytes
  tokensMilli: int,   // current tokens in milli-bytes, may go negative
  lastMs: nat         // time of the last step, in ms
)

predicate Valid(b: Bucket) {
  b.rate > 0
}

// Tokens after refill, capped at burst.
function RefillTokens(b: Bucket, nowMs: nat): int
  requires nowMs >= b.lastMs
{
  var grown := b.tokensMilli + b.rate * (nowMs - b.lastMs);
  if grown > b.burst * 1000 then b.burst * 1000 else grown
}

// Smallest delay that covers deficitMilli at rate bytes per second.
function CeilDiv(deficitMilli: nat, rate: nat): nat
  requires rate > 0
{
  (deficitMilli + rate - 1) / rate
}

lemma CeilDivCovers(deficitMilli: nat, rate: nat)
  requires rate > 0
  ensures deficitMilli <= rate * CeilDiv(deficitMilli, rate)
{
  var num := deficitMilli + rate - 1;
  assert num % rate < rate;
  assert num == rate * (num / rate) + num % rate;
}

function Step(b: Bucket, sizeBytes: nat, nowMs: nat): (Bucket, nat)
  requires Valid(b)
  requires nowMs >= b.lastMs
  ensures Valid(Step(b, sizeBytes, nowMs).0)
  ensures Step(b, sizeBytes, nowMs).0.rate == b.rate
  ensures Step(b, sizeBytes, nowMs).0.burst == b.burst
  ensures Step(b, sizeBytes, nowMs).0.lastMs == nowMs
  ensures Step(b, sizeBytes, nowMs).0.tokensMilli <= b.burst * 1000
  ensures RefillTokens(b, nowMs) >= sizeBytes * 1000 ==> Step(b, sizeBytes, nowMs).1 == 0
  ensures RefillTokens(b, nowMs) + b.rate * Step(b, sizeBytes, nowMs).1 >= sizeBytes * 1000
{
  var filled := RefillTokens(b, nowMs);
  var needMilli := sizeBytes * 1000;
  if filled >= needMilli then
    (Bucket(b.rate, b.burst, filled - needMilli, nowMs), 0)
  else
    var deficitNat: nat := needMilli - filled;
    CeilDivCovers(deficitNat, b.rate);
    var delay := CeilDiv(deficitNat, b.rate);
    (Bucket(b.rate, b.burst, filled - needMilli, nowMs), delay)
}

// One step, as two facts for the trace proof, in product form so the
// trace combine is plain addition:
// tokens plus size plus rate times start is at most the old tokens
// plus rate times now; and after waiting the delay the tokens are
// never below zero.
lemma StepFacts(b: Bucket, sizeBytes: nat, nowMs: nat)
  requires Valid(b)
  requires nowMs >= b.lastMs
  ensures
    var (b2, delay) := Step(b, sizeBytes, nowMs);
    b2.tokensMilli + sizeBytes * 1000 + b.rate * b.lastMs <= b.tokensMilli + b.rate * nowMs
    && b2.tokensMilli + b.rate * delay >= 0
{
  var (b2, delay) := Step(b, sizeBytes, nowMs);
  var filled := RefillTokens(b, nowMs);
  assert b2.tokensMilli == filled - sizeBytes * 1000;
  assert filled <= b.tokensMilli + b.rate * (nowMs - b.lastMs);
  assert nowMs - b.lastMs + b.lastMs == nowMs;
  assert b.rate * (nowMs - b.lastMs) + b.rate * b.lastMs == b.rate * nowMs;
}

// A trace of packets. Times never go back.
datatype Event = Event(size: nat, nowMs: nat)

predicate TimesOK(fromMs: nat, events: seq<Event>)
  decreases |events|
{
  if |events| == 0 then true
  else
    events[0].nowMs >= fromMs && TimesOK(events[0].nowMs, events[1..])
}

function LastNow(fromMs: nat, events: seq<Event>): nat
  decreases |events|
{
  if |events| == 0 then fromMs else LastNow(events[0].nowMs, events[1..])
}

lemma LastNowLowerBound(fromMs: nat, events: seq<Event>)
  requires TimesOK(fromMs, events)
  decreases |events|
  ensures LastNow(fromMs, events) >= fromMs
{
  if |events| > 0 {
    LastNowLowerBound(events[0].nowMs, events[1..]);
  }
}

// Run a whole trace. Returns the final bucket, the total size in
// milli-bytes, and the delay of the last step (0 for an empty trace).
function Run(b: Bucket, events: seq<Event>): (Bucket, nat, nat)
  requires Valid(b)
  requires TimesOK(b.lastMs, events)
  decreases |events|
{
  if |events| == 0 then
    (b, 0, 0)
  else
    var ev := events[0];
    var (b1, d) := Step(b, ev.size, ev.nowMs);
    var rest := events[1..];
    var (bN, restSum, restDelay) := Run(b1, rest);
    var lastDelay := if |rest| == 0 then d else restDelay;
    (bN, ev.size * 1000 + restSum, lastDelay)
}

// Sum bound over a trace, relative to the starting bucket:
// final tokens plus total size plus rate times start time is at
// most the starting tokens plus rate times the last event time.
lemma RunSumBound(b: Bucket, events: seq<Event>)
  requires Valid(b)
  requires TimesOK(b.lastMs, events)
  decreases |events|
  ensures
    var (bN, sumMilli, _) := Run(b, events);
    bN.tokensMilli + sumMilli + b.rate * b.lastMs <= b.tokensMilli + b.rate * LastNow(b.lastMs, events)
{
  if |events| > 0 {
    var ev := events[0];
    var (b1, d) := Step(b, ev.size, ev.nowMs);
    var rest := events[1..];
    StepFacts(b, ev.size, ev.nowMs);
    assert b1.tokensMilli + ev.size * 1000 + b.rate * b.lastMs <= b.tokensMilli + b.rate * ev.nowMs;
    assert b1.rate == b.rate && b1.burst == b.burst && b1.lastMs == ev.nowMs;
    assert TimesOK(b1.lastMs, rest);
    RunSumBound(b1, rest);
    var (bN, sumMilli, lastDelay) := Run(b, events);
    var (bN1, restSum, restDelay) := Run(b1, rest);
    assert bN == bN1;
    assert sumMilli == ev.size * 1000 + restSum;
    assert LastNow(b.lastMs, events) == LastNow(b1.lastMs, rest);
  }
}

// After the last step, waiting its delay is enough to pay the debt:
// final tokens plus rate times the last delay is never below zero.
lemma RunDelaySign(b: Bucket, events: seq<Event>)
  requires Valid(b)
  requires TimesOK(b.lastMs, events)
  decreases |events|
  ensures
    var (bN, _, lastDelay) := Run(b, events);
    |events| == 0 || bN.tokensMilli + b.rate * lastDelay >= 0
{
  if |events| > 0 {
    var ev := events[0];
    var (b1, d) := Step(b, ev.size, ev.nowMs);
    var rest := events[1..];
    StepFacts(b, ev.size, ev.nowMs);
    assert b1.tokensMilli + b.rate * d >= 0;
    assert b1.rate == b.rate && b1.lastMs == ev.nowMs;
    assert TimesOK(b1.lastMs, rest);
    var (bN, sumMilli, lastDelay) := Run(b, events);
    var (bN1, restSum, restDelay) := Run(b1, rest);
    assert bN == bN1;
    if |rest| == 0 {
      assert lastDelay == d;
    } else {
      RunDelaySign(b1, rest);
      assert lastDelay == restDelay;
    }
  }
}

// Plain integer arithmetic for TraceBound, kept apart so the
// solver does not unfold Run while it multiplies.
lemma Combine(tokN: int, sum: int, rate: int, start: int, end: int, delay: int, tok0: int, cap: int)
  requires tokN + sum + rate * start <= tok0 + rate * end
  requires tokN + rate * delay >= 0
  requires tok0 <= cap
  ensures sum <= cap + rate * (end + delay - start)
{
  assert rate * (end + delay - start) == rate * end + rate * delay - rate * start;
}

// The trace bound. In plain words: the total admitted size is at
// most the burst plus the rate times the span from the start to
// the delivery time of the last packet. The bucket can never let
// more through than that.
lemma TraceBound(b: Bucket, events: seq<Event>)
  requires Valid(b)
  requires b.tokensMilli <= b.burst * 1000
  requires TimesOK(b.lastMs, events)
  requires |events| > 0
  ensures
    var (_, sumMilli, lastDelay) := Run(b, events);
    sumMilli <= b.burst * 1000 + b.rate * (LastNow(b.lastMs, events) + lastDelay - b.lastMs)
{
  RunSumBound(b, events);
  RunDelaySign(b, events);
  var (bN, sumMilli, lastDelay) := Run(b, events);
  Combine(bN.tokensMilli, sumMilli, b.rate, b.lastMs, LastNow(b.lastMs, events), lastDelay,
    b.tokensMilli, b.burst * 1000);
}

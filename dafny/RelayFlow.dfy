// Model of relay/src/ApRelay/Producer.hs and Consumer.hs (hand written).

datatype Proto = Icmp | Udp | Tcp | Other
datatype Pkt = Pkt(proto: Proto, size: nat, time: nat)

predicate IsPrio(p: Pkt) {
  p.proto == Icmp || p.size <= 200
}

datatype Queues = Queues(prio: seq<Pkt>, bulk: seq<Pkt>)

const PrioCap: nat := 128

predicate Bounded(q: Queues, bulkCap: nat) {
  |q.prio| <= PrioCap && |q.bulk| <= bulkCap
}

// readerStep: put the packet in one queue, or drop it when that queue is full.
function Offer(q: Queues, bulkCap: nat, p: Pkt): (Queues, bool) {
  if IsPrio(p) then
    if |q.prio| >= PrioCap then (q, false) else (Queues(q.prio + [p], q.bulk), true)
  else
    if |q.bulk| >= bulkCap then (q, false) else (Queues(q.prio, q.bulk + [p]), true)
}

// nextPrio and nextBulk: two lanes run side by side, one per queue.
function NextPrio(q: Queues): (Pkt, Queues)
  requires q.prio != []
{
  (q.prio[0], Queues(q.prio[1..], q.bulk))
}

function NextBulk(q: Queues): (Pkt, Queues)
  requires q.bulk != []
{
  (q.bulk[0], Queues(q.prio, q.bulk[1..]))
}

lemma QueuesStayBounded(q: Queues, bulkCap: nat, p: Pkt)
  requires Bounded(q, bulkCap)
  ensures Bounded(Offer(q, bulkCap, p).0, bulkCap)
{
}

lemma DropChangesNothing(q: Queues, bulkCap: nat, p: Pkt)
  ensures !Offer(q, bulkCap, p).1 ==> Offer(q, bulkCap, p).0 == q
  ensures Offer(q, bulkCap, p).1 ==>
    multiset(Offer(q, bulkCap, p).0.prio) + multiset(Offer(q, bulkCap, p).0.bulk)
    == multiset(q.prio) + multiset(q.bulk) + multiset{p}
{
}

// MAIN: a lane takes only from its own queue, so bulk never blocks a ping.
lemma LanesAreSeparate(q: Queues)
  ensures q.prio != [] ==> NextPrio(q).1.bulk == q.bulk
  ensures q.bulk != [] ==> NextBulk(q).1.prio == q.prio
{
}

// Consumer: ping packets first, the rest after, each group in old order.
function Pings(ps: seq<Pkt>): seq<Pkt> {
  if ps == [] then []
  else (if ps[0].proto == Icmp then [ps[0]] else []) + Pings(ps[1..])
}

function Rest(ps: seq<Pkt>): seq<Pkt> {
  if ps == [] then []
  else (if ps[0].proto != Icmp then [ps[0]] else []) + Rest(ps[1..])
}

const MaxAge: nat := 1000

predicate Fresh(now: nat, p: Pkt) {
  now <= p.time + MaxAge
}

// handleBatch: clock(i) is the time when packet i is looked at.
function Write(ps: seq<Pkt>, clock: nat -> nat, i: nat): seq<(Pkt, nat)>
  decreases |ps|
{
  if ps == [] then []
  else (if Fresh(clock(i), ps[0]) then [(ps[0], clock(i))] else []) + Write(ps[1..], clock, i + 1)
}

function HandleBatch(ps: seq<Pkt>, clock: nat -> nat): seq<(Pkt, nat)> {
  Write(Pings(ps) + Rest(ps), clock, 0)
}

lemma NothingLost(ps: seq<Pkt>)
  ensures multiset(Pings(ps) + Rest(ps)) == multiset(ps)
{
  if ps != [] {
    NothingLost(ps[1..]);
    assert ps == [ps[0]] + ps[1..];
  }
}

lemma WriteOnlyFresh(ps: seq<Pkt>, clock: nat -> nat, i: nat)
  ensures forall w :: w in Write(ps, clock, i) ==> w.0 in ps && Fresh(w.1, w.0)
  decreases |ps|
{
  if ps != [] {
    WriteOnlyFresh(ps[1..], clock, i + 1);
  }
}

// MAIN: nothing older than one second at the age check is written, and nothing
// is invented. The write itself may wait a little after the check.
lemma OnlyFreshOut(ps: seq<Pkt>, clock: nat -> nat)
  ensures forall w :: w in HandleBatch(ps, clock) ==> w.0 in ps && Fresh(w.1, w.0)
{
  var order := Pings(ps) + Rest(ps);
  WriteOnlyFresh(order, clock, 0);
  NothingLost(ps);
  forall w | w in HandleBatch(ps, clock)
    ensures w.0 in ps
  {
    assert w.0 in multiset(order);
  }
}

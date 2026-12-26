// Model of relay/src/ApRelay/Guard.hs and the loop in Consumer.hs
// (hand written, kept in step by reading). One topic, one partition.
// Not modelled: a crash after a write and before the mark is saved.

datatype Rec = Rec(offset: nat, time: nat)
datatype Mark = None | Mark(offset: nat, time: nat)

predicate IsNew(m: Mark, r: Rec) {
  m.None? || !(r.offset <= m.offset && r.time <= m.time)
}

function Max(a: nat, b: nat): nat { if a >= b then a else b }

// advance: the mark after one record that was taken.
function Advance(m: Mark, r: Rec): Mark {
  if m.None? then Mark(r.offset, r.time)
  else if r.offset > m.offset then Mark(r.offset, Max(r.time, m.time))
  else if r.time > m.time then Mark(r.offset, r.time)
  else m
}

function Take(m: Mark, r: Rec): Mark {
  if IsNew(m, r) then Advance(m, r) else m
}

// handleBatch: each record is checked against the mark left by the one before.
function Sent(m: Mark, rs: seq<Rec>): seq<Rec>
  decreases |rs|
{
  if rs == [] then []
  else (if IsNew(m, rs[0]) then [rs[0]] else []) + Sent(Take(m, rs[0]), rs[1..])
}

function After(m: Mark, rs: seq<Rec>): Mark
  decreases |rs|
{
  if rs == [] then m else After(Take(m, rs[0]), rs[1..])
}

// The broker gives offsets that only go up. Nothing is assumed about time.
predicate Ordered(rs: seq<Rec>) {
  forall i, j :: 0 <= i < j < |rs| ==> rs[i].offset < rs[j].offset
}

lemma StaysOld(m: Mark, rs: seq<Rec>, r: Rec)
  requires !IsNew(m, r)
  requires forall x :: x in rs ==> r.offset < x.offset
  ensures !IsNew(After(m, rs), r)
  decreases |rs|
{
  if rs != [] {
    assert rs[0] in rs;
    assert !IsNew(Take(m, rs[0]), r);
    StaysOld(Take(m, rs[0]), rs[1..], r);
  }
}

// MAIN: no record of a batch can be sent a second time,
// even if the consumer asks for it again.
lemma NoRepeat(m: Mark, rs: seq<Rec>)
  requires Ordered(rs)
  ensures forall r :: r in rs ==> !IsNew(After(m, rs), r)
  decreases |rs|
{
  if rs != [] {
    var tail := rs[1..];
    assert rs == [rs[0]] + tail;
    assert Ordered(tail);
    NoRepeat(Take(m, rs[0]), tail);
    assert !IsNew(Take(m, rs[0]), rs[0]);
    forall x | x in tail
      ensures rs[0].offset < x.offset
    {
      var i :| 0 <= i < |tail| && tail[i] == x;
      assert rs[i + 1] == x;
    }
    StaysOld(Take(m, rs[0]), tail, rs[0]);
  }
}

// MAIN: while offsets go forward, what was old stays old.
lemma NeverForgets(m: Mark, next: Rec, r: Rec)
  requires m.Mark? && next.offset > m.offset
  requires !IsNew(m, r)
  ensures !IsNew(Take(m, next), r)
{
}

// MAIN: a topic that was deleted and made again starts at offset 0.
// Its records are later in time, so they are not thrown away.
lemma NewTopicPasses(m: Mark, r: Rec)
  requires m.Mark? && r.time > m.time
  ensures IsNew(m, r)
{
}

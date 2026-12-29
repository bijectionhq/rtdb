// Encoder identity (spec/rtdb.allium, premise X-12) from the production decision `admit` in
// `fold-persisted/src/sections/catalog/encoder.rs`.
//
// Builds differ in the encoder they fold with, so the laws take it as a parameter and any two builds may meet on one log.
// `opens` is the contract of `admit` itself.
//
// Boundary facts, stated and not proved here:
// - a writer appends only to a log whose base its own build opened, and names its own encoder in every base it writes;
// - a change of the fold or of its bytes advances `FOLD_ENCODER`, so one number means one fold.
use crate::encoder::admit;
use vstd::prelude::*;

verus! {

/// A log above one base: the encoder the base names, and for each record above it the encoder of the build that wrote it.
pub(crate) ghost struct Log {
    pub named: u64,
    pub writers: Seq<u64>,
}

/// A build that folds with `own` got the base's contents.
pub(crate) open spec fn opens(own: u64, log: Log) -> bool {
    call_ensures(admit::<()>, (own, log.named, ()), Ok::<(), u64>(()))
}

/// Every record above the base was written under the encoder the base names.
pub(crate) open spec fn one_encoder(log: Log) -> bool {
    forall|i: int| 0 <= i < log.writers.len() ==> #[trigger] log.writers[i] == log.named
}

/// The state a build with encoder `own` folds `records` to. `fold` is the family of folds, one for each encoder.
#[verifier::opaque]
pub(crate) open spec fn replayed<S, R>(fold: spec_fn(u64, S, R) -> S, own: u64, base: S, records: Seq<R>) -> S
    decreases records.len(),
{
    if records.len() == 0 { base } else {
        fold(own, replayed(fold, own, base, records.drop_last()), records.last())
    }
}

/// The state the writers were in: each record folded by the build that wrote it.
#[verifier::opaque]
pub(crate) open spec fn written<S, R>(fold: spec_fn(u64, S, R) -> S, writers: Seq<u64>, base: S, records: Seq<R>) -> S
    decreases records.len(),
{
    if records.len() == 0 { base } else {
        fold(writers[records.len() - 1], written(fold, writers, base, records.drop_last()), records.last())
    }
}

/// A build with another encoder opens nothing.
pub(crate) proof fn foreign_opens_nothing(own: u64, log: Log)
    requires own != log.named,
    ensures !opens(own, log),
{
}

/// A record appended by a build that opened the base keeps the log under one encoder.
pub(crate) proof fn appended(log: Log, own: u64)
    requires one_encoder(log), opens(own, log),
    ensures one_encoder(Log { named: log.named, writers: log.writers.push(own) }),
{
    let next = Log { named: log.named, writers: log.writers.push(own) };
    assert forall|i: int| 0 <= i < next.writers.len() implies #[trigger] next.writers[i] == next.named by {
        if i < log.writers.len() { assert(next.writers[i] == log.writers[i]); }
    }
}

/// A new base at any cut, written by a build that opened the old one, has only its own encoder's records above it.
pub(crate) proof fn rebased(log: Log, own: u64, cut: int)
    requires one_encoder(log), opens(own, log), 0 <= cut <= log.writers.len(),
    ensures one_encoder(Log { named: own, writers: log.writers.skip(cut) }),
{
    let next = Log { named: own, writers: log.writers.skip(cut) };
    assert forall|i: int| 0 <= i < next.writers.len() implies #[trigger] next.writers[i] == next.named by {
        assert(next.writers[i] == log.writers[i + cut]);
    }
}

/// Recovery reaches the writers' own state: whichever build opens the base folds the records above it as they did.
pub(crate) proof fn recovery_folds_as_written<S, R>(
    fold: spec_fn(u64, S, R) -> S, log: Log, own: u64, base: S, records: Seq<R>,
)
    requires one_encoder(log), opens(own, log), records.len() <= log.writers.len(),
    ensures replayed(fold, own, base, records) == written(fold, log.writers, base, records),
    decreases records.len(),
{
    reveal(replayed);
    reveal(written);
    if records.len() > 0 {
        recovery_folds_as_written(fold, log, own, base, records.drop_last());
        assert(log.writers[records.len() - 1] == log.named);
    }
}

/// Two builds that open one base are at one state after every prefix above it (`EncoderIdentity`).
pub(crate) proof fn readers_agree<S, R>(
    fold: spec_fn(u64, S, R) -> S, log: Log, left: u64, right: u64, base: S, records: Seq<R>,
)
    requires opens(left, log), opens(right, log),
    ensures left == right, replayed(fold, left, base, records) == replayed(fold, right, base, records),
{
}

/// Folds whose state is the encoder that folded last.
pub(crate) open spec fn marked() -> spec_fn(u64, u64, ()) -> u64 {
    |encoder: u64, state: u64, record: ()| encoder
}

/// The check is needed: a build that folds past it can reach a state no writer was in.
pub(crate) proof fn unchecked_replay_diverges(own: u64, named: u64)
    requires own != named,
    ensures replayed(marked(), own, 0u64, seq![()]) != written(marked(), seq![named], 0u64, seq![()]),
{
    reveal(replayed);
    reveal(written);
    let records = seq![()];
    assert(records.len() == 1);
    assert(replayed(marked(), own, 0u64, records) == own);
    assert(written(marked(), seq![named], 0u64, records) == named);
}

} // verus!

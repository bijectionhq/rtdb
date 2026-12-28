//! Which seals one pack of a segment's evidence takes, without the reads.
//!
//! A pack holds whole seals. They begin at the first position that no pack holds and each goes on where the one before
//! ended, until one reaches the position that the pack is made for. The first position of a walk and the last one that is
//! covered are two types, so that neither can stand for the other. `verification/verus/pack_walk` mounts this file.
#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::span_walk::SpanWalk;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The first position that a walk takes.
#[derive(Clone, Copy)]
pub struct First(pub u64);

/// The last position that is covered.
#[derive(Clone, Copy)]
pub struct Through(pub u64);

/// The next read of seals.
pub struct SealsAsk {
    /// The seals above this position are read.
    pub after: Through,
    /// The seal that is needed holds this position.
    pub at: First,
    /// No more seals than this can lie up to the walk's target.
    pub most: u64,
}

/// A seal that does not begin at the next position, holds nothing or goes past the end.
pub struct OutOfPlace;

/// The seals of one pack, as far as they were taken.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub struct SealWalk {
    walk: SpanWalk,
    target: Through,
}

#[cfg(verus_keep_ghost)]
verus! {

impl SealWalk {
    /// The last position that the taken seals cover.
    pub closed spec fn reached(&self) -> int {
        match self.walk.next_at() {
            Some(next) => next - 1,
            None => self.walk.end() as int,
        }
    }

    pub closed spec fn target(&self) -> u64 { self.target.0 }

    pub closed spec fn through(&self) -> u64 { self.walk.end() }

    /// The walk began above position 0, which no record has.
    pub closed spec fn begun(&self) -> bool {
        &&& self.target.0 <= self.walk.end()
        &&& self.walk.next_at() matches Some(next) ==> 0 < next
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SealWalk {
    /// A walk from `first` to the seal that reaches `target`. No seal may go past `through`. `None` where the three do not lie
    /// in this order above position 0.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Some <==> 0 < first.0 <= target.0 <= through.0,
            out matches Some(walk) ==> {
                &&& walk.begun()
                &&& walk.reached() == first.0 - 1
                &&& walk.target() == target.0
                &&& walk.through() == through.0
            },
    ))]
    pub fn begin(first: First, target: Through, through: Through) -> Option<Self> {
        if first.0 == 0 || first.0 > target.0 || target.0 > through.0 { return None; }
        Some(Self { walk: SpanWalk::over(first.0, through.0), target })
    }

    /// What to read next. `None` once a seal reached the target.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.begun(),
        ensures
            out is None <==> self.reached() >= self.target(),
            out matches Some(ask) ==> {
                &&& ask.after.0 == self.reached()
                &&& ask.at.0 == self.reached() + 1
                &&& ask.most == self.target() - self.reached()
            },
    ))]
    #[allow(clippy::arithmetic_side_effects, reason = "Verus proves the differences in range.")]
    pub fn asks(&self) -> Option<SealsAsk> {
        let Some(at) = self.walk.asks() else { return None; };
        if at > self.target.0 { return None; }
        Some(SealsAsk { after: Through(at - 1), at: First(at), most: self.target.0 - (at - 1) })
    }

    /// Takes the seal over the positions above `previous_last` through `last`, and says whether it reached the target.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).begun(),
        ensures
            final(self).begun(),
            final(self).target() == old(self).target(),
            final(self).through() == old(self).through(),
            out matches Ok(done) ==> {
                &&& previous_last.0 == old(self).reached()
                &&& previous_last.0 < last.0 <= old(self).through()
                &&& final(self).reached() == last.0
                &&& done == (last.0 >= old(self).target())
            },
            out is Err ==> final(self).reached() == old(self).reached(),
    ))]
    pub fn take(&mut self, previous_last: Through, last: Through) -> Result<bool, OutOfPlace> {
        let Some(first) = previous_last.0.checked_add(1) else { return Err(OutOfPlace); };
        match self.walk.take(first, last.0) {
            Ok(()) => Ok(last.0 >= self.target.0),
            Err(_) => Err(OutOfPlace),
        }
    }
}

/// The position that a pack from `first` is made for: it holds `records` records, or ends at `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        0 < records && first.0 <= through.0 ==> first.0 <= out.0 <= through.0 && out.0 - first.0 < records,
        out.0 < through.0 ==> out.0 - first.0 == records - 1 || records == 0,
))]
pub fn pack_end(first: First, records: u64, through: Through) -> Through {
    let full = first.0.saturating_add(records.saturating_sub(1));
    if full < through.0 { Through(full) } else { through }
}

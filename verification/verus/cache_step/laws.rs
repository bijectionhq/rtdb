//! After an erase counts on this node, no cache of it serves the erased object from a read that began before.
//!
//! The model is one object in a cache of two places, in memory and spilled, with any number of reads under way. What it
//! abstracts: the plaintext cache marks an erase with a new shared pointer and the decoded cache with a count. A mark is
//! equal to the current one exactly when nothing was erased since it was taken, because a read holds its mark, and a count
//! would have to run through all of its 2^64 values.

use vstd::prelude::*;

use super::cache_step::{Brought, Found, kept, outlived, served};

verus! {

pub struct Kept {
    /// The count of erases when the read that brought it began.
    pub begun: nat,
    /// When the lease of its key ends.
    pub until: nat,
}

pub struct Cache {
    pub now: nat,
    /// The erases on this node, of any object.
    pub erases: nat,
    /// The count after the latest erase of this object.
    pub erased: nat,
    pub entry: Option<Kept>,
    /// An entry on its way from memory to the disk, and the mark of the read that pushed it out.
    pub moving: Option<(Kept, nat)>,
}

pub enum Event {
    Passes(nat),
    /// Something is erased on this node: this object or others.
    Erase(bool),
    /// A read that began at the mark brings its bytes.
    Bring(Kept),
    /// A read that began at the mark needs the room of the entry.
    PushOut(nat),
    Spill,
    Drop,
}

pub open spec fn fresh() -> Cache {
    Cache { now: 0, erases: 0, erased: 0, entry: None, moving: None }
}

pub open spec fn next(cache: Cache, event: Event) -> Cache {
    match event {
        Event::Passes(by) => Cache { now: cache.now + by, ..cache },
        Event::Erase(this) => if this {
            Cache { erases: cache.erases + 1, erased: cache.erases + 1, entry: None, ..cache }
        } else {
            Cache { erases: cache.erases + 1, ..cache }
        },
        Event::Bring(kept_) => if kept(Brought {
            live: cache.now < kept_.until, unrevoked: kept_.begun == cache.erases, vacant: cache.entry.is_none(),
        }) { Cache { entry: Some(kept_), ..cache } } else { cache },
        Event::PushOut(mark) => match cache.entry {
            Some(entry) => if mark == cache.erases { Cache { entry: None, moving: Some((entry, mark)), ..cache } } else { cache },
            None => cache,
        },
        Event::Spill => match cache.moving {
            Some((entry, mark)) => if kept(Brought {
                live: cache.now < entry.until, unrevoked: mark == cache.erases, vacant: cache.entry.is_none(),
            }) { Cache { entry: Some(entry), moving: None, ..cache } } else { Cache { moving: None, ..cache } },
            None => cache,
        },
        Event::Drop => Cache { entry: None, ..cache },
    }
}

#[verifier::opaque]
pub open spec fn ran(events: Seq<Event>) -> Cache
    decreases events.len()
{
    if events.len() == 0 { fresh() } else { next(ran(events.drop_last()), events.last()) }
}

/// What is kept began after the latest erase of the object. What moves did too, or its mark is an old one.
pub open spec fn sound(cache: Cache) -> bool {
    &&& cache.erased <= cache.erases
    &&& cache.entry matches Some(entry) ==> cache.erased <= entry.begun
    &&& cache.moving matches Some((entry, mark)) ==> mark <= cache.erases && (mark == cache.erases ==> cache.erased <= entry.begun)
}

proof fn every_event_keeps_the_cache_sound(cache: Cache, event: Event)
    requires sound(cache)
    ensures sound(next(cache, event))
{
}

proof fn every_run_is_sound(events: Seq<Event>)
    ensures sound(ran(events))
    decreases events.len()
{
    reveal(ran);
    if events.len() > 0 {
        every_run_is_sound(events.drop_last());
        every_event_keeps_the_cache_sound(ran(events.drop_last()), events.last());
    }
}

/// Whatever is served was read since the latest erase of the object on this node, and under a lease that still runs. So an
/// erase elsewhere, which this node does not hear of, stops being served here when that lease ends.
pub proof fn what_is_served_was_read_after_the_erase(events: Seq<Event>, found: Found)
    requires
        ran(events).entry.is_some(),
        found.live == (ran(events).now < ran(events).entry.unwrap().until),
        served(found),
    ensures
        ran(events).erased <= ran(events).entry.unwrap().begun,
        ran(events).now < ran(events).entry.unwrap().until,
        found.here, found.asked,
{
    every_run_is_sound(events);
}

/// A disk copy that was written before its object was forgotten is never the object's again, and one written later is.
pub proof fn a_forgotten_copy_stays_forgotten(at: u64, forgotten: u64, later: u64)
    requires at <= forgotten, forgotten <= later
    ensures !outlived(at, Some(forgotten)), !outlived(at, Some(later))
{
}

}

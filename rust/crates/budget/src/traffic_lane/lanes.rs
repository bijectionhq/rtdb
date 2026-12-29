//! Which lane gets the next place of a gate.
//!
//! Bulk and background work each have a limit, and together they leave the places that are reserved for interactive work. In a
//! gate that keeps a place for them ([`LaneConcurrencyLimits::from_total_keeping_one`]), interactive work takes all places but
//! one, so however many interactive calls run, the first of the two others gets a place at once. In any other gate interactive
//! work may take every place and can hold the two back. The Verus area `traffic_lanes` proves it.
//!
//! The gate of the data service keeps a place, because a tail reads the head as bulk work before it follows the changes, and a
//! commit can wait for that read. An erase, a hold, a fence, every other write and the change streams take no place. The one
//! place is for bulk and background work together: a call of the one can hold back the other until it ends.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::budget::count_admits_one;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Latency isolation class for incoming requests and scan admission.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum TrafficLane {
    /// Low-latency point reads, mutations, and reactive watch steps.
    Interactive,
    /// Large range scans, columnar exports, and bulk replay transfers.
    Bulk,
    /// Maintenance, recovery, and asynchronous background refreshes.
    Background,
}

#[allow(clippy::derivable_impls, reason = "Verus needs the postcondition that the default is Interactive.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for TrafficLane {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Interactive))]
    fn default() -> Self { Self::Interactive }
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn folded(byte: u8) -> int {
    if 65 <= byte <= 90 { byte + 32 } else { byte as int }
}

pub(super) open spec fn spells(raw: Seq<u8>, label: Seq<u8>) -> bool {
    &&& raw.len() == label.len()
    &&& forall|i: int| 0 <= i < raw.len() ==> folded(#[trigger] raw[i]) == label[i]
}

pub(super) open spec fn parsed(raw: Seq<u8>, interactive: Seq<u8>, bulk: Seq<u8>, background: Seq<u8>) -> Option<TrafficLane> {
    if spells(raw, interactive) { Some(TrafficLane::Interactive) }
    else if spells(raw, bulk) { Some(TrafficLane::Bulk) }
    else if spells(raw, background) { Some(TrafficLane::Background) }
    else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == folded(byte)))]
fn fold_byte(byte: u8) -> u8 {
    if b'A' <= byte && byte <= b'Z' { byte + 32 } else { byte }
}

/// Wire labels are lowercase ASCII. Compare every byte, including padding.
#[allow(clippy::indexing_slicing, reason = "The lengths agree and the loop bounds both reads.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> spells(raw@, label@)))]
fn matches_label(raw: &[u8], label: &[u8]) -> bool {
    if raw.len() != label.len() { return false; }
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= raw@.len(),
            raw@.len() == label@.len(),
            forall|i: int| 0 <= i < at ==> folded(#[trigger] raw@[i]) == label@[i],
        decreases raw@.len() - at,
    ))]
    while at < raw.len() {
        if fold_byte(raw[at]) != label[at] { return false; }
        at += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == parsed(raw@, interactive@, bulk@, background@)))]
pub(super) fn parse_label(raw: &[u8], interactive: &[u8], bulk: &[u8], background: &[u8]) -> Option<TrafficLane> {
    if matches_label(raw, interactive) { Some(TrafficLane::Interactive) }
    else if matches_label(raw, bulk) { Some(TrafficLane::Bulk) }
    else if matches_label(raw, background) { Some(TrafficLane::Background) }
    else { None }
}

/// How the places of a gate are divided: a Logkeeper `Budget.slots` at three levels, each decided by [`count_admits_one`]. Inside
/// the total, bulk and background work together have what the reserve for interactive work leaves, and inside that each has its
/// own limit. Interactive work has a limit between its reserve and the total.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct LaneConcurrencyLimits {
    pub(super) total: usize,
    pub(super) interactive_reserve: usize,
    pub(super) interactive_max: usize,
    pub(super) bulk_max: usize,
    pub(super) background_max: usize,
}

/// Point-in-time occupancy snapshot of a traffic gate.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct LaneConcurrencySnapshot {
    pub active_interactive: usize,
    pub active_bulk: usize,
    pub active_background: usize,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LaneConcurrencySnapshot {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.active_interactive + self.active_bulk + self.active_background <= usize::MAX,
        ensures out == self.active_interactive + self.active_bulk + self.active_background,
    ))]
    pub const fn active_total(self) -> usize {
        self.active_interactive + self.active_bulk + self.active_background
    }
}

/// The places in use, by lane.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Lanes {
    limits: LaneConcurrencyLimits,
    interactive: usize,
    bulk: usize,
    background: usize,
}

/// Why a lane gets no place.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Exhausted {
    Gate,
    Lane,
}

#[cfg(verus_keep_ghost)]
verus! {

impl LaneConcurrencyLimits {
    pub closed spec fn spec_total(self) -> int { self.total as int }

    pub closed spec fn reserve(self) -> int { self.interactive_reserve as int }

    /// What bulk and background work have together.
    pub closed spec fn others(self) -> int { self.total - self.interactive_reserve }

    pub closed spec fn fit(self) -> bool {
        &&& 0 < self.total
        &&& self.interactive_reserve <= self.interactive_max <= self.total
        &&& self.bulk_max <= self.others()
        &&& self.background_max <= self.others()
    }

    pub closed spec fn most(self, lane: TrafficLane) -> int {
        match lane {
            TrafficLane::Interactive => self.interactive_max as int,
            TrafficLane::Bulk => self.bulk_max as int,
            TrafficLane::Background => self.background_max as int,
        }
    }
}

impl Lanes {
    pub(super) closed spec fn bounds(self) -> LaneConcurrencyLimits { self.limits }

    pub(super) closed spec fn uses(self, lane: TrafficLane) -> int {
        match lane {
            TrafficLane::Interactive => self.interactive as int,
            TrafficLane::Bulk => self.bulk as int,
            TrafficLane::Background => self.background as int,
        }
    }

    /// What bulk and background work use together.
    pub(super) open spec fn uses_beside(self) -> int { self.uses(TrafficLane::Bulk) + self.uses(TrafficLane::Background) }

    pub(super) open spec fn uses_all(self) -> int { self.uses(TrafficLane::Interactive) + self.uses_beside() }

    /// No lane is above its limit, the two others leave the reserve, and all together fit the gate.
    pub(super) open spec fn sound(self) -> bool {
        &&& self.bounds().fit()
        &&& forall|lane: TrafficLane| 0 <= #[trigger] self.uses(lane) <= self.bounds().most(lane)
        &&& self.uses_beside() <= self.bounds().others()
        &&& self.uses_all() <= self.bounds().spec_total()
    }

    pub(super) open spec fn admits(self, lane: TrafficLane) -> bool {
        &&& self.uses_all() < self.bounds().spec_total()
        &&& self.uses(lane) < self.bounds().most(lane)
        &&& (lane is Interactive) || self.uses_beside() < self.bounds().others()
    }

    /// Only the count of `lane` changed, by `more`.
    pub(super) open spec fn moves(self, before: Self, lane: TrafficLane, more: int) -> bool {
        &&& self.bounds() == before.bounds()
        &&& forall|other: TrafficLane| #[trigger] self.uses(other) == before.uses(other) + (if other == lane { more } else { 0 })
    }
}

}

/// `rate` percent of `total`, rounded down, and at least one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires rate <= 100,
    ensures out == if total as int * rate as int / 100 == 0 { 1 } else { total as int * rate as int / 100 },
))]
fn part(total: usize, rate: usize) -> usize {
    // Divide whole hundreds first so even usize::MAX has exact floor percentages.
    let (hundreds, rest) = (total / 100, total % 100);
    #[cfg(verus_keep_ghost)]
    proof! {
        let (all, of, left, by) = (total as int, hundreds as int, rest as int, rate as int);
        assert(0 <= of * by <= of * 100) by (nonlinear_arith) requires 0 <= of, 0 <= by <= 100;
        assert(0 <= left * by <= left * 100) by (nonlinear_arith) requires 0 <= left, 0 <= by <= 100;
        assert(all * by == 100 * (of * by) + left * by) by (nonlinear_arith) requires all == 100 * of + left;
    }
    let portion = hundreds * rate + rest * rate / 100;
    if portion == 0 { 1 } else { portion }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <= a, out <= b, out == a || out == b))]
fn least(a: usize, b: usize) -> usize { if a < b { a } else { b } }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LaneConcurrencyLimits {
    /// Limits for a gate of `total` places, of which bulk and background work together leave `interactive_reserve`.
    /// A gate has one place at least, and no limit is above what it is a part of.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.fit(), out.most(TrafficLane::Interactive) == out.spec_total(),
        total > 0 && interactive_reserve <= total && bulk_max <= total - interactive_reserve && background_max <= total - interactive_reserve
            ==> out.spec_total() == total && out.reserve() == interactive_reserve
                && out.most(TrafficLane::Bulk) == bulk_max && out.most(TrafficLane::Background) == background_max,
    ))]
    pub fn new(total: usize, interactive_reserve: usize, bulk_max: usize, background_max: usize) -> Self {
        let total = if total == 0 { 1 } else { total };
        let interactive_reserve = least(interactive_reserve, total);
        let others = total - interactive_reserve;
        Self {
            total, interactive_reserve, interactive_max: total,
            bulk_max: least(bulk_max, others), background_max: least(background_max, others),
        }
    }

    /// The limits of a gate of `total` places: 60 of 100 are reserved for interactive work, bulk work takes at most 30 and
    /// background work 15. Every lane has one place at least. A gate with one place reserves none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.fit(), total > 0 ==> out.spec_total() == total,
        out.most(TrafficLane::Interactive) == out.spec_total(),
        forall|lane: TrafficLane| #[trigger] out.most(lane) > 0,
        total >= 2 ==> 0 < out.reserve() < total && out.reserve() >= total * 60 / 100,
        total >= 3 ==> out.most(TrafficLane::Bulk) < out.others() && out.most(TrafficLane::Background) < out.others(),
    ))]
    pub fn from_total(total: usize) -> Self {
        if total <= 1 { return Self::new(1, 0, 1, 1); }
        let limits = Self::new(total, part(total, 60), part(total, 30), part(total, 15));
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|lane: TrafficLane| #[trigger] limits.most(lane) > 0 by {
                match lane {
                    TrafficLane::Interactive => {}
                    TrafficLane::Bulk => {}
                    TrafficLane::Background => {}
                }
            }
        }
        limits
    }

    /// The limits of [`Self::from_total`], where interactive work leaves one place to bulk and background work. A gate of fewer
    /// than three places has none to leave.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.fit(), total > 0 ==> out.spec_total() == total,
        forall|lane: TrafficLane| #[trigger] out.most(lane) > 0,
        total >= 2 ==> 0 < out.reserve() && out.reserve() >= total * 60 / 100,
        total >= 3 ==> out.most(TrafficLane::Interactive) == total - 1,
        total < 3 ==> out.most(TrafficLane::Interactive) == out.spec_total(),
    ))]
    pub fn from_total_keeping_one(total: usize) -> Self {
        let mut limits = Self::from_total(total);
        #[cfg(verus_keep_ghost)]
        proof! { assert(limits.most(TrafficLane::Bulk) > 0 && limits.most(TrafficLane::Background) > 0); }
        if total >= 3 { limits.interactive_max = total - 1; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|lane: TrafficLane| #[trigger] limits.most(lane) > 0 by {
                match lane {
                    TrafficLane::Interactive => {}
                    TrafficLane::Bulk => {}
                    TrafficLane::Background => {}
                }
            }
        }
        limits
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Lanes {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires limits.fit(),
        ensures out.sound(), out.bounds() == limits, out.uses_all() == 0,
    ))]
    pub(super) fn new(limits: LaneConcurrencyLimits) -> Self { Self { limits, interactive: 0, bulk: 0, background: 0 } }

    /// The places that interactive, bulk and background work use.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.active_interactive == self.uses(TrafficLane::Interactive),
        out.active_bulk == self.uses(TrafficLane::Bulk),
        out.active_background == self.uses(TrafficLane::Background),
        self.sound() ==> out.active_interactive + out.active_bulk + out.active_background <= usize::MAX,
    ))]
    pub(super) fn used(&self) -> LaneConcurrencySnapshot {
        LaneConcurrencySnapshot {
            active_interactive: self.interactive,
            active_bulk: self.bulk,
            active_background: self.background,
        }
    }

    /// One place for work of `lane`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).sound(),
        ensures
            final(self).sound(),
            out is Ok <==> old(self).admits(lane),
            out == Err(Exhausted::Gate) <==> old(self).uses_all() == old(self).bounds().spec_total(),
            out == Err(Exhausted::Lane) <==> !old(self).admits(lane) && old(self).uses_all() < old(self).bounds().spec_total(),
            out is Ok ==> final(self).moves(*old(self), lane, 1),
            out is Err ==> *final(self) == *old(self),
    ))]
    pub(super) fn take(&mut self, lane: TrafficLane) -> Result<(), Exhausted> {
        #[cfg(verus_keep_ghost)]
        proof! { self.counts_add_up(); }
        let others = self.bulk + self.background;
        if !count_admits_one(self.interactive + others, self.limits.total) { return Err(Exhausted::Gate); }
        let most_beside = self.limits.total - self.limits.interactive_reserve;
        match lane {
            TrafficLane::Interactive => {
                if !count_admits_one(self.interactive, self.limits.interactive_max) { return Err(Exhausted::Lane); }
                self.interactive += 1;
            }
            TrafficLane::Bulk => {
                if !count_admits_one(self.bulk, self.limits.bulk_max) || !count_admits_one(others, most_beside) { return Err(Exhausted::Lane); }
                self.bulk += 1;
            }
            TrafficLane::Background => {
                if !count_admits_one(self.background, self.limits.background_max) || !count_admits_one(others, most_beside) {
                    return Err(Exhausted::Lane);
                }
                self.background += 1;
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! { self.counts_make_it_sound(); }
        Ok(())
    }

    /// Takes back one place of `lane`.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).sound(),
        ensures
            final(self).sound(),
            old(self).uses(lane) > 0 ==> final(self).moves(*old(self), lane, -1),
            old(self).uses(lane) == 0 ==> *final(self) == *old(self),
    ))]
    pub(super) fn give_back(&mut self, lane: TrafficLane) {
        #[cfg(verus_keep_ghost)]
        proof! { self.counts_add_up(); }
        match lane {
            TrafficLane::Interactive => if self.interactive > 0 { self.interactive -= 1; },
            TrafficLane::Bulk => if self.bulk > 0 { self.bulk -= 1; },
            TrafficLane::Background => if self.background > 0 { self.background -= 1; },
        }
        #[cfg(verus_keep_ghost)]
        proof! { self.counts_make_it_sound(); }
    }
}

#[cfg(verus_keep_ghost)]
verus! {

impl Lanes {
    spec fn counted(self) -> bool {
        &&& self.limits.fit()
        &&& self.interactive <= self.limits.interactive_max
        &&& self.bulk <= self.limits.bulk_max
        &&& self.background <= self.limits.background_max
        &&& self.bulk + self.background <= self.limits.total - self.limits.interactive_reserve
        &&& self.interactive + self.bulk + self.background <= self.limits.total
    }

    /// The reserve and what the other lanes have are the whole gate. No limit is above its part, and interactive work may use
    /// its reserve at least.
    pub(super) proof fn reserve_and_rest(self)
        requires self.sound(),
        ensures
            self.bounds().reserve() + self.bounds().others() == self.bounds().spec_total(),
            self.bounds().reserve() <= self.bounds().most(TrafficLane::Interactive),
            self.bounds().most(TrafficLane::Bulk) <= self.bounds().others(),
            self.bounds().most(TrafficLane::Background) <= self.bounds().others(),
    {
    }

    proof fn counts_add_up(self)
        requires self.sound(),
        ensures self.counted(),
    {
        assert(self.uses(TrafficLane::Interactive) <= self.bounds().most(TrafficLane::Interactive));
        assert(self.uses(TrafficLane::Bulk) <= self.bounds().most(TrafficLane::Bulk));
        assert(self.uses(TrafficLane::Background) <= self.bounds().most(TrafficLane::Background));
    }

    proof fn counts_make_it_sound(self)
        ensures self.counted() ==> self.sound(),
    {
        assert forall|lane: TrafficLane| self.counted() implies 0 <= #[trigger] self.uses(lane) <= self.bounds().most(lane) by {
            match lane {
                TrafficLane::Interactive => {}
                TrafficLane::Bulk => {}
                TrafficLane::Background => {}
            }
        }
    }
}

}

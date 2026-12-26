//! Which seal the register admits over a quarantined head, which epoch a seal records, and which seat a `Hot` head names.
//!
//! `put_head` seals only with a `Replaced`, which `release` forms from the object the write names after it asked
//! [`held_back`] over that head, so no caller of the register can seal past it. A seat learns that a head names it only as a
//! [`Named`], which `RecordedTenure` forms from the one object an observation read. `verification/verus/seat_ownership`
//! mounts this file, and `RTDB.System.Multi.Succession` states both decisions over the register's writes.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an ordinary seal over a head `marked` quarantined waits for the resolution. Only the resolution itself passes:
/// the End of a Drop (`ending`) and the seal that `recovers` the held batch. A parked head waits like a serving one, so no
/// writer is ever seated over a mark.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (marked && !ending && !recovers),
))]
// lean-link: seat_ownership = RTDB.System.Multi.Succession.refusedByQuarantine
pub(super) fn held_back(marked: bool, ending: bool, recovers: bool) -> bool {
    marked && !ending && !recovers
}

/// What a seal still has to pass before it may replace a head.
// lean-link: seat_ownership
pub(super) enum Leave {
    /// It consumes the Move or the Resume that this head selects. The head has one control slot, so it carries no mark.
    Consumes,
    /// It resolves a mark, so none holds it back.
    Resolves,
    /// It is an ordinary seal and asks for the mark.
    Asks,
    /// It says that it consumes a control, and the head selects none.
    Refused,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: seat_ownership = RTDB.Log.RecordedEpochs.sealCheck
pub(super) open spec fn leave_spec(controlled: bool, selects: bool, ending: bool, recovers: bool) -> Leave {
    if controlled && !selects { Leave::Refused }
    else if controlled { Leave::Consumes }
    else if !ending && !recovers { Leave::Asks }
    else { Leave::Resolves }
}
}

/// `controlled` says that the seal consumes a control, and `selects` that the head selects a Move or a Resume.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == leave_spec(controlled, selects, ending, recovers),
        out is Consumes <==> controlled && selects,
        out is Refused <==> controlled && !selects,
        out is Resolves <==> !controlled && (ending || recovers),
        out is Asks <==> !controlled && !ending && !recovers,
))]
pub(super) fn leave(controlled: bool, selects: bool, ending: bool, recovers: bool) -> Leave {
    if controlled {
        return if selects { Leave::Consumes } else { Leave::Refused };
    }
    if ending || recovers { Leave::Resolves } else { Leave::Asks }
}

/// The writer epoch that a seal records, or no epoch where the register refuses it. `rolls` is `None` for a seal that opens
/// a tenure, and otherwise says whether the head it replaces is the Hot head of the same writer on the segment that the roll
/// names. A roll keeps the epoch `held` by that head. Any other seal records `opened`: the version that it writes, or the
/// epoch of the private restore that it continues.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match rolls {
        None => Some(opened),
        Some(own) => if own { Some(held) } else { None },
    },
))]
// lean-link: seat_ownership = RTDB.Log.RecordedEpochs.sealedEpoch
pub(super) fn sealed_epoch(rolls: Option<bool>, held: u64, opened: u64) -> Option<u64> {
    match rolls {
        None => Some(opened),
        Some(own) => if own { Some(held) } else { None },
    }
}

/// Whether a write that asked nothing about a mark may replace a head. It keeps the tenure that the public head records,
/// which is the pair of its writer epoch and its last seal together with the head itself (`same_head`), or it publishes the
/// private restore that the replaced object holds. So a new tenure becomes public only by a seal that [`held_back`] judged,
/// or by the end of a restore that began over a head without a mark.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((before == next && same_head) || (was_private && !private)),
))]
// lean-link: seat_ownership = RTDB.Log.RecordedEpochs.unsealed
pub(super) fn unsealed(before: (u64, u64), next: (u64, u64), same_head: bool, was_private: bool, private: bool) -> bool {
    (before.0 == next.0 && before.1 == next.1 && same_head) || (was_private && !private)
}

/// The segment a `Hot` head names. `opened_*` is what the genesis recorded beside it binds: the segment it derives, its
/// writer and the writer's node.
#[derive(Clone, Copy)]
// lean-link: seat_ownership
pub struct HotHead {
    pub segment: u128,
    pub writer: [u8; 32],
    pub opened_segment: u128,
    pub opened_writer: [u8; 32],
    pub opened_node: u128,
}

/// The seat a head is compared with.
#[derive(Clone, Copy)]
// lean-link: seat_ownership
pub enum SeatName {
    /// The one segment it appends to. `genesis` says that the head records the same whole genesis.
    Segment { segment: u128, genesis: bool },
    /// Any segment its tenure opened. `database` says that the head's genesis is of the seat's database, and `opened` that
    /// this seat opened the head's segment.
    Tenure { writer: [u8; 32], node: u128, database: bool, opened: bool },
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether a `Hot` head names `seat`. The head must bind one segment and one writer, so a torn record names nobody.
// lean-link: seat_ownership = RTDB.System.Multi.SeatOwnership.binds
pub open spec fn binds_spec(hot: HotHead, seat: SeatName) -> bool {
    hot.segment == hot.opened_segment && hot.writer@ == hot.opened_writer@ && match seat {
        SeatName::Segment { segment, genesis } => hot.segment == segment && genesis,
        SeatName::Tenure { writer, node, database, opened } =>
            hot.writer@ == writer@ && hot.opened_node == node && database && opened,
    }
}

/// Whether the head recorded at writer epoch `recorded` names `seat` at `epoch`.
// lean-link: seat_ownership = RTDB.System.Multi.SeatOwnership.names
pub open spec fn names_spec(in_pool: bool, scoped: bool, recorded: u64, epoch: u64, hot: Option<HotHead>, seat: SeatName) -> bool {
    in_pool && (!scoped || recorded == epoch) && match hot {
        Some(head) => binds_spec(head, seat),
        None => false,
    }
}

impl Named {
    pub closed spec fn at(self) -> u64 { self.epoch }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (a@ == b@),
))]
fn same_key(a: &[u8; 32], b: &[u8; 32]) -> bool {
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(invariant
        i <= 32,
        forall|j: int| 0 <= j < i ==> a@[j] == b@[j],
        decreases 32 - i,
    ))]
    while i < 32 {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(a@ =~= b@); }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == binds_spec(hot, seat),
))]
fn binds(hot: HotHead, seat: SeatName) -> bool {
    if hot.segment != hot.opened_segment || !same_key(&hot.writer, &hot.opened_writer) {
        return false;
    }
    match seat {
        SeatName::Segment { segment, genesis } => hot.segment == segment && genesis,
        SeatName::Tenure { writer, node, database, opened } => {
            same_key(&hot.writer, &writer) && hot.opened_node == node && database && opened
        }
    }
}

/// Evidence that one observed head names a seat at its epoch. Only [`Named::read`] and [`Named::learn`] form it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Named {
    epoch: u64,
}

/// The epoch a seat holds its tenure at, which a head must record to name it. The seat forms it from the epoch it was
/// opened at, never from the head it is compared with: that comparison would hold for every head.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct HeldTenure {
    pub(super) epoch: u64,
    /// Whether the register records epochs. An unscoped one has none to compare, and the segment alone tells tenures apart.
    pub(super) scoped: bool,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl HeldTenure {
    /// Only `Seat::held_tenure` states the tenure a seat holds.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.epoch == epoch && out.scoped == scoped,
    ))]
    pub(crate) fn at(epoch: u64, scoped: bool) -> Self {
        Self { epoch, scoped }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Named {
    /// Compares one observed head, recorded at writer epoch `recorded`, with `seat`, held at `held`. `in_pool` says that
    /// the seat's pool holds the head.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Some == names_spec(in_pool, held.scoped, recorded, held.epoch, hot, seat),
            out matches Some(named) ==> named.at() == held.epoch,
    ))]
    pub(super) fn read(in_pool: bool, recorded: u64, held: HeldTenure, hot: Option<HotHead>, seat: SeatName) -> Option<Self> {
        let bound = match hot {
            Some(head) => binds(head, seat),
            None => false,
        };
        if in_pool && (!held.scoped || recorded == held.epoch) && bound { Some(Self { epoch: held.epoch }) } else { None }
    }

    /// Learns the epoch of a seat being opened: the one the head records for the `segment` its new capability appends to.
    /// No epoch is expected yet. The segment identifies the tenure, because its genesis binds a fresh nonce and a key that
    /// only that capability holds.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Some == (in_pool && hot is Some && binds_spec(hot->Some_0, SeatName::Segment { segment, genesis })),
            out matches Some(named) ==> named.at() == recorded,
    ))]
    pub(super) fn learn(in_pool: bool, recorded: u64, hot: Option<HotHead>, segment: u128, genesis: bool) -> Option<Self> {
        let bound = match hot {
            Some(head) => binds(head, SeatName::Segment { segment, genesis }),
            None => false,
        };
        if in_pool && bound { Some(Self { epoch: recorded }) } else { None }
    }

    /// The epoch the named seat is held at.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == self.at(),
    ))]
    pub fn epoch(self) -> u64 {
        self.epoch
    }
}

/// The Hot head that a roll finds and the one that it writes.
#[derive(Clone, Copy)]
pub(super) struct Rolled {
    pub same_database: bool,
    pub same_writer: bool,
    pub same_node: bool,
    /// The segment of the head that is replaced.
    pub left: u128,
    /// The segment that the new one names as the one before it.
    pub follows: Option<u128>,
}

/// Whether a seal that rolls off `named` goes on in the tenure of the head that it replaces. `rolled` is `None` unless both
/// heads are Hot.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rolled matches Some(both) && both.same_database && both.same_writer && both.same_node
        && both.left == named && both.follows == Some(named)),
))]
pub(super) fn goes_on(named: u128, rolled: Option<Rolled>) -> bool {
    match rolled {
        Some(both) => both.same_database && both.same_writer && both.same_node && both.left == named && match both.follows {
            Some(before) => before == named,
            None => false,
        },
        None => false,
    }
}

/// Whether an End may go over a head. Under a restore only the End of that restore's own turn may (`hidden` is false for it).
/// A loss is declared only of a head that was open: what is parked has its image.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!hidden && same_database && (loss ==> open))))]
pub(super) fn may_end(hidden: bool, same_database: bool, loss: bool, open: bool) -> bool {
    !hidden && same_database && (!loss || open)
}

/// Whether an End records the held batch that its order selects: the same one, or both none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (selected == recorded && (selected ==> same))))]
pub(super) fn selects_held(selected: bool, recorded: bool, same: bool) -> bool {
    selected == recorded && (!selected || same)
}

#[cfg(verus_keep_ghost)]
verus! {
/// A missing order matches only another missing order.
// lean-link: seat_ownership = RTDB.Log.RecordedEpochs.orderMatches
pub(crate) open spec fn order_matches_spec(stated: Option<[u8; 32]>, shown: Option<[u8; 32]>) -> bool {
    match (stated, shown) {
        (Some(left), Some(right)) => left@ == right@,
        (None, None) => true,
        _ => false,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == order_matches_spec(stated, shown)))]
pub(crate) fn order_matches(stated: Option<[u8; 32]>, shown: Option<[u8; 32]>) -> bool {
    match (stated, shown) {
        (Some(left), Some(right)) => same_key(&left, &right),
        (None, None) => true,
        (Some(_), None) | (None, Some(_)) => false,
    }
}

/// Whether an End may be written with the order that its head shows. `stated` says that the record it selects carries an order,
/// `shown` that the head shows one, and `same` that both are equal. So an End names exactly the order that made it, and no second
/// order changes what a head that `ended` shows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!ended && stated == shown && (stated ==> same))))]
pub(super) fn names_its_order(ended: bool, stated: bool, shown: bool, same: bool) -> bool {
    !ended && stated == shown && (!stated || same)
}

/// The first End binds the order exactly as it will be read back.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!ended && order_matches_spec(stated, shown))))]
// lean-link: seat_ownership = RTDB.Log.RecordedEpochs.installOrder
pub(super) fn install_order(ended: bool, stated: Option<[u8; 32]>, shown: Option<[u8; 32]>) -> bool {
    names_its_order(ended, stated.is_some(), shown.is_some(), order_matches(stated, shown))
}

/// The seal by which a destination takes a head that its source fenced for a move.
#[derive(Clone, Copy)]
pub(super) struct MoveSeal {
    /// It names the pool of the head that it writes.
    pub names_destination: bool,
    pub keeps_annex: bool,
    /// It brings no input of a private restore.
    pub bare: bool,
    /// It consumes the very Move that the fenced head selects.
    pub consumes: bool,
    /// The head that it writes is in another pool than the one it replaces.
    pub leaves_source: bool,
}

/// What an adopted head keeps of the fenced one.
#[derive(Clone, Copy)]
pub(super) struct Unchanged {
    pub feed_key: bool,
    pub annex: bool,
    /// Both heads are parked on one image.
    pub image: bool,
}

pub(super) enum Adoption {
    /// The head goes from the source to the destination.
    Adopted,
    /// The seal is not the one that adopts this fenced head.
    Lost,
    Malformed,
}

/// Whether a destination adopts a head that is fenced for a move. Only the pool that the move names may, and the head that it
/// writes differs from the fenced one in nothing but its placement. `destination` says that this process serves that pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Lost <==> !(seal.names_destination && seal.keeps_annex && seal.bare && seal.consumes && seal.leaves_source),
        out is Adopted <==> seal.names_destination && seal.keeps_annex && seal.bare && seal.consumes && seal.leaves_source
            && destination && unchanged.feed_key && unchanged.annex && unchanged.image,
))]
pub(super) fn adopts(seal: MoveSeal, destination: bool, unchanged: Unchanged) -> Adoption {
    if !seal.names_destination || !seal.keeps_annex || !seal.bare || !seal.consumes || !seal.leaves_source {
        return Adoption::Lost;
    }
    if destination && unchanged.feed_key && unchanged.annex && unchanged.image { Adoption::Adopted } else { Adoption::Malformed }
}

/// Both the seat request and the register admission must select a parked head in this pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (cold && same_pool),
))]
// lean-link: seat_ownership = RTDB.Log.RecordedEpochs.resumeBasis
pub(crate) fn resume_basis(cold: bool, same_pool: bool) -> bool {
    cold && same_pool
}

/// Keeping the existing bytes implicitly does not select the prepared Resume.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (cold && same_pool && plain && explicit_annex),
))]
// lean-link: seat_ownership = RTDB.Log.RecordedEpochs.prepareResume
pub(super) fn prepares_resume(cold: bool, same_pool: bool, plain: bool, explicit_annex: bool) -> bool {
    resume_basis(cold, same_pool) && plain && explicit_annex
}

/// Whether a seal over a parked head that selects a Resume is the wake which that Resume prepared. It opens the same database,
/// and it takes over the annex that the parked head has. `plain` says that the wake names no checkpoint and no limit of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_database && same_annex && plain && sets_annex)))]
// lean-link: seat_ownership = RTDB.Log.RecordedEpochs.installResume
pub(super) fn wakes(same_database: bool, same_annex: bool, plain: bool, sets_annex: bool) -> bool {
    same_database && same_annex && plain && sets_annex
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_terminal_write_and_its_readback_compare_every_order_byte() {
        let stated = Some([7u8; 32]);
        assert!(install_order(false, stated, stated));
        assert!(!install_order(true, stated, stated));
        assert!(install_order(false, None, None));
        assert!(!install_order(false, stated, None));
        assert!(!install_order(false, None, stated));
        for offset in 0..32 {
            let mut shown = [7u8; 32];
            shown[offset] = 8;
            assert!(!install_order(false, stated, Some(shown)));
            assert!(!order_matches(stated, Some(shown)));
        }
    }

    #[test]
    fn only_a_plain_wake_selects_the_parked_pools_explicit_resume() {
        assert!(prepares_resume(true, true, true, true));
        assert!(!prepares_resume(false, true, true, true));
        assert!(!prepares_resume(true, false, true, true));
        assert!(!prepares_resume(true, true, false, true));
        assert!(!prepares_resume(true, true, true, false));
        assert!(!wakes(true, false, true, true));
        assert!(!wakes(false, true, true, true));
    }

    #[test]
    fn a_marked_head_passes_only_its_resolution() {
        assert!(held_back(true, false, false));
        assert!(!held_back(true, true, false) && !held_back(true, false, true) && !held_back(false, false, false));
    }

    #[test]
    fn a_resolution_cannot_spend_an_unselected_control() {
        assert!(matches!(leave(true, false, true, true), Leave::Refused));
        assert!(matches!(leave(true, true, true, false), Leave::Consumes));
        assert!(matches!(leave(false, true, false, false), Leave::Asks));
        assert!(matches!(leave(false, false, false, true), Leave::Resolves));
    }

    #[test]
    fn a_roll_keeps_its_epoch_and_every_other_seal_opens_one() {
        assert_eq!((sealed_epoch(Some(true), 3, 8), sealed_epoch(None, 3, 8)), (Some(3), Some(8)));
        assert_eq!(sealed_epoch(Some(false), 3, 8), None, "a roll over another head is no new tenure");
    }

    #[test]
    fn a_write_without_a_seal_keeps_the_tenure_or_ends_a_private_restore() {
        assert!(unsealed((3, 5), (3, 5), true, false, false) && unsealed((3, 5), (3, 5), true, false, true));
        assert!(!unsealed((3, 5), (6, 6), true, false, false) && !unsealed((3, 5), (3, 6), true, false, false));
        assert!(!unsealed((3, 5), (3, 5), false, false, false) && !unsealed((3, 5), (6, 6), false, true, true));
        assert!(unsealed((3, 5), (6, 6), false, true, false));
    }

    const HOT: HotHead = HotHead { segment: 5, writer: [1; 32], opened_segment: 5, opened_writer: [1; 32], opened_node: 9 };
    const SEAT: SeatName = SeatName::Segment { segment: 5, genesis: true };

    #[test]
    fn a_head_names_a_seat_only_in_its_pool_and_at_its_recorded_epoch() {
        let read = |in_pool, scoped, epoch| Named::read(in_pool, 3, HeldTenure { epoch, scoped }, Some(HOT), SEAT).map(Named::epoch);
        assert_eq!((read(true, true, 3), read(true, true, 4), read(false, true, 3)), (Some(3), None, None));
        assert_eq!(read(true, false, 4), Some(4), "an unscoped head records no epoch");
        assert_eq!(Named::read(true, 3, HeldTenure { epoch: 3, scoped: true }, None, SEAT), None, "a parked head names no seat");
        let learn = |in_pool, segment, genesis| Named::learn(in_pool, 3, Some(HOT), segment, genesis).map(Named::epoch);
        assert_eq!((learn(true, 5, true), learn(false, 5, true), learn(true, 6, true), learn(true, 5, false)), (Some(3), None, None, None));
    }

    #[test]
    fn a_torn_head_or_another_seat_is_never_named() {
        let read = |hot, seat| Named::read(true, 3, HeldTenure { epoch: 3, scoped: true }, Some(hot), seat).is_some();
        let tenure = |writer, node, opened| SeatName::Tenure { writer: [writer; 32], node, database: true, opened };
        assert!(read(HOT, SEAT) && read(HOT, tenure(1, 9, true)));
        assert!(!read(HotHead { opened_segment: 6, ..HOT }, SEAT) && !read(HotHead { opened_writer: [2; 32], ..HOT }, SEAT));
        assert!(!read(HOT, SeatName::Segment { segment: 6, genesis: true }) && !read(HOT, SeatName::Segment { segment: 5, genesis: false }));
        assert!(!read(HOT, tenure(2, 9, true)) && !read(HOT, tenure(1, 8, true)) && !read(HOT, tenure(1, 9, false)));
    }
}

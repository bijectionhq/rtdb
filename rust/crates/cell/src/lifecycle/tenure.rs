//! The ownership decisions of a writer seat: which sealed epoch may open one, when an opened writer may be installed, and
//! when the head still names it.
//!
//! [`SealOver`] is the only permission a seat seals with. Its fields are private, so a seal over another node's writer
//! needs the evidence that [`SealOver::admit`] checks at the head it replaces.
//!
//! [`Tenure`] is the only epoch a residency holds a seat under. Its field is private, so a seat enters residency only
//! through [`SealedTenure::confirm`] (a wake, takeover, handoff or resume) or [`Tenure::reseated`] (a fenced roll).
//! `verification/verus/seat_ownership` mounts this file and `RTDB.System.Multi.SeatOwnership` composes its decisions
//! with the register's tenures: two installed seats never both append, and a replaced seat never appends again.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::ownership::Named;
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use rtdb_log::scoped_head::Named;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The lowest writer epoch a seat may land at over a standing that retired every epoch through `retired_through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == (if retired_through == u64::MAX { retired_through as int } else { retired_through + 1 }),
))]
pub fn floor(retired_through: u64) -> u64 {
    if retired_through == u64::MAX { retired_through } else { retired_through + 1 }
}

/// Whether a `Open` seal that landed at version `sealed` opens a tenure: it reaches `floor`, and a resume's seal is
/// `pinned` to the epoch its selection recorded.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (floor <= sealed && (!pinned || sealed == floor)),
))]
// lean-link: seat_ownership = RTDB.System.Multi.SeatOwnership.admits
pub fn admits(sealed: u64, floor: u64, pinned: bool) -> bool {
    floor <= sealed && (!pinned || sealed == floor)
}

/// Whether one observation of the head finds a seat's writer serving: a writer occupies the seat at the epoch the head
/// `named` it at. `None` is a vacated seat, or a head that does not name it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match occupied {
        Some(held) => match named { Some(at) => held == at, None => false },
        None => false,
    },
))]
// lean-link: seat_ownership = RTDB.System.Multi.SeatOwnership.serves
fn serves(occupied: Option<u64>, named: Option<u64>) -> bool {
    match occupied {
        Some(held) => match named { Some(at) => held == at, None => false },
        None => false,
    }
}

/// Whether a writer that opened at `opened` continues the tenure `held`. A self-seal keeps the epoch where the
/// head has one `recorded`; an unscoped head has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!recorded || opened == held),
))]
// lean-link: seat_ownership = RTDB.System.Multi.SeatOwnership.continues
pub fn continues(held: u64, opened: u64, recorded: bool) -> bool {
    !recorded || opened == held
}

/// What a controlled act was decided on besides the writer epoch.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: seat_ownership
pub enum Basis {
    /// The digest of the Standing the head carries.
    Standing([u8; 32]),
    /// The segment its writer appends to.
    Segment(u128),
}

/// One head as a controlled act reads it: its writer epoch and the fact it is decided on, from the same observation.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: seat_ownership
pub struct Decision {
    pub epoch: u64,
    pub basis: Basis,
}

/// Whether a controlled park, or a pre-warmed cutover, still acts on the writer it was `decided` for: the `current` head
/// records the same epoch and the same fact.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (current.epoch == decided.epoch && match decided.basis {
        Basis::Standing(read) => match current.basis { Basis::Standing(now) => now@ == read@, Basis::Segment(_) => false },
        Basis::Segment(read) => match current.basis { Basis::Segment(now) => now == read, Basis::Standing(_) => false },
    }),
))]
// lean-link: seat_ownership = RTDB.System.Multi.SeatOwnership.authorizes
pub fn authorizes(decided: Decision, current: Decision) -> bool {
    current.epoch == decided.epoch && match decided.basis {
        Basis::Standing(read) => match current.basis {
            Basis::Standing(now) => same_key(&now, &read),
            Basis::Segment(_) => false,
        },
        Basis::Segment(read) => match current.basis {
            Basis::Segment(now) => now == read,
            Basis::Standing(_) => false,
        },
    }
}

/// Whether the head a pre-warmed target won, which `named` it at that epoch, begins a tenure above the predecessor it was
/// staged on.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match named { Some(current) => predecessor < current, None => false },
))]
// lean-link: seat_ownership = RTDB.System.Multi.SeatOwnership.succeeds
fn succeeds(predecessor: u64, named: Option<u64>) -> bool {
    match named {
        Some(current) => predecessor < current,
        None => false,
    }
}

/// Why a seat may replace the head of one version, as its caller established it. Every variant that reaches another
/// node's writer names the exact head version it was read at, and all but the last name that writer.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Permit {
    /// Nothing more: a parked head, or this node's own `Open` head.
    Own,
    /// A settled absence of the writer that the head at `version` names.
    Absent { version: u64, writer: [u8; 32] },
    /// The predecessor its own writer fenced and handed off, or whose fence a keeper quorum certified.
    Handed { version: u64, writer: [u8; 32] },
    /// The fork child whose head at `version` carries no signed birth yet. No route publishes it before its birth is
    /// signed, so no client reaches the writer an earlier preparation left.
    Unborn { version: u64 },
}

/// The only production source of [`Permit::Absent`]: a settled absence, at the exact predecessor it names.
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl From<&rtdb_cell_membership::membership::WriterAbsence> for Permit {
    fn from(absence: &rtdb_cell_membership::membership::WriterAbsence) -> Self {
        Self::Absent { version: absence.subject().version(), writer: absence.subject().writer() }
    }
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether `permit` lets the node `me` replace the head at `version`, which names the writer `hot` (`None` if parked).
pub open spec fn may_replace(me: [u8; 32], version: u64, hot: Option<[u8; 32]>, permit: Permit) -> bool {
    match hot {
        None => !(permit is Handed),
        Some(writer) => permit.covers(version, writer) || (writer@ == me@ && !(permit is Handed)),
    }
}

impl Permit {
    pub open spec fn covers(self, version: u64, hot: [u8; 32]) -> bool {
        match self {
            Permit::Own => false,
            Permit::Absent { version: at, writer } => at == version && hot@ == writer@,
            Permit::Handed { version: at, writer } => at == version && hot@ == writer@,
            Permit::Unborn { version: at } => at == version,
        }
    }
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

/// Permission to seal a seat over the head at one version. Only [`SealOver::admit`] constructs it, so no seat seals over
/// another node's writer without evidence for that writer at that version.
///
/// It does not say that the old writer is silent. A keeper refuses to fence a segment whose writer it heard within its
/// quiet window (`NotSilent`), and a `Open` head is replaced only over a quorum of those fences. Every permit relies on
/// that check, and [`Permit::Unborn`] has no other evidence about the writer.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct SealOver {
    version: u64,
    pinned: bool,
}

/// The epoch of an admitted seal, before its writer opened. It installs nothing.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct SealedTenure {
    epoch: u64,
}

/// Evidence that one observation of the head found a seat's writer serving at its epoch. Only [`Serving::read`] forms it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Serving {
    epoch: u64,
}

/// The epoch of a seat whose writer opened at it and was then named by the head.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Tenure {
    epoch: u64,
}

#[cfg(verus_keep_ghost)]
verus! {
impl SealOver {
    pub closed spec fn at(self) -> u64 { self.version }
    pub closed spec fn is_pinned(self) -> bool { self.pinned }
}

impl SealedTenure {
    pub closed spec fn at(self) -> u64 { self.epoch }
}

impl Tenure {
    pub closed spec fn at(self) -> u64 { self.epoch }
}

impl Serving {
    pub closed spec fn at(self) -> u64 { self.epoch }
}
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out == match named { Some(named) => Some(named.at()), None => None },
))]
fn epoch_of(named: Option<Named>) -> Option<u64> {
    match named {
        Some(named) => Some(named.epoch()),
        None => None,
    }
}

/// Whether the head that `named` a pre-warmed target begins a tenure above the predecessor it was staged on.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out == (named is Some && predecessor < named->Some_0.at()),
))]
pub fn begins_after(predecessor: u64, named: Option<Named>) -> bool {
    succeeds(predecessor, epoch_of(named))
}

// The areas state what a head names. The crate's own Verus build has no contract for it, and does not read this block.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl Serving {
    /// Joins the epoch of the writer that occupies a seat with the evidence that one head names it.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            out is Some == (occupied is Some && named is Some && occupied->Some_0 == named->Some_0.at()),
            out matches Some(serving) ==> occupied == Some(serving.at()),
    ))]
    pub fn read(occupied: Option<u64>, named: Option<Named>) -> Option<Self> {
        if !serves(occupied, epoch_of(named)) {
            return None;
        }
        match occupied {
            Some(epoch) => Some(Self { epoch }),
            None => None,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Serving {
    /// Whether the writer found serving is the one held at `epoch`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (self.at() == epoch),
    ))]
    pub fn holds(self, epoch: u64) -> bool {
        self.epoch == epoch
    }

    /// Evidence no head gave, for tests of what an installation requires.
    #[cfg(test)]
    pub fn fixture(epoch: u64) -> Self {
        Self { epoch }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Permit {
    /// Whether this permit covers the head at `version` of the writer `hot`, if that is another node.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == self.covers(version, *hot),
    ))]
    pub fn reaches(self, version: u64, hot: &[u8; 32]) -> bool {
        match &self {
            Permit::Own => false,
            Permit::Absent { version: at, writer } | Permit::Handed { version: at, writer } => *at == version && same_key(hot, writer),
            Permit::Unborn { version: at } => *at == version,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SealOver {
    /// Admits a seal by the node `me` over the observed head at `version`, which names the writer `hot`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match out {
            Some(over) => over.at() == version && over.is_pinned() == (permit is Handed)
                && may_replace(*me, version, hot, permit),
            None => !may_replace(*me, version, hot, permit),
        },
    ))]
    pub fn admit(me: &[u8; 32], version: u64, hot: Option<[u8; 32]>, permit: Permit) -> Option<Self> {
        let pinned = matches!(permit, Permit::Handed { .. });
        let admitted = match &hot {
            None => !pinned,
            Some(writer) => permit.reaches(version, writer) || (!pinned && same_key(writer, me)),
        };
        if admitted { Some(Self { version, pinned }) } else { None }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == self.at(),
    ))]
    pub fn version(self) -> u64 {
        self.version
    }

    /// Whether the seal must land on exactly this version. An unpinned one may prepare again over annex writes that
    /// changed no seal.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == self.is_pinned(),
    ))]
    pub fn pinned(self) -> bool {
        self.pinned
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SealedTenure {
    /// The tenure of the seal at version `sealed`, or `None` where [`admits`] refuses it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match out {
            Some(tenure) => tenure.at() == sealed && floor <= sealed && (!pinned || sealed == floor),
            None => !(floor <= sealed && (!pinned || sealed == floor)),
        },
    ))]
    pub fn select(sealed: u64, floor: u64, pinned: bool) -> Option<Self> {
        if admits(sealed, floor, pinned) {
            Some(Self { epoch: sealed })
        } else {
            None
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == self.at(),
    ))]
    pub fn epoch(self) -> u64 {
        self.epoch
    }

    /// Installs the writer that opened at `opened`: the head `observed` after the opening is still at the seal's own
    /// version, whose standing admitted the grant, and it finds the writer `serving` at that epoch.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match out {
            Some(tenure) => tenure.at() == self.at() && opened == self.at() && observed == self.at()
                && serving is Some && serving->Some_0.at() == self.at(),
            None => !(opened == self.at() && observed == self.at() && serving is Some && serving->Some_0.at() == self.at()),
        },
    ))]
    pub fn confirm(self, opened: u64, observed: u64, serving: Option<Serving>) -> Option<Tenure> {
        let serves = match serving { Some(serving) => serving.holds(self.epoch), None => false };
        if opened == self.epoch && observed == self.epoch && serves {
            Some(Tenure { epoch: self.epoch })
        } else {
            None
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Tenure {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == self.at(),
    ))]
    pub fn epoch(self) -> u64 {
        self.epoch
    }

    /// Installs the writer a fenced roll opened at `opened`, where it [`continues`] this tenure and a head finds it `serving`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match out {
            Some(tenure) => tenure.at() == opened && (!recorded || opened == self.at())
                && serving is Some && serving->Some_0.at() == opened,
            None => !((!recorded || opened == self.at()) && serving is Some && serving->Some_0.at() == opened),
        },
    ))]
    pub fn reseated(self, opened: u64, recorded: bool, serving: Option<Serving>) -> Option<Self> {
        let serves = match serving { Some(serving) => serving.holds(opened), None => false };
        if continues(self.epoch, opened, recorded) && serves {
            Some(Self { epoch: opened })
        } else {
            None
        }
    }

    /// A tenure no head confirmed, for tests of the residency around a seat.
    #[cfg(test)]
    pub fn fixture(epoch: u64) -> Self {
        Self { epoch }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_seal_below_the_floor_or_off_its_resume_selection_opens_no_tenure() {
        assert_eq!(floor(6), 7);
        assert_eq!(SealedTenure::select(6, 7, false), None);
        assert_eq!(SealedTenure::select(8, 7, true), None);
        assert_eq!(SealedTenure::select(8, 7, false).map(SealedTenure::epoch), Some(8));
        assert_eq!(SealedTenure::select(7, 7, true).map(SealedTenure::epoch), Some(7));
    }

    const ME: [u8; 32] = [1; 32];
    const OTHER: [u8; 32] = [2; 32];

    #[test]
    fn a_seat_replaces_a_parked_head_or_its_own_without_more_evidence() {
        for hot in [None, Some(ME)] {
            assert_eq!(SealOver::admit(&ME, 4, hot, Permit::Own), Some(SealOver { version: 4, pinned: false }));
        }
        assert_eq!(SealOver::admit(&ME, 4, Some(OTHER), Permit::Own), None);
    }

    #[test]
    fn another_nodes_writer_is_replaced_only_at_the_version_and_key_the_evidence_names() {
        let absent = |version, writer| SealOver::admit(&ME, 4, Some(OTHER), Permit::Absent { version, writer });
        assert_eq!(absent(4, OTHER).map(SealOver::version), Some(4));
        assert_eq!((absent(3, OTHER), absent(4, [3; 32])), (None, None));
        let unborn = |version| SealOver::admit(&ME, 4, Some(OTHER), Permit::Unborn { version });
        assert_eq!((unborn(4).map(SealOver::version), unborn(3)), (Some(4), None));
    }

    #[test]
    fn a_handoff_replaces_only_the_hot_head_it_pinned() {
        let handed = |hot, version| SealOver::admit(&ME, 4, hot, Permit::Handed { version, writer: OTHER });
        assert_eq!(handed(Some(OTHER), 4), Some(SealOver { version: 4, pinned: true }));
        assert_eq!(handed(Some(OTHER), 3), None);
        assert_eq!(handed(Some(ME), 4), None);
        assert_eq!(handed(None, 4), None, "a parked head was not handed off");
    }

    #[test]
    fn only_a_serving_writer_at_the_sealed_epoch_and_revision_is_installed() {
        let sealed = SealedTenure::select(8, 7, false).unwrap();
        let serving = |epoch| Some(Serving::fixture(epoch));
        assert_eq!(sealed.confirm(8, 8, serving(8)).map(Tenure::epoch), Some(8));
        assert_eq!(sealed.confirm(9, 8, serving(8)), None);
        assert_eq!(sealed.confirm(8, 9, serving(8)), None);
        assert_eq!(sealed.confirm(8, 8, serving(9)), None, "evidence of another epoch");
        assert_eq!(sealed.confirm(8, 8, None), None);
    }

    #[test]
    fn a_roll_keeps_the_tenure_a_scoped_head_records() {
        let held = Tenure::fixture(8);
        let serving = |epoch| Some(Serving::fixture(epoch));
        assert_eq!(held.reseated(8, true, serving(8)), Some(held));
        assert_eq!(held.reseated(9, true, serving(9)), None);
        assert_eq!(held.reseated(8, true, None), None);
        assert_eq!(held.reseated(9, false, serving(9)).map(Tenure::epoch), Some(9));
        assert_eq!(held.reseated(9, false, serving(8)), None);
    }

    #[test]
    fn a_seat_serves_only_at_the_epoch_the_head_named_it_at() {
        assert!(serves(Some(8), Some(8)));
        assert!(!serves(Some(8), Some(9)) && !serves(None, Some(8)) && !serves(Some(8), None) && !serves(None, None));
        assert!(succeeds(7, Some(8)) && !succeeds(8, Some(8)) && !succeeds(7, None));
    }

    #[test]
    fn a_controlled_act_runs_only_on_the_epoch_and_fact_it_was_decided_on() {
        let standing = |epoch, digest| Decision { epoch, basis: Basis::Standing([digest; 32]) };
        let segment = |epoch, id| Decision { epoch, basis: Basis::Segment(id) };
        assert!(authorizes(standing(8, 1), standing(8, 1)) && authorizes(segment(8, 5), segment(8, 5)));
        assert!(!authorizes(standing(8, 1), standing(9, 1)) && !authorizes(standing(8, 1), standing(8, 2)));
        assert!(!authorizes(segment(8, 5), segment(8, 6)) && !authorizes(segment(8, 5), standing(8, 5)));
    }
}

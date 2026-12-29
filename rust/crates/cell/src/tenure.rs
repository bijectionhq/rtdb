//! The ownership decisions of a writer seat: which epoch may take one, when an opened writer may be installed, and when the
//! standing still names it.
//!
//! [`SealOver`] is the only permission a seat seals with. Its fields are private, so a seal over another node's writer
//! needs the evidence that [`SealOver::admit`] checks at the head it replaces.
//!
//! [`Tenure`] is the only epoch a residency holds a seat under. Its field is private, so a seat enters residency only
//! through [`SealedTenure::confirm`], after the standing gave it to the writer. A roll of the log changes no tenure.
//! `verification/verus/seat_ownership` mounts this file and `RTDB.System.Multi.SeatOwnership` composes its decisions
//! with the register's tenures: two installed seats never both append, and a replaced seat never appends again.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The lowest writer epoch a seat may land at over a standing that retired every epoch through `retired_through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == (if retired_through == u64::MAX { retired_through as int } else { retired_through + 1 }),
))]
pub fn floor(retired_through: u64) -> u64 {
    if retired_through == u64::MAX { retired_through } else { retired_through + 1 }
}

/// Whether a writer that opened at `opened` may take the seat: it reaches `floor`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (floor <= opened),
))]
// lean-link: seat_ownership = RTDB.System.Multi.SeatOwnership.admits
pub fn admits(opened: u64, floor: u64) -> bool {
    floor <= opened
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

/// One head as a controlled act reads it: its writer epoch and the digest of the Standing it carries, from the same
/// observation.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: seat_ownership
pub struct Decision {
    pub epoch: u64,
    pub standing: [u8; 32],
}

/// Whether a controlled park still acts on the writer it was `decided` for: the `current` head records the same epoch and
/// the same Standing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (current.epoch == decided.epoch && current.standing@ == decided.standing@),
))]
// lean-link: seat_ownership = RTDB.System.Multi.SeatOwnership.authorizes
pub fn authorizes(decided: Decision, current: Decision) -> bool {
    current.epoch == decided.epoch && same_key(&current.standing, &decided.standing)
}

/// Whether the writer that a pre-warmed target `opened`, if it opened one, begins a tenure above the predecessor that the target
/// was staged on.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match opened { Some(current) => predecessor < current, None => false },
))]
// lean-link: seat_ownership = RTDB.System.Multi.SeatOwnership.succeeds
pub(crate) fn succeeds(predecessor: u64, opened: Option<u64>) -> bool {
    match opened {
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
    /// The predecessor that its own writer stopped and handed off.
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
/// It does not say that the old writer is silent. The log fences that writer when the next one opens, so nothing that it
/// sends after that is acknowledged. Every permit relies on that fence, and [`Permit::Unborn`] has no other evidence about
/// the writer.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct SealOver {
    version: u64,
}

/// The epoch of an admitted seal, before its writer opened. It installs nothing.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct SealedTenure {
    epoch: u64,
}

/// Evidence that the standing gives a node's own writer the seat, and at which epoch that writer opened. Only
/// [`Named::read`] forms it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Named {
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
}

impl SealedTenure {
    pub closed spec fn at(self) -> u64 { self.epoch }
}

impl Tenure {
    pub closed spec fn at(self) -> u64 { self.epoch }
}

impl Named {
    pub closed spec fn at(self) -> u64 { self.epoch }
}

impl Serving {
    pub closed spec fn at(self) -> u64 { self.epoch }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Named {
    /// `seated` is the key and the opening epoch of the writer that has the seat, and `me` the key of the asking node.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match seated {
            Some((key, epoch)) => out is Some == (key@ == me@) && (out matches Some(named) ==> named.at() == epoch),
            None => out is None,
        },
    ))]
    pub fn read(me: &[u8; 32], seated: Option<([u8; 32], u64)>) -> Option<Self> {
        match seated {
            Some((key, epoch)) => if same_key(&key, me) { Some(Self { epoch }) } else { None },
            None => None,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == self.at(),
    ))]
    fn epoch(self) -> u64 {
        self.epoch
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match named { Some(named) => Some(named.at()), None => None },
))]
fn epoch_of(named: Option<Named>) -> Option<u64> {
    match named {
        Some(named) => Some(named.epoch()),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Serving {
    /// Joins the epoch of the writer that occupies a seat with the evidence that one head names it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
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
            Some(over) => over.at() == version && may_replace(*me, version, hot, permit),
            None => !may_replace(*me, version, hot, permit),
        },
    ))]
    pub fn admit(me: &[u8; 32], version: u64, hot: Option<[u8; 32]>, permit: Permit) -> Option<Self> {
        let handed = matches!(permit, Permit::Handed { .. });
        let admitted = match &hot {
            None => !handed,
            Some(writer) => permit.reaches(version, writer) || (!handed && same_key(writer, me)),
        };
        if admitted { Some(Self { version }) } else { None }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == self.at(),
    ))]
    pub fn version(self) -> u64 {
        self.version
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SealedTenure {
    /// The tenure of the writer that opened at `opened`, or `None` where [`admits`] refuses it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match out {
            Some(tenure) => tenure.at() == opened && floor <= opened,
            None => opened < floor,
        },
    ))]
    pub fn select(opened: u64, floor: u64) -> Option<Self> {
        if admits(opened, floor) {
            Some(Self { epoch: opened })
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

    /// Installs the writer once the standing gave it the seat: it is `serving` at the epoch at which it opened.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match out {
            Some(tenure) => tenure.at() == self.at() && serving is Some && serving->Some_0.at() == self.at(),
            None => !(serving is Some && serving->Some_0.at() == self.at()),
        },
    ))]
    pub fn confirm(self, serving: Option<Serving>) -> Option<Tenure> {
        let serves = match serving { Some(serving) => serving.holds(self.epoch), None => false };
        if serves { Some(Tenure { epoch: self.epoch }) } else { None }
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
    fn a_writer_that_opened_below_the_floor_takes_no_seat() {
        assert_eq!(floor(6), 7);
        assert_eq!(SealedTenure::select(6, 7), None);
        assert_eq!(SealedTenure::select(8, 7).map(SealedTenure::epoch), Some(8));
    }

    const ME: [u8; 32] = [1; 32];
    const OTHER: [u8; 32] = [2; 32];

    #[test]
    fn a_seat_replaces_a_parked_head_or_its_own_without_more_evidence() {
        for hot in [None, Some(ME)] {
            assert_eq!(SealOver::admit(&ME, 4, hot, Permit::Own), Some(SealOver { version: 4 }));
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
    fn a_handoff_replaces_only_the_writer_that_it_names() {
        let handed = |hot, version| SealOver::admit(&ME, 4, hot, Permit::Handed { version, writer: OTHER });
        assert_eq!(handed(Some(OTHER), 4), Some(SealOver { version: 4 }));
        assert_eq!(handed(Some(OTHER), 3), None);
        assert_eq!(handed(Some(ME), 4), None);
        assert_eq!(handed(None, 4), None, "a parked head was not handed off");
    }

    #[test]
    fn only_a_writer_that_the_standing_seated_at_its_epoch_is_installed() {
        let opened = SealedTenure::select(8, 7).unwrap();
        assert_eq!(opened.confirm(Some(Serving::fixture(8))).map(Tenure::epoch), Some(8));
        assert_eq!(opened.confirm(Some(Serving::fixture(9))), None, "evidence of another epoch");
        assert_eq!(opened.confirm(None), None);
    }

    #[test]
    fn a_seat_serves_only_at_the_epoch_the_head_named_it_at() {
        assert!(serves(Some(8), Some(8)));
        assert!(!serves(Some(8), Some(9)) && !serves(None, Some(8)) && !serves(Some(8), None) && !serves(None, None));
        assert!(succeeds(7, Some(8)) && !succeeds(8, Some(8)) && !succeeds(7, None));
    }

    #[test]
    fn only_the_nodes_own_seat_names_its_writer() {
        assert_eq!(Named::read(&ME, Some((ME, 8))), Some(Named { epoch: 8 }));
        assert_eq!((Named::read(&ME, Some((OTHER, 8))), Named::read(&ME, None)), (None, None));
    }

    #[test]
    fn a_controlled_act_runs_only_on_the_epoch_and_fact_it_was_decided_on() {
        let standing = |epoch, digest| Decision { epoch, standing: [digest; 32] };
        assert!(authorizes(standing(8, 1), standing(8, 1)));
        assert!(!authorizes(standing(8, 1), standing(9, 1)) && !authorizes(standing(8, 1), standing(8, 2)));
    }
}

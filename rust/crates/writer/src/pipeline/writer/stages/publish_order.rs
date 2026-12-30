//! The publication order of one acknowledged group. The sending seat owns the group, its prefix installs, the writer that
//! admitted it is still the writer, the seat still owns it, and only then is the group acknowledged. The first stage starts from [`Settled`], which only the log's
//! acknowledgement of the group forms, and the last one, [`Released`], is what an applied answer needs. Every stage carries
//! that evidence itself, so it names the group's database, interval and epoch, and no stage of one group continues another.
//! Each stage is a token only this module constructs, and each transition consumes the token before it, so the type checker
//! carries the order through the asynchronous publish path and Verus checks every transition.
//!
//! A stage whose name ends in `Now` is perishable: another writer can end what it says. The others stay true
//! (`dev/architecture/evidence.md`).

#![allow(unexpected_cfgs)]

use super::rtdb_log::LogCursor;
use crate::acknowledged::Settled;
use rtdb_storage_encoding::coord::Lsn;
use rtdb_storage_encoding::coord::WriterEpoch;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The end that the log acknowledged to the seat that still held the append when this was taken.
pub(crate) struct HeldNow { database: rtdb_storage_encoding::coord::DatabaseId, epoch: WriterEpoch, through: Lsn }

/// The sending seat owned the group when this was taken.
pub(crate) struct OwnedNow { group: Settled }

/// The group's prefix was installed while its sending seat owned it.
pub(crate) struct Installed { group: Settled }

/// The installed group's writer epoch was this database's writer when this was taken.
pub(crate) struct AuthorizedNow { group: Settled }

/// The sending seat owned the authorized group again: only this stage may be acknowledged.
pub(crate) struct ConfirmedNow { group: Settled }

/// The writer's acknowledged end reached the group's own end: its receipts may be answered.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug)]
pub(crate) struct Released { group: Settled }

#[cfg(verus_keep_ghost)]
verus! {
    /// The acknowledged end of the writer of epoch `epoch` after one step from `prior`: the seat serving under `serving`
    /// acknowledges the confirmed group ending at `through` under `group_epoch`. Only a step the seat serves under the
    /// writer's epoch, for a group of that epoch, at or past the end, moves it. [`ConfirmedNow::acknowledge`] takes exactly
    /// this step; link area `acknowledged_end` proves it equal to Lean `RTDB.System.SuccessorCut.ackMove`.
    // lean-link: acknowledged_end = RTDB.System.SuccessorCut.ackMove
    pub(crate) open spec fn ack_move(epoch: u64, prior: u64, serving: Option<u64>, through: u64, group_epoch: u64) -> u64 {
        if serving == Some(epoch) && group_epoch == epoch && prior <= through { through } else { prior }
    }

    /// The number of the epoch a seat serves under, as [`ack_move`] takes it.
    pub(crate) open spec fn served(serving: Option<WriterEpoch>) -> Option<u64> {
        match serving { Some(epoch) => Some(epoch.0), None => None }
    }

    impl HeldNow {
        pub(crate) closed spec fn owner(self) -> rtdb_storage_encoding::coord::DatabaseId { self.database }
        pub(crate) closed spec fn tenure(self) -> WriterEpoch { self.epoch }
        pub(crate) closed spec fn at(self) -> Lsn { self.through }
    }

    /// The seat holds exactly this group.
    pub(crate) open spec fn holds_group(held: HeldNow, group: Settled) -> bool {
        held.owner() == group.owner() && held.tenure() == group.tenure() && held.at() == group.end()
    }

    impl OwnedNow {
        pub(crate) closed spec fn group(self) -> Settled { self.group }
    }

    impl Installed {
        pub(crate) closed spec fn group(self) -> Settled { self.group }
    }

    impl AuthorizedNow {
        pub(crate) closed spec fn group(self) -> Settled { self.group }
    }

    impl ConfirmedNow {
        pub(crate) closed spec fn group(self) -> Settled { self.group }
    }

    impl Released {
        pub(crate) closed spec fn group(&self) -> Settled { self.group }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl HeldNow {
    /// The caller asked the seat whether it still owns the append acknowledged by this cursor.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.owner() == end.spec_database(),
        out.tenure() == epoch,
        out.at() == end.spec_through(),
    ))]
    pub(crate) fn of(end: &LogCursor, epoch: WriterEpoch) -> Self {
        Self::from_position(end.database(), epoch, end.through())
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.owner() == database,
        out.tenure() == epoch,
        out.at() == through,
    ))]
    pub(super) fn from_position(
        database: rtdb_storage_encoding::coord::DatabaseId, epoch: WriterEpoch, through: Lsn,
    ) -> Self {
        Self { database, epoch, through }
    }

    #[cfg(test)]
    pub(crate) fn fixture(group: &Settled) -> Self { Self::from_position(group.database(), group.epoch(), group.through()) }
}

/// The sending seat owns the acknowledged group exactly when the end it holds now is this group's: the same database, writer
/// epoch and end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == holds_group(held, *group),
        out matches Some(owned) ==> owned.group() == *group,
))]
pub(crate) fn owned(group: &Settled, held: HeldNow) -> Option<OwnedNow> {
    if held.database.same(group.database()) && held.epoch.0 == group.epoch().0 && held.through.0 == group.through().0 { Some(OwnedNow { group: *group }) } else { None }
}

/// Whether the seat's speculation may apply the group in place of a replay: only where promotion is allowed, every
/// anchor of the group is a witnessed time, and the occupant serves under the group's own writer epoch with its
/// acknowledged end at the applied head. A speculation of another writer, or one behind or ahead of the head, staged
/// other frames than those that follow the installed prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> allowed && witnessed_only && serves,
        out ==> occupant.0 == group_epoch.0 && acknowledged.0 == head.0,
        allowed && witnessed_only && serves && occupant.0 == group_epoch.0 && acknowledged.0 == head.0 ==> out,
))]
pub(crate) fn promotes(
    allowed: bool, witnessed_only: bool, serves: bool, occupant: WriterEpoch, group_epoch: WriterEpoch, acknowledged: Lsn,
    head: Lsn,
) -> bool {
    allowed && witnessed_only && serves && occupant.0 == group_epoch.0 && acknowledged.0 == head.0
}

/// How an applied group's receipts reach the writer's pipeline.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PublicationKind {
    /// A frame reloads the writer's fold: the pipeline is rebuilt from the installed prefix.
    Reload,
    /// One receipt was applied for every frame and every anchor is a witnessed time: the receipts are answered as applied.
    Applied,
    /// Otherwise the group's anchors are folded into the pipeline again.
    Anchored,
}

/// The publication of a group whose application gave a receipt for every frame exactly when `complete`. A reload carrier
/// always reloads. Receipts are answered as applied only when the group is complete and every anchor is a witnessed
/// time, so a group answered in part, or one whose anchors move the pipeline, is folded again.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        reload ==> (out matches PublicationKind::Reload),
        (out matches PublicationKind::Applied) ==> !reload && complete && witnessed_only,
        !reload && complete && witnessed_only ==> (out matches PublicationKind::Applied),
        (out matches PublicationKind::Anchored) ==> !reload && !(complete && witnessed_only),
))]
pub(crate) fn publication_kind(reload: bool, complete: bool, witnessed_only: bool) -> PublicationKind {
    if reload {
        PublicationKind::Reload
    } else if complete && witnessed_only {
        PublicationKind::Applied
    } else {
        PublicationKind::Anchored
    }
}

impl OwnedNow {
    /// The only way to the installed stage: called once the owned group's prefix is installed.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.group() == self.group(),
    ))]
    pub(crate) fn installed(self) -> Installed { Installed { group: self.group } }
}

impl Installed {
    /// Admits the installed group only while `current`, the database's writer epoch, is the group's own.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (current == Some(self.group().tenure())),
            out matches Some(authorized) ==> authorized.group() == self.group(),
    ))]
    pub(crate) fn authorized(self, current: Option<WriterEpoch>) -> Option<AuthorizedNow> {
        match current {
            Some(epoch) if epoch.0 == self.group.epoch().0 => Some(AuthorizedNow { group: self.group }),
            _ => None,
        }
    }
}

impl AuthorizedNow {
    /// Confirms the group with a fresh ownership token of the same group, taken after its prefix was installed.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (owned.group() == self.group()),
            out matches Some(confirmed) ==> confirmed.group() == self.group(),
    ))]
    pub(crate) fn confirmed(self, owned: OwnedNow) -> Option<ConfirmedNow> {
        if owned.group.same(&self.group) { Some(ConfirmedNow { group: self.group }) } else { None }
    }
}

impl ConfirmedNow {
    /// The acknowledged end after acknowledging the confirmed group on the writer the seat serves under epoch
    /// `serving`, whose end is `acknowledged`: only the writer serving under the group's own epoch acknowledges it, and
    /// its end never moves back. A withdrawn writer is served under no epoch, so its end stays where it withdrew.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (serving == Some(self.group().tenure()) && acknowledged.0 <= self.group().end().0),
            out matches Some(end) ==> end == self.group().end(),
            (match out { Some(end) => end.0, None => acknowledged.0 }) == ack_move(
                self.group().tenure().0, acknowledged.0, served(serving), self.group().end().0, self.group().tenure().0,
            ),
    ))]
    pub(crate) fn acknowledge(&self, serving: Option<WriterEpoch>, acknowledged: Lsn) -> Option<Lsn> {
        match serving {
            Some(epoch) if epoch.0 == self.group.epoch().0 && acknowledged.0 <= self.group.through().0 =>
                Some(self.group.through()),
            _ => None,
        }
    }

    /// Releases the group's own receipts once `acknowledged`, the serving writer's acknowledged end, is the group's own
    /// end.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (acknowledged == self.group().end()),
            out matches Some(released) ==> released.group() == self.group(),
    ))]
    pub(crate) fn released(self, acknowledged: Lsn) -> Option<Released> {
        if acknowledged.0 == self.group.through().0 { Some(Released { group: self.group }) } else { None }
    }
}

impl Released {
    /// What an entry's version is above its position, on the group's own line.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.group().line()))]
    pub(crate) fn offset(&self) -> i64 { self.group.offset() }

    /// The database whose log took the group.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.group().owner()))]
    pub(crate) fn database(&self) -> rtdb_storage_encoding::coord::DatabaseId { self.group.database() }

    /// Whether `position` is one of the released group's own entries.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (self.group().start().0 < position.0 <= self.group().end().0),
    ))]
    pub(crate) fn holds(&self, position: Lsn) -> bool {
        self.group.before().0 < position.0 && position.0 <= self.group.through().0
    }

    /// The group's first and last position. Only positions the group holds are answered through it, so an interval
    /// that is empty, which no acknowledged group has, answers nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures self.group().start().0 < self.group().end().0 ==>
            out.0.0 == self.group().start().0 + 1 && out.1 == self.group().end(),
    ))]
    pub(crate) fn interval(&self) -> (Lsn, Lsn) { (Lsn(self.group.before().0.saturating_add(1)), self.group.through()) }
}

#[test]
fn a_group_is_confirmed_only_by_its_own_databases_ownership() {
    use crate::acknowledged::{Cut, Frame, bind};
    use rtdb_storage_encoding::coord::DatabaseId;
    let group = |database| {
        let cut = Cut { database: DatabaseId([database; 16]), epoch: WriterEpoch(5), through: Lsn(11), offset: 0 };
        let frame = Frame::new((Lsn(11), WriterEpoch(5)), 1, [1; 32]);
        bind(cut, Lsn(11), vec![frame], [7; 32], |stamp| *stamp).unwrap().settled()
    };
    let owns = |group: &Settled| owned(group, HeldNow::fixture(group)).unwrap();
    let authorized = |group: &Settled| owns(group).installed().authorized(Some(WriterEpoch(5))).unwrap();
    let (mine, other) = (group(1), group(2));
    assert!(owned(&mine, HeldNow::from_position(mine.database(), WriterEpoch(6), mine.through())).is_none());
    assert!(owned(&mine, HeldNow::from_position(mine.database(), mine.epoch(), Lsn(10))).is_none());
    assert!(owned(&mine, HeldNow::fixture(&other)).is_none(), "the seat of another database holds other records");
    assert!(authorized(&mine).confirmed(owns(&other)).is_none(), "another database, same end and epoch");
    let released = authorized(&mine).confirmed(owns(&mine)).unwrap().released(Lsn(11)).unwrap();
    assert_eq!((released.database(), released.interval()), (DatabaseId([1; 16]), (Lsn(11), Lsn(11))));
}

//! Storage projection for the reclamation kernel's disposal decision.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod disposal_evidence_w50_step;
pub(in crate::passes) mod uncertified;

use rtdb_reclaim_ledger::deadline::RetirementClock;
use super::{Reclamation, lineage};
use rtdb_unit_contract::key::ObjectKey;
use rtdb_erase_ledger::masking_mark::ClosedMark;
use rtdb_unit_store::{lineage::{fork_fence::{self, ForkFence}, owed_erase, unread::{self, DisposedUnread}}, birth_records};
use rtdb_fold_persisted::domain_reclaim::EndedDatabase;
use rtdb_reclaim::{
    CheckedEnding, DisposalAdmission, DisposalEvidence, DisposalObservation, DisposalRead,
    Coverage, DisposalVerdict, FamilyReaders, LineageEvidence, RecordedEnding,
    UnreadEvidence, Witness, disposal_verdict,
};
use std::{collections::BTreeSet, sync::Mutex};
use rtdb_reclaim_ledger::{collection::CollectionRecords, collection::{ContinuedLoss, DisposalEnd, FinalRetirement, Tombstone}};
use rtdb_unit_contract::{collection_kind::{CollectionKind, OnDisposal}, scoped_path::ScopedObjectPath, unit_name::KeyFamily};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use uncertified::{Accounting, Asked, Undecided, UnreadHistory};

use rtdb_gc::{coverage::StoredGenerations, disposal_evidence_step::{self as step, Fork, Import}, disposal_evidence_w29_step as records_step};

#[derive(Clone, Copy)]
pub(in crate::passes) enum Ending {
    Terminal(EndedDatabase),
    Loss { lost: ContinuedLoss, successor_ended: Option<EndedDatabase> },
    Recorded,
}

/// What the order of a drop and its closed masking mark can say about generations that nothing certifies.
pub(in crate::passes) struct UnreadInquiry {
    pub(in crate::passes) ended: EndedDatabase,
    pub(in crate::passes) expected_version: Option<u64>,
    pub(in crate::passes) over_restore: bool,
    pub(in crate::passes) mark: Option<ClosedMark>,
}

/// Why a drop with an uncertified range stays, and what ends the wait. [`std::fmt::Display`] says both.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum UnreadWait {
    MissingOrder,
    /// This storage domain has no masking marks to close, or the database lost its own.
    MaskingMark,
    /// The stored roots and packs reach past the checked end.
    StoredPastEnd,
    /// The database was born and has no birth record, so nobody knows its fork family.
    Birth,
    /// The fork family is unreadable, or its register does not list the database.
    Family,
    /// A fork of the database, or of a relative that ended, is still under way.
    PendingBirth,
    /// The drop retains the database, so forks of it are still admitted and nobody can say who will read it.
    StillForkable,
    /// The log holds an erase that the living relatives never got, nobody has published it yet for the reason `code` gives,
    /// and nothing says that this lasts.
    OwedErase { code: String },
    /// The database lost its masking mark, and a fence instance it issued still stands. Only a closed mark settles it.
    HoldInstance,
    /// The last records open, so what kept this pass from certifying them has passed.
    Tail,
    Records(Undecided),
    /// The dropped database left `holds` retention holds on `units` units, and somebody may have been told that they were placed.
    UnconfirmedHolds { holds: usize, units: usize },
    /// The record of the retention holds that the dropped database left can not be read, or takes no more, with `code`.
    UnconfirmedHoldsUnread { code: String },
    /// The ended database left legal holds that no clear and current decision covers.
    HoldRelease,
    /// Nobody can read where the successor of this declared loss starts: reading its End fails with `code`, or no
    /// record of the loss is kept.
    LossStart { code: Option<String> },
    /// `claims` uploads of the ended database are not settled, `object` among them.
    Uploads { object: ObjectKey, claims: usize },
    Unavailable { code: String },
}

const CERTIFICATION: &str = "It can finish only once every generation is certified.";

impl UnreadWait {
    fn reason(&self) -> &'static str {
        match self {
            Self::MissingOrder => "The selected drop record could not be confirmed.",
            Self::MaskingMark => "The database has no masking mark that could be closed, so an erase can still be under way.",
            Self::StoredPastEnd => "The stored generations reach past the end of the log.",
            Self::Birth => "The database has no birth record, so its fork family and lineage key are unknown.",
            Self::Family => "The members of the fork family are not all known. It continues once the family's register can be read and lists the database.",
            Self::PendingBirth => "A child birth is pending. Disposal waits for its outcome.",
            Self::StillForkable => "The drop retains the database, and until that hold ends it can still be forked. It continues then.",
            Self::OwedErase { .. } => "The log may hold an erase that the living relatives never got, and publishing it was refused",
            Self::HoldInstance => "A fence instance that the database issued still stands, and the database has no masking mark that could be closed to settle it.",
            Self::Tail => "The last records open, but this pass could not certify them.",
            Self::Records(..) => "The records from position",
            Self::UnconfirmedHolds { .. } => "The dropped database left",
            Self::UnconfirmedHoldsUnread { .. } => "The record `lineage/<database>/unconfirmed-holds` of the retention holds that the dropped database left failed",
            Self::HoldRelease => "The selected End could not be confirmed for release.",
            Self::LossStart { .. } => "The record of this declared loss does not say where its successor starts, because",
            Self::Uploads { .. } => "uploads of the ended database are not settled",
            Self::Unavailable { .. } => "The uncertified range could not be judged",
        }
    }

    fn fmt_storage(&self, f: &mut std::fmt::Formatter<'_>, reason: &str) -> std::fmt::Result {
        match self {
            Self::UnconfirmedHolds { holds, units } => write!(f, "{reason} {holds} retention holds on {units} units, and a caller may have been told \
                        that they were placed. Until somebody decides, every fork of it refuses each write to one of these \
                        units (`rtdb.error/busy-erasure-fenced` or `rtdb/hold-gated`) and each restore. Every other write goes on. Only the hold \
                        decision in the order of the drop can end this. \
                        The record `lineage/<database>/unconfirmed-holds` names the units by their digests."),
            Self::UnconfirmedHoldsUnread { code } => write!(f, "{reason} ({code}). \
                        An outage explains one such pass. While it fails, nobody knows which units the record named. So \
                        every fork of the database refuses each write (`rtdb.error/busy-erasure-fenced`), and a hold of the database that still \
                        stands in the family's fence slot stops every other hold and restore of the family. A person puts the object back from a version of the bucket, or the hold \
                        decision in the order of the drop writes the record anew."),
            Self::Uploads { object, claims } => write!(f, "{claims} {reason}, {object} among them. \
                        An upload settles once the lease of its writer and the leases of its keys have ended, which takes up to about \
                        15 minutes after a drop, with an answer from the provider or without one. If this message repeats for longer, \
                        a person must find out why the pass keeps this upload."),
            Self::MissingOrder | Self::MaskingMark | Self::StoredPastEnd | Self::Birth
            | Self::Family | Self::PendingBirth | Self::StillForkable | Self::HoldInstance | Self::Tail
            | Self::HoldRelease | Self::Records(..) | Self::LossStart { .. } | Self::OwedErase { .. }
            | Self::Unavailable { .. } => f.write_str(reason),
        }
    }

    fn fmt_recovery(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Birth => write!(f, " RTDB writes the record before the first root and deletes it only after an admitted disposal, so it was lost or removed. \
                        A person must look in the storage bucket for the object whose name ends in `family/` and the database id without hyphens, \
                        and find out what deleted it and what else is missing. If a bucket version or a backup still has that object, put back \
                        exactly those bytes under the same name, and the next pass goes on. No other order ends this wait: do not write the \
                        record by hand, and do not repeat the drop."),
            Self::Tail => write!(f, " An outage explains one such pass. \
                        If this message repeats, the cause lasts and more passes do not end the wait: the warning \"The last records of a \
                        dropped database did not open\" carries its error code, and a person must act on it."),
            Self::HoldRelease => write!(f, " The database and the units of its holds are kept. \
                        A person puts a failed record back from a version of the bucket, or the custodian of the legal holds decides."),
            Self::PendingBirth | Self::StillForkable | Self::OwedErase { .. } | Self::Records(..)
            | Self::UnconfirmedHolds { .. } | Self::UnconfirmedHoldsUnread { .. } | Self::LossStart { .. }
            | Self::Uploads { .. } | Self::Unavailable { .. } | Self::MissingOrder | Self::StoredPastEnd
            | Self::Family | Self::MaskingMark | Self::HoldInstance => Ok(()),
        }
    }

    fn fmt_remedy(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let never = "Nothing in RTDB can end this wait, so the database is kept until a person decides about it.";
        match self {
            Self::MissingOrder | Self::StoredPastEnd | Self::Family => write!(f, " {CERTIFICATION}"),
            Self::MaskingMark => write!(f, " {CERTIFICATION} {never}"),
            Self::HoldInstance => write!(f, " {never}"),
            Self::PendingBirth | Self::StillForkable | Self::OwedErase { .. } | Self::Records(..)
            | Self::UnconfirmedHolds { .. } | Self::UnconfirmedHoldsUnread { .. } | Self::LossStart { .. }
            | Self::Uploads { .. } | Self::Unavailable { .. } | Self::Birth | Self::Tail | Self::HoldRelease =>
                self.fmt_recovery(f),
        }
    }
}

impl std::fmt::Display for UnreadWait {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let reason = self.reason();
        match self {
            Self::OwedErase { code } | Self::Unavailable { code } => write!(f, "{reason} ({code}). The next pass tries again."),
            Self::Records(Undecided { from, through, code }) => write!(f, "{reason} {from} through {through} can not be read ({code}), and the \
                        log does not say that they are gone for good. The next pass reads them again. If this message repeats, the cause \
                        lasts, and a person must act on it. {CERTIFICATION}"),
            Self::LossStart { code } => fmt_loss_start(f, reason, code.as_deref()),
            Self::UnconfirmedHolds { .. } | Self::UnconfirmedHoldsUnread { .. } | Self::Uploads { .. }
            | Self::MissingOrder | Self::MaskingMark | Self::StoredPastEnd | Self::Birth
            | Self::Family | Self::PendingBirth | Self::StillForkable | Self::HoldInstance | Self::Tail
            | Self::HoldRelease => self.fmt_storage(f, reason),
        }?;
        self.fmt_remedy(f)
    }
}

fn fmt_loss_start(f: &mut std::fmt::Formatter<'_>, reason: &str, code: Option<&str>) -> std::fmt::Result {
    write!(f, "{reason} ")?;
    match code {
        Some(code) => write!(f, "reading it failed ({code}). An outage explains one such pass. If this message repeats, the \
            cause lasts. ")?,
        None => write!(f, "none is kept. ")?,
    }
    write!(f, "Everything that is left of the lost database is kept, nothing says which pins it lost, and erases \
        that its log may contain are not proven complete. Passes go on once the log verifies the proof that the cell \
        recorded with the declaration. If that record is damaged, put its exact bytes back from a copy. Without such a copy nothing \
        ends this wait, also no order, and the lost log and its files stay for good. The \
        successor serves all the same.")
}


/// What one reading of the evidence found beside the verdict.
pub(in crate::passes) enum Finding {
    /// The incident of an accounted range that is not stored yet.
    Incident(DisposedUnread),
    Waits(UnreadWait),
}

struct Reader<'a, 'storage> {
    reclamation: &'a Reclamation<'storage>,
    ending: Ending,
    inquiry: Option<&'a UnreadInquiry>,
    finding: Mutex<Option<Finding>>,
}

pub(in crate::passes) async fn verdict(
    reclamation: &Reclamation<'_>, database: Uuid, ending: Ending,
) -> Result<DisposalVerdict> {
    let reader = Reader { reclamation, ending, inquiry: None, finding: Mutex::new(None) };
    Ok(disposal_verdict(&DisposalEvidence::read(database, &reader).await?))
}

/// The verdict on a checked end whose order is at hand, with the incident that [`DisposalVerdict::RecordUnread`] asks for
/// or the reason why an uncertified range waits.
pub(in crate::passes) async fn ordered_verdict(
    reclamation: &Reclamation<'_>, inquiry: &UnreadInquiry,
) -> Result<(DisposalVerdict, Option<Finding>)> {
    let reader = Reader { reclamation, ending: Ending::Terminal(inquiry.ended), inquiry: Some(inquiry), finding: Mutex::new(None) };
    let verdict = disposal_verdict(&DisposalEvidence::read(inquiry.ended.database(), &reader).await?);
    Ok((verdict, reader.finding.into_inner().unwrap_or_else(std::sync::PoisonError::into_inner)))
}

/// Who else can still read through an ended database.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::passes) enum Relatives {
    /// Every other member of the fork family that is not itself admitted to disposal. Whoever is born later and reads through
    /// the database descends from one of them.
    Named(BTreeSet<Uuid>),
    /// The database is not closed to new readers yet.
    Open,
    /// A fork is under way, or a child stands in one register and not in the other.
    UnderWay,
    /// The family's register does not list the database, or nothing says where its founder was born.
    Unlisted,
}

impl Relatives {
    pub(in crate::passes) fn wait(&self) -> Option<UnreadWait> {
        match self {
            Self::Named(_) => None,
            Self::Open => Some(UnreadWait::StillForkable),
            Self::UnderWay => Some(UnreadWait::PendingBirth),
            Self::Unlisted => Some(UnreadWait::Family),
        }
    }
}

/// Who else reads through `database`. The one order that misses nobody:
///
/// 1. [`lineage::close_to_readers`] closed the database, in the register that admits every fork of it. The caller did that
///    before; here it is only required. Each ended relative on the way down closed for its own disposal.
/// 2. The register of the database, and of each such relative, says who was forked from it. After the close that list can
///    only shrink.
/// 3. The family's permanent register is read last. A child is entered there before its link is, so it names each child of
///    step 2. A child that only step 2 names is under way. One that only the register names never linked and never can, so
///    its id is spent here.
///
/// The founder of a family imported from a lost region was never born here, and its register lists each import instead. Two
/// imports of one family hold copies of the same rows, so each is a relative of the other. A member that only the lost region
/// had reads nothing here: what that region still stores is the wait of [`birth_records::replaced_regions`].
pub(in crate::passes) async fn relatives(store: &UnitStore, records: &CollectionRecords<'_>, database: Uuid) -> Result<Relatives> {
    let (mut ended, mut living) = (BTreeSet::from([database]), BTreeSet::new());
    let mut pending = vec![database];
    while let Some(member) = pending.pop() {
        let forks = match closed_forks(store, member, database).await? {
            Ok(forks) => forks,
            Err(wait) => return Ok(wait),
        };
        place_forks(records, forks, &mut ended, &mut living, &mut pending).await?;
    }
    registered_relatives(store, records, database, &ended, living).await
}

async fn closed_forks(
    store: &UnitStore, member: Uuid, database: Uuid,
) -> Result<std::result::Result<BTreeSet<Uuid>, Relatives>> {
    let mut forks = lineage::forks_of_closed(store, member).await?;
    if member != database {
        while matches!(forks, lineage::Forks::Open) {
            // Its disposal is admitted for good, so closing it takes nothing from it.
            lineage::close_to_readers(store, member).await?;
            forks = lineage::forks_of_closed(store, member).await?;
        }
    }
    Ok(fork_result(forks))
}

fn fork_result(forks: lineage::Forks) -> std::result::Result<BTreeSet<Uuid>, Relatives> {
    match forks {
        lineage::Forks::Born(forks) => Ok(forks),
        lineage::Forks::UnderWay => Err(Relatives::UnderWay),
        lineage::Forks::Open => Err(Relatives::Open),
    }
}

/// Enters each fork of an ended relative with those that live or those that ended. The forks of the latter are asked for next.
async fn place_forks(
    records: &CollectionRecords<'_>, forks: BTreeSet<Uuid>, ended: &mut BTreeSet<Uuid>, living: &mut BTreeSet<Uuid>, pending: &mut Vec<Uuid>,
) -> Result<()> {
    for fork in forks {
        match step::fork(records.disposal_admitted(fork).await?, ended.contains(&fork)) {
            Fork::Living => { living.insert(fork); }
            Fork::Ended => {
                ended.insert(fork);
                pending.push(fork);
            }
            Fork::Known => {}
        }
    }
    Ok(())
}

/// Whether anything says where the founder of the family was born: here, or in a region that was lost.
async fn founder_is_known(store: &UnitStore, database: Uuid, founder: Uuid, imported: bool) -> Result<bool> {
    if imported {
        Ok(!birth_records::replaced_regions(store, database).await?.is_empty())
    } else {
        Ok(birth_records::lineage_of(store, founder).await? == founder)
    }
}

/// Adds to `living` each member of the family's permanent register that no walk placed and that can still read.
async fn registered_relatives(
    store: &UnitStore, records: &CollectionRecords<'_>, database: Uuid, ended: &BTreeSet<Uuid>, living: BTreeSet<Uuid>,
) -> Result<Relatives> {
    let founder = birth_records::lineage_of(store, database).await?;
    let imported = !birth_records::has_birth(store, founder).await?;
    if !founder_is_known(store, database, founder, imported).await? { return Ok(Relatives::Unlisted); }
    let mut members: BTreeSet<Uuid> = lineage::descendants(store, founder).await?.into_iter().collect();
    if !imported { members.insert(founder); }
    if !members.contains(&database) { return Ok(Relatives::Unlisted); }
    if !living.is_subset(&members) { return Ok(Relatives::UnderWay); }
    imported_relatives(store, records, ended, living, imported, members).await
}

async fn imported_relatives(
    store: &UnitStore, records: &CollectionRecords<'_>, ended: &BTreeSet<Uuid>, mut living: BTreeSet<Uuid>,
    imported: bool, members: BTreeSet<Uuid>,
) -> Result<Relatives> {
    for member in members {
        match standing(store, records, member, imported, ended, &living).await? {
            Import::Relative => { living.insert(member); }
            Import::UnderWay => return Ok(Relatives::UnderWay),
            Import::Absent => {}
        }
    }
    Ok(Relatives::Named(living))
}

/// What a registered member is to the database. One that is placed already adds nothing, like one that is absent.
async fn standing(
    store: &UnitStore, records: &CollectionRecords<'_>, member: Uuid, imported: bool, ended: &BTreeSet<Uuid>, living: &BTreeSet<Uuid>,
) -> Result<Import> {
    if records_step::is_placed(ended.contains(&member), living.contains(&member)) || records.disposal_admitted(member).await? {
        return Ok(Import::Absent);
    }
    let recorded = lineage::lineage(store, member).await?;
    // A spent id was refused at its birth or has ended.
    if recorded.birth_refused() { return Ok(Import::Absent); }
    imported_standing(store, member, imported, ended, recorded.parent()).await
}

async fn imported_standing(
    store: &UnitStore, member: Uuid, imported: bool, ended: &BTreeSet<Uuid>, parent: Option<Uuid>,
) -> Result<Import> {
    // An import that is not born yet, or never will be. It is born from the image of the lost region, not through a
    // database of this one. One that has a root lost its birth record, and is a relative like any other.
    if step::may_be_unborn(imported, parent.is_some()) {
        let seen = lineage::member_seen(store, member).await?;
        let import = step::import(seen.recorded, seen.rooted, seen.begun, seen.spent);
        if import != Import::Relative { return Ok(import); }
    }
    // An attempt that stopped before its link, on a parent that now takes none. Its id is spent, so that no retry waits
    // on it and no list names it as a reader.
    if step::stopped(parent.map(|parent| ended.contains(&parent))) {
        return Ok(if lineage::forget_unborn(store, member).await? { Import::Absent } else { Import::UnderWay });
    }
    Ok(Import::Relative)
}

/// The living relatives of `database`, or the wait that stands where nobody can name them.
async fn named_relatives(store: &UnitStore, database: Uuid) -> std::result::Result<BTreeSet<Uuid>, UnreadWait> {
    match relatives(store, &CollectionRecords::new(store), database).await {
        Ok(Relatives::Named(relatives)) => Ok(relatives),
        Ok(unknown) => Err(unknown.wait().unwrap_or(UnreadWait::Family)),
        Err(error) => Err(UnreadWait::Unavailable { code: error.code.name.to_string() }),
    }
}

/// What the stored incident says once the disposal was admitted. Admission already judged this record, and nothing it rests on
/// can change after it.
fn admitted_unread(stored: Option<DisposedUnread>, ending: &RecordedEnding) -> UnreadEvidence {
    let RecordedEnding::Terminal { end } = ending else { return UnreadEvidence::unknown() };
    match stored.filter(|record| step::of_end(Some(record.end), *end)) {
        Some(record) => UnreadEvidence {
            recorded: true, selected: true, mark_closed: true, readers: readers(&record.relatives), accounted: true,
        },
        None => UnreadEvidence::unknown(),
    }
}

/// The range of a drop that nothing certifies, with what its order and its closed mark say about it.
struct Uncertified {
    database: Uuid,
    end: u64,
    ranges: Vec<(u64, u64)>,
    expected_version: u64,
    mark: ClosedMark,
    relatives: BTreeSet<Uuid>,
}

impl Uncertified {
    /// Whether the stored incident is the one that this pass would write.
    fn is_recorded(&self, stored: &DisposedUnread) -> bool {
        step::incident_stands(unread::covers(stored, self.end, &self.ranges, &self.relatives), stored.expected_version == self.expected_version,
            stored.erased_through == self.mark.erase())
    }

    /// Whether an erase that the mark closed over is on record with every relative it still concerns. It concerns nobody where
    /// no relative is left, and then no record is read.
    async fn erase_is_flagged(&self, store: &UnitStore) -> Result<bool> {
        if self.relatives.is_empty() { return Ok(false); }
        Ok(owed_erase::of(store, self.database).await?.is_some_and(|record| owed_erase::covers(&record, self.end, &self.relatives)))
    }

    /// The incident of this range, whose log was read as far as `history` says.
    fn incident(self, history: UnreadHistory, last_masking: u64) -> DisposedUnread {
        DisposedUnread {
            database: self.database, end: self.end, uncertified: self.ranges, not_asked: history.not_asked,
            unreadable: history.unreadable, expected_version: self.expected_version, erased_through: self.mark.erase(),
            last_masking, relatives: self.relatives,
        }
    }
}

/// A selected terminal record governs only its own database.
pub(in crate::passes) async fn hold_ruling(store: &UnitStore, inquiry: &UnreadInquiry) -> Result<fork_fence::HoldRuling> {
    let database = inquiry.ended.database();
    let DisposalEnd::Dropped { end } = inquiry.ended.ending() else { return Ok(fork_fence::HoldRuling::NeverOpened) };
    let incident = CollectionRecords::new(store).disposal_admitted(database).await?
        && step::of_end(unread::of(store, database).await?.map(|record| record.end), end);
    Ok(if disposal_evidence_w50_step::hold_current(incident, inquiry.expected_version.is_some()) {
        fork_fence::HoldRuling::Decided { current: true }
    } else {
        fork_fence::HoldRuling::Unknown
    })
}

impl Reader<'_, '_> {
    fn found(&self, finding: Finding) {
        *self.finding.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(finding);
    }

    /// Nothing is known, so the database is kept for the reason `wait` gives.
    fn waits(&self, wait: UnreadWait) -> UnreadEvidence {
        self.found(Finding::Waits(wait));
        UnreadEvidence::unknown()
    }

    /// Judges an uncovered range of a drop. Whatever cannot be read is unknown, which keeps the database.
    async fn unread(
        &self, database: Uuid, admission: &DisposalAdmission, generations: &StoredGenerations, held_from: Option<u64>,
    ) -> Result<UnreadEvidence> {
        let stored = unread::of(self.reclamation.storage.store().as_ref(), database).await?;
        let uncovered = |inquiry: &UnreadInquiry, end: u64| {
            // A restore appends exactly one record after its parked base, and may have stored it before the Drop.
            generations.uncovered(end, end.saturating_add(u64::from(inquiry.over_restore)), held_from)
        };
        match (admission, self.inquiry.and_then(|inquiry| match inquiry.ended.ending() {
            DisposalEnd::Dropped { end } => Some((inquiry, end)),
            _ => None,
        })) {
            (DisposalAdmission::Retired(ending) | DisposalAdmission::Tombstoned(ending), _) => Ok(admitted_unread(stored, ending)),
            (DisposalAdmission::Pending(_), Some((inquiry, end))) =>
                self.ordered_unread(database, inquiry, stored, uncovered(inquiry, end), end).await,
            (DisposalAdmission::Pending(_), None) => Ok(UnreadEvidence::unknown()),
        }
    }

    /// Judges the range under the order of the drop, once this order and the closed mark let anybody judge it.
    async fn ordered_unread(
        &self, database: Uuid, inquiry: &UnreadInquiry, stored: Option<DisposedUnread>,
        uncovered: Option<Vec<(u64, u64)>>, end: u64,
    ) -> Result<UnreadEvidence> {
        let store = self.reclamation.storage.store().as_ref();
        let Some(expected_version) = inquiry.expected_version else { return Ok(self.waits(UnreadWait::MissingOrder)) };
        let Some(mark) = inquiry.mark else { return Ok(self.waits(UnreadWait::MaskingMark)) };
        let Some(uncovered) = uncovered else { return Ok(self.waits(UnreadWait::StoredPastEnd)) };
        match named_relatives(store, database).await {
            Ok(relatives) =>
                self.judged_unread(inquiry, Uncertified { database, end, ranges: uncovered, expected_version, mark, relatives }, stored).await,
            Err(wait) => Ok(self.waits(wait)),
        }
    }

    /// The evidence of the range, from the stored incident where this still accounts for it and else from the log.
    async fn judged_unread(
        &self, inquiry: &UnreadInquiry, range: Uncertified, stored: Option<DisposedUnread>,
    ) -> Result<UnreadEvidence> {
        let mut evidence = UnreadEvidence {
            recorded: stored.as_ref().is_some_and(|record| range.is_recorded(record)), selected: true,
            mark_closed: true, readers: readers(&range.relatives), accounted: false,
        };
        evidence.accounted = evidence.recorded || self.accounted_by_log(inquiry, range).await?;
        Ok(evidence)
    }

    /// Whether the log accounts for the whole range now. It leaves the incident to record, or the reason to wait.
    async fn accounted_by_log(&self, inquiry: &UnreadInquiry, range: Uncertified) -> Result<bool> {
        // An erase that was never published reaches nobody where nobody else reads.
        // One that the mark closed over is on record with every relative it still concerns.
        let (asked, owed) = if range.relatives.is_empty() { (Asked::Tail, false) } else { (Asked::Every, true) };
        let flagged = range.erase_is_flagged(self.reclamation.storage.store().as_ref()).await?;
        let accounting = uncertified::account(
            self.reclamation.time.as_ref(), inquiry.ended, range.end, &range.ranges, asked, range.mark.erase(),
        ).await;
        let wait = match accounting {
            Ok(Accounting::Whole(history)) => return self.accounted_history(inquiry, range, history, owed, flagged),
            Ok(Accounting::Undecided(records)) => UnreadWait::Records(records),
            Err(error) => UnreadWait::Unavailable { code: error.code.name.to_string() },
        };
        self.found(Finding::Waits(wait));
        Ok(false)
    }

    fn accounted_history(
        &self, inquiry: &UnreadInquiry, range: Uncertified, history: UnreadHistory, owed: bool, flagged: bool,
    ) -> Result<bool> {
        use disposal_evidence_w50_step::LogFinding;
        let owes = step::owes_erase(owed, flagged, history.owes_erase);
        let wait = match disposal_evidence_w50_step::log_finding(history.tail_opens, owes) {
            LogFinding::Tail => UnreadWait::Tail,
            LogFinding::Owed => UnreadWait::OwedErase { code: rtdb_erase_ledger::errors::MASKING_MARK_CLOSED.name.to_string() },
            LogFinding::Incident => {
                self.found(Finding::Incident(range.incident(history, inquiry.ended.last_masking().0)));
                return Ok(true);
            }
        };
        self.found(Finding::Waits(wait));
        Ok(false)
    }

    /// Whether a fence instance the ended database issued still stands. A lost database is not asked: its slot is freed
    /// before its release is admitted (`settle_lost_issuer`), and one without a masking mark can never free it.
    async fn issued_instance(&self, database: Uuid, admission: &DisposalAdmission) -> Result<bool> {
        let lost = step::declared_lost(matches!(self.ending, Ending::Loss { .. }),
            matches!(admission, DisposalAdmission::Retired(RecordedEnding::DeclaredLoss) | DisposalAdmission::Tombstoned(RecordedEnding::DeclaredLoss)));
        let store = self.reclamation.storage.store().as_ref();
        if lost || !birth_records::has_birth(store, database).await? { return Ok(false); }
        ForkFence::stands(store, birth_records::lineage_of(store, database).await?, database).await
    }
}

pub(in crate::passes) fn readers(relatives: &BTreeSet<Uuid>) -> FamilyReaders {
    if step::is_read(relatives.len()) { FamilyReaders::Living } else { FamilyReaders::Nobody }
}

fn recorded(end: DisposalEnd) -> RecordedEnding {
    match end {
        DisposalEnd::Dropped { end } => RecordedEnding::Terminal { end },
        DisposalEnd::UnsealedFork { end } => RecordedEnding::UnsealedFork { end },
        DisposalEnd::Unborn => RecordedEnding::Unborn,
        DisposalEnd::DeclaredLoss => RecordedEnding::DeclaredLoss,
    }
}

fn terminal(ended: EndedDatabase, manifest: &lineage::Lineage) -> Result<CheckedEnding> {
    let db = ended.database();
    let not_ended = |told| Anomaly::from_code(rtdb_log::errors::NOT_ENDED, told);
    match ended.ending() {
        DisposalEnd::Dropped { end } => Ok(CheckedEnding::dropped(db, end, ended.retain_until())),
        DisposalEnd::Unborn => Ok(CheckedEnding::unborn(db)),
        DisposalEnd::DeclaredLoss => Err(not_ended("A declared loss is no drop")),
        DisposalEnd::UnsealedFork { end } => unsealed_ending(db, end, manifest),
    }
}

fn unsealed_ending(db: Uuid, end: u64, manifest: &lineage::Lineage) -> Result<CheckedEnding> {
    manifest.born_of
        .filter(|parent| matches!(parent.birth, rtdb_lineage::Birth::Fork { .. } | rtdb_lineage::Birth::BitemporalFork { .. }))
        .and_then(|_| CheckedEnding::unsealed_fork(db, end))
        .ok_or_else(|| Anomaly::from_code(rtdb_log::errors::NOT_ENDED, "An unsealed fork ends at its birth, which its lineage records"))
}

impl DisposalRead for Reader<'_, '_> {
    async fn observe_disposal(&self, database: Uuid) -> Result<DisposalObservation> {
        let store = self.reclamation.storage.store().as_ref();
        let records = CollectionRecords::new(store);
        let tombstones = records.tombstones(database).await?;
        let retirement = records.final_retirement(database).await?;
        self.check_ending(database, retirement.as_ref(), &tombstones)?;
        let manifest = lineage::lineage(store, database).await?;
        let admission = self.admission(database, retirement.as_ref(), &tombstones, &manifest)?;
        self.observed(database, admission, &manifest).await
    }
}

impl Reader<'_, '_> {
    /// Refuses records of an admission that is of another ending than the checked one that was selected.
    fn check_ending(&self, database: Uuid, retirement: Option<&FinalRetirement>, tombstones: &[Tombstone]) -> Result<()> {
        let Ending::Terminal(ended) = self.ending else { return Ok(()) };
        let expected = ended.ending();
        if step::ending_differs(ended.database() != database,
            records_step::retirement_agrees(retirement.map(|record| record.ending == expected)),
            tombstones.iter().all(|tombstone| tombstone.ending() == expected))
        {
            return Err(Anomaly::from_code(crate::errors::DISPOSED_MARK_LOST,
                "The stored disposal admission differs from the selected ending"));
        }
        Ok(())
    }

    /// The durable state of the admission, by a tombstone before a retirement. Without either, the selected ending is pending.
    fn admission(
        &self, database: Uuid, retirement: Option<&FinalRetirement>, tombstones: &[Tombstone], manifest: &lineage::Lineage,
    ) -> Result<DisposalAdmission> {
        let Some(tombstone) = tombstones.first() else {
            return match retirement {
                Some(retirement) => Ok(DisposalAdmission::Retired(recorded(retirement.ending))),
                None => self.checked_ending(database, manifest).map(DisposalAdmission::Pending),
            };
        };
        Self::tombstone_admission(tombstone, tombstones, retirement)
    }

    fn tombstone_admission(
        tombstone: &Tombstone, tombstones: &[Tombstone], retirement: Option<&FinalRetirement>,
    ) -> Result<DisposalAdmission> {
        if !tombstones.iter().all(|other| records_step::same_admission(other.ending() == tombstone.ending(), other.parent() == tombstone.parent()))
            || !records_step::retirement_agrees(retirement.map(|record| record.ending == tombstone.ending()))
        {
            return Err(Anomaly::from_code(crate::errors::DISPOSED_MARK_LOST,
                "The stored disposal admission records disagree"));
        }
        Ok(DisposalAdmission::Tombstoned(recorded(tombstone.ending())))
    }

    /// The checked ending that was selected, which must be of `database`.
    fn checked_ending(&self, database: Uuid, manifest: &lineage::Lineage) -> Result<CheckedEnding> {
        match self.ending {
            Ending::Terminal(ended) if ended.database() == database => terminal(ended, manifest),
            Ending::Loss { lost, .. } if lost.database() == database => {
                CheckedEnding::lost(database, lost.end().0, Some(lost.successor()))
                    .ok_or_else(|| Anomaly::from_code(crate::errors::LOST_ENDING, "A declared loss must name a successor"))
            }
            _ => Err(Anomaly::from_code(crate::errors::NOT_DISPOSED, "The database has no checked disposal ending")),
        }
    }

    /// What is stored of the generations, and whether that covers the whole history through the ending. The position is the first
    /// of the records that the log still holds through a checked end, where the stored generations needed them.
    async fn covered(&self, database: Uuid, admission: &DisposalAdmission) -> Result<(StoredGenerations, Coverage, Option<u64>)> {
        let storage = self.reclamation.storage;
        let store = storage.store().as_ref();
        let rooted = super::newest_rooted(store, database).await?;
        let generations = StoredGenerations::read(store, storage.domain_name(), database, self.reclamation.time.as_ref(), rooted).await?;
        let (coverage, held_from) = match admission {
            DisposalAdmission::Pending(ending) => self.pending_coverage(database, &generations, ending).await?,
            DisposalAdmission::Retired(_) | DisposalAdmission::Tombstoned(_) => (generations.stored(), None),
        };
        Ok((generations, coverage, held_from))
    }

    async fn pending_coverage(
        &self, database: Uuid, generations: &StoredGenerations, ending: &CheckedEnding,
    ) -> Result<(Coverage, Option<u64>)> {
        match self.ending {
            Ending::Loss { lost, .. } => Ok((Self::loss_coverage(database, generations, lost), None)),
            Ending::Terminal(ended) => self.terminal_coverage(generations, ended, ending.end_position()).await,
            Ending::Recorded => Err(Anomaly::from_code(crate::errors::NOT_DISPOSED, "The database has no recorded ending")),
        }
    }

    fn loss_coverage(database: Uuid, generations: &StoredGenerations, lost: ContinuedLoss) -> Coverage {
        let loss = generations.through_loss(Some(lost.end().0), lost.end().0);
        if let Some(leftover) = loss.leftover {
            tracing::warn!(%database, leftover, end = lost.end().0, "A lost database left a root past its end, which goes with its other objects");
        }
        loss.coverage
    }

    async fn terminal_coverage(
        &self, generations: &StoredGenerations, ended: EndedDatabase, end: u64,
    ) -> Result<(Coverage, Option<u64>)> {
        let stored = generations.through_end(end);
        if stored == Coverage::Known { return Ok((stored, None)); }
        let held = uncertified::held_from(self.reclamation.time.as_ref(), ended, end, generations).await?;
        Ok((held.map_or(stored, |first| generations.through_held_end(first, end)), held))
    }

    /// Whether the successor of a declared loss has a root of its own or has ended. Any other ending has no successor.
    async fn successor_stands(&self, records: &CollectionRecords<'_>) -> Result<bool> {
        Ok(match self.ending {
            Ending::Loss { lost, successor_ended } => {
                successor_ended.is_some_and(|ended| ended.database() == lost.successor())
                    || records.has_published_root(lost.successor()).await?
                    || records.disposal_admitted(lost.successor()).await?
            }
            Ending::Terminal(_) | Ending::Recorded => false,
        })
    }

    /// Whether the lineage of a retained drop is destroyed, and the time that its retention is judged at where it is not.
    async fn retention(&self, database: Uuid, admission: &DisposalAdmission) -> Result<(bool, Option<Witness>)> {
        match admission {
            DisposalAdmission::Pending(ending)
                if matches!(ending.kind(), rtdb_reclaim::EndingKind::Dropped { retain_until: Some(_) }) => {}
            _ => return Ok((false, None)),
        }
        let storage = &self.reclamation.storage;
        if birth_records::database_destroyed(storage.store(), storage.families(), database).await? { return Ok((true, None)); }
        Ok((false, self.retention_witness().await))
    }

    async fn retention_witness(&self) -> Option<Witness> {
        self.reclamation.time.observe().await.ok().map(|now| Witness { lower: now.lower(), upper: now.upper() })
    }

    /// Reads everything else that the verdict asks about, after the admission was read.
    async fn observed(
        &self, database: Uuid, admission: DisposalAdmission, manifest: &lineage::Lineage,
    ) -> Result<DisposalObservation> {
        let storage = self.reclamation.storage;
        let store = storage.store().as_ref();
        let records = CollectionRecords::new(store);
        let (generations, coverage, held_from) = self.covered(database, &admission).await?;
        let unread = if coverage == Coverage::Known { UnreadEvidence::unknown() } else {
            self.unread(database, &admission, &generations, held_from).await?
        };
        let issued_instance = self.issued_instance(database, &admission).await?;
        let successor_rooted_or_ended = self.successor_stands(&records).await?;
        let (lineage_destroyed, witness) = self.retention(database, &admission).await?;
        let inventory_empty = inventory(store, storage.domain_name(), database).await?.is_empty();
        Ok(DisposalObservation {
            admission,
            witness,
            lineage_destroyed,
            successor_rooted_or_ended,
            coverage,
            has_root_objects: generations.newest_root().is_some(),
            has_root_register: records.read_root_register(database).await?.is_some(),
            lineage: LineageEvidence {
                parent: manifest.parent(),
                has_live_children: manifest.has_live_children(),
                has_open_edges: !manifest.edges.is_empty(),
                has_pending_child_edit: manifest.has_pending_child_edit(),
                owes_beside_loss: self.reclamation.owes_beside_loss(database).await?,
            },
            inventory_empty,
            issued_instance,
            unread,
        })
    }
}

/// Only the sweep needs the names and their classes. A verdict cannot reuse them for deletion.
pub(super) struct DisposalInventory {
    pub(super) objects_and_claims: Vec<ObjectKey>,
    pub(super) progress: Vec<ObjectKey>,
    pub(super) ledger: Vec<ObjectKey>,
}

impl DisposalInventory {
    fn is_empty(&self) -> bool {
        step::inventory_empty(self.objects_and_claims.len(), self.progress.len(), self.ledger.len())
    }
}

use disposal_evidence_w50_step::SweptWith;

macro_rules! every_family {
    ($($family:ident),+ $(,)?) => {
        const EVERY_FAMILY: &[KeyFamily] = &[$(KeyFamily::$family),+];
        /// A family that is missing from the list does not compile.
        const _: fn(KeyFamily) = |family| match family { $(KeyFamily::$family)|+ => {} };
    };
}

every_family!(Object, CatalogPage, EraseLedger, EraseProgress, ErasurePatch, AdapterEvidence, WrappedTokenKey, RootOfPositions,
    HeldAnswer, ManifestOfIds, CollectionOfNames);

/// The directories of `family` that the disposal sweep of `database` is responsible for. Each belongs to `database` alone, so
/// the sweep is handed no other database's object.
fn swept_directories(family: KeyFamily, domain: &str, database: Uuid) -> Result<(SweptWith, Vec<ScopedObjectPath>)> {
    let with = family_phase(family);
    let directories = match family {
        KeyFamily::EraseLedger => Vec::from(rtdb_erase_ledger::erase_ledger::prefixes(domain, database)?),
        KeyFamily::EraseProgress => vec![crate::progress::EraseProgressRecords::issuer_prefix(domain, database)?],
        KeyFamily::ErasurePatch => vec![crate::passes::erasure::patch_prefix(domain, database)?],
        KeyFamily::CollectionOfNames | KeyFamily::Object | KeyFamily::ManifestOfIds | KeyFamily::CatalogPage
        | KeyFamily::WrappedTokenKey | KeyFamily::RootOfPositions | KeyFamily::AdapterEvidence | KeyFamily::HeldAnswer =>
            object_directories(family, domain, database)?,
    };
    Ok((with, directories))
}

fn object_directories(family: KeyFamily, domain: &str, database: Uuid) -> Result<Vec<ScopedObjectPath>> {
    if family != KeyFamily::CollectionOfNames {
        return Ok(object_directory(family, domain, database)?.into_iter().collect());
    }
    CollectionKind::ALL.iter().filter(|kind| kind.on_disposal() == OnDisposal::Swept)
        .map(|kind| Ok(kind.of(database)?)).collect()
}

fn family_phase(family: KeyFamily) -> SweptWith {
    disposal_evidence_w50_step::sweep_phase(
        matches!(family, KeyFamily::ErasurePatch),
        matches!(family, KeyFamily::EraseLedger | KeyFamily::EraseProgress),
    )
}

fn object_directory(family: KeyFamily, domain: &str, database: Uuid) -> Result<Option<ScopedObjectPath>> {
    Ok(match family {
        KeyFamily::CatalogPage => Some(ScopedObjectPath::catalog("catalog", database)?),
        KeyFamily::WrappedTokenKey => Some(ScopedObjectPath::new("~rtdb-v1", database)?),
        KeyFamily::RootOfPositions => Some(ScopedObjectPath::hyphenated("db", database)?),
        KeyFamily::AdapterEvidence | KeyFamily::HeldAnswer | KeyFamily::Object | KeyFamily::ManifestOfIds
        | KeyFamily::CollectionOfNames | KeyFamily::EraseLedger | KeyFamily::EraseProgress | KeyFamily::ErasurePatch =>
            evidence_directory(family, domain, database)?,
    })
}

fn evidence_directory(family: KeyFamily, domain: &str, database: Uuid) -> Result<Option<ScopedObjectPath>> {
    if family == KeyFamily::AdapterEvidence {
        return Ok(Some(rtdb_reclaim_ledger::receipt_seals::prefix(domain, database)?));
    }
    if family == KeyFamily::HeldAnswer {
        return Ok(Some(rtdb_reclaim_ledger::held_answers::HeldAnswers::prefix(database)?));
    }
    Ok(None)
}

/// What is stored under every directory that the disposal sweep of `database` is responsible for.
pub(super) async fn inventory(store: &UnitStore, domain: &str, database: Uuid) -> Result<DisposalInventory> {
    let (mut objects, mut progress, mut ledger) = (vec![], vec![], vec![]);
    for &family in EVERY_FAMILY {
        let (with, directories) = swept_directories(family, domain, database)?;
        match with {
            SweptWith::Objects => objects.extend(directories),
            SweptWith::Progress => progress.extend(directories),
            SweptWith::Ledger => ledger.extend(directories),
        }
    }
    Ok(DisposalInventory {
        objects_and_claims: list(store, objects).await?,
        progress: list(store, progress).await?,
        ledger: list(store, ledger).await?,
    })
}

/// The patches that erases of `database` stored, by the same directories as [`inventory`].
pub(super) async fn patches(store: &UnitStore, domain: &str, database: Uuid) -> Result<Vec<ObjectKey>> {
    list(store, swept_directories(KeyFamily::ErasurePatch, domain, database)?.1).await
}

async fn list(store: &UnitStore, directories: impl IntoIterator<Item = ScopedObjectPath>) -> Result<Vec<ObjectKey>> {
    let mut keys = std::collections::BTreeSet::new();
    for directory in directories {
        let admitted = store.unsettled_admissions(directory.key()).await?;
        let stored = store.list(Some(directory.key())).await?.into_iter().map(|object| object.key);
        for key in admitted.into_iter().chain(stored) { keys.insert(directory.admit(key)?); }
    }
    Ok(keys.into_iter().collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_log::State;
    use rtdb_storage_encoding::coord::Lsn;

    #[test]
    fn each_residual_class_independently_blocks_a_grant() {
        let key = ObjectKey::new("debt/one").unwrap();
        let mut names = DisposalInventory { objects_and_claims: vec![key], progress: vec![], ledger: vec![] };
        assert!(!names.is_empty());
        names.progress.append(&mut names.objects_and_claims);
        assert!(!names.is_empty());
        names.ledger.append(&mut names.progress);
        assert!(!names.is_empty());
        names.ledger.clear();
        assert!(names.is_empty());
    }

    #[test]
    fn a_disposal_sweeps_the_directory_that_holds_the_catalog_pages() {
        use rtdb_catalog::page_names::{database_id, page_directory};
        let db = Uuid::from_u128(9);
        assert_eq!(ScopedObjectPath::catalog("catalog", db).unwrap().into_key(), page_directory(database_id(db)).unwrap());
    }

    #[test]
    fn a_disposal_sweeps_these_directories_of_its_database_and_no_others() {
        let db = Uuid::from_u128(9);
        let id = db.simple();
        let swept = |with| -> BTreeSet<String> {
            EVERY_FAMILY.iter().map(|&family| swept_directories(family, "test", db).unwrap())
                .filter(|(found, _)| *found == with).flat_map(|(_, directories)| directories)
                .inspect(|directory| assert_eq!(directory.database(), db)).map(|directory| directory.to_string()).collect()
        };
        let catalog = ScopedObjectPath::catalog("catalog", db).unwrap().to_string();
        assert_eq!(swept(SweptWith::Objects), BTreeSet::from([catalog, format!("~rtdb-v1/{id}"), format!("db/{db}"),
            format!("data/test/adapter-seals/{id}"), format!("held-answers/{id}"), format!("collection/roots/{id}"),
            format!("collection/retired/{id}"), format!("collection/final-retirement/{id}"), format!("collection/claims/{id}")]));
        assert_eq!(swept(SweptWith::Progress), BTreeSet::from([format!("data/test/erase-ledger/{id}"),
            format!("data/test/erase-ledger/pages/{id}"), format!("data/test/erase-ledger/punctured/{id}"),
            format!("data/test/erase-ledger/settled/{id}"), format!("data/test/erase-ledger/closed/{id}"),
            format!("data/test/erase-ledger/closed-pages/{id}"),
            format!("data/test/erase-progress/{id}")]));
        assert_eq!(swept(SweptWith::Ledger), BTreeSet::from([format!("data/test/patches/{id}")]));
    }

    #[tokio::test]
    async fn absent_root_still_owes_its_registered_name() {
        let store = rtdb_unit_store::memory::units();
        let db = Uuid::from_u128(9);
        let root = ObjectKey::new(format!("db/{db}/roots/1")).unwrap();
        let sibling = ObjectKey::new(format!("db/{db}/roots/2")).unwrap();
        assert!(inventory(&store, "domain", db).await.unwrap().is_empty());
        store.admit_object(&root).await.unwrap();
        store.admit_object(&sibling).await.unwrap();
        assert!(!inventory(&store, "domain", db).await.unwrap().is_empty());
        let [own, other] = [db, Uuid::nil()].map(|db| ScopedObjectPath::hyphenated("db", db).unwrap());
        assert!(store.list(Some(own.key())).await.unwrap().is_empty());
        assert_eq!(list(&store, [own]).await.unwrap(), [root, sibling]);
        assert!(list(&store, [other]).await.unwrap().is_empty());
    }

    /// Unrun. The three orders in which a disposal once found nobody while a fork was about to read.
    #[tokio::test]
    async fn a_disposal_misses_no_fork_that_was_under_way_and_admits_none_after_it_closed() {
        use rtdb_unit_contract::errors::LINEAGE_UNLINKED;

        let store = rtdb_unit_store::memory::units();
        let records = CollectionRecords::new(&store);
        let [parent, fork, pruned, late, attempt] = [1, 2, 3, 4, 9].map(Uuid::from_u128);
        birth_records::write_birth(&store, parent, parent).await.unwrap();
        let birth = rtdb_lineage::Birth::fork(7, None, None);
        let known = async || relatives(&store, &records, parent).await.unwrap();
        assert_eq!(known().await, Relatives::Open, "a database that still admits forks has no final list");

        lineage::open_birth_edge(&store, parent, fork, 0, attempt, i64::MAX, None).await.unwrap();
        lineage::open_birth_edge(&store, parent, pruned, 0, attempt, 5, None).await.unwrap();
        assert_eq!(lineage::settle_expired_edges(&store, parent, rtdb_domain::lapse::WitnessedLower::from_persisted_widened(rtdb_value::timestamp::Timestamp(10))).await.unwrap().closed, 1);
        lineage::close_to_readers(&store, parent).await.unwrap();
        lineage::close_to_readers(&store, parent).await.unwrap();

        // The fork registers, links and closes its edge between two reads of the disposal.
        assert_eq!(known().await, Relatives::UnderWay);
        lineage::record_child(&store, parent, fork, birth, None, rtdb_lineage::BornOn::default()).await.unwrap();
        assert_eq!(known().await, Relatives::Named(BTreeSet::from([fork])));
        lineage::close_edge(&store, parent, fork).await.unwrap();
        assert_eq!(known().await, Relatives::Named(BTreeSet::from([fork])));

        // A fork that was prepared before the disposal opens its edge after it.
        assert_eq!(lineage::open_birth_edge(&store, parent, late, 0, attempt, i64::MAX, None).await.unwrap_err().code, LINEAGE_UNLINKED);
        assert_eq!(lineage::begin_fork_root_pin(&store, parent, late, 0, (7, [1; 32])).await.err().unwrap().code, LINEAGE_UNLINKED);

        // The attempt outlived its edge.
        assert_eq!(lineage::record_child(&store, parent, pruned, birth, None, rtdb_lineage::BornOn::default()).await.unwrap_err().code, LINEAGE_UNLINKED);
        assert!(!lineage::has_child(&store, parent, pruned).await.unwrap());
        // Its id is spent, so no pass waits for it. A linked fork is never forgotten this way.
        assert!(!lineage::forget_unborn(&store, fork).await.unwrap());
        assert!(lineage::lineage(&store, pruned).await.unwrap().birth_refused());
        assert_eq!(known().await, Relatives::Named(BTreeSet::from([fork])));

        // A repeated birth of the fork is still answered, and its own forks are not of the closed database.
        lineage::record_child(&store, parent, fork, birth, None, rtdb_lineage::BornOn::default()).await.unwrap();
        lineage::open_birth_edge(&store, fork, late, 0, attempt, i64::MAX, None).await.unwrap();
        assert_eq!(known().await, Relatives::Named(BTreeSet::from([fork])));
    }

    /// Unrun. Two databases of one family are imported from a lost region, and one of them is forked.
    #[tokio::test]
    async fn the_imports_of_one_family_are_relatives_although_their_founder_was_born_elsewhere() {
        let store = rtdb_unit_store::memory::units();
        let records = CollectionRecords::new(&store);
        let [founder, first, second, fork] = [1, 2, 3, 4].map(Uuid::from_u128);
        let lost = rtdb_recovery_proof::replaced::ReplacedRegion::new("east-cell", Uuid::from_u128(9), "east", rtdb_value::timestamp::Timestamp(10), rtdb_value::timestamp::Timestamp(10)).unwrap();
        let regions = rtdb_recovery_proof::replaced::ReplacedRegions::default().followed_by(lost).unwrap();
        for import in [first, second] { birth_records::inherit_birth(&store, import, founder, &regions).await.unwrap(); }
        lineage::open_birth_edge(&store, second, fork, 0, Uuid::from_u128(9), i64::MAX, None).await.unwrap();
        lineage::record_child(&store, second, fork, rtdb_lineage::Birth::fork(7, None, None), None, rtdb_lineage::BornOn::default()).await.unwrap();
        birth_records::write_birth(&store, fork, second).await.unwrap();
        lineage::close_to_readers(&store, first).await.unwrap();
        // The fork of the other import reads the same rows too.
        assert_eq!(relatives(&store, &records, first).await.unwrap(), Relatives::Named(BTreeSet::from([second, fork])));
    }

    #[tokio::test]
    async fn an_unsealed_fork_ends_at_its_own_start_once_its_lineage_records_a_fork_birth() {
        let store = rtdb_unit_store::memory::units();
        let parent = Uuid::from_u128(1);
        let fork = Uuid::from_u128(2);
        let closed = State::Closed { through: Lsn(0) };
        let ended = EndedDatabase::checked(fork, Some(&closed), DisposalEnd::UnsealedFork { end: 0 }, Lsn(0), None).unwrap();
        assert!(terminal(ended, &lineage::lineage(&store, fork).await.unwrap()).is_err());
        lineage::record_child(&store, parent, fork, rtdb_lineage::Birth::Fork { at: 7, as_of: None }, None, rtdb_lineage::BornOn::default())
            .await.unwrap();
        assert!(terminal(ended, &lineage::lineage(&store, fork).await.unwrap()).is_ok());
    }
}

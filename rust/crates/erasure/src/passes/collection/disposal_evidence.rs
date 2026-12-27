//! Storage projection for the reclamation kernel's disposal decision.

use super::{Reclamation, coverage::StoredGenerations, lineage};
use crate::passes::collector::{RuledDrop, RuledDrops};
use rtdb_blob::key::ObjectKey;
use rtdb_erase_ledger::masking_mark::ClosedMark;
use rtdb_lineage::{lineage::{fork_fence::{self, ForkFence}, owed_erase::OwedErase, unread::{DisposedUnread, StatedStore, UnreadableProof, UnreadableRange}}, lineage_secrets};
use rtdb_log::{DatabaseLog, ended::{EndKind, LogEnded}, lost_end::LostEnd, unread::{Accounting, Asked, DestroyedStores, UncoveredHistory, UndecidedOn, UndecidedSegment, UnreadableEvidence}};
use rtdb_reclaim::{
    CheckedEnding, DisposalAdmission, DisposalEvidence, DisposalObservation, DisposalRead,
    Coverage, DisposalVerdict, DroppedOriginal, EndedBranch, FamilyReaders, HoldOrigin, HoldRuling, LaterHolds, LineageEvidence, OrderedHolds, RecordedEnding,
    UnreadEvidence, Witness, disposal_verdict, later_holds_step,
};
use std::{collections::BTreeSet, sync::Mutex};
use rtdb_reclaim_ledger::{collection::CollectionRecords, collection::{DisposalEnd, FinalRetirement, Tombstone}};
use rtdb_unit_store::{collection_kind::{CollectionKind, OnDisposal}, scoped_path::ScopedObjectPath, unit_name::KeyFamily, unit_store::UnitStore};
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

#[path = "disposal_evidence_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod disposal_evidence_step;
use disposal_evidence_step::{self as step, Fork, Import};
#[path = "disposal_evidence_w29_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod disposal_evidence_w29_step;
use disposal_evidence_w29_step as records_step;

#[derive(Clone, Copy)]
pub(in crate::passes) enum Ending {
    Terminal(LogEnded),
    Loss { lost: LostEnd, successor_ended: Option<LogEnded> },
    Recorded,
}

/// What the order of a drop, its closed masking mark and its log can say about generations that nothing certifies.
pub(in crate::passes) struct UnreadInquiry<'a> {
    pub(in crate::passes) log: &'a DatabaseLog,
    pub(in crate::passes) ended: LogEnded,
    pub(in crate::passes) holds: OrderedHolds,
    pub(in crate::passes) over_restore: bool,
    pub(in crate::passes) mark: Option<ClosedMark>,
    pub(in crate::passes) destroyed: &'a dyn DestroyedStores,
    pub(in crate::passes) dropped: &'a dyn RuledDrops,
}

/// Why a drop with an uncertified range stays, and what ends the wait. [`std::fmt::Display`] says both.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum UnreadWait {
    /// The drop's order says nothing, or nothing usable, about legal holds.
    HoldDecision,
    /// A hold placed after the drop was ordered may cover the database ([`LaterHolds::Possible`]). Its order names neither the
    /// recorded end of this branch nor, for a proven original, a writer epoch, and no drop of its original settles it.
    LaterHold,
    /// This storage domain has no masking marks to close, or the database lost its own.
    MaskingMark,
    /// The stored roots and packs reach past the checked end.
    StoredPastEnd,
    /// The database was born and has no birth record, so nobody knows its fork family.
    Birth,
    /// The fork family is unreadable, or its register does not list the database.
    Family,
    /// A fork of the database, or of a relative that ended, is still under way.
    ForkStaging,
    /// The drop retains the database, so forks of it are still admitted and nobody can say who will read it.
    StillForkable,
    /// The log holds an erase that the living relatives never got, nobody has published it yet for the reason `code` gives,
    /// and nothing says that this lasts.
    OwedErase { code: String },
    /// The database lost its masking mark, and a fence instance it issued still stands. Only a closed mark settles it.
    HoldInstance,
    /// The last segment opens, so what kept this pass from certifying it has passed.
    LastSegment,
    Segment(UndecidedSegment),
    /// Nobody decided whether a legal hold protects what is left of this declared loss.
    LossHolds { successor: Uuid, end_version: rtdb_value::coord::Version, since_micros: i64 },
    /// The ended database left `holds` legal holds on `units` units, and somebody may have been told that they were placed.
    UnconfirmedHolds { holds: usize, units: usize },
    /// The record of the legal holds that the ended database left can not be read, or takes no more, with `code`.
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

impl std::fmt::Display for UnreadWait {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let certified = "It can finish only once every generation is certified.";
        let never = "Nothing in RTDB can end this wait, so the database is kept until a person decides about it.";
        match self {
            Self::HoldDecision => write!(f, "The drop's order carries no usable decision about legal holds, which counts as a hold. {certified}"),
            Self::LaterHold => write!(f, "A legal hold placed after the drop was ordered may cover the database. The order of an original must \
                        name its writer epoch, and the origin of the database must be readable. The order of a branch must name the \
                        branch's recorded end in its parent (`parent_end`). Otherwise the wait of a branch ends once the original \
                        that it was forked from is dropped too, under the same hold decision and with a suspended writer. \
                        A drop that an earlier version of RTDB recorded for the original counts as well. \
                        A repeated order does not change the first one. {certified}"),
            Self::MaskingMark => write!(f, "The database has no masking mark that could be closed, so an erase can still be under way. {certified} {never}"),
            Self::StoredPastEnd => write!(f, "The stored generations reach past the end of the log. {certified}"),
            Self::Birth => write!(f, "The database has no birth record, so its fork family and lineage key are unknown. \
                        RTDB writes the record before the first root and deletes it only after an admitted disposal, so it was lost or removed. \
                        A person must look in the storage bucket for the object whose name ends in `family/` and the database id without hyphens, \
                        and find out what deleted it and what else is missing. If a bucket version or a backup still has that object, put back \
                        exactly those bytes under the same name, and the next pass goes on. No other order ends this wait: do not write the \
                        record by hand, and do not repeat the drop."),
            Self::Family => write!(f, "The members of the fork family are not all known. It continues once the family's register can be read and \
                        lists the database. {certified}"),
            Self::ForkStaging => write!(f, "A fork of the database is still being staged. It continues once the staging ends."),
            Self::StillForkable => write!(f, "The drop retains the database, and until that hold ends it can still be forked. It continues then."),
            Self::OwedErase { code } => write!(f, "The log may hold an erase that the living relatives never got, and publishing it was \
                        refused ({code}). The next pass tries again."),
            Self::HoldInstance => write!(f, "A fence instance that the database issued still stands, and the database has no masking mark \
                        that could be closed to settle it. {never}"),
            Self::LastSegment => write!(f, "The last segment opens, but this pass could not certify it. An outage explains one such pass. \
                        If this message repeats, the cause lasts and more passes do not end the wait: the warning \"A dropped database's last \
                        segment did not open\" carries its error code, and a person must act on it."),
            Self::Segment(UndecidedSegment { segment, from, waits: UndecidedOn::OtherPool { pool } }) =>
                write!(f, "Segment {} from position {from} is on the keepers of pool {pool}, which this pool cannot ask. \
                    Pool {pool} cannot retire meanwhile. {certified}", hex(segment.0)),
            Self::Segment(UndecidedSegment { segment, from, waits: UndecidedOn::Members { silent, answering } }) => {
                write!(f, "Segment {} from position {from} neither opens nor is proven lost.", hex(segment.0))?;
                for member in answering {
                    write!(f, " Keeper {} with store {} answers and may still hold it: it must serve the segment or say that it stores nothing.",
                        hex(member.keeper.0), hex(member.store.0))?;
                }
                if !answering.is_empty() {
                    write!(f, " While a keeper answers, no statement about its store ends the wait. If the segment is damaged on every keeper, \
                        nothing in RTDB does, and a person must decide about the database.")?;
                }
                for member in silent {
                    write!(f, " Keeper {} with store {} does not answer: it must come back, or, only if that exact store no longer exists, \
                        an operator records it with `rtdb destroyed-keeper-store`.", hex(member.keeper.0), hex(member.store.0))?;
                }
                write!(f, " The pool of these keepers cannot retire meanwhile.")
            }
            Self::LossHolds { successor, end_version: rtdb_value::coord::Version(end), since_micros } => write!(f, "No decision about legal holds is recorded for this declared loss \
                        (successor {successor}, end at version {end}), which counts as a hold since {since_micros} microseconds of Unix time. Its last log \
                        segment and the objects outside the log that can hold a lost commit are kept, as far as they still exist. Erases that \
                        they may contain are not proven complete. It continues once `decide_loss_holds` records a decision for exactly this \
                        loss, or once every keeper of the segment says that it stores nothing or is recorded as destroyed, and no such \
                        object is left. If the record says that nothing was left, an object came after that, and only a decision ends \
                        its wait."),
            Self::UnconfirmedHolds { holds, units } => write!(f, "The ended database left {holds} legal holds on {units} units, and a caller may have been told \
                        that they were placed. Until somebody decides, its successor and every fork of it refuse each write to one of these \
                        units (`rtdb.error/busy-erasure-fenced` or `rtdb/hold-gated`) and each restore. Every other write goes on. Only the custodian of the \
                        legal holds can end this: for a declared loss with `decide_loss_holds`, for a drop with the hold decision in its order. \
                        The record `lineage/<database>/unconfirmed-holds` names the units by their digests."),
            Self::UnconfirmedHoldsUnread { code } => write!(f, "The record `lineage/<database>/unconfirmed-holds` of the legal holds that the ended database left failed ({code}). \
                        An outage explains one such pass. While it fails, nobody knows which units the record named. So the successor of the \
                        database and every fork of it refuse each write (`rtdb.error/busy-erasure-fenced`), and a hold of the database that still \
                        stands in the family's fence slot stops every other hold and restore of the family. A person puts the object back from a version of the bucket, or the custodian of the legal holds \
                        decides, which writes the record anew: for a declared loss with `decide_loss_holds`, for a drop with the hold \
                        decision in its order."),
            Self::HoldRelease => write!(f, "The ended database left legal holds, or the record of them failed, and the hold decision in the \
                        order of its drop is missing or may be older than one of them. The database and the units of its holds are kept. \
                        A person puts a failed record back from a version of the bucket, or the custodian of the legal holds decides."),
            Self::LossStart { code } => {
                write!(f, "The record of this declared loss does not say where its successor starts, because ")?;
                match code {
                    Some(code) => write!(f, "reading it failed ({code}). An outage explains one such pass. If this message repeats, the \
                        cause lasts. ")?,
                    None => write!(f, "none is kept. ")?,
                }
                write!(f, "Everything that is left of the lost database is kept, no decision about it can be recorded, and erases \
                    that its log may contain are not proven complete. Passes go on once the End and the control record that it names \
                    can be read again: put their exact bytes back, from a version of the bucket or a copy. Without such a copy nothing \
                    ends this wait, also no order, and the last segment of the lost log, its key and its files stay for good. The \
                    successor serves all the same.")
            }
            Self::Uploads { object, claims } => write!(f, "{claims} uploads of the ended database are not settled, {object} among them. \
                        An upload settles once the lease of its writer and the leases of its keys have ended, which takes up to about \
                        15 minutes after a drop, with an answer from the provider or without one. If this message repeats for longer, \
                        a person must find out why the pass keeps this upload."),
            Self::Unavailable { code } => write!(f, "The uncertified range could not be judged ({code}). The next pass tries again."),
        }
    }
}

fn hex(id: u128) -> Uuid { Uuid::from_u128(id) }

/// What one reading of the evidence found beside the verdict.
pub(in crate::passes) enum Finding {
    /// The incident of an accounted range that is not stored yet.
    Incident(DisposedUnread),
    Waits(UnreadWait),
}

struct Reader<'a, 'storage> {
    reclamation: &'a Reclamation<'storage>,
    ending: Ending,
    inquiry: Option<&'a UnreadInquiry<'a>>,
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
    reclamation: &Reclamation<'_>, inquiry: &UnreadInquiry<'_>,
) -> Result<(DisposalVerdict, Option<Finding>)> {
    let reader = Reader { reclamation, ending: Ending::Terminal(inquiry.ended), inquiry: Some(inquiry), finding: Mutex::new(None) };
    let verdict = disposal_verdict(&DisposalEvidence::read(inquiry.ended.db(), &reader).await?);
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
            Self::UnderWay => Some(UnreadWait::ForkStaging),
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
/// had reads nothing here: what that region still stores is the wait of [`lineage_secrets::replaced_regions`].
pub(in crate::passes) async fn relatives(store: &UnitStore, records: &CollectionRecords<'_>, database: Uuid) -> Result<Relatives> {
    let (mut ended, mut living) = (BTreeSet::from([database]), BTreeSet::new());
    let mut pending = vec![database];
    while let Some(member) = pending.pop() {
        let forks = match lineage::forks_of_closed(store, member).await? {
            lineage::Forks::Born(forks) => forks,
            lineage::Forks::Open if member == database => return Ok(Relatives::Open),
            // Its disposal is admitted for good, so closing it takes nothing from it.
            lineage::Forks::Open => {
                lineage::close_to_readers(store, member).await?;
                pending.push(member);
                continue;
            }
            lineage::Forks::UnderWay => return Ok(Relatives::UnderWay),
        };
        place_forks(records, forks, &mut ended, &mut living, &mut pending).await?;
    }
    registered_relatives(store, records, database, &ended, living).await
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
        Ok(!lineage_secrets::replaced_regions(store, database).await?.is_empty())
    } else {
        Ok(lineage_secrets::lineage_of(store, founder).await? == founder)
    }
}

/// Adds to `living` each member of the family's permanent register that no walk placed and that can still read.
async fn registered_relatives(
    store: &UnitStore, records: &CollectionRecords<'_>, database: Uuid, ended: &BTreeSet<Uuid>, mut living: BTreeSet<Uuid>,
) -> Result<Relatives> {
    let founder = lineage_secrets::lineage_of(store, database).await?;
    let imported = !lineage_secrets::has_birth(store, founder).await?;
    if !founder_is_known(store, database, founder, imported).await? { return Ok(Relatives::Unlisted); }
    let mut members: BTreeSet<Uuid> = lineage::descendants(store, founder).await?.into_iter().collect();
    if !imported { members.insert(founder); }
    if !members.contains(&database) { return Ok(Relatives::Unlisted); }
    if !living.is_subset(&members) { return Ok(Relatives::UnderWay); }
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
    // An import that is not born yet, or never will be. It is born from the image of the lost region, not through a
    // database of this one. One that has a root lost its birth record, and is a relative like any other.
    if step::may_be_unborn(imported, recorded.parent().is_some()) {
        let seen = lineage::member_seen(store, member).await?;
        let import = step::import(seen.recorded, seen.rooted, seen.begun, seen.spent);
        if import != Import::Relative { return Ok(import); }
    }
    // An attempt that stopped before its link, on a parent that now takes none. Its id is spent, so that no retry waits
    // on it and no list names it as a reader.
    if step::stopped(recorded.parent().map(|parent| ended.contains(&parent))) {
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
            recorded: true, holds: OrderedHolds::Clear { decision: record.holds, listed: None, ended: None, writer_epoch: None, ruling: None },
            later_holds: LaterHolds::SettledAtAdmission, mark_closed: true, readers: readers(&record.relatives), accounted: true,
        },
        None => UnreadEvidence::unknown(),
    }
}

/// The range of a drop that nothing certifies, with what its order and its closed mark say about it.
struct Uncertified<'a> {
    database: Uuid,
    end: u64,
    ranges: Vec<(u64, u64)>,
    decision: &'a str,
    mark: ClosedMark,
    relatives: BTreeSet<Uuid>,
}

impl Uncertified<'_> {
    /// Whether the stored incident is the one that this pass would write.
    fn is_recorded(&self, stored: &DisposedUnread) -> bool {
        step::incident_stands(stored.covers(self.end, &self.ranges, &self.relatives), stored.holds == self.decision,
            stored.erased_through == self.mark.erase())
    }

    /// Whether an erase that the mark closed over is on record with every relative it still concerns. It concerns nobody where
    /// no relative is left, and then no record is read.
    async fn erase_is_flagged(&self, store: &UnitStore) -> Result<bool> {
        if self.relatives.is_empty() { return Ok(false); }
        Ok(OwedErase::of(store, self.database).await?.is_some_and(|record| record.covers(self.end, &self.relatives)))
    }

    /// The incident of this range, whose log was read as far as `history` says.
    fn incident(self, history: &UncoveredHistory, last_masking: u64) -> DisposedUnread {
        DisposedUnread {
            database: self.database, end: self.end, uncertified: self.ranges, not_asked: history.not_asked().to_vec(),
            unreadable: unreadable(history), holds: self.decision.to_owned(), erased_through: self.mark.erase(),
            last_masking, relatives: self.relatives,
        }
    }
}

/// Judges the order against what RTDB itself recorded about the database's origin. `listed`, `ended` and `writer_epoch` are all
/// that the order adds. A missing or unreadable birth record proves nothing. The successor of a lost branch continues that branch, so
/// the database that recorded the end is the one that the whole line was forked from.
async fn later_holds(
    store: &UnitStore, database: Uuid, listed: Option<u128>, ended: Option<EndedBranch>, writer_epoch: Option<u64>,
    ruling: Option<HoldRuling>, drops: &dyn RuledDrops,
) -> LaterHolds {
    let Ok(parent) = lineage::forked_from(store, database).await else { return LaterHolds::Possible };
    let original = match (ended, parent) {
        (None, Some(parent)) => dropped_original(store, parent, drops).await,
        _ => None,
    };
    later_holds_step(&HoldOrigin {
        database: database.as_u128(),
        founder: lineage_secrets::lineage_of(store, database).await.ok().map(|founder| founder.as_u128()),
        parent: parent.map(|parent| parent.as_u128()),
        ended,
        writer_epoch,
        ruling,
        original,
        listed: match listed {
            Some(listed) => lineage::continues(store, database, Uuid::from_u128(listed)).await.unwrap_or(false),
            None => false,
        },
    })
}

/// The drop of `parent` and the origin of that database. The record of the drop outlives every branch that is still judged: the
/// disposal of `parent` waits for each linked child, and a branch is unlinked only after its own disposal was admitted.
async fn dropped_original(store: &UnitStore, parent: Uuid, drops: &dyn RuledDrops) -> Option<DroppedOriginal> {
    let RuledDrop { ruling, writer_epoch, fence } = drops.of(parent).await?;
    Some(DroppedOriginal {
        database: parent.as_u128(),
        founder: Some(lineage_secrets::lineage_of(store, parent).await.ok()?.as_u128()),
        parent: lineage::forked_from(store, parent).await.ok()?.map(|parent| parent.as_u128()),
        ruling, writer_epoch, fence,
    })
}

/// The hold decision that the order of the drop carries, and whether a hold can have followed it. `None` without a usable one.
async fn ordered_holds<'a>(store: &UnitStore, inquiry: &'a UnreadInquiry<'_>) -> Option<(&'a String, LaterHolds)> {
    let OrderedHolds::Clear { decision, listed, ended, writer_epoch, ruling } = &inquiry.holds else { return None };
    Some((decision, later_holds(store, inquiry.ended.db(), *listed, *ended, *writer_epoch, *ruling, inquiry.dropped).await))
}

/// What the custodian's decision says about the holds that the ended database left. The incident of an admitted disposal keeps
/// the answer after the records are gone that it was judged on.
pub(in crate::passes) async fn hold_ruling(store: &UnitStore, inquiry: &UnreadInquiry<'_>) -> Result<fork_fence::HoldRuling> {
    let database = inquiry.ended.db();
    if inquiry.ended.kind() != EndKind::Dropped { return Ok(fork_fence::HoldRuling::NeverOpened); }
    if CollectionRecords::new(store).disposal_admitted(database).await?
        && step::of_end(DisposedUnread::of(store, database).await?.map(|record| record.end), inquiry.ended.end().0)
    {
        return Ok(fork_fence::HoldRuling::Decided { current: true });
    }
    Ok(match ordered_holds(store, inquiry).await {
        Some((_, later)) => fork_fence::HoldRuling::Decided { current: later != LaterHolds::Possible },
        None => fork_fence::HoldRuling::Unknown,
    })
}

pub(in crate::passes) fn unreadable(history: &UncoveredHistory) -> Vec<UnreadableRange> {
    history.unreadable().iter().map(|range| UnreadableRange {
        from: range.from, through: range.through,
        proof: match &range.evidence {
            UnreadableEvidence::KeyRetired { key } => UnreadableProof::KeyRetired { segment: Uuid::from_u128(key.segment()) },
            UnreadableEvidence::StoredNowhere { segment, destroyed } => UnreadableProof::StoredNowhere {
                segment: Uuid::from_u128(segment.0),
                destroyed: destroyed.iter().map(|gone| StatedStore {
                    keeper: Uuid::from_u128(gone.member.keeper.0), store: Uuid::from_u128(gone.member.store.0),
                    statement: gone.statement.clone(),
                }).collect(),
            },
        },
    }).collect()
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
    async fn unread(&self, database: Uuid, admission: &DisposalAdmission, generations: &StoredGenerations) -> Result<UnreadEvidence> {
        let stored = DisposedUnread::of(self.reclamation.storage.store().as_ref(), database).await?;
        match (admission, self.inquiry.filter(|inquiry| inquiry.ended.kind() == EndKind::Dropped)) {
            (DisposalAdmission::Retired(ending) | DisposalAdmission::Tombstoned(ending), _) => Ok(admitted_unread(stored, ending)),
            (DisposalAdmission::Pending(_), Some(inquiry)) => self.ordered_unread(database, inquiry, stored, generations).await,
            (DisposalAdmission::Pending(_), None) => Ok(UnreadEvidence::unknown()),
        }
    }

    /// Judges the range under the order of the drop, once this order and the closed mark let anybody judge it.
    async fn ordered_unread(
        &self, database: Uuid, inquiry: &UnreadInquiry<'_>, stored: Option<DisposedUnread>, generations: &StoredGenerations,
    ) -> Result<UnreadEvidence> {
        let store = self.reclamation.storage.store().as_ref();
        let Some((decision, later_holds)) = ordered_holds(store, inquiry).await else { return Ok(self.waits(UnreadWait::HoldDecision)) };
        if later_holds == LaterHolds::Possible { return Ok(self.waits(UnreadWait::LaterHold)); }
        let Some(mark) = inquiry.mark else { return Ok(self.waits(UnreadWait::MaskingMark)) };
        let end = inquiry.ended.end().0;
        // A restore appends exactly one record after its parked base, and may have stored it before the Drop.
        let stored_through = end.saturating_add(u64::from(inquiry.over_restore));
        let Some(uncovered) = generations.uncovered(end, stored_through, inquiry.ended.certified_from().map(|first| first.0)) else {
            return Ok(self.waits(UnreadWait::StoredPastEnd));
        };
        match named_relatives(store, database).await {
            Ok(relatives) =>
                self.judged_unread(inquiry, later_holds, Uncertified { database, end, ranges: uncovered, decision, mark, relatives }, stored).await,
            Err(wait) => Ok(self.waits(wait)),
        }
    }

    /// The evidence of the range, from the stored incident where this still accounts for it and else from the log.
    async fn judged_unread(
        &self, inquiry: &UnreadInquiry<'_>, later_holds: LaterHolds, range: Uncertified<'_>, stored: Option<DisposedUnread>,
    ) -> Result<UnreadEvidence> {
        let mut evidence = UnreadEvidence {
            recorded: stored.as_ref().is_some_and(|record| range.is_recorded(record)), holds: inquiry.holds.clone(), later_holds,
            mark_closed: true, readers: readers(&range.relatives), accounted: false,
        };
        // A keeper whose store was stated to be destroyed may have come back since, so it is asked again.
        evidence.accounted = step::accounted_before(evidence.recorded, stored.map(|record| record.rests_on_a_statement()))
            || self.accounted_by_log(inquiry, range).await?;
        Ok(evidence)
    }

    /// Whether the log accounts for the whole range now. It leaves the incident to record, or the reason to wait.
    async fn accounted_by_log(&self, inquiry: &UnreadInquiry<'_>, range: Uncertified<'_>) -> Result<bool> {
        // An erase that was never published reaches nobody where nobody else reads.
        // One that the mark closed over is on record with every relative it still concerns.
        let (asked, owed) = if range.relatives.is_empty() { (Asked::LastSegment, false) } else { (Asked::Every, true) };
        let flagged = range.erase_is_flagged(self.reclamation.storage.store().as_ref()).await?;
        let accounting = inquiry.log.account_uncovered(inquiry.ended, &range.ranges, asked, range.mark.erase(), inquiry.destroyed).await;
        let wait = match accounting {
            Ok(Accounting::Whole(history)) if history.last_segment_opens() => UnreadWait::LastSegment,
            Ok(Accounting::Whole(history)) if step::owes_erase(owed, flagged, history.owes_erase()) =>
                UnreadWait::OwedErase { code: rtdb_erase_ledger::errors::MASKING_MARK_CLOSED.name.to_string() },
            Ok(Accounting::Whole(history)) => {
                self.found(Finding::Incident(range.incident(&history, inquiry.ended.last_masking().0)));
                return Ok(true);
            }
            Ok(Accounting::Undecided(segment)) => UnreadWait::Segment(segment),
            Err(error) => UnreadWait::Unavailable { code: error.code.name.to_string() },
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
        if lost || !lineage_secrets::has_birth(store, database).await? { return Ok(false); }
        ForkFence::stands(store, lineage_secrets::lineage_of(store, database).await?, database).await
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

fn terminal(ended: LogEnded, manifest: &lineage::Lineage) -> Result<CheckedEnding> {
    let db = ended.db();
    let end = ended.end().0;
    match ended.kind() {
        EndKind::Dropped => Ok(CheckedEnding::dropped(db, end, ended.retain_until())),
        EndKind::Unborn => Ok(CheckedEnding::unborn(db)),
        EndKind::UnsealedFork => manifest.born_of
            .filter(|parent| matches!(parent.birth, lineage::Birth::Fork { .. } | lineage::Birth::BitemporalFork { .. }))
            .and_then(|parent| CheckedEnding::unsealed_fork(db, end, parent.source_through))
            .ok_or_else(|| Anomaly::from_code(rtdb_log::errors::NOT_ENDED,
                "UnsealedFork end must match the cut recorded by its fork birth")),
    }
}

/// The ending that the stored records of a checked end have to name.
fn stored_end(ended: LogEnded) -> DisposalEnd {
    match ended.kind() {
        EndKind::Dropped => DisposalEnd::Dropped { end: ended.end().0 },
        EndKind::UnsealedFork => DisposalEnd::UnsealedFork { end: ended.end().0 },
        EndKind::Unborn => DisposalEnd::Unborn,
    }
}

impl DisposalRead for Reader<'_, '_> {
    async fn observe_disposal(&self, database: Uuid) -> Result<DisposalObservation> {
        let store = self.reclamation.storage.store().as_ref();
        let records = CollectionRecords::new(store);
        let tombstones = records.tombstones(database).await?;
        let retirement = records.final_retirement(database).await?;
        self.check_ending(database, retirement.as_ref(), &tombstones)?;
        // A writer announces itself before checking these storage fences. After a fence,
        // scan for the earlier attempts before sampling anything their last transfer can
        // change. An empty inventory sampled before a successful payment could be stale.
        let has_fork_staging_writers = self.reclamation.fork_uploads_in_flight(database).await?;
        let manifest = lineage::lineage(store, database).await?;
        let admission = self.admission(database, retirement.as_ref(), &tombstones, &manifest)?;
        self.observed(database, admission, &manifest, has_fork_staging_writers).await
    }
}

impl Reader<'_, '_> {
    /// Refuses records of an admission that is of another ending than the checked one that was selected.
    fn check_ending(&self, database: Uuid, retirement: Option<&FinalRetirement>, tombstones: &[Tombstone]) -> Result<()> {
        let Ending::Terminal(ended) = self.ending else { return Ok(()) };
        let expected = stored_end(ended);
        if step::ending_differs(ended.db() != database,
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
            Ending::Terminal(ended) if ended.db() == database => terminal(ended, manifest),
            Ending::Loss { lost, .. } if lost.db() == database => {
                CheckedEnding::lost(database, lost.end(), Some(lost.successor()))
                    .ok_or_else(|| Anomaly::from_code(crate::errors::LOST_ENDING, "LostEnd must name a successor"))
            }
            _ => Err(Anomaly::from_code(crate::errors::NOT_DISPOSED, "The database has no checked disposal ending")),
        }
    }

    /// What is stored of the generations, and whether that covers the whole history through the ending.
    async fn covered(&self, database: Uuid, admission: &DisposalAdmission) -> Result<(StoredGenerations, Coverage)> {
        let storage = self.reclamation.storage;
        let store = storage.store().as_ref();
        let generations = StoredGenerations::read(store, storage.domain_name(), database).await?;
        let coverage = match (&admission, self.ending) {
            (DisposalAdmission::Pending(_), Ending::Loss { lost, .. }) => {
                let loss = generations.through_loss(lost.durable(), lost.end());
                if let Some(leftover) = loss.leftover {
                    tracing::warn!(%database, leftover, end = lost.end(), "A lost database left a root past its end, which goes with its other objects");
                }
                loss.coverage
            }
            (DisposalAdmission::Pending(ending), Ending::Terminal(ended)) => match ended.certified_from() {
                Some(first) => generations.through_held_end(first.0, ending.end_position()),
                None => generations.through_end(ending.end_position()),
            },
            (DisposalAdmission::Pending(_), Ending::Recorded) => return Err(Anomaly::from_code(
                crate::errors::NOT_DISPOSED, "The database has no recorded ending",
            )),
            (DisposalAdmission::Retired(_) | DisposalAdmission::Tombstoned(_), _) => generations.stored(),
        };
        Ok((generations, coverage))
    }

    /// Whether the successor of a declared loss has a root of its own or has ended. Any other ending has no successor.
    async fn successor_stands(&self, records: &CollectionRecords<'_>) -> Result<bool> {
        Ok(match self.ending {
            Ending::Loss { lost, successor_ended } => {
                successor_ended.is_some_and(|ended| ended.db() == lost.successor())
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
        if self.reclamation.storage.families().database_destroyed(database).await? { return Ok((true, None)); }
        Ok((false, self.reclamation.time.witness_scope().await.ok()
            .map(|now| Witness { lower: now.lower(), upper: now.upper() })))
    }

    /// Reads everything else that the verdict asks about, after the admission was read.
    async fn observed(
        &self, database: Uuid, admission: DisposalAdmission, manifest: &lineage::Lineage, has_fork_staging_writers: bool,
    ) -> Result<DisposalObservation> {
        let storage = self.reclamation.storage;
        let store = storage.store().as_ref();
        let records = CollectionRecords::new(store);
        let (generations, coverage) = self.covered(database, &admission).await?;
        let unread = if coverage == Coverage::Known { UnreadEvidence::unknown() } else {
            self.unread(database, &admission, &generations).await?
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
            has_fork_staging_writers,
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
        self.objects_and_claims.is_empty() && self.progress.is_empty() && self.ledger.is_empty()
    }
}

/// When the sweep deletes the names of a directory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SweptWith {
    /// With the objects and claims, each once nothing reaches it.
    Objects,
    /// After every patch, since a patch that stays is read through them.
    Progress,
    /// Each patch once no fork follows it.
    Ledger,
}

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
    Ok(match family {
        // A file's name is an address and says nothing of a database. The records of its root and its retirement lead to it.
        KeyFamily::Object => (SweptWith::Objects, vec![]),
        // The steps that end the lineage's edges and birth records remove them. The receipts among them stay.
        KeyFamily::ManifestOfIds => (SweptWith::Objects, vec![]),
        KeyFamily::CatalogPage => (SweptWith::Objects, vec![ScopedObjectPath::catalog("catalog", database)?]),
        KeyFamily::WrappedTokenKey => (SweptWith::Objects, vec![ScopedObjectPath::new("~rtdb-v1", database)?]),
        KeyFamily::RootOfPositions => (SweptWith::Objects, vec![ScopedObjectPath::hyphenated("db", database)?]),
        KeyFamily::AdapterEvidence => (SweptWith::Objects, vec![rtdb_reclaim_ledger::receipt_seals::prefix(domain, database)?]),
        KeyFamily::HeldAnswer => (SweptWith::Objects, vec![rtdb_reclaim_ledger::held_answers::HeldAnswers::prefix(database)?]),
        KeyFamily::CollectionOfNames => (SweptWith::Objects, CollectionKind::ALL.iter()
            .filter(|kind| kind.on_disposal() == OnDisposal::Swept)
            .map(|kind| Ok(kind.of(database)?)).collect::<Result<_>>()?),
        KeyFamily::EraseLedger => (SweptWith::Progress, Vec::from(rtdb_erase_ledger::erase_ledger::prefixes(domain, database)?)),
        KeyFamily::EraseProgress => (SweptWith::Progress, vec![crate::progress::EraseProgressRecords::issuer_prefix(domain, database)?]),
        KeyFamily::ErasurePatch => (SweptWith::Ledger, vec![crate::passes::erasure::patch_prefix(domain, database)?]),
    })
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
    use crate::passes::collector::NoDrops;
    use bytes::Bytes;
    use logkeeper_contract::{EndCause, Head, Lsn, RootBasis};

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
        use rtdb_fold_persisted::catalog::{database_id, page_directory};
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
        use rtdb_lineage::errors::LINEAGE_UNLINKED;

        let store = rtdb_unit_store::memory::units();
        let records = CollectionRecords::new(&store);
        let [parent, fork, pruned, late, attempt] = [1, 2, 3, 4, 9].map(Uuid::from_u128);
        lineage_secrets::write_birth(&store, parent, parent).await.unwrap();
        let birth = lineage::Birth::fork(7, None, None);
        let known = async || relatives(&store, &records, parent).await.unwrap();
        assert_eq!(known().await, Relatives::Open, "a database that still admits forks has no final list");

        lineage::open_birth_edge(&store, parent, fork, 0, attempt, i64::MAX, None).await.unwrap();
        lineage::open_birth_edge(&store, parent, pruned, 0, attempt, 5, None).await.unwrap();
        assert_eq!(lineage::settle_expired_edges(&store, parent, rtdb_value::lapse::WitnessedLower::from_persisted_widened(rtdb_value::timestamp::Timestamp(10))).await.unwrap().closed, 1);
        lineage::close_to_readers(&store, parent).await.unwrap();
        lineage::close_to_readers(&store, parent).await.unwrap();

        // The fork registers, links and closes its edge between two reads of the disposal.
        assert_eq!(known().await, Relatives::UnderWay);
        lineage::record_child(&store, parent, fork, birth, None, lineage::BornOn::default()).await.unwrap();
        assert_eq!(known().await, Relatives::Named(BTreeSet::from([fork])));
        lineage::close_edge(&store, parent, fork).await.unwrap();
        assert_eq!(known().await, Relatives::Named(BTreeSet::from([fork])));

        // A fork that was prepared before the disposal opens its edge after it.
        assert_eq!(lineage::open_birth_edge(&store, parent, late, 0, attempt, i64::MAX, None).await.unwrap_err().code, LINEAGE_UNLINKED);
        assert_eq!(lineage::begin_fork_root_pin(&store, parent, late, 0, (7, [1; 32])).await.err().unwrap().code, LINEAGE_UNLINKED);

        // The attempt outlived its edge.
        assert_eq!(lineage::record_child(&store, parent, pruned, birth, None, lineage::BornOn::default()).await.unwrap_err().code, LINEAGE_UNLINKED);
        assert!(!lineage::has_child(&store, parent, pruned).await.unwrap());
        // Its id is spent, so no pass waits for it. A linked fork is never forgotten this way.
        assert!(!lineage::forget_unborn(&store, fork).await.unwrap());
        assert!(lineage::lineage(&store, pruned).await.unwrap().birth_refused());
        assert_eq!(known().await, Relatives::Named(BTreeSet::from([fork])));

        // A repeated birth of the fork is still answered, and its own forks are not of the closed database.
        lineage::record_child(&store, parent, fork, birth, None, lineage::BornOn::default()).await.unwrap();
        lineage::open_birth_edge(&store, fork, late, 0, attempt, i64::MAX, None).await.unwrap();
        assert_eq!(known().await, Relatives::Named(BTreeSet::from([fork])));
    }

    /// Unrun. Two databases of one family are imported from a lost region, and one of them is forked.
    #[tokio::test]
    async fn the_imports_of_one_family_are_relatives_although_their_founder_was_born_elsewhere() {
        let store = rtdb_unit_store::memory::units();
        let records = CollectionRecords::new(&store);
        let [founder, first, second, fork] = [1, 2, 3, 4].map(Uuid::from_u128);
        let lost = lineage_secrets::ReplacedRegion::new("east-cell", Uuid::from_u128(9), "east", rtdb_value::timestamp::Timestamp(10), rtdb_value::timestamp::Timestamp(10)).unwrap();
        let regions = lineage_secrets::ReplacedRegions::default().followed_by(lost).unwrap();
        for import in [first, second] { lineage_secrets::inherit_birth(&store, import, founder, &regions).await.unwrap(); }
        lineage::open_birth_edge(&store, second, fork, 0, Uuid::from_u128(9), i64::MAX, None).await.unwrap();
        lineage::record_child(&store, second, fork, lineage::Birth::fork(7, None, None), None, lineage::BornOn::default()).await.unwrap();
        lineage_secrets::write_birth(&store, fork, second).await.unwrap();
        lineage::close_to_readers(&store, first).await.unwrap();
        // The fork of the other import reads the same rows too.
        assert_eq!(relatives(&store, &records, first).await.unwrap(), Relatives::Named(BTreeSet::from([second, fork])));
    }

    #[tokio::test]
    async fn only_a_proven_original_or_a_branch_with_a_recorded_end_is_free_of_later_holds() {
        let store = rtdb_unit_store::memory::units();
        let (parent, fork, unlinked) = (Uuid::from_u128(1), Uuid::from_u128(2), Uuid::from_u128(3));
        let ordered = async |database, ended, writer_epoch| {
            later_holds(&store, database, Some(database.as_u128()), ended, writer_epoch, None, &NoDrops).await
        };
        let judged = async |database| ordered(database, None, Some(3)).await;
        assert_eq!(judged(parent).await, LaterHolds::Possible, "no birth record");
        lineage_secrets::write_birth(&store, parent, parent).await.unwrap();
        assert_eq!(judged(parent).await, LaterHolds::ClosedBeforeOrder);
        assert_eq!(ordered(parent, None, None).await, LaterHolds::Possible, "the order names no writer");
        for listed in [Some(unlinked.as_u128()), None] {
            assert_eq!(later_holds(&store, parent, listed, None, Some(3), None, &NoDrops).await, LaterHolds::Possible,
                "the owner decided about another database");
        }
        lineage_secrets::write_birth(&store, fork, fork).await.unwrap();
        lineage::record_child(&store, parent, fork, lineage::Birth::Fork { at: 7, as_of: None }, None, lineage::BornOn::default()).await.unwrap();
        assert_eq!(judged(fork).await, LaterHolds::Possible, "a lineage link names a parent");
        let ended = |branch: Uuid, original: Uuid| Some(EndedBranch { branch: branch.as_u128(), original: original.as_u128() });
        assert_eq!(ordered(fork, ended(fork, parent), None).await, LaterHolds::BranchEndedFirst);
        assert_eq!(ordered(fork, ended(unlinked, parent), Some(3)).await, LaterHolds::Possible, "the end of another branch");
        assert_eq!(ordered(fork, ended(fork, unlinked), Some(3)).await, LaterHolds::Possible, "its parent did not record the end");
        assert_eq!(ordered(parent, ended(fork, parent), Some(3)).await, LaterHolds::Possible, "the end of a branch says nothing about its original");
        // The branch was declared lost twice. The last successor continues it, and the original's record covers that one.
        let [next, last] = [4, 5].map(Uuid::from_u128);
        lineage::record_loss(&store, fork, next, 9, None, lineage::BornOn::default()).await.unwrap();
        lineage::record_loss(&store, next, last, 9, None, lineage::BornOn::default()).await.unwrap();
        for successor in [next, last] {
            assert_eq!(ordered(successor, ended(successor, parent), Some(3)).await, LaterHolds::BranchEndedFirst);
            assert_eq!(ordered(successor, ended(successor, fork), Some(3)).await, LaterHolds::Possible, "a lost branch recorded no end");
            assert_eq!(ordered(successor, ended(fork, parent), Some(3)).await, LaterHolds::Possible, "the order names the lost database");
            assert_eq!(judged(successor).await, LaterHolds::Possible);
        }
        // The successor of an original continues that original and is no branch of it.
        let replacement = Uuid::from_u128(6);
        lineage::record_loss(&store, parent, replacement, 9, None, lineage::BornOn::default()).await.unwrap();
        lineage_secrets::write_birth(&store, replacement, parent).await.unwrap();
        assert_eq!(ordered(replacement, ended(replacement, parent), Some(3)).await, LaterHolds::Possible);
        assert_eq!(judged(replacement).await, LaterHolds::Possible);
        lineage_secrets::write_birth(&store, unlinked, parent).await.unwrap();
        assert_eq!(judged(unlinked).await, LaterHolds::Possible, "another database founded its family");
    }

    /// Every database of the list was dropped under the same order.
    struct Dropped(Vec<Uuid>, RuledDrop);

    impl RuledDrops for Dropped {
        fn of<'a>(&'a self, database: Uuid) -> logkeeper_contract::BoxFuture<'a, Option<RuledDrop>> {
            Box::pin(async move { self.0.contains(&database).then_some(self.1) })
        }
    }

    #[tokio::test]
    async fn the_drop_of_its_original_settles_a_branch_and_what_continues_it_and_no_copy_or_deeper_fork() {
        let store = rtdb_unit_store::memory::units();
        let [original, branch, deeper, lost, successor, again, founderless] = [1, 2, 3, 4, 5, 6, 7].map(Uuid::from_u128);
        lineage_secrets::write_birth(&store, original, original).await.unwrap();
        for (parent, child) in [(original, branch), (branch, deeper), (original, lost)] {
            lineage_secrets::write_birth(&store, child, parent).await.unwrap();
            lineage::record_child(&store, parent, child, lineage::Birth::Fork { at: 7, as_of: None }, None, lineage::BornOn::default()).await.unwrap();
        }
        for (lost, successor) in [(lost, successor), (successor, again), (original, founderless)] {
            lineage::record_loss(&store, lost, successor, 9, None, lineage::BornOn::default()).await.unwrap();
            lineage_secrets::write_birth(&store, successor, lost).await.unwrap();
        }
        let ruling = HoldRuling::NoneStands { ledger: 8, position: 5 };
        let drop = RuledDrop { ruling, writer_epoch: Some(3), fence: Some(7) };
        let dropped = Dropped(vec![original, branch, lost, successor], drop);
        let judged = async |database, own, drops: &dyn RuledDrops| {
            later_holds(&store, database, Some(database.as_u128()), None, Some(4), Some(own), drops).await
        };
        assert_eq!(judged(branch, ruling, &NoDrops).await, LaterHolds::Possible, "the original still lives");
        assert_eq!(judged(branch, ruling, &Dropped(vec![deeper], drop)).await, LaterHolds::Possible, "another database was dropped");
        assert_eq!(judged(branch, ruling, &dropped).await, LaterHolds::OriginalDroppedFirst);
        assert_eq!(judged(successor, ruling, &dropped).await, LaterHolds::OriginalDroppedFirst, "it continues a branch of the original");
        assert_eq!(judged(again, ruling, &dropped).await, LaterHolds::OriginalDroppedFirst, "the successor was lost too");
        for (listed, settled) in [(lost, true), (successor, true), (branch, false), (original, false)] {
            let later = later_holds(&store, again, Some(listed.as_u128()), None, Some(4), Some(ruling), &dropped).await;
            assert_eq!(later == LaterHolds::OriginalDroppedFirst, settled, "the owner listed {listed}");
        }
        assert_eq!(judged(again, HoldRuling::NoneStands { ledger: 9, position: 5 }, &dropped).await, LaterHolds::Possible, "it carries another decision");
        assert_eq!(judged(founderless, ruling, &dropped).await, LaterHolds::Possible, "the successor of a lost original");
        assert_eq!(judged(deeper, ruling, &dropped).await, LaterHolds::Possible, "a branch of a branch");
        assert_eq!(judged(branch, HoldRuling::NoneStands { ledger: 9, position: 5 }, &dropped).await, LaterHolds::Possible, "a Copy has its own ledger");
        assert_eq!(judged(branch, HoldRuling::NoneStands { ledger: 8, position: 6 }, &dropped).await, LaterHolds::Possible, "a later read");
        let quarantined = Dropped(vec![original], RuledDrop { fence: None, ..drop });
        assert_eq!(judged(branch, ruling, &quarantined).await, LaterHolds::Possible, "nothing froze its writer");
    }

    #[tokio::test]
    async fn unsealed_fork_ending_uses_the_lineage_cut() {
        let store = rtdb_unit_store::memory::units();
        let parent = Uuid::from_u128(1);
        let fork = Uuid::from_u128(2);
        let head = Head::End {
            end: Lsn(8), root: None, chain: [0; 32], basis: RootBasis::Empty,
            cause: EndCause::Terminal { last: None, held: None, memo: Bytes::new() }, last_masking: Lsn(0),
        };
        let ended = LogEnded::unsealed_fork(fork, &head, Lsn(8)).unwrap();
        assert!(terminal(ended, &lineage::lineage(&store, fork).await.unwrap()).is_err());
        lineage::record_child(&store, parent, fork, lineage::Birth::Fork { at: 7, as_of: None }, None, lineage::BornOn::default())
            .await.unwrap();
        assert!(terminal(ended, &lineage::lineage(&store, fork).await.unwrap()).is_err());
    }
}

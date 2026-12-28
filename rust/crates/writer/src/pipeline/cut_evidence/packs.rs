//! Which seal packs a commit makes due, and the evidence that they were kept (`dev/architecture/evidence.md`). [`archived`]
//! decides from the archive's own index whether the packs of a span are kept, and all evidence comes from its answer. The
//! evidence names its database, writer and segment, and a publication compares each with its own group.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::Lsn;
use rtdb_storage_encoding::coord::{DatabaseId, WriterEpoch};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Records per seal pack.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const PACK_RECORDS: u64 = 256;

#[cfg(verus_keep_ghost)]
verus! {
    /// The records of a segment whose records start after `base`, through `end`.
    pub(crate) open spec fn into_segment(end: u64, base: u64) -> u64 {
        if end > base { (end - base) as u64 } else { 0 }
    }

    /// The pack obligations of a commit moving the acknowledged head from `before` to `through` on a segment whose
    /// records start after `base`: the fenced segments' once the seat rolled since `before`, and the seat's own full
    /// packs once the commit crossed a pack boundary.
    pub(crate) open spec fn obligations(before: u64, through: u64, base: u64) -> (bool, bool) {
        (before <= base, into_segment(before, base) / PACK_RECORDS < into_segment(through, base) / PACK_RECORDS)
    }
}

/// The packs a commit that moved a seat's acknowledged head from `before` to `through`, on a segment whose records start
/// after `segment_base`, makes due: the fenced segments' once the seat rolled since `before`, and the seat's own full
/// packs once the commit crossed a pack boundary. Home's writer and every owner writer decide by it (R79 §3.2).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == obligations(before, through, segment_base)))]
pub(crate) fn packs_due(before: u64, through: u64, segment_base: u64) -> (bool, bool) {
    let rolled = before <= segment_base;
    let from = if before > segment_base { before - segment_base } else { 0 };
    let to = if through > segment_base { through - segment_base } else { 0 };
    (rolled, from / PACK_RECORDS < to / PACK_RECORDS)
}

/// How many times the retained-log quota the archive may keep below the history floor before client writes other than erasures wait.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const KEPT_EVIDENCE_QUOTAS: u64 = 48;

#[cfg(verus_keep_ghost)]
verus! {
    /// The evidence is below 48 quotas, which is [`KEPT_EVIDENCE_QUOTAS`].
    // lean-link: evidence_room = RTDB.Writer.LogHeadroom.room
    pub(crate) open spec fn has_room(kept: u64, quota: u64) -> bool { kept < 48 * quota }
}

/// Whether a database that keeps `kept` bytes of evidence below its history floor may take any client write under the
/// retained-log quota `quota`. Without a quota nothing is limited.
///
/// The answer is about new writes only. It never lets evidence go: a pack leaves when `Archive::evidence_bound` says that no
/// retry can need it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (quota matches Some(quota) ==> has_room(kept, quota)),
))]
pub(crate) fn evidence_has_room(kept: u64, quota: Option<u64>) -> bool {
    match quota {
        None => true,
        Some(quota) => kept / KEPT_EVIDENCE_QUOTAS < quota,
    }
}

/// How many erasure records a database may append while the evidence below its floor is at the limit.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const ERASURE_RESERVE_RECORDS: u64 = 1 << 24;

#[cfg(verus_keep_ghost)]
verus! {
    /// The count once a group is admitted under a reserve of `reserve` records.
    // lean-link: evidence_room = RTDB.Writer.LogHeadroom.past
    pub(crate) open spec fn past(room: bool, erasures: Option<u64>, spent: u64, reserve: u64) -> Option<int> {
        if room {
            Some(0)
        } else {
            match erasures {
                Some(records) => if spent + records <= reserve { Some(spent + records) } else { None },
                _ => None,
            }
        }
    }

    // lean-link: evidence_room = RTDB.Writer.LogHeadroom.takes
    pub(crate) open spec fn takes(beyond: bool, erases: bool) -> bool { beyond ==> erases }
}

/// Whether a record may draw on the erasure reserve. `beyond` says that it commits more than erasure
/// (`rtdb_tx::log_entry::commits_beyond_erasure`), and `erases` that it erases a version the database stores
/// (`rtdb_tx::log_entry::erases_stored_versions`). A submit is atomic, so one with an effective erase draws whole. An erase
/// that selects nothing carries no other work through.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == takes(beyond, erases)))]
pub(crate) fn takes_reserve(beyond: bool, erases: bool) -> bool {
    !beyond || erases
}

/// The erasure records appended past the limit once a group of client work is admitted, or `None` when the group waits.
///
/// `room` is [`evidence_has_room`]. `erasures` counts the group's records when each of them [`takes_reserve`], and is `None`
/// for any other client work. `spent` is the count before the group. Work that carries no effective erase, however much
/// evidence it left, takes nothing from what erasures may still append.
/// The count bounds bytes too: the evidence of a record holds its header and one digest of its body, so its size does not
/// depend on the operations of the submit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> past(room, erasures, spent, ERASURE_RESERVE_RECORDS) is None,
    out matches Some(count) ==> past(room, erasures, spent, ERASURE_RESERVE_RECORDS) == Some(count as int),
))]
pub(crate) fn spent_past_limit(room: bool, erasures: Option<u64>, spent: u64) -> Option<u64> {
    if room { return Some(0); }
    match erasures {
        Some(records) => {
            if spent <= ERASURE_RESERVE_RECORDS && records <= ERASURE_RESERVE_RECORDS - spent { Some(spent + records) } else { None }
        }
        None => None,
    }
}

/// The packs one writer keeps of one segment, through one position. It says what is asked, and is no evidence.
#[derive(Clone, Copy)]
pub(crate) struct PackSpan {
    pub(crate) database: DatabaseId,
    pub(crate) epoch: WriterEpoch,
    pub(crate) segment: u128,
    pub(crate) through: Lsn,
    /// The segment takes no more records, so its last pack may be short. An open segment keeps full packs only.
    pub(crate) closed: bool,
}

/// The archive was complete for its span once: it held every pack of it when its index was read. Only [`archived`] forms it.
/// That stays true. A retirement may later take a pack out, but only one that no retry can need.
pub(crate) struct ArchivedPacks { span: PackSpan }

/// The archive misses a pack of its span. Only [`archived`] forms it, and the work that keeps the packs holds it.
pub(crate) struct PacksOwed { span: PackSpan }

/// Every segment the seat fenced before `segment` has its packs in the archive, under the writer at `epoch`. Only
/// [`RolledEvidence::kept`] forms it.
pub(crate) struct RolledEvidence {
    database: DatabaseId,
    epoch: WriterEpoch,
    segment: u128,
}

/// The full packs of the seat's own segment are in the archive, or the work that keeps them holds them. Work can be
/// dropped, so this never says that the archive holds them: the roll that fences the segment asks for every pack again.
pub(crate) struct FullEvidence { span: PackSpan }

#[cfg(verus_keep_ghost)]
verus! {
    /// Nothing of `span` is owed when `missing` is the first of its positions that the archive lacks.
    pub(crate) open spec fn settles(span: PackSpan, missing: Option<Lsn>) -> bool {
        match missing {
            None => true,
            Some(first) => span.through.0 < first.0
                || (!span.closed && span.through.0 - first.0 + 1 < PACK_RECORDS),
        }
    }

    /// `kept[i]` holds every pack of the fenced segment `fenced[i]` through its end, for this database and writer.
    pub(crate) open spec fn keeps_all(
        database: DatabaseId, epoch: WriterEpoch, fenced: Seq<(u128, Lsn)>, kept: Seq<ArchivedPacks>,
    ) -> bool {
        &&& kept.len() == fenced.len()
        &&& forall|i: int| 0 <= i < fenced.len() ==> (#[trigger] kept[i]).covers() == PackSpan {
            database, epoch, segment: fenced[i].0, through: fenced[i].1, closed: true,
        }
    }

    impl ArchivedPacks {
        pub(crate) closed spec fn covers(self) -> PackSpan { self.span }
    }

    impl PacksOwed {
        pub(crate) closed spec fn covers(self) -> PackSpan { self.span }
    }

    impl RolledEvidence {
        pub(crate) closed spec fn owner(self) -> DatabaseId { self.database }
        pub(crate) closed spec fn writer(self) -> WriterEpoch { self.epoch }
        pub(crate) closed spec fn before(self) -> u128 { self.segment }
    }

    impl FullEvidence {
        pub(crate) closed spec fn covers(self) -> PackSpan { self.span }
    }
}

/// Decides whether the archive holds the packs of `span`, from the first of its positions that the archive lacks. The caller
/// read that position from the archive's index, or knows that the archive was never asked and gives the segment's base.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Ok) == settles(span, missing),
        out matches Ok(kept) ==> kept.covers() == span,
        out matches Err(owed) ==> owed.covers() == span,
))]
pub(super) fn archived(span: PackSpan, missing: Option<Lsn>) -> Result<ArchivedPacks, PacksOwed> {
    let settled = match missing {
        None => true,
        Some(first) => span.through.0 < first.0 || (!span.closed && span.through.0 - first.0 < PACK_RECORDS - 1),
    };
    if settled { Ok(ArchivedPacks { span }) } else { Err(PacksOwed { span }) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PackSpan {
    /// Whether both ask for the same packs under one writer of one database.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*self == *other)))]
    pub(crate) fn same(&self, other: &Self) -> bool {
        self.database.same(other.database) && self.epoch.0 == other.epoch.0 && self.segment == other.segment
            && self.through.0 == other.through.0 && self.closed == other.closed
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PacksOwed {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.covers()))]
    pub(super) fn span(&self) -> PackSpan { self.span }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RolledEvidence {
    /// The evidence that the seat on `segment` kept the packs of every segment in `fenced`, each with its end.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == keeps_all(database, epoch, fenced@, kept@),
            out matches Some(rolled) ==> rolled.owner() == database && rolled.writer() == epoch && rolled.before() == segment,
    ))]
    pub(super) fn kept(
        database: DatabaseId, epoch: WriterEpoch, segment: u128, fenced: &[(u128, Lsn)], kept: &[ArchivedPacks],
    ) -> Option<Self> {
        if kept.len() != fenced.len() { return None; }
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= fenced@.len(),
                kept@.len() == fenced@.len(),
                forall|k: int| 0 <= k < i ==> (#[trigger] kept@[k]).covers() == (PackSpan {
                    database, epoch, segment: fenced@[k].0, through: fenced@[k].1, closed: true,
                }),
            decreases fenced@.len() - i,
        ))]
        while i < fenced.len() {
            let due = PackSpan { database, epoch, segment: fenced[i].0, through: fenced[i].1, closed: true };
            if !kept[i].span.same(&due) {
                #[cfg(verus_keep_ghost)]
                proof! { assert(kept@[i as int].covers() != due); }
                return None;
            }
            i += 1;
        }
        Some(Self { database, epoch, segment })
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.owner()))]
    pub(crate) fn database(&self) -> DatabaseId { self.database }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.writer()))]
    pub(crate) fn epoch(&self) -> WriterEpoch { self.epoch }

    /// The segment the seat appended to when these packs were kept.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.before()))]
    pub(crate) fn segment(&self) -> u128 { self.segment }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FullEvidence {
    /// The archive holds the packs.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.covers() == packs.covers()))]
    pub(super) fn kept(packs: ArchivedPacks) -> Self { Self { span: packs.span } }

    /// The work that keeps the packs holds what is owed.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.covers() == owed.covers()))]
    pub(super) fn held(owed: &PacksOwed) -> Self { Self { span: owed.span } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.covers()))]
    pub(crate) fn span(&self) -> PackSpan { self.span }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn span(segment: u128, through: u64, closed: bool) -> PackSpan {
        PackSpan { database: DatabaseId([1; 16]), epoch: WriterEpoch(3), segment, through: Lsn(through), closed }
    }

    fn whole(span: PackSpan) -> ArchivedPacks {
        let Ok(packs) = archived(span, None) else { panic!("the archive lacks nothing") };
        packs
    }

    #[test]
    fn an_open_segment_owes_full_packs_and_a_closed_one_owes_every_pack() {
        assert!(archived(span(7, 100 + PACK_RECORDS - 2, false), Some(Lsn(100))).is_ok());
        assert!(archived(span(7, 100 + PACK_RECORDS - 1, false), Some(Lsn(100))).is_err());
        assert!(archived(span(7, 100, true), Some(Lsn(100))).is_err());
        assert!(archived(span(7, 99, true), Some(Lsn(100))).is_ok(), "an empty segment has no pack");
    }

    #[test]
    fn rolled_evidence_needs_the_closed_packs_of_each_fenced_segment_of_its_own_database_and_writer() {
        let (database, epoch) = (DatabaseId([1; 16]), WriterEpoch(3));
        let fenced = [(7, Lsn(10)), (8, Lsn(20))];
        let kept = |packs: &[ArchivedPacks]| RolledEvidence::kept(database, epoch, 9, &fenced, packs).is_some();
        assert!(kept(&[whole(span(7, 10, true)), whole(span(8, 20, true))]));
        assert!(!kept(&[whole(span(7, 10, true))]), "a fenced segment is missing");
        assert!(!kept(&[whole(span(7, 10, true)), whole(span(8, 19, true))]), "short of the segment's end");
        assert!(!kept(&[whole(span(7, 10, true)), whole(span(8, 20, false))]), "only the full packs");
        let foreign = PackSpan { database: DatabaseId([2; 16]), ..span(8, 20, true) };
        assert!(!kept(&[whole(span(7, 10, true)), whole(foreign)]), "another database");
        let older = PackSpan { epoch: WriterEpoch(2), ..span(8, 20, true) };
        assert!(!kept(&[whole(span(7, 10, true)), whole(older)]), "another writer");
        assert!(RolledEvidence::kept(database, epoch, 9, &[], &[]).is_some(), "the seat fenced no segment");
    }
}

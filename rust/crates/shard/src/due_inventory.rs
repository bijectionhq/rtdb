//! The authenticated owner inventory of a database's pending dues at one cut (SHARD-v2 R82, the inventory follow-up).
//!
//! A due consumer that routes by owner (a `RowDueEvent` names the `owner` and `lineage_id` of its slot, R82) needs to know which
//! owners hold pending dues at all, and that the list it got is every one of them. The inventory answers, at the cut `v`:
//!
//! - **The coverage (CR1 of R79, R57 §4).** The owners of the whole cell window `[0, 2^64)` at `v`: home always, and every shard
//!   the placement gives cells at `v`, each naming the cells it owns ([`ShardPlacement::cells_of_at`]). The named ranges tile the
//!   window with no gap and no overlap, so no owner is omitted and none is invented. A giver a merge retired owns no cell at `v`
//!   and its slots moved to its receivers with the handoff, so it is no owner here.
//! - **The certificate (R79).** The authenticated home judge binds the Mark fold, the trail opens the placement at the cut,
//!   and the owner proofs cover exactly that roster ([`Certificate`]).
//!   The single-stream inventory has no placed certificate.
//! - **The entries.** `(owner, lineage, earliest pending due)` for every covering owner whose due index holds a pending
//!   (fired, unclaimed) due, in owner order. The owner is the one a `RowDueEvent` of that slot names: the shard whose own database
//!   holds the slot index, and home for every slot in home's database, a shard whose stream lives in home's log included, since
//!   its slots lie in home's index (R12). The lineage is the logical database's fork-family founder, as on the event.
//! - **Pages.** A page lists the entries of the covering owners in `(after, through]`; its continuation names the cut, the
//!   coverage's digest and `through`, bound to the caller's request binding. A resumed page recomputes the coverage at the
//!   cursor's cut and refuses a cursor whose coverage, binding or position it does not name. The pages of one inventory are
//!   contiguous in owner order and the last one ends at the last covering owner.
//!
//! [`DueInventoryPage::verify_with`] is the client's check of one page, from the page alone: the coverage tiles the window and
//! holds home, the certificate verifies for exactly its owners at the page's cut, the entries lie in the page's owner span and
//! name covering owners, and the continuation is present exactly while owners remain.
//!
//! At one shard the inventory is home alone: its coverage is home over every cell, it carries no certificate, and its one page
//! lists home's earliest pending due where home holds one.

use crate::write::placement::PlacementFold;
use std::{collections::BTreeSet, num::NonZeroUsize};

use rtdb_fold_persisted::history::ShardPlacement;
use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{cell::CellRange, coord::Version, error::{Anomaly, Result}, timestamp::Timestamp};
use sha2::{Digest, Sha256};

use rtdb_history::certificate::{ClientState, ReadKind, Selection};
use rtdb_shard_proof::Certificate;

use crate::placement::tiling::{Answer, require_tiling};

use crate::{errors::{DUE_INVENTORY_CURSOR, DUE_INVENTORY_INVALID}, owner::reads::fresh::ShardReads};

const COVERAGE_DOMAIN: &[u8] = b"rtdb.shard/due-inventory-coverage/v1\0";
const CURSOR_DOMAIN: &[u8] = b"rtdb.shard/due-inventory-cursor/v1\0";

/// The owners of every cell of the database at one cut, each with the cells it owns there: home first, then each shard in order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnerCoverage {
    pub version: Version,
    pub owners: Vec<Answer>,
}

impl OwnerCoverage {
    /// The coverage of `[0, 2^64)` at `version` by `placement` (R79 CR1): home always, and every shard that owns a cell at
    /// `version`, checked to tile the window ([`require_tiling`]). Home alone over every cell where the database folded no `Place`.
    pub fn at(placement: &ShardPlacement, version: Version) -> Result<Self> {
        if placement.is_absent() {
            return Ok(Self { version, owners: vec![Answer { shard: ShardId::HOME, cells: vec![CellRange::ALL] }] });
        }
        let shards: BTreeSet<ShardId> = std::iter::once(ShardId::HOME).chain(placement.shards()).collect();
        let mut owners = Vec::with_capacity(shards.len());
        for shard in shards {
            let answer = Answer::named_by(placement, shard, version)?;
            if shard == ShardId::HOME || !answer.cells.is_empty() {
                owners.push(answer);
            }
        }
        require_tiling(placement, version, &CellRange::ALL, &owners)?;
        Ok(Self { version, owners })
    }

    /// The covering owners, in owner order.
    pub fn shards(&self) -> impl Iterator<Item = ShardId> + '_ { self.owners.iter().map(|answer| answer.shard) }

    /// The canonical digest of the coverage: its cut, and each owner with every range it names, in order.
    pub fn digest(&self) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(COVERAGE_DOMAIN);
        hash.update(self.version.0.to_be_bytes());
        hash.update((self.owners.len() as u64).to_be_bytes());
        for answer in &self.owners {
            hash.update(answer.shard.0.to_be_bytes());
            hash.update((answer.cells.len() as u64).to_be_bytes());
            for range in &answer.cells {
                hash.update(range.start.to_be_bytes());
                match range.end {
                    Some(end) => { hash.update([1]); hash.update(end.to_be_bytes()); }
                    None => hash.update([0]),
                }
            }
        }
        hash.finalize().into()
    }

    /// The client's check of a coverage, from the coverage alone: home is an owner, the owners are strictly ascending, and the cells
    /// they name tile every cell once.
    pub fn verify(&self) -> Result<()> {
        if self.owners.first().map(|answer| answer.shard) != Some(ShardId::HOME) {
            return Err(invalid("The coverage of a due inventory does not begin with home"));
        }
        if self.owners.windows(2).any(|pair| pair[0].shard >= pair[1].shard) {
            return Err(invalid("The owners of a due inventory's coverage are not strictly ascending"));
        }
        let named: Vec<CellRange> = self.owners.iter().flat_map(|answer| answer.cells.iter().copied()).collect();
        CellRange::tiles(&named, &CellRange::ALL).map_err(|_| invalid("The owners of a due inventory's coverage do not tile every cell"))
    }
}

/// One owner with pending dues: the owner a `RowDueEvent` of its slots names, the logical database's fork-family lineage, and the
/// due time, in UTC microseconds, of its earliest pending due.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OwnerDues {
    pub owner: ShardId,
    pub lineage: [u8; 16],
    pub earliest_micros: Timestamp,
}

/// What reads an owner's due index for the inventory: the earliest pending (fired, unclaimed) due the slot index of `database`
/// holds at or after the cut `at`, `None` where it holds none. The cell's due reader implements it over the owner's
/// row-deadline head (`RowDeadlineIndex`), as the pending-dues page reads it.
#[async_trait::async_trait]
pub trait OwnerDueSource: Send + Sync {
    async fn earliest_pending(&self, owner: ShardId, database: uuid::Uuid, at: Version) -> Result<Option<Timestamp>>;
}

/// Where a page of an inventory resumes: after the covering owner `after`, at the cut `version` whose coverage digests to
/// `coverage`, bound to the caller's request by `binding` ([`InventoryCursor::seal`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InventoryCursor {
    pub database: [u8; 16],
    pub version: Version,
    pub coverage: [u8; 32],
    pub after: ShardId,
    pub seal: [u8; 32],
}

impl InventoryCursor {
    fn sealed(database: [u8; 16], version: Version, coverage: [u8; 32], after: ShardId, binding: &[u8; 32]) -> Self {
        let mut cursor = Self { database, version, coverage, after, seal: [0; 32] };
        cursor.seal = cursor.seal_under(binding);
        cursor
    }

    /// The seal of this cursor under the caller's request `binding`: every field, so no field moves without the seal.
    fn seal_under(&self, binding: &[u8; 32]) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(CURSOR_DOMAIN);
        hash.update(binding);
        hash.update(self.database);
        hash.update(self.version.0.to_be_bytes());
        hash.update(self.coverage);
        hash.update(self.after.0.to_be_bytes());
        hash.finalize().into()
    }

    /// Refuses `rtdb.shard/due-inventory-cursor` a cursor not sealed under `binding` for `database`.
    pub fn open(&self, database: [u8; 16], binding: &[u8; 32]) -> Result<()> {
        if self.database != database || self.seal != self.seal_under(binding) {
            return Err(cursor_refused("The due inventory cursor was not issued for this database and request"));
        }
        Ok(())
    }
}

/// One page of the inventory of `database` at `coverage.version`: the entries of the covering owners in `(after, through]`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DueInventoryPage {
    pub database: [u8; 16],
    pub coverage: OwnerCoverage,
    /// The R79 home judge, trail and owner proofs for the placed cut.
    pub certificate: Option<Certificate>,
    /// The owner the page resumes after; `None` on the first page.
    pub after: Option<ShardId>,
    /// The last covering owner the page visited.
    pub through: ShardId,
    pub owners: Vec<OwnerDues>,
    /// Where the next page resumes; `None` once `through` is the last covering owner.
    pub next: Option<InventoryCursor>,
}

impl DueInventoryPage {
    /// Checks the page against the authenticated roster, followed by its continuation and owner span.
    pub fn verify(
        &self, lineage: [u8; 16], resumed: Option<&InventoryCursor>, placed_from: Option<Version>, state: &mut ClientState,
    ) -> Result<()> {
        self.verify_span(lineage, resumed)?;
        let owners: Vec<u32> = self.coverage.shards().map(|shard| shard.0).collect();
        let version = self.coverage.version;
        match &self.certificate {
            Some(proof) => {
                let mut next = state.clone();
                let selection = Selection { tables: Vec::new(), windows: vec![CellRange::ALL] };
                let verified = rtdb_shard_proof::verify(proof, self.database, version.0, &selection, &ReadKind::Coverage, &mut next)
                    .map_err(|error| error.anomaly())?;
                let placement = proof.placement.as_ref().ok_or_else(|| invalid("The certificate has no cell tiling"))?;
                let mut proved = std::collections::BTreeMap::<u32, Vec<CellRange>>::new();
                for leaf in &placement.leaves {
                    proved.entry(leaf.shard).or_default().push(CellRange { start: leaf.start, end: leaf.end });
                }
                if verified.owners != owners || self.coverage.owners.iter().any(|owner| {
                    let cells = proved.remove(&owner.shard.0).unwrap_or_default();
                    CellRange::coalesce(cells) != owner.cells
                }) {
                    return Err(invalid("The certificate and inventory cover different owners or cells"));
                }
                *state = next;
                Ok(())
            }
            None if owners == [0] && placed_from.is_none_or(|first| version < first) => Ok(()),
            None => Err(invalid("A placed due inventory requires a certificate")),
        }
    }

    fn verify_span(&self, lineage: [u8; 16], resumed: Option<&InventoryCursor>) -> Result<()> {
        self.coverage.verify()?;
        let owners: BTreeSet<ShardId> = self.coverage.shards().collect();
        let coverage = self.coverage.digest();
        if let Some(resumed) = resumed
            && (resumed.database != self.database || resumed.version != self.coverage.version || resumed.coverage != coverage
                || Some(resumed.after) != self.after)
        {
            return Err(invalid("A due inventory page does not answer the cursor it was asked with"));
        }
        if !owners.contains(&self.through) || self.after.is_some_and(|after| after >= self.through || !owners.contains(&after)) {
            return Err(invalid("A due inventory page's owner span is not a span of its covering owners"));
        }
        let in_span = |owner: ShardId| self.after.is_none_or(|after| owner > after) && owner <= self.through;
        if self.owners.iter().any(|entry| !owners.contains(&entry.owner) || !in_span(entry.owner) || entry.lineage != lineage)
            || self.owners.windows(2).any(|pair| pair[0].owner >= pair[1].owner)
        {
            return Err(invalid("A due inventory page lists an owner outside its span, out of order or of another lineage"));
        }
        let last = owners.last().copied().unwrap_or(ShardId::HOME);
        match &self.next {
            None if self.through == last => Ok(()),
            Some(next) if self.through != last && next.database == self.database && next.version == self.coverage.version
                && next.coverage == coverage && next.after == self.through => Ok(()),
            _ => Err(invalid("A due inventory page's continuation does not follow its span")),
        }
    }
}

/// Assembles one page over `coverage` (see the module): visits the covering owners after `after` in order, asking `source` once
/// per owner index, until `limit` entries are listed or the owners run out. An owner whose stream lives in home's log holds its
/// slots in home's index, which home's entry lists, so it lists nothing of its own.
#[allow(clippy::too_many_arguments)]
pub async fn inventory_page(
    placement: &ShardPlacement, home: uuid::Uuid, lineage: [u8; 16], coverage: OwnerCoverage, certificate: Option<Certificate>,
    after: Option<ShardId>, limit: NonZeroUsize, binding: &[u8; 32], source: &dyn OwnerDueSource,
) -> Result<DueInventoryPage> {
    let database = *home.as_bytes();
    let remaining: Vec<ShardId> = coverage.shards().filter(|shard| after.is_none_or(|after| *shard > after)).collect();
    let Some(&first) = remaining.first() else {
        return Err(cursor_refused("The due inventory cursor resumes after the last covering owner"));
    };
    let mut owners = Vec::new();
    let mut through = first;
    for shard in &remaining {
        through = *shard;
        let index = placement.stream_of(*shard).map(|own| own.database());
        let database = match (*shard == ShardId::HOME, index) {
            (true, _) => Some(home),
            (false, Some(own)) if own != home => Some(own),
            (false, _) => None,
        };
        if let Some(database) = database
            && let Some(earliest_micros) = source.earliest_pending(*shard, database, coverage.version).await?
        {
            owners.push(OwnerDues { owner: *shard, lineage, earliest_micros });
            if owners.len() == limit.get() {
                break;
            }
        }
    }
    let last = remaining.last().copied().unwrap_or(through);
    let next = (through != last).then(|| InventoryCursor::sealed(database, coverage.version, coverage.digest(), through, binding));
    Ok(DueInventoryPage { database, coverage, certificate, after, through, owners, next })
}

impl ShardReads {
    /// One page of the owner inventory of the database `home`, of fork-family `lineage`, at the cut `version`, or resumed from
    /// `cursor` (see the module): the coverage at the cut, each covering owner pinned there and sealed into the cut's certificate,
    /// and at most `limit` owners with pending dues. A cursor not issued for `home` under `binding`, or whose coverage the cut no
    /// longer yields, is refused `rtdb.shard/due-inventory-cursor`; a cut no owner can be pinned or sealed at is refused Busy as a
    /// certified read is ([`ShardReads::authenticated_cut`]).
    #[allow(clippy::too_many_arguments)]
    pub async fn due_inventory(
        &self, home: uuid::Uuid, lineage: [u8; 16], version: Version, cursor: Option<&InventoryCursor>, limit: NonZeroUsize,
        binding: &[u8; 32], source: &dyn OwnerDueSource,
    ) -> Result<DueInventoryPage> {
        let (version, after) = match cursor {
            Some(cursor) => {
                cursor.open(*home.as_bytes(), binding)?;
                (cursor.version, Some(cursor.after))
            }
            None => (version, None),
        };
        let coverage = OwnerCoverage::at(&self.placement, version)?;
        if let Some(cursor) = cursor
            && (cursor.coverage != coverage.digest() || !coverage.shards().any(|shard| shard == cursor.after))
        {
            return Err(cursor_refused("The due inventory cursor names a coverage its cut does not yield"));
        }
        let placed_from = self.placement.mark_fold_state().placed_from();
        let certificate = if placed_from > 0 && version.0 >= placed_from {
            let cut = self.pin_cut(&coverage.shards().collect(), version).await?;
            cut.require_held()?;
            let selection = Selection { tables: Vec::new(), windows: vec![CellRange::ALL] };
            let incarnation = self.placement.mark_fold_state().incarnation().marker_position();
            Some(self.authenticated_cut(home, version, &selection, &ReadKind::Coverage, incarnation).await?)
        } else {
            None
        };
        inventory_page(&self.placement, home, lineage, coverage, certificate, after, limit, binding, source).await
    }
}

fn invalid(message: &'static str) -> Anomaly { Anomaly::from_code(DUE_INVENTORY_INVALID, message) }

fn cursor_refused(message: &'static str) -> Anomaly { Anomaly::from_code(DUE_INVENTORY_CURSOR, message) }

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use rtdb_format::log_record::shard::PlaceRange;
    use rtdb_shard_proof::record::ShardRecord;
    use uuid::Uuid;

    use super::*;

    // Guessed fixtures (unrun): home `H`; shard 1 streams into its own database `A` and owns cells [100, 200) from version 10;
    // shard 2 owns [200, 300) from 20 with its stream in home's log; shard 3 streams into `C` and owns [300, 400) from 30.
    const H: Uuid = Uuid::from_u128(0x1);
    const A: Uuid = Uuid::from_u128(0xa);
    const C: Uuid = Uuid::from_u128(0xc);
    const LINEAGE: [u8; 16] = [7; 16];
    const BINDING: [u8; 32] = [3; 32];

    fn place(start: u64, end: u64, shard: u32) -> ShardRecord {
        ShardRecord::Place { places: vec![PlaceRange::Cells { start: start.to_be_bytes(), end: Some(end.to_be_bytes()) }], shard: ShardId(shard), epoch: 1, seat: None }
    }

    fn placement() -> ShardPlacement {
        ShardPlacement::default()
            .fold_record(&ShardRecord::Prepare { shard: ShardId(1), database: A, capacity: 16 }, 1).unwrap()
            .fold_record(&ShardRecord::Stream { shard: ShardId(1), database: A }, 2).unwrap()
            .fold_record(&place(100, 200, 1), 10).unwrap()
            .fold_record(&place(200, 300, 2), 20).unwrap()
            .fold_record(&ShardRecord::Prepare { shard: ShardId(3), database: C, capacity: 16 }, 21).unwrap()
            .fold_record(&ShardRecord::Stream { shard: ShardId(3), database: C }, 22).unwrap()
            .fold_record(&place(300, 400, 3), 30).unwrap()
    }

    /// The earliest pending due each owner index holds, keyed by (owner, database), and every ask in order.
    struct Dues {
        earliest: BTreeMap<(ShardId, Uuid), Timestamp>,
        asked: std::sync::Mutex<Vec<(ShardId, Uuid)>>,
    }

    impl Dues {
        fn new(earliest: &[(u32, Uuid, i64)]) -> Self {
            Self {
                earliest: earliest.iter().map(|(shard, db, at)| ((ShardId(*shard), *db), Timestamp(*at))).collect(),
                asked: std::sync::Mutex::new(Vec::new()),
            }
        }
    }

    #[async_trait::async_trait]
    impl OwnerDueSource for Dues {
        async fn earliest_pending(&self, owner: ShardId, database: Uuid, _: Version) -> Result<Option<Timestamp>> {
            self.asked.lock().unwrap().push((owner, database));
            Ok(self.earliest.get(&(owner, database)).copied())
        }
    }

    fn limit(n: usize) -> NonZeroUsize { NonZeroUsize::new(n).unwrap() }

    #[test]
    fn the_coverage_holds_home_and_every_shard_with_cells_and_tiles_every_cell() {
        let coverage = OwnerCoverage::at(&placement(), Version(30)).unwrap();
        assert_eq!(coverage.shards().collect::<Vec<_>>(), vec![ShardId::HOME, ShardId(1), ShardId(2), ShardId(3)]);
        coverage.verify().unwrap();
        let below = OwnerCoverage::at(&placement(), Version(25)).unwrap();
        assert_eq!(below.shards().collect::<Vec<_>>(), vec![ShardId::HOME, ShardId(1), ShardId(2)], "shard 3 owns no cell below its Place");
        assert_ne!(below.digest(), coverage.digest());
    }

    #[tokio::test]
    async fn at_one_shard_the_inventory_is_home_alone_without_a_certificate() {
        let coverage = OwnerCoverage::at(&ShardPlacement::default(), Version(5)).unwrap();
        assert_eq!(coverage.owners, vec![Answer { shard: ShardId::HOME, cells: vec![CellRange::ALL] }]);
        let dues = Dues::new(&[(0, H, 40)]);
        let page = inventory_page(
            &ShardPlacement::default(), H, LINEAGE, coverage, None, None, limit(8), &BINDING, &dues,
        ).await.unwrap();
        assert_eq!(page.owners, vec![OwnerDues { owner: ShardId::HOME, lineage: LINEAGE, earliest_micros: Timestamp(40) }]);
        assert_eq!((page.through, page.next), (ShardId::HOME, None));
        page.verify(LINEAGE, None, None, &mut ClientState::default()).unwrap();
        assert_eq!(page.verify(LINEAGE, None, Some(Version(4)), &mut ClientState::default()).unwrap_err().code, DUE_INVENTORY_INVALID);
    }

    #[tokio::test]
    async fn pages_list_every_owner_with_pending_dues_by_its_own_index_and_resume_by_a_sealed_cursor() {
        let placement = placement();
        // Shard 2's stream lives in home's log: its slots are in home's index, which home's entry lists.
        let dues = Dues::new(&[(0, H, 50), (1, A, 20), (2, H, 10), (3, C, 30)]);
        let coverage = OwnerCoverage::at(&placement, Version(30)).unwrap();
        let first = inventory_page(
            &placement, H, LINEAGE, coverage.clone(), None, None, limit(2), &BINDING, &dues,
        ).await.unwrap();
        assert_eq!(first.owners.iter().map(|entry| (entry.owner, entry.earliest_micros)).collect::<Vec<_>>(), vec![(ShardId::HOME, Timestamp(50)), (ShardId(1), Timestamp(20))]);
        first.verify_span(LINEAGE, None).unwrap();
        let cursor = first.next.unwrap();
        cursor.open(*H.as_bytes(), &BINDING).unwrap();
        assert_eq!(cursor.open(*H.as_bytes(), &[4; 32]).unwrap_err().code, DUE_INVENTORY_CURSOR, "the cursor is bound to its request");
        let moved = InventoryCursor { after: ShardId(2), ..cursor };
        assert_eq!(moved.open(*H.as_bytes(), &BINDING).unwrap_err().code, DUE_INVENTORY_CURSOR, "no field moves without the seal");
        let last = inventory_page(
            &placement, H, LINEAGE, coverage.clone(), None, Some(cursor.after), limit(2), &BINDING, &dues,
        ).await.unwrap();
        assert_eq!(last.owners, vec![OwnerDues { owner: ShardId(3), lineage: LINEAGE, earliest_micros: Timestamp(30) }]);
        assert_eq!((last.through, last.next), (ShardId(3), None));
        last.verify_span(LINEAGE, Some(&cursor)).unwrap();
        assert!(!dues.asked.lock().unwrap().contains(&(ShardId(2), H)), "an owner whose slots lie in home's index is asked through home's entry");
    }

    #[tokio::test]
    async fn a_page_that_omits_an_owner_or_breaks_its_span_does_not_verify() {
        let placement = placement();
        let dues = Dues::new(&[(1, A, 20), (3, C, 30)]);
        let coverage = OwnerCoverage::at(&placement, Version(30)).unwrap();
        let page = inventory_page(
            &placement, H, LINEAGE, coverage.clone(), None, None, limit(8), &BINDING, &dues,
        ).await.unwrap();
        page.verify_span(LINEAGE, None).unwrap();
        let mut gap = page.clone();
        gap.coverage.owners.retain(|answer| answer.shard != ShardId(3));
        assert_eq!(gap.verify_span(LINEAGE, None).unwrap_err().code, DUE_INVENTORY_INVALID, "an omitted owner leaves a gap");
        assert_eq!(page.verify(LINEAGE, None, Some(Version(10)), &mut ClientState::default()).unwrap_err().code, DUE_INVENTORY_INVALID);
        let mut early = page.clone();
        early.through = ShardId(1);
        assert_eq!(early.verify_span(LINEAGE, None).unwrap_err().code, DUE_INVENTORY_INVALID, "a page ending early continues");
        let mut foreign = page.clone();
        foreign.owners[0].lineage = [8; 16];
        assert_eq!(foreign.verify_span(LINEAGE, None).unwrap_err().code, DUE_INVENTORY_INVALID);
        let mut unordered = page;
        unordered.owners.reverse();
        assert_eq!(unordered.verify_span(LINEAGE, None).unwrap_err().code, DUE_INVENTORY_INVALID);
    }
}

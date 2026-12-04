use std::{collections::{BTreeMap, BTreeSet}, fmt, sync::Arc};

use rtdb_types::{Iid, MemoryBudget, MemoryReservation, Result, TableRef, Timestamp, kernel::Pos};

/// An erase a successor applies (IDEAL §6.2): every version of its subjects ordered at or below its admission time
/// `t_e` and its event `ordinal` there is dropped, whichever database wrote it, and every later version, a put later in
/// the erase's own system time among them, is new data and kept.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScopedErase {
    pub t_e: Timestamp,
    pub ordinal: u64,
    pub iids: Arc<BTreeSet<Iid>>,
}

impl ScopedErase {
    pub fn erases(&self, iid: Iid, system_from: Timestamp, ordinal: u64) -> bool {
        (system_from, ordinal) <= (self.t_e, self.ordinal) && self.iids.contains(&iid)
    }
}

/// One erase of a table: where it committed, and how many pages of the subjects it removed its source holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Erased {
    pub at: Pos,
    pub pages: u32,
}

/// The ordered erase source: each erase of a table, and the subjects it removed, page by page in IID order.
#[async_trait::async_trait]
pub trait ErasedSource: Send + Sync {
    /// The erases of `table` in `(since, through]` in strictly increasing position order.
    /// Returns `None` if an erase becomes unreadable, so the table's tainted files wait.
    async fn erases(&self, table: &TableRef, since: Pos, through: Pos) -> Result<Option<Vec<Erased>>>;

    /// Page `page` of the subjects the erase at `at` removed from `table`, ascending, every IID of it above every IID
    /// of the page before.
    async fn subjects(&self, table: &TableRef, at: Pos, page: u32) -> Result<Vec<Iid>>;
}

/// A source with no erases to offer: tainted files are left to a planner that has one.
pub struct NoErasures;

#[async_trait::async_trait]
impl ErasedSource for NoErasures {
    async fn erases(&self, _: &TableRef, _: Pos, _: Pos) -> Result<Option<Vec<Erased>>> { Ok(None) }
    async fn subjects(&self, _: &TableRef, _: Pos, _: u32) -> Result<Vec<Iid>> { Ok(Vec::new()) }
}

/// The erases of one table from the first after its oldest tainted file through its latest, the witness. The subjects
/// stay in the source: a merge streams them through a [`MaskCursor`].
#[derive(Clone)]
pub struct EraseMask {
    witness: Pos,
    table: TableRef,
    erases: Arc<[Erased]>,
    source: Arc<dyn ErasedSource>,
}

impl EraseMask {
    pub fn new(witness: Pos, table: TableRef, erases: Vec<Erased>, source: Arc<dyn ErasedSource>) -> Self {
        Self { witness, table, erases: erases.into(), source }
    }

    pub fn witness(&self) -> Pos { self.witness }

    /// `None` unless `erases` reaches `witness`, or `witness` is the position of an ancestor's custody group revoked
    /// in `revocations`, which owes no notice: a mask without the table's latest erase is missing a notice, and a
    /// publication that witnessed it would carry the rows that notice names under a new generation.
    pub(crate) fn from_window(
        since: Pos, witness: Pos, table: TableRef, erases: Vec<Erased>, source: Arc<dyn ErasedSource>, revocations: &BTreeSet<Pos>,
    ) -> Result<Option<Self>> {
        if since >= witness || erases.iter().any(|erase| erase.at <= since || erase.at > witness) {
            return Err(crate::invalid("Erasure mask contains a notice outside its captured range"));
        }
        if erases.iter().any(|erase| erase.pages == 0) {
            return Err(crate::invalid("An erasure notice must name at least one subject page"));
        }
        if erases.windows(2).any(|pair| pair[0].at >= pair[1].at) {
            return Err(crate::invalid("Erasure notice positions must increase strictly"));
        }
        if erases.last().map(|erase| erase.at) != Some(witness) && !revocations.contains(&witness) {
            return Ok(None);
        }
        Ok(Some(Self::new(witness, table, erases, source)))
    }

    /// A cursor holding at most one page of each erase's subjects, each charged to `memory`.
    pub fn cursor(&self, memory: &Arc<MemoryBudget>) -> MaskCursor {
        MaskCursor {
            table: self.table.clone(),
            source: Arc::clone(&self.source),
            memory: Arc::clone(memory),
            streams: self.erases.iter().map(|erased| Stream { erased: *erased, page: 0, loaded: None, last_subject: None }).collect(),
            last: None,
        }
    }
}

impl PartialEq for EraseMask {
    fn eq(&self, other: &Self) -> bool {
        self.witness == other.witness && self.table == other.table && self.erases == other.erases
    }
}

impl fmt::Debug for EraseMask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EraseMask").field("witness", &self.witness).field("table", &self.table).field("erases", &self.erases).finish()
    }
}

/// Merges each erase's sorted subject pages against the IIDs a merge reaches in key order.
pub struct MaskCursor {
    table: TableRef,
    source: Arc<dyn ErasedSource>,
    memory: Arc<MemoryBudget>,
    streams: Vec<Stream>,
    last: Option<Iid>,
}

struct Stream {
    erased: Erased,
    page: u32,
    loaded: Option<Loaded>,
    last_subject: Option<Iid>,
}

struct Loaded {
    subjects: Vec<Iid>,
    next: usize,
    _charge: Arc<MemoryReservation>,
}

impl MaskCursor {
    /// For each of `iids`, ascending, the latest erase that removed it, if any. Successive calls in ascending order read
    /// each page once; a call that goes back restarts every erase from its first page.
    pub async fn latest(&mut self, iids: &[Iid]) -> Result<BTreeMap<Iid, Pos>> {
        let mut latest = BTreeMap::new();
        let Some(first) = iids.first() else { return Ok(latest) };
        if iids.windows(2).any(|pair| pair[0] > pair[1]) {
            return Err(crate::invalid("An erasure mask requires ascending input IIDs"));
        }
        if self.last.is_some_and(|last| *first < last) {
            for stream in &mut self.streams {
                stream.page = 0;
                stream.loaded = None;
                stream.last_subject = None;
            }
        }
        for stream in &mut self.streams {
            for iid in iids {
                if !stream.seek(*iid, &self.table, self.source.as_ref(), &self.memory).await? { break; }
                if stream.loaded.as_ref().is_some_and(|loaded| loaded.subjects[loaded.next] == *iid) {
                    let at = latest.entry(*iid).or_insert(stream.erased.at);
                    *at = (*at).max(stream.erased.at);
                }
            }
        }
        self.last = iids.last().copied();
        Ok(latest)
    }
}

impl Stream {
    /// Moves to the first subject at or above `iid`, loading pages as it goes; `false` once the erase has none.
    async fn seek(&mut self, iid: Iid, table: &TableRef, source: &dyn ErasedSource, memory: &Arc<MemoryBudget>) -> Result<bool> {
        loop {
            if self.loaded.is_none() {
                if self.page >= self.erased.pages { return Ok(false); }
                let subjects = source.subjects(table, self.erased.at, self.page).await?;
                let Some((&first, &last)) = subjects.first().zip(subjects.last()) else {
                    return Err(crate::invalid("An erasure notice page has no subjects"));
                };
                if self.last_subject.is_some_and(|previous| previous >= first)
                    || subjects.windows(2).any(|pair| pair[0] >= pair[1])
                {
                    return Err(crate::invalid("Erasure notice subjects require strict IID order across pages"));
                }
                let charge = memory.reserve(subjects.len().saturating_mul(size_of::<Iid>()))?;
                self.last_subject = Some(last);
                self.loaded = Some(Loaded { subjects, next: 0, _charge: charge });
            }
            let loaded = self.loaded.as_mut().expect("the page was loaded above");
            loaded.next += loaded.subjects[loaded.next..].partition_point(|subject| *subject < iid);
            if loaded.next < loaded.subjects.len() { return Ok(true); }
            self.loaded = None;
            self.page += 1;
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    /// One erase per entry, its subjects split into pages of `page` IIDs.
    pub(crate) struct Paged {
        pub(crate) erases: Vec<(Pos, Vec<Iid>)>,
        pub(crate) page: usize,
        pub(crate) reads: AtomicUsize,
    }

    impl Paged {
        pub(crate) fn new(page: usize, erases: Vec<(Pos, Vec<Iid>)>) -> Arc<Self> {
            Arc::new(Self { erases: erases.into_iter().map(|(at, mut iids)| { iids.sort_unstable(); (at, iids) }).collect(), page, reads: AtomicUsize::new(0) })
        }
    }

    #[async_trait::async_trait]
    impl ErasedSource for Paged {
        async fn erases(&self, _: &TableRef, since: Pos, through: Pos) -> Result<Option<Vec<Erased>>> {
            Ok(Some(self.erases.iter().filter(|(at, _)| *at > since && *at <= through)
                .map(|(at, iids)| Erased { at: *at, pages: u32::try_from(iids.len().div_ceil(self.page)).unwrap() }).collect()))
        }

        async fn subjects(&self, _: &TableRef, at: Pos, page: u32) -> Result<Vec<Iid>> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            let (_, iids) = self.erases.iter().find(|(erased, _)| *erased == at).unwrap();
            Ok(iids.chunks(self.page).nth(page as usize).unwrap_or_default().to_vec())
        }
    }

    pub(crate) async fn mask(source: Arc<Paged>, witness: Pos) -> EraseMask {
        let table = TableRef::new("public", "docs");
        let erases = source.erases(&table, Pos(0), witness).await.unwrap().unwrap();
        EraseMask::new(witness, table, erases, source)
    }

    fn iid(n: u32) -> Iid {
        let mut bytes = [0; 16];
        bytes[..4].copy_from_slice(&n.to_be_bytes());
        Iid(bytes)
    }

    #[test]
    fn erase_mask_refuses_notices_outside_its_captured_range() {
        for at in [Pos(3), Pos(10)] {
            let table = TableRef::new("public", "docs");
            let invalid = vec![Erased { at, pages: 1 }];
            assert!(EraseMask::from_window(Pos(3), Pos(9), table, invalid, Arc::new(NoErasures), &BTreeSet::new()).is_err());
        }
    }

    #[test]
    fn erase_mask_refuses_an_erase_with_zero_pages() {
        let table = TableRef::new("public", "docs");
        let erase = Erased { at: Pos(5), pages: 0 };
        assert!(EraseMask::from_window(Pos(3), Pos(9), table, vec![erase], Arc::new(NoErasures), &BTreeSet::new()).is_err());
    }

    #[test]
    fn erase_mask_requires_unique_ascending_notice_positions() {
        for positions in [[6, 5, 9], [5, 5, 9]] {
            let table = TableRef::new("public", "docs");
            let erases = positions.into_iter().map(|at| Erased { at: Pos(at), pages: 1 }).collect();
            assert!(EraseMask::from_window(Pos(3), Pos(9), table, erases, Arc::new(NoErasures), &BTreeSet::new()).is_err());
        }
    }

    #[test]
    fn erase_mask_is_absent_unless_its_notices_reach_the_witness() {
        let table = TableRef::new("public", "docs");
        let source: Arc<dyn ErasedSource> = Arc::new(NoErasures);
        let none = BTreeSet::new();
        for erases in [vec![], vec![Erased { at: Pos(5), pages: 1 }]] {
            assert!(EraseMask::from_window(Pos(3), Pos(9), table.clone(), erases, Arc::clone(&source), &none).unwrap().is_none());
        }
        let complete = vec![Erased { at: Pos(5), pages: 1 }, Erased { at: Pos(9), pages: 1 }];
        assert!(EraseMask::from_window(Pos(3), Pos(9), table.clone(), complete, Arc::clone(&source), &none).unwrap().is_some());
        let revoked = BTreeSet::from([Pos(9)]);
        assert!(EraseMask::from_window(Pos(3), Pos(9), table, Vec::new(), source, &revoked).unwrap().is_some(),
            "an ancestor's custody revocation taints without a notice");
    }

    #[tokio::test]
    async fn erase_mask_refuses_empty_or_unordered_subject_pages() {
        for (page, subjects) in [
            (1, vec![]),
            (1, vec![iid(2), iid(1)]),
            (2, vec![iid(2), iid(1)]),
            (1, vec![iid(1), iid(1)]),
            (2, vec![iid(1), iid(1)]),
        ] {
            let at = Pos(5);
            let pages = subjects.len().div_ceil(page).max(1) as u32;
            let source = Arc::new(Paged { erases: vec![(at, subjects)], page, reads: AtomicUsize::new(0) });
            let table = TableRef::new("public", "docs");
            let mask = EraseMask::new(at, table, vec![Erased { at, pages }], source);
            let mut cursor = mask.cursor(&MemoryBudget::new(4096));
            assert!(cursor.latest(&[iid(3)]).await.is_err());
        }
    }

    #[tokio::test]
    async fn the_latest_erase_of_each_subject_is_found_across_pages() {
        let source = Paged::new(2, vec![(Pos(5), vec![iid(1), iid(3), iid(5), iid(7)]), (Pos(9), vec![iid(3), iid(8)])]);
        let mask = mask(source, Pos(9)).await;
        let mut cursor = mask.cursor(&MemoryBudget::new(1 << 20));
        let found = cursor.latest(&[iid(0), iid(1), iid(3), iid(4)]).await.unwrap();
        assert_eq!(found, BTreeMap::from([(iid(1), Pos(5)), (iid(3), Pos(9))]));
        let found = cursor.latest(&[iid(7), iid(8), iid(9)]).await.unwrap();
        assert_eq!(found, BTreeMap::from([(iid(7), Pos(5)), (iid(8), Pos(9))]));
        let found = cursor.latest(&[iid(5)]).await.unwrap();
        assert_eq!(found, BTreeMap::from([(iid(5), Pos(5))]), "going back restarts the erases");
    }

    #[tokio::test]
    async fn a_mask_of_100k_subjects_streams_within_one_page_of_memory() {
        const SUBJECTS: u32 = 100_000;
        const PAGE: usize = 1_000;
        let source = Paged::new(PAGE, vec![(Pos(5), (0..SUBJECTS).map(|n| iid(n * 2)).collect())]);
        let mask = mask(Arc::clone(&source), Pos(5)).await;
        let memory = MemoryBudget::new(PAGE * size_of::<Iid>());
        let mut cursor = mask.cursor(&memory);
        let mut masked = 0;
        for chunk in (0..SUBJECTS * 2).collect::<Vec<_>>().chunks(4_096) {
            let iids: Vec<Iid> = chunk.iter().map(|n| iid(*n)).collect();
            masked += cursor.latest(&iids).await.unwrap().len();
        }
        assert_eq!(masked, SUBJECTS as usize);
        assert!(memory.peak_bytes() <= PAGE * size_of::<Iid>());
        assert_eq!(source.reads.load(Ordering::Relaxed), SUBJECTS as usize / PAGE, "each page is read once");
    }
}

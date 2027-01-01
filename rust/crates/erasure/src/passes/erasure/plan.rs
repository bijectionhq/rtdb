use rtdb_reclaim_ledger::deadline::RetirementClock;
use rtdb_gc::reach::{BirthEdges, OutsideReads, outside_scope};
use super::super::collection::Disposal;
use rtdb_reclaim::{CatalogRoot, OutsideMember, PunctureScope};
use rtdb_fold_persisted::durable_roots::ColdRoot;
use rtdb_fold_persisted::durable_roots::retained::{RegisteredForkBirth, RegisteredRetainedRoot};
use rtdb_reclaim_ledger::collection::CollectionRecords;
use rtdb_catalog::page_names::root_ref;
use std::{collections::{BTreeMap, BTreeSet}, sync::{Arc, Mutex}};

use rtdb_unit_store::{lineage, lineage::lineage};
use rtdb_catalog::proto::publication;
use rtdb_storage_encoding::object::published_object_key;
use rtdb_catalog::CatalogTrie;
use rtdb_catalog::page_names::database_id;
use rtdb_fold_persisted::{catalog::{BoundedCatalog, CatalogFile, TableTries}, history::DbHead, persisted::HeldVersions};
use rtdb_catalog::NoSuccessors;
use crate::footprint::{ObjectReach, PageIndex, PageKind, Site, footprint};
use rtdb_fold_core::{erasure::{EraseMark, ErasedSubjects, dependency}, temporal::time_map::receipts_table};
use rtdb_index::generation::{router_models_table_ref, router_section_identity};
use rtdb_domain::typed_tables::untyped_may_write;
use rtdb_storage_encoding::key_id::KeyId;
use rtdb_unit_contract::key::ObjectKey;
use rtdb_unit_store::{cache::BufferPool, unit_store::UnitStore};
use {
    rtdb_storage_encoding::coord::{Lsn, SpaceId, Version},
    rtdb_value::error::{Anomaly, Result},
    rtdb_storage_encoding::id::TableRef,
    rtdb_storage_encoding::object::ObjectName,
};
use rtdb_value::timestamp::Timestamp;
use uuid::Uuid;

use super::{
    ErasureIncident, PrimarySuccessors, content::FileContent, data_key, line_step,
    retractions::{Unseen, UnseenFiles, ViewVersions, section_objects}, unseen::Shown,
};
use crate::{ErasureStorage, progress::EraseEvidence};
use super::super::collection;
use search_step::{is_below, ordered_below, searched_below};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod plan_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod plan_w34_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod search_step;

/// One database the erase job may reach, with the newest root it can still read and its lineage chain nearest first.
#[derive(Clone)]
pub(super) struct Member {
    pub(super) database: Uuid,
    /// The newest root, which `catalog` installs.
    root: rtdb_storage_encoding::object::ObjectRef,
    pub(super) catalog: Arc<BoundedCatalog>,
    /// The through of the root `catalog` installs, which coverage is recorded against.
    pub(super) through: Lsn,
    /// Whether the database published that root itself, rather than being born on it.
    pub(super) published: bool,
    /// Whether that root still owes erases its family resolved before it was born.
    pub(super) owing: bool,
    /// The roots its register protects and has not published. A writer runs a job for such a root before it publishes it.
    pub(super) pending: BTreeSet<(u64, [u8; 32])>,
    /// Every database whose erase reaches this one: the fold's ancestors, each preceded by the lost database ids whose
    /// declared successor it, or this database, is.
    pub(super) chain: Vec<Uuid>,
    /// What `chain` was gathered from.
    descent: lineage::Descent,
}

impl Member {
    pub(super) fn root_digest(&self) -> [u8; 32] { self.root.digest }

    /// The declared losses that its chain crosses. Its own predecessors through losses are among them.
    pub(super) async fn losses(&self, store: &UnitStore) -> Result<lineage::LossLinks> {
        lineage::links_of(store, self.database, &self.descent).await
    }
}

/// What earlier passes of one erase finished, read before the pass opened anything.
pub(super) struct PassCoverage {
    covered: BTreeMap<Uuid, u64>,
    evidence: EraseEvidence,
}

impl PassCoverage {
    /// Nothing counts before an audit passed under the erase's committed mask.
    pub(super) fn of(evidence: &EraseEvidence, audited_mask: bool) -> Self {
        let mut kept = EraseEvidence { owed_roots: evidence.owed_roots.clone(), ..EraseEvidence::default() };
        if audited_mask { kept.judged_roots.clone_from(&evidence.judged_roots); }
        Self { covered: if audited_mask { evidence.covered.clone() } else { BTreeMap::new() }, evidence: kept }
    }

    /// Whether the pass has to rewrite and audit `member`: a root of it was published since, or is pending or owed and was
    /// never judged. Without the second half a job that the writer runs for its pending root finds the older root covered
    /// and ends well without a look at the new files.
    pub(super) fn due(&self, member: &Member) -> bool {
        let mut roots = member.pending.clone();
        roots.extend(self.evidence.owed_of(member.database));
        let judged = self.evidence.judged(member.database, &roots);
        super::joins::pass_due(self.covered.get(&member.database).copied(), member.through.0, &judged)
    }
}

/// One erase of the job: its issuer, its position in the issuer's log, and its subjects.
pub(super) struct Erased<'a> {
    pub(super) issuer: Uuid,
    pub(super) position: u64,
    pub(super) subjects: &'a ErasedSubjects,
    pub(super) closed_units: &'a [[u8; 32]],
    /// Later entries name rows of these units ([`erase_ledger::Entry::rows_owed`]).
    pub(super) rows_owed: bool,
    /// The unit postings stay, because a member has not resolved the erase ([`super::posting_wait`]).
    pub(super) leaves_postings: bool,
}

type BirthLines = BTreeMap<Uuid, Option<(Uuid, u64)>>;

/// One version line and its cut on its parent. Parents precede children in the packed forest.
struct SourceLine {
    database: Uuid,
    name: SpaceId,
    depth: usize,
    parent: Option<(usize, u64)>,
}

impl SourceLine {
    fn above<'a>(&self, paths: &'a [Self]) -> Result<Option<(&'a Self, u64)>> {
        let Some((index, cut)) = self.parent else { return Ok(None) };
        let parent = paths.get(index).ok_or_else(|| super::corrupt("A retained source version line has no recorded parent"))?;
        Ok(Some((parent, cut)))
    }
}

/// One issuer's common-prefix evidence, read from the durable birth manifests of the family.
pub(super) struct SourceCuts {
    through: BTreeMap<SpaceId, u64>,
    paths: Vec<SourceLine>,
    lines: BTreeMap<SpaceId, usize>,
    /// Where one erase orders on each line ([`Self::ordering`]).
    below: BTreeMap<SpaceId, u64>,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct SourceCut {
    line: SpaceId,
    through: u64,
    /// The line's receipts below this version were decided before the erase.
    below: u64,
}

impl SourceCut {
    #[cfg(any(test, feature = "test-support"))]
    pub(super) const fn same_line_fixture(version: u64) -> Self {
        Self { line: SpaceId([0; 32]), through: u64::MAX, below: version }
    }

    pub(super) fn subjects<'a>(self, subjects: &'a ErasedSubjects) -> std::borrow::Cow<'a, ErasedSubjects> {
        subjects.within_source_prefix(self.through)
    }

    /// The last version of the line that the issuer's own history shares.
    pub(super) const fn shared_through(self) -> u64 { self.through }

    /// Whether the receipt or the row at `recorded` was decided before the erase. A later row carries no unit that the erase
    /// closed, since a write of one is refused.
    pub(super) fn precedes_erase(self, recorded: &EraseMark) -> bool {
        plan_step::precedes_erase(recorded.version, self.below)
    }

    pub(super) fn audit_name(self, table: &TableRef, object: &ObjectKey) -> String {
        use sha2::{Digest, Sha256};

        let mut hash = Sha256::new();
        hash.update(b"rtdb.erase.audit-view.v1");
        hash.update(self.line.0);
        hash.update(self.through.to_be_bytes());
        hash.update(self.below.to_be_bytes());
        for part in [table.schema.as_bytes(), table.table.as_bytes(), object.as_str().as_bytes()] {
            hash.update((part.len() as u64).to_be_bytes());
            hash.update(part);
        }
        rtdb_storage_encoding::ordered_hex::hex_bytes(&hash.finalize())
    }
}

impl SourceCuts {
    async fn read_parents(
        store: &rtdb_unit_store::unit_store::UnitStore,
        issuer: Uuid,
        members: &[Member],
    ) -> Result<BirthLines> {
        let mut parents = BTreeMap::new();
        let seeds = members.iter().flat_map(|member| std::iter::once(member.database).chain(member.chain.iter().copied()));
        for mut database in std::iter::once(issuer).chain(seeds).rev() {
            while !parents.contains_key(&database) {
                let parent = lineage(store, database).await?.born_of.map(|birth| (birth.database, birth.source_through));
                parents.insert(database, parent);
                let Some((above, _)) = parent else { break };
                database = above;
            }
        }
        Ok(parents)
    }

    /// Every recorded parent was also read, so only a cycle can leave a line unreachable from any founder.
    fn build_path(parents: BirthLines) -> Result<Vec<SourceLine>> {
        let count = parents.len();
        let mut children = Vec::new();
        let mut ready = Vec::new();
        for (database, parent) in parents {
            match parent {
                Some((above, cut)) => children.push((above, database, cut)),
                None => ready.push((database, None, 0usize)),
            }
        }
        children.sort_unstable_by_key(|edge| edge.0);
        let mut paths = Vec::with_capacity(count);
        while let Some((database, parent, depth)) = ready.pop() {
            let index = paths.len();
            paths.push(SourceLine { database, name: database_id(database), depth, parent });
            let first = children.partition_point(|edge| edge.0 < database);
            let branches = children.iter().skip(first).take_while(|edge| edge.0 == database);
            ready.extend(branches.map(|&(_, child, cut)| (child, Some((index, cut)), depth + 1)));
        }
        if paths.len() != count {
            return Err(Anomaly::from_code(rtdb_unit_contract::errors::LINEAGE_CYCLE, "A database's lineage contains a parent cycle"));
        }
        Ok(paths)
    }

    pub(super) async fn read(store: &rtdb_unit_store::unit_store::UnitStore, issuer: Uuid, members: &[Member]) -> Result<Self> {
        let parents = Self::read_parents(store, issuer, members).await?;
        Self::from_parents(issuer, parents)
    }

    /// Seed the issuer and its ancestors. Each other line shares its parent's prefix clipped at its own birth.
    fn from_parents(issuer: Uuid, parents: BirthLines) -> Result<Self> {
        let paths = Self::build_path(parents)?;
        let mut ancestor = paths.iter().find(|line| line.database == issuer)
            .ok_or_else(|| super::corrupt("The erase issuer has no recorded source line"))?;
        let mut through = BTreeMap::new();
        let mut shared = u64::MAX;
        loop {
            through.insert(ancestor.name, shared);
            let Some((parent, cut)) = ancestor.above(&paths)? else { break };
            shared = search_step::shared_prefix(shared, cut);
            ancestor = parent;
        }
        for line in &paths {
            let Some((parent, cut)) = line.above(&paths)? else { continue };
            if let Some(&prefix) = through.get(&parent.name) {
                through.entry(line.name).or_insert(search_step::shared_prefix(prefix, cut));
            }
        }
        let lines = paths.iter().enumerate().map(|(index, line)| (line.name, index)).collect();
        Ok(Self { through, paths, lines, below: BTreeMap::new() })
    }

    /// Orders the erase at `position` on every line, from the reflection each member's own head records.
    ///
    /// Premise: that reflection is the mask alone, and it orders the receipts of an erase by unit only because a writer
    /// records its mask after its resolution. A log whose writer still recorded them the other way round does not reach
    /// this. No such log is carried over: the release that brings the new order starts every cell afresh.
    pub(super) fn ordering(
        self, storage: &ErasureStorage, issuer: Uuid, position: u64, members: &[Member], family: &BTreeSet<Uuid>,
    ) -> Result<Self> {
        let mut recorded = Vec::new();
        for member in members.iter().filter(|member| in_subtree(family, member)) {
            let Some(head) = storage.open_head(&member.catalog)? else { continue };
            if let Some(at) = head.erase_on_history(issuer.into_bytes(), position) { recorded.push((member.database, at.0)); }
        }
        self.ordered_by(position, family, &recorded)
    }

    /// Each child contributes only its earliest reflection. If that misses the birth cut, every later one misses too.
    fn reflections(&self, recorded: &[(Uuid, u64)]) -> Result<BTreeMap<Uuid, u64>> {
        let mut reflected = BTreeMap::new();
        let record = |map: &mut BTreeMap<Uuid, u64>, line, at| {
            map.entry(line).and_modify(|held| *held = plan_step::first_dependency_source(*held, at)).or_insert(at);
        };
        for &(member, at) in recorded { record(&mut reflected, member, at); }
        for line in self.paths.iter().rev() {
            let Some(&at) = reflected.get(&line.database) else { continue };
            let Some((parent, cut)) = line.above(&self.paths)? else { continue };
            if plan_step::reflection_in_path(at, cut) {
                record(&mut reflected, parent.database, at);
            }
        }
        Ok(reflected)
    }

    /// A line holding the erase's own version orders it there. A line of the erase's subtree orders it where that line
    /// reflected it, which the line's own head records and, for a reflection below a fork of it, so does the fork's. A
    /// subtree line with no recorded reflection will reflect it above every receipt it holds. A line the subtree only
    /// inherits from gives it the receipts below the fork.
    fn ordered_by(mut self, position: u64, family: &BTreeSet<Uuid>, recorded: &[(Uuid, u64)]) -> Result<Self> {
        let reflected = self.reflections(recorded)?;
        let mut subtree = BTreeSet::new();
        for line in &self.paths {
            let Some(&through) = self.through.get(&line.name) else { continue };
            let inherited = line.above(&self.paths)?.is_some_and(|(parent, _)| subtree.contains(&parent.database));
            let descends = plan_step::member_in_subtree(family.contains(&line.database), inherited);
            if descends { subtree.insert(line.database); }
            self.below.insert(line.name, ordered_below(position, through, descends, reflected.get(&line.database).copied()));
        }
        Ok(self)
    }

    /// The last version that the lines of `one` and `other` share, `None` where they share none.
    /// The nearest common ancestor suffices because every higher ancestor can only narrow both cuts.
    pub(super) fn shared(&self, one: SourceCut, other: SourceCut) -> Result<Option<u64>> {
        let path = |cut: SourceCut| self.lines.get(&cut.line).and_then(|&index| self.paths.get(index))
            .ok_or_else(|| super::corrupt("A retained source version line has no recorded path"));
        let mut left = (path(one)?, u64::MAX);
        let mut right = (path(other)?, u64::MAX);
        while left.0.database != right.0.database {
            if left.0.depth < right.0.depth { std::mem::swap(&mut left, &mut right); }
            let Some((parent, cut)) = left.0.above(&self.paths)? else { return Ok(line_step::shared_through(&[])) };
            left = (parent, left.1.min(cut));
        }
        Ok(line_step::shared_through(&[(left.1, right.1)]))
    }

    pub(super) fn bind(&self, line: SpaceId) -> Result<SourceCut> {
        let through = *self.through.get(&line).ok_or_else(|| {
            super::corrupt("A retained source version line has no authenticated common cut with the erase issuer")
        })?;
        Ok(SourceCut { line, through, below: self.below.get(&line).copied().unwrap_or(u64::MAX) })
    }

}

/// What one erase visits in the roots of its members.
pub(super) struct Visited {
    pub(super) tables: Vec<TableRef>,
    /// The files searched by unit for versions that no entry names, each with the version that such a version lies below
    /// ([`Erased::unnamed_files`]).
    pub(super) unnamed: BTreeMap<ObjectName, u64>,
    /// The files whose index sections can name a version that no retained root shows.
    pub(super) unseen: Unseen,
}

/// The files that [`Erased::unnamed_files`] finds, by table, each with the version that an unnamed version in it lies below.
type UnnamedFiles = BTreeMap<TableRef, BTreeMap<ObjectName, u64>>;
type NewestFiles<'a> = BTreeMap<&'a TableRef, BTreeMap<ObjectName, bool>>;

/// One retained head and the earliest read it protects across all its tables.
struct RootVisibility {
    head: DbHead,
    first_read: Timestamp,
}

fn protected_floor(floor: Timestamp, pin: Option<Timestamp>, hold: Option<Timestamp>) -> Timestamp {
    Timestamp(search_step::earliest_read(floor.0, pin.map(|at| at.0), hold.map(|at| at.0)))
}

impl Erased<'_> {
    /// The files that can hold a version that carries a closed unit and that no ledger entry names, each with the version
    /// that such a version lies below. There are two kinds.
    ///
    /// A version that a restore in place undid: the decision of an erase reads the history that stands, while the file stays
    /// stored until a merge drops it and every older root is gone. Such a file is searched whole.
    ///
    /// A row of an earlier table of the name: an erase of an earlier build named only the rows of the table that stood, and
    /// took the unit index entry that both rows of one key share. No later erase finds the earlier row through the index.
    /// Its file is searched below the version from which the table shows rows. A later row in it is left to the decision of
    /// its own database.
    ///
    /// In the newest root the cap of a restore lies on each such file. In an older root a file the newest one no longer names
    /// is judged by the versions it covers. Each base file is judged by its unit evidence, which a posting file does not have.
    async fn unnamed_files(&self, plan: &ErasePlan<'_>, members: &[&Member]) -> Result<UnnamedFiles> {
        let mut unnamed = UnnamedFiles::new();
        if self.closed_units.is_empty() { return Ok(unnamed); }
        for member in members {
            let Some(head) = plan.storage.open_head(&member.catalog)? else { continue };
            self.unnamed_for_member(plan, member, &head, &mut unnamed).await?;
        }
        Ok(unnamed)
    }

    async fn unnamed_for_member(&self, plan: &ErasePlan<'_>, member: &Member, head: &DbHead, unnamed: &mut UnnamedFiles) -> Result<()> {
        let catalogs = plan.retained_catalogs(member).await?;
        let mut newest = NewestFiles::new();
        for (root, catalog) in catalogs.iter().enumerate() {
            self.unnamed_in_root(head, root, catalog, &mut newest, unnamed).await?;
        }
        Ok(())
    }

    /// Adds the unnamed files of `catalog` to `unnamed`. It is the root at place `root` of a member whose newest root holds
    /// `head`. `newest` says of each file of that newest root whether a restore undid versions in it.
    async fn unnamed_in_root<'c>(
        &self, head: &DbHead, root: usize, catalog: &'c BoundedCatalog, newest: &mut NewestFiles<'c>,
        unnamed: &mut UnnamedFiles,
    ) -> Result<()> {
        let restored = head.undid_versions();
        for table in catalog.table_catalog().tables().keys() {
            let posting = rtdb_domain::typed_tables::is_units(table);
            let rows = rtdb_domain::typed_tables::TableName::new(&table.schema, &table.table).is_some();
            // A restore undoes no receipt, and each is searched in every root anyway.
            if !plan_w34_step::is_searched(rtdb_storage_encoding::id::survives_restore(table), posting, rows) { continue; }
            let shown_from = plan_w34_step::shown_from(posting, head.shown_now(table));
            if !plan_step::search_hidden_versions(restored, shown_from) { continue; }
            let tries = catalog.with_successors(Arc::new(NoSuccessors)).erasure_tries(table).await?;
            let mut first = BTreeMap::new();
            let known = newest.get_mut(table).unwrap_or(&mut first);
            self.note_unnamed(head, root, table, shown_from, &tries, posting, known, unnamed)?;
            if !first.is_empty() { newest.insert(table, first); }
        }
        Ok(())
    }

    /// A posting file has no unit evidence and must always be searched.
    fn may_name_unit(&self, file: &publication::File, posting: bool) -> Result<bool> {
        match search_step::unit_search(posting) {
            search_step::UnitSearch::Unconditional => Ok(true),
            search_step::UnitSearch::CheckEvidence => file.may_contain_units(self.closed_units.iter().copied().map(KeyId)),
        }
    }

    fn file_undone(
        head: &DbHead, root: usize, table: &TableRef, file: &CatalogFile, newest: &mut BTreeMap<ObjectName, bool>,
    ) -> bool {
        let name = file.meta.object.name;
        if root == 0 {
            let capped = head.inherited_file_cap(table, file.capped_at).is_some_and(|cap| plan_step::cap_hides_suffix(cap.position, file.capped_at.0));
            newest.insert(name, capped);
            capped
        } else {
            newest.get(&name).copied()
                .unwrap_or_else(|| head.may_hold_undone(file.first, file.capped_at))
        }
    }

    /// Adds the files of one table that can hold a version that a restore undid or that lies below `shown_from`.
    fn note_unnamed(
        &self, head: &DbHead, root: usize, table: &TableRef, shown_from: u64, tries: &TableTries, posting: bool,
        newest: &mut BTreeMap<ObjectName, bool>, unnamed: &mut UnnamedFiles,
    ) -> Result<()> {
        let restored = head.undid_versions();
        let mut added = BTreeMap::new();
        let searches = unnamed.get_mut(table).unwrap_or(&mut added);
        for file in tries.files() {
            if !self.may_name_unit(&file.descriptor, posting)? { continue; }
            let name = file.meta.object.name;
            let undone = restored && Self::file_undone(head, root, table, file, newest);
            let Some(below) = searched_below(undone, file.first.0, shown_from) else { continue };
            let known = searches.entry(name).or_insert(below);
            *known = plan_step::widest_search(*known, below);
        }
        if !added.is_empty() { unnamed.insert(table.clone(), added); }
        Ok(())
    }

    /// What each retained root of `members` shows of each file with index sections, for every table of which some root hides
    /// stored versions. A merge can have left the row of such a version out, and then neither an entry nor a unit finds what
    /// a section still says of it.
    ///
    /// Reads start at the root's read floor or at a pin or hold below it, as the merges that leave the rows of a dropped
    /// table out assume. A root without metadata does not say what it shows, so the pass is refused and the erase stays open.
    fn dead_below_floor(root: &RootVisibility, table: &TableRef) -> u64 {
        root.head.dead_below(table, root.first_read).map_or(0, |below| below.0)
    }

    fn collect_unseen_tables(roots: &[(Arc<BoundedCatalog>, Option<RootVisibility>)]) -> BTreeSet<TableRef> {
        let mut tables = BTreeSet::new();
        for (catalog, root) in roots {
            let Some(root) = root else { continue };
            Self::add_unseen_tables(catalog, root, &mut tables);
        }
        tables
    }

    fn add_unseen_tables(catalog: &BoundedCatalog, root: &RootVisibility, tables: &mut BTreeSet<TableRef>) {
        let capped = !root.head.fork_caps().is_empty();
        for table in catalog.table_catalog().tables().keys() {
            if !tables.contains(table) && plan_step::table_may_have_unseen(capped, Self::dead_below_floor(root, table)) {
                tables.insert(table.clone());
            }
        }
    }

    async fn record_unseen_root(
        catalog: &BoundedCatalog,
        root: Option<&RootVisibility>,
        table: &TableRef,
        unseen: &mut UnseenFiles,
    ) -> Result<()> {
        let tries = catalog.erasure_tries(table).await?;
        let mut files = tries.files().iter().filter(|file| section_objects(&file.descriptor).next().is_some());
        let Some(first) = files.next() else { return Ok(()) };
        let root = root.ok_or_else(|| Anomaly::from_code(crate::errors::ERASE_JOB, "A root records no fold metadata"))?;
        let from = Self::dead_below_floor(root, table);
        for file in std::iter::once(first).chain(files) {
            unseen.add(file, Self::file_shown(from, &root.head, table, file));
        }
        Ok(())
    }

    fn file_shown(from: u64, head: &DbHead, table: &TableRef, file: &CatalogFile) -> Shown {
        let cap = head.inherited_file_cap(table, file.capped_at);
        Shown {
            from,
            to: cap.map_or(u64::MAX, |cap| cap.position),
            until: cap.and_then(|cap| cap.valid_time).map_or(i64::MAX, |last| last.0),
        }
    }

    async fn unseen_roots(plan: &ErasePlan<'_>, members: &[&Member]) -> Result<Vec<(Arc<BoundedCatalog>, Option<RootVisibility>)>> {
        let mut roots = Vec::new();
        for member in members {
            for catalog in plan.retained_catalogs(member).await? {
                let root = plan.storage.open_head(&catalog)?.map(|head| {
                    let first_read = protected_floor(catalog.fold().read_floor(), head.oldest_pin(), head.oldest_scoped_hold_floor());
                    RootVisibility { head, first_read }
                });
                roots.push((catalog, root));
            }
        }
        Ok(roots)
    }

    async fn unseen_versions(&self, plan: &ErasePlan<'_>, members: &[&Member]) -> Result<Unseen> {
        let mut unseen = Unseen::default();
        if self.closed_units.is_empty() { return Ok(unseen); }
        let roots = Self::unseen_roots(plan, members).await?;
        let tables = Self::collect_unseen_tables(&roots);
        for table in tables {
            let mut files = UnseenFiles::default();
            for (catalog, root) in &roots {
                Self::record_unseen_root(catalog, root.as_ref(), &table, &mut files).await?;
            }
            unseen.settled(table, files);
        }
        Ok(unseen)
    }

    /// The tables outside the unit index of which a stored file may hold a version that carries a closed unit. The decision of
    /// an erase finds rows through that index alone, so no ledger entry names such a version. An earlier build let a native
    /// write attach units there.
    async fn unposted_tables(&self, plan: &ErasePlan<'_>, members: &[&Member]) -> Result<BTreeSet<TableRef>> {
        let mut found = BTreeSet::new();
        for member in members {
            for catalog in plan.retained_catalogs(member).await? {
                self.unposted_in_catalog(&catalog, &mut found).await?;
            }
        }
        Ok(found)
    }

    async fn unposted_in_catalog(&self, catalog: &BoundedCatalog, found: &mut BTreeSet<TableRef>) -> Result<()> {
        for table in catalog.table_catalog().tables().keys() {
            if !plan_step::unposted_table_eligible(found.contains(table), untyped_may_write(table)) { continue; }
            let tries = catalog.with_successors(Arc::new(NoSuccessors)).erasure_tries(table).await?;
            if self.has_attachment(table, &tries)? { found.insert(table.clone()); }
        }
        Ok(())
    }

    fn has_attachment(&self, table: &TableRef, tries: &TableTries) -> Result<bool> {
        for file in tries.files() {
            if may_hold_attachment_versions(table, &file.descriptor, self.closed_units)? { return Ok(true); }
        }
        Ok(false)
    }

    async fn add_closed_unit_tables(
        &self,
        plan: &ErasePlan<'_>,
        members: &[&Member],
        tables: &mut BTreeSet<TableRef>,
    ) -> Result<()> {
        tables.extend(self.unposted_tables(plan, members).await?);
        for member in members {
            let head = plan.newest_head(member)?;
            for catalog in plan.retained_catalogs(member).await? {
                tables.extend(self.unnamed_sketches(&catalog, head.as_ref()).into_iter().map(|(table, _)| table));
            }
        }
        Ok(())
    }

    async fn catalog_has_retired_router(
        catalog: &BoundedCatalog,
        table: &TableRef,
        routers: &BTreeSet<[u8; 32]>,
    ) -> Result<bool> {
        let tries = catalog.with_successors(Arc::new(NoSuccessors)).erasure_tries(table).await?;
        let followed = catalog.erasure_tries(table).await?;
        Ok(tries.files().iter().chain(followed.files()).any(|file| routes_retired(&file.descriptor, routers)))
    }

    async fn retired_in_catalog(catalog: &BoundedCatalog, routers: &BTreeSet<[u8; 32]>, tables: &mut BTreeSet<TableRef>) -> Result<()> {
        for table in catalog.table_catalog().tables().keys() {
            if !tables.contains(table) && Self::catalog_has_retired_router(catalog, table, routers).await? {
                tables.insert(table.clone());
            }
        }
        Ok(())
    }

    async fn add_retired_router_tables(
        plan: &ErasePlan<'_>,
        members: &[&Member],
        routers: &BTreeSet<[u8; 32]>,
        tables: &mut BTreeSet<TableRef>,
    ) -> Result<()> {
        for member in members {
            for catalog in plan.retained_catalogs(member).await? {
                Self::retired_in_catalog(&catalog, routers, tables).await?;
            }
        }
        Ok(())
    }

    async fn include_router_tables(&self, plan: &ErasePlan<'_>, members: &[&Member], tables: &mut BTreeSet<TableRef>) -> Result<()> {
        let routers = retired_router_sections(self.subjects);
        if !routers.is_empty() {
            Self::add_retired_router_tables(plan, members, &routers, tables).await?;
        }
        Ok(())
    }

    /// Includes every table that could carry a tainted generation, even if its own row versions all survive. The posting tables
    /// are left out of the rewrite and of its audit while a member has to find its rows by them.
    pub(super) async fn tables(&self, plan: &ErasePlan<'_>, members: &[&Member]) -> Result<Visited> {
        let mut tables = self.subjects.table_refs();
        let unnamed = self.unnamed_files(plan, members).await?;
        tables.extend(unnamed.keys().cloned());
        let unseen = self.unseen_versions(plan, members).await?;
        tables.extend(unseen.tables().cloned());
        if !self.closed_units.is_empty() {
            self.add_closed_unit_tables(plan, members, &mut tables).await?;
        }
        // A receipt that depends on anything the erase closes keeps its slot and loses its body bytes (`spec/erasure.allium`
        // ReceiptsRedactWhatErasureCovers). Every erase closes the lineage-wide entry, so every pass covers the receipt ledger.
        tables.insert(receipts_table());
        self.include_router_tables(plan, members, &mut tables).await?;
        if self.leaves_postings { tables.retain(|table| !rtdb_domain::typed_tables::is_units(table)); }
        Ok(Visited { tables: tables.into_iter().collect(), unnamed: unnamed.into_values().flatten().collect(), unseen })
    }

    async fn named_sketch_pages(&self, catalog: &BoundedCatalog) -> Result<BTreeSet<ObjectKey>> {
        let mut pages = BTreeSet::new();
        for table in &self.subjects.table_refs() {
            let site = Site::Catalog { table, catalog, issuer: rtdb_catalog::page_names::database_id(self.issuer), position: Version(self.position) };
            let reached = footprint(&site, self.subjects, &Unrouted).await?;
            pages.extend(reached.into_iter().filter(|object| object.kind == PageKind::Sketch).map(|object| object.object));
        }
        Ok(pages)
    }

    /// The sketch pages `catalog` names that may hold an erased value, as the [`crate::footprint::SketchLocator`]
    /// finds them, and those that may hold a value of a closed unit that no entry names, where `head` is the newest of the
    /// database.
    pub(super) async fn sketch_pages(&self, catalog: &BoundedCatalog, head: Option<&DbHead>) -> Result<BTreeSet<ObjectKey>> {
        let mut pages = self.named_sketch_pages(catalog).await?;
        if !self.closed_units.is_empty() {
            for (_, oid) in self.unnamed_sketches(catalog, head) { pages.extend(catalog.sketch_page_key(oid)?); }
        }
        Ok(pages)
    }

    /// The tables of `catalog`, with their oids, whose sketches may hold a value that no entry names.
    fn unnamed_sketches(&self, catalog: &BoundedCatalog, head: Option<&DbHead>) -> Vec<(TableRef, u32)> {
        catalog.table_catalog()
            .unnamed_sketches(self.subjects.t_e, head.and_then(DbHead::last_undo), move |table| head.is_some_and(|head| head.shown_now(table) > 0))
            .map(|entry| (entry.table.clone(), entry.oid)).collect()
    }

    /// The objects of `file`'s derived files that `reached`, its footprint, reaches and whose builds were planned before
    /// this erase, of any kind: versions it hides may be in them whatever the file's content reads, so the pass drops
    /// and punctures them and the audit fails while a reader's view still shows one.
    pub(super) fn held(&self, file: &publication::File, reached: &[ObjectReach]) -> Result<BTreeSet<ObjectKey>> {
        let derived = Self::derived_keys(reached);
        let issuer = *self.issuer.as_bytes();
        let objects = file.artefacts.iter().filter(|artefact| artefact.planned_before(issuer, self.position))
            .filter_map(|artefact| artefact.object.as_ref())
            .chain(file.unit_set.iter())
            .chain(file.index_backfills.iter().filter(|backfill| backfill.planned_before(issuer, self.position))
                .flat_map(publication::IndexBackfill::objects));
        keys_among(objects, &derived)
    }

    fn hidden_seal(object: Option<&publication::PhysicalObject>) -> Result<(ObjectKey, rtdb_keys::names::UnitSeal)> {
        let (key, seal, _) = super::sealed_object(object)?
            .ok_or_else(|| super::corrupt("A hidden derived artefact has no sealed object"))?;
        Ok((key, seal))
    }

    fn derived_keys(reached: &[ObjectReach]) -> BTreeSet<&ObjectKey> {
        reached.iter()
            .filter(|object| matches!(object.kind, PageKind::WriteHistory | PageKind::Artefact))
            .map(|object| &object.object).collect()
    }

    /// [`Self::held`] of `file`, a file of `table`, over its footprint.
    pub(super) async fn held_artefacts(&self, table: &TableRef, file: &publication::File) -> Result<BTreeSet<ObjectKey>> {
        let reached = footprint(&Site::File { table, file }, self.subjects, &Unrouted).await?;
        self.held(file, &reached)
    }

    /// Old builds still named by the catalog even though following its metadata hides them.
    pub(super) fn hidden_artefacts(
        &self, table: &TableRef, stored: &publication::File, followed: &publication::File,
    ) -> Result<Vec<(ObjectKey, rtdb_keys::names::UnitSeal)>> {
        if !crate::footprint::may_hold(table, stored, self.subjects)? {
            return Ok(Vec::new());
        }
        self.hidden_in_file(stored, followed)
    }

    /// Compare the wire fields exactly, including their presence.
    /// Only a hidden build has to open as a sealed object.
    fn visible_name_key(name: &publication::ObjectName) -> (Option<&[u8]>, Option<u64>) {
        let publication::ObjectName { database_id, sequence } = name;
        (database_id.as_deref(), *sequence)
    }

    fn visible_names(followed: &publication::File) -> Vec<&publication::ObjectName> {
        let mut names: Vec<_> = followed.artefacts.iter().filter_map(|artefact| artefact.object.as_ref())
            .filter_map(|object| object.name.as_ref()).collect();
        names.sort_unstable_by_key(|&name| Self::visible_name_key(name));
        names
    }

    fn hidden_in_file(&self, stored: &publication::File, followed: &publication::File) -> Result<Vec<(ObjectKey, rtdb_keys::names::UnitSeal)>> {
        if stored.artefacts.is_empty() { return Ok(Vec::new()); }
        let visible = Self::visible_names(followed);
        let mut hidden = Vec::new();
        for artefact in &stored.artefacts {
            let planned_before = artefact.planned_before(*self.issuer.as_bytes(), self.position);
            let is_visible = artefact.object.as_ref().and_then(|object| object.name.as_ref()).is_some_and(|name| {
                visible.binary_search_by_key(&Self::visible_name_key(name), |&other| Self::visible_name_key(other)).is_ok()
            });
            if !plan_step::hidden_artefact_included(planned_before, is_visible) {
                continue;
            }
            hidden.push(Self::hidden_seal(artefact.object.as_ref())?);
        }
        Ok(hidden)
    }
}

/// The keys of those of `objects` that are in `derived`.
fn keys_among<'a>(
    objects: impl Iterator<Item = &'a publication::PhysicalObject>, derived: &BTreeSet<&ObjectKey>,
) -> Result<BTreeSet<ObjectKey>> {
    let mut held = BTreeSet::new();
    for object in objects {
        if let Some(name) = object.name.clone() {
            let key = ObjectKey::new(published_object_key(name.try_into()?)?)?;
            if derived.contains(&key) { held.insert(key); }
        }
    }
    Ok(held)
}

/// The catalog root that `image` of `database` opens, the position that it reaches in the log of `database`, and the ancestor whose catalog a birth root
/// names.
/// An empty image can still have a pending catalog, but it establishes no published position.
fn opened_by(
    database: Uuid, image: ColdRoot, pending: &BTreeSet<(u64, [u8; 32])>,
) -> Option<(rtdb_storage_encoding::object::ObjectRef, Lsn, Option<Uuid>)> {
    use plan_w34_step::BornOn;
    match image {
        ColdRoot::Root(root) => Some((root_ref(database, root.root_publish.through, root.root_publish.root), root.root_publish.through, None)),
        ColdRoot::Fork(fork) => {
            let parent = continued_line(BornOn::Fork, fork.catalog_owner(), fork.parent);
            // The parent's position says nothing here: the first root of the child's own can lie below it.
            Some((fork.catalog_root(), Lsn(0), parent))
        }
        // Erasure reaches every object the image was projected into through the imported catalog; an in-Cell
        // successor reads that of the replacement it continues, which joins its ancestors.
        ColdRoot::Imported(imported) => {
            let owner = continued_line(BornOn::Import, database, imported.owner);
            Some((imported.catalog_root(), Lsn(0), owner))
        }
        ColdRoot::Empty { .. } => pending.last().map(|&(at, digest)| (root_ref(database, Lsn(at), digest), Lsn(0), None)),
    }
}

fn continued_line(birth: plan_w34_step::BornOn, owner: Uuid, candidate: Uuid) -> Option<Uuid> {
    plan_w34_step::continues_owner(birth, owner == candidate).then_some(candidate)
}

pub(super) fn retired_router_sections(subjects: &ErasedSubjects) -> BTreeSet<[u8; 32]> {
    let table = router_models_table_ref();
    let whole = subjects.of(table);
    let exact_only = subjects.versions_of(table).into_iter().flat_map(BTreeMap::keys)
        .filter(|iid| !whole.is_some_and(|rows| rows.contains_key(*iid)));
    let mut identities = BTreeSet::new();
    for iid in whole.into_iter().flat_map(BTreeMap::keys).chain(exact_only) {
        identities.insert(router_section_identity(*iid));
    }
    identities
}

pub(super) fn routes_retired(file: &publication::File, routers: &BTreeSet<[u8; 32]>) -> bool {
    !routers.is_empty() && file.sections.iter().any(|held| retired_router_section(held, routers))
}

pub(super) fn retired_router_section(held: &publication::IndexSection, identities: &BTreeSet<[u8; 32]>) -> bool {
    held.identity.as_deref().and_then(|bytes| <&[u8; 32]>::try_from(bytes).ok()).is_some_and(|identity| identities.contains(identity))
}

/// A page index that routes nothing: what a locator of table-level pages, which reads none, is given.
pub struct Unrouted;

#[async_trait::async_trait]
impl PageIndex for Unrouted {
    async fn data_pages(&self, _: &TableRef, _: &publication::File, _: &ErasedSubjects) -> Result<Option<Arc<BTreeSet<u32>>>> { Ok(None) }
}

/// Exact data-page lookups for one erase attempt, shared by every retained root.
/// The physical data view names the original and its selected overlay; a fork referencing that same
/// view uses its result, while a different overlay needs its own lookup.
pub(super) struct SegmentPages<'a> {
    storage: &'a ErasureStorage,
    buffers: Arc<BufferPool>,
    closed_units: &'a [[u8; 32]],
    dependencies: ReceiptDependencies,
    located: Mutex<BTreeMap<(SourceCut, TableRef, ObjectKey), Arc<BTreeSet<u32>>>>,
    /// The versions found by unit in each data view, by its metadata.
    held: Mutex<BTreeMap<(SourceCut, TableRef, ObjectKey), Option<Arc<HeldVersions>>>>,
    /// The versions without an image in each data view, by its metadata.
    emptied: Mutex<BTreeMap<(SourceCut, TableRef, ObjectKey), Arc<HeldVersions>>>,
}

impl<'a> SegmentPages<'a> {
    pub(super) fn new(storage: &'a ErasureStorage, subjects: &ErasedSubjects, closed_units: &'a [[u8; 32]]) -> Self {
        Self {
            dependencies: ReceiptDependencies::of(subjects),
            storage,
            buffers: storage.unshared_buffers(storage.options().buffer_bytes),
            closed_units,
            located: Mutex::default(),
            held: Mutex::default(),
            emptied: Mutex::default(),
        }
    }

    pub(super) fn at<'b>(&'b self, catalog: &'b BoundedCatalog, source: SourceCut) -> RootPages<'a, 'b> {
        RootPages { catalog, segments: self, source }
    }

    /// `unnamed` is what [`Visited::unnamed`] says of the file. A row whose units cannot be read is in no answer: the pass
    /// rewrites what it can, and the audit after it finds the row again, tells of it and keeps the erase open.
    pub(super) async fn held_versions(
        &self, table: &TableRef, slug: &rtdb_format_keys::table_keys::TableSlug, file: &publication::File, trie: &CatalogTrie,
        source: SourceCut, unnamed: Option<u64>,
    ) -> Result<Option<Arc<HeldVersions>>> {
        let attached = self.dependencies.may_hold(table, file, self.closed_units)?;
        if !plan_step::held_versions_lookup_needed(unnamed.is_some(), attached) { return Ok(None); }
        let view = (source, table.clone(), trie.metadata_key());
        if let Some(found) = self.held.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(&view).cloned() { return Ok(found); }
        let found = self.read_held(table, slug, trie, source, unnamed, attached).await?;
        self.held.lock().unwrap_or_else(std::sync::PoisonError::into_inner).insert(view, found.clone());
        Ok(found)
    }

    async fn read_held(
        &self, table: &TableRef, slug: &rtdb_format_keys::table_keys::TableSlug, trie: &CatalogTrie,
        source: SourceCut, unnamed: Option<u64>, attached: bool,
    ) -> Result<Option<Arc<HeldVersions>>> {
        let content = FileContent::new(&self.buffers, &self.storage.options().memory, slug, trie, table);
        let mut found = self.dependencies.held_versions(&content, table, self.closed_units, source).await?;
        if let Some(below) = plan_step::unnamed_limit(unnamed, attached) { keep_below(&mut found, below); }
        let found = (!found.versions.is_empty()).then(|| Arc::new(found));
        Ok(found)
    }

    async fn load_emptied_versions(
        &self,
        table: &TableRef,
        slug: &rtdb_format_keys::table_keys::TableSlug,
        trie: &CatalogTrie,
        source: SourceCut,
    ) -> Result<Arc<HeldVersions>> {
        let key = (source, table.clone(), trie.metadata_key());
        let known = self.emptied.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(&key).cloned();
        if let Some(emptied) = known {
            return Ok(emptied);
        }
        let content = FileContent::new(&self.buffers, &self.storage.options().memory, slug, trie, table);
        let emptied = Arc::new(content.emptied_versions().await?);
        self.emptied.lock().unwrap_or_else(std::sync::PoisonError::into_inner).insert(key, Arc::clone(&emptied));
        Ok(emptied)
    }

    /// The versions that an index section of this view of `table` must not name although no ledger entry says so: those that
    /// a closed unit finds in its files, and those that an earlier attempt or erase left there without an image, which no
    /// unit finds again.
    pub(super) async fn view_versions<'cuts>(
        &self, table: &TableRef, slug: &rtdb_format_keys::table_keys::TableSlug, tries: &TableTries, sources: &'cuts SourceCuts,
        unnamed: &BTreeMap<ObjectName, u64>,
    ) -> Result<ViewVersions<'cuts>> {
        let mut view = ViewVersions::over(sources);
        let has_sections = Self::has_sections(tries);
        if !plan_step::view_versions_needed(self.closed_units.len(), has_sections) { return Ok(view); }
        for file in tries.files() {
            if data_key(&file.descriptor)?.is_none() { continue; }
            let (source, trie) = (sources.bind(file.source_catalog)?, CatalogTrie::published(&file.descriptor)?);
            let unnamed = unnamed.get(&file.meta.object.name).copied();
            self.add_file_versions(table, slug, &file.descriptor, &trie, source, unnamed, &mut view).await?;
        }
        Ok(view)
    }

    fn has_sections(tries: &TableTries) -> bool {
        tries.files().iter().any(|file| section_objects(&file.descriptor).next().is_some())
    }

    async fn add_file_versions(
        &self, table: &TableRef, slug: &rtdb_format_keys::table_keys::TableSlug, file: &publication::File,
        trie: &CatalogTrie, source: SourceCut, unnamed: Option<u64>, view: &mut ViewVersions<'_>,
    ) -> Result<()> {
        if let Some(held) = self.held_versions(table, slug, file, trie, source, unnamed).await? {
            view.add(source, held);
        }
        if may_hold_emptied(file, self.closed_units)? {
            view.add(source, self.load_emptied_versions(table, slug, trie, source).await?);
        }
        Ok(())
    }
}

/// Resolves each catalog's table slug for the erase attempt's shared segment lookup.
pub(super) struct RootPages<'storage, 'root> {
    catalog: &'root BoundedCatalog,
    segments: &'root SegmentPages<'storage>,
    source: SourceCut,
}

impl RootPages<'_, '_> {
    async fn cached_pages(
        &self, table: &TableRef, file: &publication::File, erased: &ErasedSubjects,
        slug: &rtdb_format_keys::table_keys::TableSlug, key: ObjectKey,
    ) -> Result<Option<Arc<BTreeSet<u32>>>> {
        let segments = self.segments;
        let identity = (self.source, table.clone(), key);
        if let Some(pages) = segments.located.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(&identity).cloned() {
            return Ok(Some(pages));
        }
        let pages = self.locate_pages(table, file, erased, slug, &identity.2).await?;
        segments.located.lock().unwrap_or_else(std::sync::PoisonError::into_inner).insert(identity, pages.clone());
        Ok(Some(pages))
    }

    async fn locate_pages(
        &self, table: &TableRef, file: &publication::File, erased: &ErasedSubjects,
        slug: &rtdb_format_keys::table_keys::TableSlug, key: &ObjectKey,
    ) -> Result<Arc<BTreeSet<u32>>> {
        let segments = self.segments;
        let trie = CatalogTrie::published(file)?;
        let content = FileContent::new(&segments.buffers, &segments.storage.options().memory, slug, &trie, table);
        let found = content.locate(erased).await?;
        let ranges: Vec<_> = found.holding.into_values().collect();
        Ok(Arc::new(segments.storage.units().header_of(key).await?.pages_covering(key, &ranges)?))
    }
}

#[async_trait::async_trait]
impl PageIndex for RootPages<'_, '_> {
    async fn data_pages(&self, table: &TableRef, file: &publication::File, erased: &ErasedSubjects) -> Result<Option<Arc<BTreeSet<u32>>>> {
        if !crate::footprint::names_table(table, erased) { return Ok(Some(Arc::default())) }
        // The ledger already names exact versions. An attachment filter does not describe the reach of those names.
        let Some(slug) = self.catalog.table_catalog().entry(table).map(|entry| entry.slug.clone()) else { return Ok(None) };
        let Some(key) = data_key(file)? else { return Ok(None) };
        self.cached_pages(table, file, erased, &slug, key).await
    }
}

/// The receipt entries one erase closes beside its units (`rtdb_fold_core::erasure::dependency`): the rows it names, their
/// tables' aggregates and the lineage-wide entry, for the receipts ordered before it, and the withheld entry of its own.
pub(super) struct ReceiptDependencies {
    /// The least source of each digest, in ascending order. Each line reads a prefix of the same array.
    sources: Vec<u64>,
    /// The withheld digest follows the ordinary entries. It participates in the file filter alone here.
    digests: Vec<[u8; 32]>,
}

impl ReceiptDependencies {
    fn name_source(closed: &mut BTreeMap<[u8; 32], u64>, digest: [u8; 32], source: u64) {
        closed.entry(digest).and_modify(|held| *held = plan_step::first_dependency_source(*held, source)).or_insert(source);
    }

    fn version_sources(subjects: &ErasedSubjects, closed: &mut BTreeMap<[u8; 32], u64>) {
        for (table, rows) in &subjects.versions {
            let mut earliest = None;
            for (iid, versions) in rows {
                let Some(first) = versions.iter().map(|mark| mark.version).reduce(plan_step::first_dependency_source) else { continue };
                Self::name_source(closed, dependency::subject_digest(table, *iid), first);
                earliest = Some(earliest.map_or(first, |prior| plan_step::first_dependency_source(prior, first)));
            }
            if let Some(first) = earliest { Self::name_source(closed, dependency::aggregate_digest(table), first); }
        }
    }

    pub(super) fn of(subjects: &ErasedSubjects) -> Self {
        let mut closed = BTreeMap::from([(dependency::any_digest(), 0)]);
        for (table, iids) in &subjects.tables {
            if !iids.is_empty() { Self::name_source(&mut closed, dependency::aggregate_digest(table), 0); }
            for iid in iids.keys() { Self::name_source(&mut closed, dependency::subject_digest(table, *iid), 0); }
        }
        Self::version_sources(subjects, &mut closed);
        let mut ordered: Vec<_> = closed.into_iter().map(|(digest, first)| (first, digest)).collect();
        ordered.sort_unstable();
        let mut sources = Vec::with_capacity(ordered.len());
        let mut digests = Vec::with_capacity(ordered.len() + 1);
        for (first, digest) in ordered {
            sources.push(first);
            digests.push(digest);
        }
        digests.push(dependency::withheld_digest());
        Self { sources, digests }
    }

    /// Whether `file` of `table` may hold a version the erase reaches through its attachment.
    pub(super) fn may_hold(&self, table: &TableRef, file: &publication::File, closed_units: &[[u8; 32]]) -> Result<bool> {
        Ok(may_hold_attachment_versions(table, file, closed_units)?
            || *table == receipts_table() && may_hold_attachment_versions(table, file, &self.digests)?)
    }

    /// The entries the erase closes on the line `source` binds.
    fn on(&self, source: SourceCut) -> &[[u8; 32]] {
        let count = self.sources.partition_point(|&first| plan_step::receipt_dependency_in_prefix(first, source.through));
        self.digests.split_at(count).0
    }

    /// The versions of `table` in `content` that carry a closed unit, the receipts before the erase that name one of these
    /// entries, and the withheld ones up to the erase's own.
    pub(super) async fn held_versions(
        &self, content: &FileContent<'_>, table: &TableRef, closed_units: &[[u8; 32]], source: SourceCut,
    ) -> Result<rtdb_fold_persisted::persisted::HeldVersions> {
        let mut found = content.held_versions(closed_units).await?;
        if *table == receipts_table() {
            found.absorb(content.held_versions(self.on(source)).await?, |recorded| source.precedes_erase(recorded));
            found.absorb(content.held_versions(&[dependency::withheld_digest()]).await?, |recorded| {
                plan_step::withheld_receipt(recorded.version, source.below)
            });
        }
        Ok(found)
    }
}

/// Whether an erase by unit searches every file of `table` for its units, whatever the ledger names.
pub(super) fn searched_by_attachment(table: &TableRef) -> bool {
    plan_step::searched_by_attachment_kind(
        *table == receipts_table(),
        untyped_may_write(table),
    )
}

/// Whether `file` of `table` may hold a version an erase by unit reaches through its attachment rather than its ledger
/// subjects: a receipt whose `_units` name a closed unit, or a row of a table outside the unit index
/// ([`Erased::unposted_tables`]). A file of a receipt or of such a table without attachment evidence may.
pub(super) fn may_hold_attachment_versions(table: &TableRef, file: &publication::File, closed_units: &[[u8; 32]]) -> Result<bool> {
    if closed_units.is_empty() || !searched_by_attachment(table) {
        return Ok(false);
    }
    file.may_contain_units(closed_units.iter().copied().map(KeyId))
}

/// Whether `file` can hold a row of one of `closed_units`, or one that an erase of them emptied. The filter of a file outlives
/// its rows, and a file without a filter may.
pub(super) fn may_hold_emptied(file: &publication::File, closed_units: &[[u8; 32]]) -> Result<bool> {
    file.may_contain_units(closed_units.iter().copied().map(KeyId))
}

/// Leaves out of `found` each version that is not below `below`.
pub(super) fn keep_below(found: &mut HeldVersions, below: u64) {
    found.versions.retain(|_, marks| {
        marks.retain(|mark| is_below(mark.version, below));
        !marks.is_empty()
    });
    found.unread.retain(|row| is_below(row.version.version, below));
}

/// Extend the ledger's selection for this file view alone.
pub(super) fn held_subjects(
    subjects: &ErasedSubjects, table: &TableRef, versions: &BTreeMap<rtdb_storage_encoding::id::Iid, BTreeSet<rtdb_fold_core::erasure::EraseMark>>,
) -> ErasedSubjects {
    let mut table_versions = subjects.versions_of(table).cloned().unwrap_or_default();
    for (iid, versions) in versions {
        table_versions.entry(*iid).or_default().extend(versions.iter().copied());
    }
    ErasedSubjects {
        t_e: subjects.t_e,
        version: subjects.version,
        tables: subjects.of(table).map(|iids| (table.clone(), iids.clone())).into_iter().collect(),
        versions: BTreeMap::from([(table.clone(), table_versions)]),
    }
}

/// The databases whose descendants `issuer`'s erase reaches: `issuer`, and every database id declared lost whose chain
/// of successors leads to it, so that the forks taken of a lost database before its loss are its successor's family.
pub(super) fn family(issuer: Uuid, lost: &rtdb_unit_store::lineage::LossLinks) -> BTreeSet<Uuid> {
    let mut family = BTreeSet::from([issuer]);
    if !lost.iter().any(|link| link.1 == issuer) { return family; }
    let mut links: Vec<_> = lost.iter().collect();
    links.sort_unstable_by_key(|link| link.1);
    let mut pending = vec![issuer];
    while let Some(successor) = pending.pop() {
        let first = links.partition_point(|link| link.1 < successor);
        for link in links.iter().skip(first).take_while(|link| link.1 == successor) {
            if family.insert(link.0) { pending.push(link.0); }
        }
    }
    family
}

/// The ancestors of `issuer`, nearest first. An issuer that ended has no image, and a relative below it names them past it.
fn line_above(issuer: Uuid, members: &[Member]) -> &[Uuid] {
    if let Some(own) = members.iter().find(|member| member.database == issuer) { return &own.chain; }
    for member in members {
        if let Some(chain) = chain_above(issuer, member) { return chain; }
    }
    &[]
}

fn chain_above(issuer: Uuid, member: &Member) -> Option<&[Uuid]> {
    let at = member.chain.iter().position(|ancestor| *ancestor == issuer)?;
    member.chain.get(at + 1..)
}

/// Whether `member` is in the subtree of the databases `family` holds: one of them, or a descendant of one.
pub(super) fn in_subtree(family: &BTreeSet<Uuid>, member: &Member) -> bool {
    plan_step::member_in_subtree(
        family.contains(&member.database),
        member.chain.iter().any(|db| family.contains(db)),
    )
}

/// The roots of one database that every reading of its register named, over the readings that one walk made.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct RootsRead {
    /// The roots of its own that each reading named.
    pub(super) opened: BTreeSet<(u64, [u8; 32])>,
    /// Those that the last reading named without a publication.
    pub(super) pending: BTreeSet<(u64, [u8; 32])>,
    /// The newest published root that each reading named.
    pub(super) newest: Option<u64>,
}

impl RootsRead {
    /// Keeps what this reading named too. A root can leave the register between two readings and come back, so one reading
    /// that lacks it is enough to say that the walk did not read all of it.
    pub(super) fn again(&mut self, reading: Self) {
        self.opened.retain(|root| reading.opened.contains(root));
        self.pending = reading.pending;
        self.newest = self.newest.min(reading.newest);
    }
}

pub struct ErasePlan<'a> {
    storage: &'a ErasureStorage,
    /// What [`Self::retained_catalogs`] read of each database, for a walk that has to say which roots it opened.
    readings: Mutex<BTreeMap<Uuid, RootsRead>>,
}

impl<'a> ErasePlan<'a> {
    pub fn over(storage: &'a ErasureStorage) -> Self {
        Self { storage, readings: Mutex::default() }
    }

    /// The roots that this walk opened, of each database whose retained catalogs it read.
    pub(super) fn into_readings(self) -> BTreeMap<Uuid, RootsRead> {
        self.readings.into_inner().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The oldest loss predecessor reaches the successor and all intervening forks.
    pub(crate) async fn scope(&self, issuer: Uuid) -> Result<Vec<Uuid>> {
        let store = self.storage.store().as_ref();
        let mut root = issuer;
        let mut ancestry = lineage::Ancestry::of(store, issuer);
        while let Some(inherited) = ancestry.parent().await?
            && inherited.birth.birth == rtdb_lineage::Birth::DeclaredLoss
        {
            root = inherited.birth.database;
        }
        // The walk ends where a register records no birth. One that was lost would leave the relatives behind it unerased.
        lineage::require_recorded(store, root).await?;
        let mut scope = lineage::descendants(store, root).await?;
        scope.push(root);
        if !scope.contains(&issuer) {
            return Err(super::corrupt("The loss predecessor has no custody path to the erase issuer"));
        }
        Ok(scope)
    }

    /// Keep the scope independent of image availability for the rewrite claim.
    pub(super) async fn members(&self, issuer: Uuid, scope: &[Uuid]) -> Result<Vec<Member>> {
        let mut members = Vec::new();
        for &database in scope {
            if CollectionRecords::new(self.storage.store().as_ref()).disposal_settled(database).await?.is_some() {
                continue;
            }
            let member = self.scope_member(database, issuer).await?;
            members.extend(member);
        }
        Ok(members)
    }

    async fn scope_member(&self, database: Uuid, issuer: Uuid) -> Result<Option<Member>> {
        match self.member(database).await {
            Err(error) if plan_step::check_disposal(database == issuer, error.code == rtdb_unit_contract::error::MISSING_OBJECT)
                && self.storage.disposed(database).await? => Ok(None),
            opened => opened,
        }
    }

    /// Whether a file that an erase condemned may still be read by `reader`, so that its rewrite stays owed. A member without
    /// an image has lost it, unless its end is recorded.
    pub(super) async fn rewrite_owed(&self, issuer: Uuid, position: u64, reader: Uuid) -> Result<bool> {
        let image = self.newest_image(reader).await?;
        if image.is_none() {
            let recorded = lineage(self.storage.store().as_ref(), reader).await?;
            return Ok(!self.end_recorded(reader, &recorded).await?);
        }
        let Some(member) = self.open_member(reader, image).await? else { return Ok(false) };
        self.reads_condemned(&member, issuer, position).await
    }

    /// Whether `database`, whose register is `recorded`, was refused its birth, admitted to disposal or finally retired. An
    /// admission counts after its tombstone is gone too.
    async fn end_recorded(&self, database: Uuid, recorded: &lineage::Lineage) -> Result<bool> {
        Ok(recorded.birth_refused() || CollectionRecords::new(self.storage.store().as_ref()).disposal_started(database).await?)
    }

    pub(super) async fn member(&self, database: Uuid) -> Result<Option<Member>> {
        self.open_member(database, self.newest_image(database).await?).await
    }

    /// The root object that `database` reads now.
    async fn newest_image(&self, database: Uuid) -> Result<Option<ColdRoot>> {
        if self.storage.disposed(database).await? { return self.newest_protected_image(database).await; }
        let store = self.storage.store();
        loop {
            let cut = collection::read_cut(store, database).await?;
            let image = collection::covered_image(store, database, &cut).await?;
            // The first publication lets the birth object go, so the two readings can miss both.
            if image.is_some() || collection::read_cut(store, database).await?.published.is_empty() {
                return self.prefer_protected(database, image).await;
            }
        }
    }

    async fn prefer_protected(&self, database: Uuid, image: Option<ColdRoot>) -> Result<Option<ColdRoot>> {
        if matches!(image, None | Some(ColdRoot::Empty { .. }))
            && let Some(protected) = self.newest_protected_image(database).await?
        {
            return Ok(Some(protected));
        }
        Ok(image)
    }

    fn member_descent(database: Uuid, born_of: Option<Uuid>, lost: Option<Uuid>, meta: Option<&DbHead>) -> lineage::Descent {
        let recorded = meta.iter().flat_map(|meta| meta.ancestors()).map(|ancestor| Uuid::from_bytes(ancestor.database_id));
        let ancestors: Vec<_> = born_of.into_iter().chain(recorded).collect();
        // A birth root can name the catalog of another database, whose fold tells of that one's birth.
        let own = meta.filter(|meta| meta.head().basis.database_id() == database.into_bytes());
        match (lost, own) {
            (Some(lost), _) => lineage::Descent::folded(ancestors, Some(lost)),
            (None, Some(own)) => lineage::Descent::folded(ancestors, own.succeeds_loss().map(Uuid::from_bytes)),
            (None, None) => lineage::Descent::unfolded(ancestors),
        }
    }

    async fn open_member(&self, database: Uuid, image: Option<ColdRoot>) -> Result<Option<Member>> {
        let store = self.storage.store();
        let cache = crate::storage::page_cache(self.storage.options());
        let lost = image.as_ref().and_then(ColdRoot::lost);
        let published = matches!(image, Some(ColdRoot::Root(_)));
        let owing = image.as_ref().is_some_and(|root| !root.owed().is_empty());
        let pending = collection::pending_roots(store, database).await?;
        let Some((root, through, born_of)) = image.and_then(|image| opened_by(database, image, &pending)) else { return Ok(None) };
        let catalog = BoundedCatalog::install(root, store.clone(), self.storage.object_names(database).await?, cache, self.storage.head_codec()).await?;
        let meta = self.storage.open_head(&catalog)?;
        let descent = Self::member_descent(database, born_of, lost, meta.as_ref());
        let chain = lineage::chain_of(store.as_ref(), database, descent.clone()).await?.split_off(1);
        let successors = PrimarySuccessors::resolved(Arc::clone(store), self.storage.units().clone(), database, &chain);
        let catalog = catalog.with_successors(Arc::new(successors));
        Ok(Some(Member { database, root, catalog: Arc::new(catalog), through, published, owing, pending, chain, descent }))
    }

    /// Disposal releases the issuer's private catalog even while its Cold receipt remains.
    /// Erasure can still open the exact published root a register, fork edge, or birth reference protects.
    async fn newest_protected_image(&self, database: Uuid) -> Result<Option<ColdRoot>> {
        let store = self.storage.store().as_ref();
        let published = RegisteredRetainedRoot::newest_published(store, database).await?;
        let pinned = Self::latest_pin(store, database).await?;
        // As for the durable point, at the same position the current
        // publication wins over a catalog kept only by a fork edge or birth reference.
        let Some(pin) = pinned else { return Self::published_image(store, published).await };
        if published.as_ref().is_some_and(|root| plan_step::publication_wins(pin.0, root.identity().0.0)) {
            return Self::published_image(store, published).await;
        }
        Self::pinned_image(store, database, pin, published).await
    }

    async fn latest_pin(store: &UnitStore, database: Uuid) -> Result<Option<(u64, [u8; 32])>> {
        let manifest = lineage(store, database).await?;
        let edge_pin = manifest.edges.values().flat_map(|edge| edge.pinned().copied()).max();
        let birth_pin = lineage::birth_root_references(store, database).await?.values().copied().max();
        Ok(edge_pin.max(birth_pin))
    }

    async fn published_image(store: &UnitStore, published: Option<RegisteredRetainedRoot>) -> Result<Option<ColdRoot>> {
        let Some(root) = published else { return Ok(None) };
        let (_, root) = root.recheck_published(store).await?.image(store).await?;
        Ok(Some(ColdRoot::Root(root)))
    }

    async fn pinned_image(
        store: &UnitStore, database: Uuid, (at, digest): (u64, [u8; 32]), published: Option<RegisteredRetainedRoot>,
    ) -> Result<Option<ColdRoot>> {
        match rtdb_fold_persisted::durable_roots::object_at(
            store, database, rtdb_storage_encoding::coord::Lsn(at),
            rtdb_fold_persisted::durable_roots::RootNamed::Catalog(digest),
        ).await {
            Ok(image) => Ok(Some(image.decode()?)),
            Err(error) if error.code == rtdb_unit_contract::error::MISSING_OBJECT => {
                Self::published_image(store, published).await
            }
            Err(error) => Err(error),
        }
    }

    async fn file_reads_condemned(&self, file: &publication::File, issuer: Uuid, position: u64) -> Result<bool> {
        if super::data_object(file, self.storage.incidents())?.is_none() { return Ok(false); }
        let successors = super::successor_objects(self.storage.store().as_ref(), self.storage.units(), file).await?.whole()?;
        Ok(successors.iter().any(|object| super::condemned_by(object.key.as_str()) == Some((issuer, position))))
    }

    async fn table_reads_condemned(
        &self,
        catalog: &BoundedCatalog,
        table: &TableRef,
        inherited_root: bool,
        issuer: Uuid,
        position: u64,
    ) -> Result<bool> {
        for file in catalog.erasure_tries(table).await?.files() {
            if !plan_step::condemned_file_eligible(inherited_root, file.admitted.0) {
                continue;
            }
            if self.file_reads_condemned(&file.descriptor, issuer, position).await? { return Ok(true); }
        }
        Ok(false)
    }

    pub(super) async fn reads_condemned(&self, member: &Member, issuer: Uuid, position: u64) -> Result<bool> {
        let disposed = self.storage.disposed(member.database).await?;
        if !plan_step::condemned_member_eligible(member.database == issuer, member.chain.contains(&issuer), disposed) {
            return Ok(false);
        }
        self.catalog_reads_condemned(member, issuer, position).await
    }

    async fn catalog_reads_condemned(&self, member: &Member, issuer: Uuid, position: u64) -> Result<bool> {
        let inherited_root = RegisteredForkBirth::current(self.storage.store().as_ref(), member.database).await?
            .is_some_and(|birth| birth.fork().catalog_owner() != member.database);
        let catalog = member.catalog.with_successors(Arc::new(NoSuccessors));
        for table in catalog.tables() {
            if self.table_reads_condemned(&catalog, table, inherited_root, issuer, position).await? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// The member's newest root, its current registered fork birth, the roots its registry names, and the roots its
    /// open fork edges pin. Reads each root through its own successors.
    pub(super) async fn retained_catalogs(&self, member: &Member) -> Result<Vec<Arc<BoundedCatalog>>> {
        let cache = crate::storage::page_cache(self.storage.options());
        let mut catalogs = vec![Arc::clone(&member.catalog)];
        let retained = collection::current_roots_unbounded(
            self.storage.store(), member.database, self.storage.disposed(member.database).await?,
        ).await?;
        self.note_reading(member.database, &retained);
        for (owner, through, digest) in retained.cut.live {
            let root = root_ref(owner, Lsn(through), digest);
            if root == member.root { continue; }
            let installed = BoundedCatalog::install(root, self.storage.store().clone(), self.storage.object_names(owner).await?, Arc::clone(&cache), self.storage.head_codec()).await?;
            let successors = Arc::new(PrimarySuccessors::resolved(Arc::clone(self.storage.store()), self.storage.units().clone(), member.database, &member.chain));
            catalogs.push(Arc::new(installed.with_successors(successors)));
        }
        Ok(catalogs)
    }

    /// Notes the roots of `retained`, which this walk opens now. A root that does not open fails the walk.
    fn note_reading(&self, database: Uuid, retained: &collection::MemberRoots) {
        let reading = RootsRead {
            opened: retained.cut.live.iter().filter(|(owner, ..)| *owner == database).map(|&(_, at, digest)| (at, digest)).collect(),
            pending: retained.pending.clone(),
            newest: retained.cut.published.last().map(|&(at, _)| at),
        };
        let mut readings = self.readings.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        match readings.get_mut(&database) {
            Some(read) => read.again(reading),
            None => { readings.insert(database, reading); }
        }
    }

    /// The head that the newest root of `member` holds.
    pub(super) fn newest_head(&self, member: &Member) -> Result<Option<DbHead>> { self.storage.open_head(&member.catalog) }

    async fn inside_lines(&self, issuer: Uuid, members: &[Member], subtree: &BTreeSet<Uuid>) -> Result<BTreeSet<Uuid>> {
        let store = self.storage.store().as_ref();
        let mut inside = subtree.clone();
        // The issuer itself is not among the members once it ended.
        for ended in std::iter::once(issuer).chain(line_above(issuer, members).iter().copied()) {
            if CollectionRecords::new(store).is_disposed(ended).await? {
                inside.insert(ended);
            }
        }
        Ok(inside)
    }

    async fn subtree_candidates(&self, members: &[Member], subtree: &BTreeSet<Uuid>, tables: &[TableRef]) -> Result<BTreeSet<ObjectKey>> {
        let mut candidates = BTreeSet::new();
        for member in members.iter().filter(|member| subtree.contains(&member.database)) {
            for catalog in self.retained_catalogs(member).await? {
                reach_tables(&catalog, tables, &mut candidates).await?;
                reach_tables(&catalog.with_successors(Arc::new(NoSuccessors)), tables, &mut candidates).await?;
            }
        }
        Ok(candidates)
    }

    /// What the erase may puncture: which of the objects it might change are read outside its scope. Refuses the pass while a
    /// database that would read one of them is being born.
    pub(super) async fn outside_reach(&self, issuer: Uuid, members: &[Member], subtree: &BTreeSet<Uuid>, tables: &[TableRef]) -> Result<PunctureScope> {
        let store = self.storage.store().as_ref();
        let inside = self.inside_lines(issuer, members, subtree).await?;
        let candidates = self.subtree_candidates(members, subtree, tables).await?;
        let candidates_with_patches = super::follow_successors(store, self.storage.units(), candidates.into_iter().collect(), super::SuccessorWalk::Reach).await?.whole()?.objects;
        let candidates: BTreeSet<_> = candidates_with_patches.into_iter().collect();

        let probes = collection::BranchProbes::new(self.storage);
        outside_scope(&mut Outside { plan: self, probes, subtree, tables }, inside, candidates).await
    }

    async fn disposal_expired(&self, issuer: Uuid, time: &std::sync::Arc<dyn rtdb_log::RtdbLog>) -> Result<bool> {
        let store = self.storage.store().as_ref();
        let Some(disposed) = CollectionRecords::new(store).disposal_settled(issuer).await? else { return Ok(false) };
        Ok(disposed.lease_deadline.judge(time.observe().await?) == rtdb_reclaim_ledger::deadline::Verdict::Past)
    }

    async fn issuer_has_readers(&self, issuer: Uuid) -> Result<bool> {
        let store = self.storage.store().as_ref();
        let lineage = lineage(store, issuer).await?;
        if plan_step::known_readers(lineage.has_live_children(), lineage.edges.is_empty()) { return Ok(true); }
        rtdb_unit_store::lineage::read_beside_loss(store, issuer).await
    }

    /// Disappearance is not a disposal receipt. Keep the timer while a root is missing,
    /// including the gap between removal of the final tombstone and settlement. A pass over the living relatives of an ended
    /// issuer ends nothing of what the issuer itself still owes, so it is asked after that pass too.
    pub(super) async fn unresolved_issuer(&self, issuer: Uuid, positions: Vec<u64>, time: &std::sync::Arc<dyn rtdb_log::RtdbLog>) -> Result<()> {
        let store = self.storage.store().as_ref();
        if self.disposal_expired(issuer, time).await? { return Ok(()); }
        if collection::disposal(store, issuer).await? == Disposal::Disposing {
            if self.issuer_has_readers(issuer).await? {
                let incident = ErasureIncident::IssuerUnresolved { issuer, positions };
                incident.raise(self.storage.incidents());
                return Err(ErasureIncident::failure(&[incident]));
            }
        }
        Err(Anomaly::from_code(crate::errors::ERASE_ISSUER_UNROOTED,
            format!("{issuer} has no root or settled disposal beyond its lease for erases at {positions:?}")))
    }

    /// The pages of `file`'s data object that hold a version at or below `t_e` of a subject of `subjects`, as the
    /// erase job's [`PageIndex`] for `catalog` finds them.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn erased_data_pages(
        &self, catalog: &BoundedCatalog, table: &TableRef, file: &publication::File, subjects: &ErasedSubjects,
    ) -> Result<Option<BTreeSet<u32>>> {
        let pages = SegmentPages::new(self.storage, subjects, &[]).at(catalog, SourceCut::same_line_fixture(subjects.version))
            .data_pages(table, file, subjects).await?;
        Ok(pages.map(Arc::unwrap_or_clone))
    }
}


/// Passive: what the walk for outside readers reads of the store.
struct Outside<'a> {
    plan: &'a ErasePlan<'a>,
    probes: collection::BranchProbes<'a>,
    /// The databases that the erase reaches because they descend from its issuer. So does a child that one of them bears.
    subtree: &'a BTreeSet<Uuid>,
    tables: &'a [TableRef],
}

impl Outside<'_> {
    /// Whether a database of the subtree bears `child`, whose `recorded` register can still name no parent. Its edge is
    /// opened first.
    async fn descends(&self, child: Uuid, recorded: &lineage::Lineage) -> Result<bool> {
        if let Some(parent) = recorded.parent() { return Ok(self.subtree.contains(&parent)); }
        for &parent in self.subtree {
            if lineage(self.plan.storage.store().as_ref(), parent).await?.edges.contains_key(&lineage::edge_key(child)) { return Ok(true); }
        }
        Ok(false)
    }
}

impl BirthEdges for Outside<'_> {
    async fn incoming(&self, child: Uuid) -> Result<Option<(Uuid, CatalogRoot)>> { self.probes.incoming(child).await }

    async fn outgoing_page(&self, parent: Uuid, walk: &mut lineage::BirthWalk) -> Result<Option<Vec<(Uuid, Option<CatalogRoot>)>>> {
        self.probes.outgoing_page(parent, walk).await
    }

    async fn shares(&mut self, root: CatalogRoot, wanted: &BTreeSet<ObjectKey>) -> Result<bool> { self.probes.shares(root, wanted).await }
}

impl Outside<'_> {
    async fn missing_member(&self, database: Uuid) -> Result<OutsideMember> {
        let recorded = lineage(self.plan.storage.store().as_ref(), database).await?;
        if self.plan.end_recorded(database, &recorded).await? { return Ok(OutsideMember::Ended); }
        Ok(if self.descends(database, &recorded).await? { OutsideMember::ReadsNothing } else { OutsideMember::Unborn })
    }

    async fn reached_by(&self, member: &Member) -> Result<OutsideMember> {
        let mut reached = BTreeSet::new();
        for catalog in self.plan.retained_catalogs(member).await? {
            reach_tables(&catalog, self.tables, &mut reached).await?;
        }
        Ok(OutsideMember::Reads(reached))
    }
}

impl OutsideReads for Outside<'_> {
    /// Only an ancestor that is disposed is skipped without its roots, and its open edges still pin some for a child.
    async fn under_way(&self, database: Uuid) -> Result<BTreeSet<Uuid>> {
        if self.subtree.contains(&database) { return Ok(BTreeSet::new()); }
        let store = self.plan.storage.store().as_ref();
        let mut open = BTreeSet::new();
        for name in lineage(store, database).await?.edges.keys() {
            let child = Uuid::try_parse(name).map_err(|_| super::corrupt("A fork edge names no database"))?;
            if !lineage(store, child).await?.birth_refused() { open.insert(child); }
        }
        Ok(open)
    }

    async fn member(&self, database: Uuid) -> Result<OutsideMember> {
        let image = self.plan.newest_image(database).await?;
        if image.is_none() {
            return self.missing_member(database).await;
        }
        let Some(member) = self.plan.open_member(database, image).await? else { return Ok(OutsideMember::ReadsNothing) };
        if member.chain.iter().any(|ancestor| self.subtree.contains(ancestor)) {
            return Ok(OutsideMember::ReadsNothing);
        }
        self.reached_by(&member).await
    }
}

async fn reach_tables(catalog: &BoundedCatalog, tables: &[TableRef], reached: &mut BTreeSet<ObjectKey>) -> Result<()> {
    for table in tables {
        let oid = catalog.table_catalog().entry(table).map(|entry| entry.oid);
        reached.extend(oid.map(|oid| catalog.sketch_page_key(oid)).transpose()?.flatten());
        for descriptor in catalog.erasure_tries(table).await?.files().iter().map(|entry| &entry.descriptor) {
            reach_file(descriptor, reached)?;
        }
    }
    Ok(())
}

fn reach_file(descriptor: &publication::File, reached: &mut BTreeSet<ObjectKey>) -> Result<()> {
    for key in descriptor.physical_keys() {
        reached.insert(key?);
    }
    let overlay = descriptor.data.as_ref().and_then(|data| data.sealed.as_ref()).and_then(|sealed| sealed.overlay.as_ref());
    for page in overlay.iter().flat_map(|overlay| &overlay.pages) {
        reached.extend(page.patch.clone().map(ObjectKey::new).transpose()?);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use rtdb_format::trie::proto::{ArtefactRecord, TemporalMetadata, TrieMetadata};
    use rtdb_index::generation::router_models_table;
    use {rtdb_storage_encoding::id::Iid, rtdb_storage_encoding::object::ObjectName};

    use super::*;

    #[test]
    fn only_a_non_posting_with_sound_negative_unit_evidence_can_be_skipped() {
        let units = [KeyId::of(b"closed").0];
        let subjects = ErasedSubjects { t_e: Timestamp(10), version: 6, tables: BTreeMap::new(), versions: BTreeMap::new() };
        let erased = Erased { issuer: ISSUER, position: 6, subjects: &subjects, closed_units: &units, rows_owed: false, leaves_postings: false };
        let empty = rtdb_catalog::SegmentUnits::default().finish().unwrap().filter;
        let absent = publication::File { unit_filter: Some(empty), ..Default::default() };
        let damaged = publication::File { unit_filter: Some(vec![1]), ..Default::default() };
        assert!(erased.may_name_unit(&publication::File::default(), false).unwrap());
        assert!(!erased.may_name_unit(&absent, false).unwrap());
        assert!(erased.may_name_unit(&absent, true).unwrap());
        assert!(erased.may_name_unit(&damaged, true).unwrap());
        assert!(erased.may_name_unit(&damaged, false).is_err());
    }

    #[test]
    fn every_table_of_a_root_keeps_the_earliest_read_floor_pin_or_scoped_hold() {
        for floor in [i64::MIN, -1, 0, 100, i64::MAX] {
            for pin in [None, Some(i64::MIN), Some(-1), Some(1), Some(i64::MAX)] {
                for hold in [None, Some(i64::MIN), Some(0), Some(101), Some(i64::MAX)] {
                    let first = protected_floor(Timestamp(floor), pin.map(Timestamp), hold.map(Timestamp));
                    assert_eq!(first.0, floor.min(pin.unwrap_or(floor)).min(hold.unwrap_or(floor)));
                }
            }
        }
    }

    #[test]
    fn loss_family_follows_all_predecessors_once_and_never_takes_an_outgoing_branch() {
        let [issuer, a, b, c, other, child] = [9, 3, 5, 1, 2, 4].map(Uuid::from_u128);
        let links = lineage::LossLinks::from([
            (a, issuer), (b, issuer), (c, a), (c, b), (a, c), (c, c), (a, other), (issuer, child),
        ]);
        assert_eq!(family(issuer, &links), [issuer, a, b, c].into());
        assert_eq!(family(other, &links), [other, a, c].into());
        assert_eq!(family(Uuid::nil(), &links), [Uuid::nil()].into());
        let chain = (1..=1024).map(|id| (Uuid::from_u128(id), Uuid::from_u128(id + 1))).collect();
        assert_eq!(family(Uuid::from_u128(1025), &chain), (1..=1025).map(Uuid::from_u128).collect());
    }

    #[test]
    fn only_a_withheld_receipt_is_closed_at_the_erase_boundary() {
        for below in [0, 3, u64::MAX] {
            assert!(!plan_step::precedes_erase(below, below));
            assert!(plan_step::withheld_receipt(below, below));
        }
        assert!(plan_step::withheld_receipt(2, 3));
        assert!(!plan_step::withheld_receipt(4, 3));
    }

    #[test]
    fn a_file_is_searched_whole_for_undone_versions_and_else_only_for_the_rows_of_an_earlier_table() {
        assert_eq!(searched_below(false, 3, 0), None, "the name had no earlier table");
        assert_eq!(searched_below(false, 9, 9), None, "the table that stands wrote every row");
        assert_eq!(searched_below(false, 8, 9), Some(9));
        assert_eq!(searched_below(false, 8, u64::MAX), Some(u64::MAX), "a dropped name shows no row");
        assert_eq!(searched_below(true, 9, 9), Some(u64::MAX));
    }

    #[test]
    fn a_root_that_left_the_register_and_came_back_was_not_read() {
        let (lost, kept) = ((7, [7; 32]), (8, [8; 32]));
        let reading = |opened: &[(u64, [u8; 32])], newest| RootsRead {
            opened: opened.iter().copied().collect(), pending: opened.iter().copied().collect(), newest,
        };
        let mut read = reading(&[lost, kept], Some(5));
        read.again(reading(&[kept], Some(6)));
        read.again(reading(&[lost, kept], Some(6)));
        assert_eq!(read, RootsRead { opened: BTreeSet::from([kept]), pending: BTreeSet::from([lost, kept]), newest: Some(5) });
        read.again(reading(&[kept], None));
        assert_eq!(read.newest, None);
    }

    #[tokio::test]
    async fn a_loss_successor_cannot_purge_an_aliased_suffix_of_the_shared_source_line() {
        use rtdb_fold_core::erasure::{EraseMark, Slot};

        let store = rtdb_unit_store::memory::units();
        let [ancestor, lost, successor] = [11, 12, 13].map(Uuid::from_u128);
        lineage::record_child(&store, ancestor, lost, rtdb_lineage::Birth::Fork { at: 5, as_of: Some(100) }, None, rtdb_lineage::BornOn::default()).await.unwrap();
        lineage::record_loss(&store, lost, successor, 7, None, rtdb_lineage::BornOn::default()).await.unwrap();
        let sources = SourceCuts::read(&store, successor, &[]).await.unwrap();
        let source = sources.bind(database_id(ancestor)).unwrap();
        let own = sources.bind(database_id(successor)).unwrap();
        let table = TableRef::new("public", "docs");
        let iid = Iid([1; 16]);
        let time = Timestamp(100);
        let mark = |version| EraseMark { time, version, ordinal: 0 };
        let subjects = ErasedSubjects {
            t_e: time, version: 10, tables: BTreeMap::new(),
            versions: BTreeMap::from([(table.clone(), BTreeMap::from([(iid, BTreeSet::from([mark(5), mark(8)]))]))]),
        };
        let inherited = source.subjects(&subjects);
        assert_eq!(inherited.slot(&table, iid, time, 5, 0), Some(Slot::Tombstone));
        assert_eq!(inherited.slot(&table, iid, time, 8, 0), None);
        assert_eq!(own.subjects(&subjects).slot(&table, iid, time, 8, 0), Some(Slot::Tombstone));
        let physical = ObjectKey::new("data/object").unwrap();
        let name = source.audit_name(&table, &physical);
        assert_ne!(name, own.audit_name(&table, &physical));
        assert_ne!(name, source.audit_name(&TableRef::new("other", "docs"), &physical));
        assert_ne!(name, SourceCut { below: 4, ..source }.audit_name(&table, &physical));
        assert!(sources.bind(database_id(Uuid::from_u128(99))).is_err());
        assert_eq!(sources.shared(own, own).unwrap(), Some(u64::MAX));
        assert_eq!(sources.shared(source, own).unwrap(), Some(5), "past the fork the ancestor numbers other commits");
    }

    #[test]
    fn parent_links_give_the_same_prefixes_and_reflections_as_every_full_ancestor_path() {
        let [a, b, c, d, e, f, g, h, i] = [8, 2, 6, 9, 1, 5, 3, 7, 4].map(Uuid::from_u128);
        let parents = BirthLines::from([
            (a, None), (b, Some((a, 4))), (c, Some((b, 9))), (d, Some((b, 6))), (e, Some((c, 5))),
            (f, Some((d, 0))), (g, Some((a, u64::MAX))), (h, None), (i, Some((h, 3))),
        ]);
        let paths: BTreeMap<_, _> = parents.keys().map(|&line| {
            let mut path = BTreeMap::from([(line, u64::MAX)]);
            let (mut current, mut cap) = (line, u64::MAX);
            while let Some((parent, cut)) = parents[&current] {
                cap = cap.min(cut);
                path.insert(parent, cap);
                current = parent;
            }
            (line, path)
        }).collect();
        let recorded = [(c, 11), (e, 6), (e, 5), (d, 7), (f, 0), (g, u64::MAX), (i, 1)];
        let mut reflected = BTreeMap::new();
        for (database, at) in recorded {
            for (&line, &cut) in &paths[&database] {
                if at <= cut { reflected.entry(line).and_modify(|held: &mut u64| *held = (*held).min(at)).or_insert(at); }
            }
        }
        let cut = |line| SourceCut { line: database_id(line), through: 0, below: 0 };
        for (&issuer, own) in &paths {
            let family = BTreeSet::from([issuer, d]);
            let sources = SourceCuts::from_parents(issuer, parents.clone()).unwrap();
            assert_eq!(sources.paths.len(), parents.len());
            assert_eq!(sources.reflections(&recorded).unwrap(), reflected);
            let sources = sources.ordered_by(8, &family, &recorded).unwrap();
            for (&line, path) in &paths {
                let common = path.iter().filter_map(|(id, cut)| own.get(id).map(|bound| *cut.min(bound))).max();
                assert_eq!(sources.shared(cut(line), cut(issuer)).unwrap(), common);
                let Some(through) = common else { assert!(sources.bind(database_id(line)).is_err()); continue };
                let descends = path.keys().any(|ancestor| family.contains(ancestor));
                let bound = sources.bind(database_id(line)).unwrap();
                assert_eq!(bound.through, through);
                assert_eq!(bound.below, ordered_below(8, through, descends, reflected.get(&line).copied()));
            }
            assert!(sources.shared(cut(issuer), cut(Uuid::nil())).is_err());
        }
    }

    #[test]
    fn an_unrelated_parent_cycle_still_refuses_the_erase_walk() {
        let [issuer, a, b] = [1, 2, 3].map(Uuid::from_u128);
        for parent in [a, b] {
            let parents = BirthLines::from([(issuer, None), (a, Some((b, 5))), (b, Some((parent, 3)))]);
            let error = SourceCuts::from_parents(issuer, parents).err().unwrap();
            assert_eq!(error.code, rtdb_unit_contract::errors::LINEAGE_CYCLE);
        }
    }

    /// C09-2 (lane 09, unrun): each line orders an inherited erase where that line reflected it. The fork leaves the issuer
    /// at 5 and the issuer erases at 9. Negative control: ordered by the erase's time, a receipt the fork decided after that
    /// time and before its reflection would keep its body.
    #[tokio::test]
    async fn a_line_orders_an_inherited_erase_at_its_own_reflection() {
        let store = rtdb_unit_store::memory::units();
        let [ancestor, issuer, fork, grandchild] = [21, 22, 23, 24].map(Uuid::from_u128);
        lineage::record_child(&store, ancestor, issuer, rtdb_lineage::Birth::Fork { at: 4, as_of: Some(100) }, None, rtdb_lineage::BornOn::default()).await.unwrap();
        lineage::record_child(&store, issuer, fork, rtdb_lineage::Birth::Fork { at: 5, as_of: Some(110) }, None, rtdb_lineage::BornOn::default()).await.unwrap();
        lineage::record_child(&store, fork, grandchild, rtdb_lineage::Birth::Fork { at: 12, as_of: Some(140) }, None, rtdb_lineage::BornOn::default()).await.unwrap();
        let family = BTreeSet::from([issuer]);
        let member = database_id;
        for (recorded, fork_below, grandchild_below) in [
            (vec![], u64::MAX, u64::MAX),
            (vec![(fork, 11)], 11, u64::MAX),
            // Reflected below the grandchild's fork, the erase stands at the same version on both, whoever recorded it.
            (vec![(grandchild, 11)], 11, 11),
            (vec![(fork, 14), (grandchild, 13)], 14, 13),
        ] {
            let parents = SourceCuts::read_parents(&store, grandchild, &[]).await.unwrap();
            let sources = SourceCuts::from_parents(issuer, parents).unwrap().ordered_by(9, &family, &recorded).unwrap();
            let below = |line| sources.bind(member(line)).unwrap().below;
            assert_eq!(below(issuer), 9);
            assert_eq!(below(fork), fork_below);
            assert_eq!(below(grandchild), grandchild_below);
            assert_eq!(below(ancestor), 5, "an ancestor's later receipts are no history of the subtree");
        }
    }

    const ISSUER: Uuid = Uuid::from_u128(5);


    /// No ledger entry names a row of such a table, so its files are searched. The rows of a typed table are named.
    #[test]
    fn a_file_of_a_table_outside_the_unit_index_is_searched_by_unit() {
        let attached = KeyId::of(b"attached");
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        for (schema, searched) in [("public", true), ("app", false)] {
            let table = TableRef::new(schema, "docs");
            let mut units = rtdb_catalog::SegmentUnits::for_table(&table);
            units.observe_unit(attached, &memory).unwrap();
            let file = publication::File { unit_filter: Some(units.finish().unwrap().filter), ..Default::default() };
            assert_eq!(may_hold_attachment_versions(&table, &file, &[attached.0]).unwrap(), searched, "{schema}");
            assert_eq!(may_hold_attachment_versions(&table, &publication::File::default(), &[attached.0]).unwrap(), searched, "{schema}");
            assert!(!may_hold_attachment_versions(&table, &file, &[KeyId::of(b"absent").0]).unwrap(), "{schema}");
        }
    }

    #[test]
    fn a_receipt_file_attached_to_a_closed_unit_is_searched_and_its_versions_become_tombstones() {
        use rtdb_fold_core::erasure::{EraseMark, Slot};

        let receipts = rtdb_fold_core::temporal::time_map::receipts_table();
        let attached = KeyId::of(b"attached");
        let absent = KeyId::of(b"absent");
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let mut units = rtdb_catalog::SegmentUnits::for_table(&receipts);
        units.observe_unit(attached, &memory).unwrap();
        let file = publication::File { unit_filter: Some(units.finish().unwrap().filter), ..Default::default() };
        assert!(may_hold_attachment_versions(&receipts, &file, &[attached.0]).unwrap());
        assert!(!may_hold_attachment_versions(&receipts, &file, &[absent.0]).unwrap());
        assert!(may_hold_attachment_versions(&receipts, &publication::File::default(), &[attached.0]).unwrap(), "no evidence may hold");
        assert!(!may_hold_attachment_versions(&receipts, &file, &[]).unwrap());

        let (row, unnamed) = (Iid([8; 16]), Iid([9; 16]));
        let rows = TableRef::new("public", "rows");
        let erase = ErasedSubjects {
            t_e: Timestamp(10), version: 3, tables: BTreeMap::from([(rows.clone(), BTreeMap::from([(row, 2)]))]), versions: BTreeMap::new(),
        };
        let dependencies = ReceiptDependencies::of(&erase);
        let naming = |digest| {
            let mut entries = rtdb_catalog::SegmentUnits::for_table(&receipts);
            entries.observe_unit(KeyId(digest), &memory).unwrap();
            publication::File { unit_filter: Some(entries.finish().unwrap().filter), ..Default::default() }
        };
        assert!(!dependencies.may_hold(&receipts, &file, &[]).unwrap());
        assert!(dependencies.may_hold(&receipts, &naming(dependency::subject_digest(&rows, row)), &[]).unwrap());
        for closed in [dependency::aggregate_digest(&rows), dependency::any_digest(), dependency::withheld_digest()] {
            assert!(dependencies.may_hold(&receipts, &naming(closed), &[]).unwrap());
        }
        let other = TableRef::new("public", "other");
        assert!(!dependencies.may_hold(&receipts, &naming(dependency::aggregate_digest(&other)), &[]).unwrap(), "no row of it was erased");
        assert!(!dependencies.may_hold(&receipts, &naming(dependency::subject_digest(&rows, unnamed)), &[]).unwrap());
        assert!(!dependencies.may_hold(&rows, &naming(dependency::any_digest()), &[]).unwrap(), "only receipts name dependencies");
        let recorded = |version| EraseMark { time: Timestamp(10), version, ordinal: 0 };
        let issuer = SourceCut::same_line_fixture(3);
        assert!(issuer.precedes_erase(&recorded(2)));
        assert!(!issuer.precedes_erase(&recorded(3)), "the erase's own receipt stays");
        assert!(!issuer.precedes_erase(&recorded(4)));

        let exact = ErasedSubjects {
            t_e: Timestamp(10), version: 3, tables: BTreeMap::new(),
            versions: BTreeMap::from([(rows.clone(), BTreeMap::from([
                (row, BTreeSet::from([recorded(3)])),
                (unnamed, BTreeSet::from([recorded(2)])),
            ]))]),
        };
        let exact = ReceiptDependencies::of(&exact);
        let line = |through| exact.on(SourceCut { line: SpaceId([1; 32]), through, below: u64::MAX });
        assert!(line(2).contains(&dependency::aggregate_digest(&rows)));
        assert!(!line(2).contains(&dependency::subject_digest(&rows, row)));
        assert!(line(2).contains(&dependency::subject_digest(&rows, unnamed)));
        assert!(line(3).contains(&dependency::subject_digest(&rows, row)));
        assert_eq!(line(1), [dependency::any_digest()], "a line that shares no erased version lost no row of the table");

        let iid = Iid([5; 16]);
        let version = EraseMark { time: Timestamp(12), version: 6, ordinal: 0 };
        let subjects = ErasedSubjects { t_e: Timestamp(10), version: 3, tables: BTreeMap::new(), versions: BTreeMap::new() };
        let selected = held_subjects(&subjects, &receipts, &BTreeMap::from([(iid, BTreeSet::from([version]))]));
        assert_eq!(selected.slot(&receipts, iid, version.time, version.version, version.ordinal), Some(Slot::Tombstone),
            "the receipt keeps its slot, so its key stays occupied once its body bytes are rewritten");
    }

    #[test]
    fn receipt_files_borrow_one_prefix_per_line_with_the_earliest_source_of_each_digest() {
        let all = TableRef::new("public", "whole");
        let exact = TableRef::new("public", "exact");
        let empty = TableRef::new("public", "empty");
        let [one, two, last] = [1, 2, 3].map(|n| Iid([n; 16]));
        let mark = |time, version| EraseMark { time: Timestamp(time), version, ordinal: 0 };
        let subjects = ErasedSubjects {
            t_e: Timestamp(100), version: 10,
            tables: BTreeMap::from([(all.clone(), BTreeMap::from([(one, 7)])), (empty.clone(), BTreeMap::new())]),
            versions: BTreeMap::from([
                (all.clone(), BTreeMap::from([(one, BTreeSet::from([mark(40, 4)]))])),
                (empty, BTreeMap::from([(one, BTreeSet::new())])),
                (exact.clone(), BTreeMap::from([
                    (one, BTreeSet::from([mark(10, 9), mark(20, 5)])),
                    (two, BTreeSet::from([mark(30, 2)])),
                    (last, BTreeSet::from([mark(40, u64::MAX)])),
                ])),
            ]),
        };
        let dependencies = ReceiptDependencies::of(&subjects);
        let entries = [
            (0, dependency::any_digest()), (0, dependency::aggregate_digest(&all)), (0, dependency::subject_digest(&all, one)),
            (2, dependency::subject_digest(&exact, two)), (2, dependency::aggregate_digest(&exact)),
            (5, dependency::subject_digest(&exact, one)), (u64::MAX, dependency::subject_digest(&exact, last)),
        ];
        for through in [0, 1, 2, 4, 5, 9, u64::MAX - 1, u64::MAX] {
            let prefix = dependencies.on(SourceCut { through, ..SourceCut::same_line_fixture(10) });
            let expected: BTreeSet<_> = entries.iter().filter(|(at, _)| *at <= through).map(|(_, digest)| *digest).collect();
            assert_eq!(prefix.as_ptr(), dependencies.digests.as_ptr());
            assert_eq!(prefix.len(), expected.len());
            assert_eq!(prefix.iter().copied().collect::<BTreeSet<_>>(), expected);
        }
        assert_eq!(dependencies.digests.last(), Some(&dependency::withheld_digest()));
        assert_eq!(dependencies.digests.len(), entries.len() + 1);
    }

    #[test]
    fn purge_does_not_transfer_an_exact_match_to_another_file_view() {
        use rtdb_fold_core::erasure::{EraseMark, Slot};

        let table = TableRef::new("app", "records");
        let iid = Iid([4; 16]);
        let version = EraseMark { time: Timestamp(11), version: 4, ordinal: 1 };
        let subjects = ErasedSubjects { t_e: Timestamp(10), version: 3, tables: BTreeMap::new(), versions: BTreeMap::new() };
        let found = BTreeMap::from([(iid, BTreeSet::from([version]))]);
        let selected = held_subjects(&subjects, &table, &found);
        assert_eq!(selected.slot(&table, iid, version.time, version.version, version.ordinal), Some(Slot::Tombstone));
        assert_eq!(subjects.slot(&table, iid, version.time, version.version, version.ordinal), None);
        let units = [KeyId::of(b"closed").0];
        let old = rtdb_catalog::SegmentUnits::default().finish().unwrap();
        let file = publication::File { unit_filter: Some(old.filter), ..Default::default() };
        assert!(!may_hold_attachment_versions(&table, &file, &units).unwrap());
        assert!(!may_hold_attachment_versions(&TableRef::new("app", "rows"), &file, &units).unwrap());
    }

    #[test]
    fn retired_router_sections_cover_the_union_once_and_ignore_other_tables() {
        let [whole, both, exact, other] = [1, 2, 3, 4].map(|n| Iid([n; 16]));
        let subjects = ErasedSubjects {
            t_e: Timestamp(10), version: 5,
            tables: BTreeMap::from([
                (router_models_table(), BTreeMap::from([(whole, 0), (both, 1)])),
                (TableRef::new("app", "models"), BTreeMap::from([(other, 2)])),
            ]),
            versions: BTreeMap::from([(router_models_table(), BTreeMap::from([
                (both, BTreeSet::from([EraseMark { time: Timestamp(4), version: 2, ordinal: 1 }])),
                (exact, BTreeSet::new()),
            ]))]),
        };
        let routed = retired_router_sections(&subjects);
        assert_eq!(routed, BTreeSet::from([whole, both, exact].map(router_section_identity)));
        let section = |iid| publication::IndexSection { identity: Some(router_section_identity(iid).to_vec()), ..Default::default() };
        let mut file = publication::File {
            sections: vec![publication::IndexSection { identity: Some(vec![1; 31]), ..Default::default() }, section(other)],
            ..Default::default()
        };
        assert!(!routes_retired(&file, &routed));
        file.sections.push(section(exact));
        assert!(routes_retired(&file, &routed));
        assert!(!routes_retired(&file, &BTreeSet::new()));
    }

    #[test]
    fn a_model_erasure_names_all_its_routed_sections_even_when_their_table_rows_survive() {
        use rtdb_fold_core::erasure::EraseMark;
        use std::collections::BTreeMap;

        let starting = rtdb_value::timestamp::Timestamp(1);
        let model = Iid([4; 16]);
        let subjects = ErasedSubjects {
            t_e: rtdb_value::timestamp::Timestamp(2),
            version: 2,
            tables: BTreeMap::new(),
            versions: BTreeMap::from([(router_models_table(), BTreeMap::from([(
                model, BTreeSet::from([EraseMark { time: starting, version: 0, ordinal: 0 }]),
            )]))]),
        };
        let vectors = TableRef::new("app", "vectors");
        let descriptor = |identity: [u8; 32]| publication::IndexSection { identity: Some(identity.to_vec()), ..Default::default() };
        let routed = retired_router_sections(&subjects);
        assert!(subjects.reach(&vectors).is_none());
        assert!(retired_router_section(&descriptor(router_section_identity(model)), &routed));
        assert!(!retired_router_section(&descriptor(router_section_identity(Iid([5; 16]))), &routed));
        assert!(!retired_router_section(&descriptor([0; 32]), &routed));
    }

    fn object_name(seq: u64) -> ObjectName {
        ObjectName {
            space: rtdb_storage_encoding::object::ObjectSpace::producer(Uuid::from_u128(0x00000000_0000_4000_8000_000000000001)),
            seq,
        }
    }

    fn object(seq: u64) -> publication::PhysicalObject {
        publication::PhysicalObject { name: Some(object_name(seq).into()), ..Default::default() }
    }

    fn key(seq: u64) -> ObjectKey {
        ObjectKey::new(published_object_key(object_name(seq)).unwrap()).unwrap()
    }

    /// A derived file of object `seq`, recorded as `record`, planned when the issuer's ledger's newest entry was `newest`.
    fn derived(seq: u64, record: ArtefactRecord, newest: Option<u64>) -> publication::DerivedFile {
        let planned = publication::PlannedMark { ledgers: vec![publication::PlannedLedger { issuer: Some(ISSUER.as_bytes().to_vec()), newest }] };
        publication::DerivedFile { object: Some(object(seq)), metadata: Some(record), planned: Some(planned) }
    }

    fn history() -> ArtefactRecord {
        ArtefactRecord { kind: Some(rtdb_catalog::derived::entity_history::DESCRIPTOR.id.to_string()), scope: Some(rtdb_format::trie::proto::ArtefactScope::Trie as i32), ..Default::default() }
    }

    fn backfill(seq: u64, newest: Option<u64>) -> publication::IndexBackfill {
        publication::IndexBackfill {
            identity: Some(vec![5; 32]), generation: Some(seq),
            outcome: Some(publication::index_backfill::Outcome::Runs(publication::IndexRuns { objects: vec![object(seq)] })),
            planned: Some(publication::PlannedMark {
                ledgers: vec![publication::PlannedLedger { issuer: Some(ISSUER.as_bytes().to_vec()), newest }],
            }),
        }
    }

    /// The level-0 file through position 4 carrying `artefacts`, whose summary bounds its iids to `first..=last`.
    fn file(first: u8, last: u8, artefacts: Vec<publication::DerivedFile>) -> publication::File {
        publication::File {
            trie_key: Some(rtdb_format_keys::table_keys::TrieKey::l0(Version(4)).unwrap().to_string()),
            summary: Some(publication::Summary {
                metadata: Some(TrieMetadata {
                    temporal_metadata: Some(TemporalMetadata { min_system_from: Some(50), ..Default::default() }),
                    ..Default::default()
                }),
                ..Default::default()
            }.with_iid_prefixes(Some(rtdb_format::IidPrefixRange::covering(Iid([first; 16]), Iid([last; 16]))))),
            artefacts,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn every_derived_file_the_footprint_reaches_that_was_planned_before_the_erase_is_held_whatever_its_kind() {
        let table = TableRef::new("public", "docs");
        let subjects = ErasedSubjects { t_e: Timestamp(100), version: 0, tables: [(table.clone(), [(Iid([7; 16]), 0)].into())].into(), versions: Default::default() };
        let erased = Erased { issuer: ISSUER, position: 6, subjects: &subjects, closed_units: &[], rows_owed: false, leaves_postings: false };

        let reached = publication::File {
            index_backfills: vec![backfill(2, None), backfill(4, Some(9))],
            unit_set: Some(object(8)), unit_count: Some(1),
            ..file(7, 7, vec![derived(1, history(), Some(5)), derived(3, history(), Some(6))])
        };
        assert_eq!(erased.held_artefacts(&table, &reached).await.unwrap(), BTreeSet::from([key(1), key(2), key(8)]));

        let unplanned = file(7, 7, vec![publication::DerivedFile { planned: None, ..derived(5, history(), Some(9)) }]);
        assert_eq!(erased.held_artefacts(&table, &unplanned).await.unwrap(), BTreeSet::from([key(5)]), "a derived file with no mark is held");

        let later = publication::File {
            index_backfills: vec![backfill(12, None), backfill(14, Some(6))],
            ..file(7, 7, Vec::new())
        };
        let later = publication::File {
            summary: later.summary.map(|mut summary| {
                let temporal = summary.metadata.get_or_insert_default().temporal_metadata.get_or_insert_default();
                temporal.min_system_from = Some(101);
                summary
            }),
            ..later
        };
        assert_eq!(erased.held_artefacts(&table, &later).await.unwrap(), BTreeSet::from([key(12)]),
            "a section planned before the erase can retract an erased version on a file of later rows");

        let elsewhere = publication::File {
            index_backfills: vec![backfill(7, None)],
            ..file(8, 9, vec![derived(6, history(), None)])
        };
        assert!(erased.held_artefacts(&table, &elsewhere).await.unwrap().is_empty(),
            "on a file that cannot hold the subject, per-owner derived artefacts are untouched");
    }

    #[test]
    fn hidden_builds_keep_stored_order_and_require_seals_only_for_missing_pre_erase_names() {
        let subjects = ErasedSubjects { t_e: Timestamp(10), version: 6, tables: BTreeMap::new(), versions: BTreeMap::new() };
        let erased = Erased { issuer: ISSUER, position: 6, subjects: &subjects, closed_units: &[], rows_owed: false, leaves_postings: false };
        let sealed = |seq| {
            let mut build = derived(seq, history(), Some(5));
            build.object.as_mut().unwrap().sealed = Some(publication::SealedUnder {
                lineage: Some(vec![2; 16]), keyring: Some(vec![3; 16]), object: Some(0), pages: Some(1), overlay: None,
            });
            build
        };
        let mut partial = derived(3, history(), None);
        partial.object.as_mut().unwrap().name.as_mut().unwrap().sequence = None;
        let mut other = derived(7, history(), None);
        other.object.as_mut().unwrap().name.as_mut().unwrap().database_id = Some(vec![0; 32]);
        let visible = derived(9, history(), Some(4));
        let followed = file(0, 9, vec![visible.clone(), partial.clone(), other, visible.clone(), derived(1, history(), None)]);
        let mut stored = file(0, 9, vec![sealed(7), visible, sealed(2), partial, sealed(7), derived(4, history(), Some(6))]);
        let hidden = erased.hidden_in_file(&stored, &followed).unwrap();
        assert_eq!(hidden.into_iter().map(|(key, _)| key).collect::<Vec<_>>(), vec![key(7), key(2), key(7)]);
        stored.artefacts.push(derived(0, history(), None));
        assert!(erased.hidden_in_file(&stored, &followed).is_err());
    }
}

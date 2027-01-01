//! What a pass proves of the roots each database has published and will publish, and how that judges a database that
//! joined the erase's scope while the pass ran.
//!
//! A family can fork at any rate, so a pass cannot wait for a scope that holds still. It proves each walked database
//! once, for all its later roots. A fork born on a proven root needs no walk, and its own later roots are proven with it.
//! A fork the proof does not reach makes the next pass walk it. Forks are judged when a pass starts and when it closes, so
//! the parent of such a fork was itself one a pass earlier: each further repeat needs a chain of forks one longer
//! (Lean `RTDB.Erase.ForkScope.repeats_need_a_deeper_fork`).
//!
//! A walk proves the later roots by their masks, so it stops at a root that was published over files of older masks. The
//! writer records such a root ([`ErasureStorage::owe_root`]), and the next pass walks the database again.
//!
//! A failed audit shows that some later root did hold a covered row, and a pass that stopped between its writes and its
//! audit can have left one. A walk from before either proves nothing. The next pass audits and walks every member again.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_catalog::page_names::root_ref;
use rtdb_fold_persisted::{catalog::BoundedCatalog, durable_roots::{self, ColdRoot}, history::StagingPageReader};
use rtdb_erase_ledger::{erase_ledger, settled::Joined};
use rtdb_lineage::{Inherits, NamedRoot};
use rtdb_unit_store::lineage;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_storage_encoding::{coord::Lsn, key_id::KeyId};
use rtdb_value::{error::Result, timestamp::Timestamp};
use uuid::Uuid;

use super::{
    audit::AuditedRoots, images,
    joins::{Collected, Inspection, ListedRoot, OpenedRoot, OwedRoot, collect, inspect_image, needs_listing, proves_birth},
    plan::{ErasePlan, Erased, Member},
};
use crate::{ErasureStorage, passes::{collection::current_roots_unbounded, collector::Collector}, progress::{EraseEvidence, EraseProgress, EraseProgressRecords, Walk}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod walk_step;

type Roots = BTreeSet<(u64, [u8; 32])>;

impl From<Collected> for Walk {
    fn from(walk: Collected) -> Self {
        let (newest, held) = walk.into_roots();
        Self { newest, held: held.into_iter().collect(), ..Self::default() }
    }
}

/// The rows that `child` was born with, as its register says once the birth is admitted. The register takes one birth and never
/// another, and it outlives the birth object and the parent.
async fn source(store: &UnitStore, child: Uuid) -> Result<Inherits> {
    Ok(lineage::lineage(store, child).await?.born_of.map_or(Inherits::Unstated, |parent| parent.born_on.source))
}

/// The settled roots that `database` stores, by position and digest. A root whose object does not open is not settled, so it
/// proves nothing for the erase.
async fn settled_roots(store: &UnitStore, database: Uuid) -> Result<Roots> {
    let stored = durable_roots::root_objects(store, database).await?;
    Ok(stored.into_iter().filter_map(|(_, root)| settled_root(root.ok()?)).collect())
}

/// The position and digest of `root` if it is a settled one.
fn settled_root(root: ColdRoot) -> Option<(u64, [u8; 32])> {
    let ColdRoot::Root(root) = root else { return None };
    walk_step::is_settled(root.owed.len()).then_some((root.root_publish.through.0, root.root_publish.root))
}

/// Whether a database born with these rows holds and will publish none that the erase covers.
fn proven(
    source: Inherits, joined_clean: &BTreeSet<Uuid>, walks: &BTreeMap<Uuid, BTreeSet<Walk>>, owed: &BTreeMap<Uuid, Roots>,
) -> bool {
    use walk_step::BirthEvidence;
    walk_step::joins_clean(match source {
        Inherits::Unstated => BirthEvidence::Unknown,
        Inherits::Nothing => BirthEvidence::Empty,
        Inherits::Root(root) => root_evidence(root, joined_clean, walks, owed),
    })
}

fn root_evidence(
    root: NamedRoot, joined_clean: &BTreeSet<Uuid>, walks: &BTreeMap<Uuid, BTreeSet<Walk>>, owed: &BTreeMap<Uuid, Roots>,
) -> walk_step::BirthEvidence {
    if joined_clean.contains(&root.owner) {
        walk_step::BirthEvidence::Descendant {
            at: root.at,
            first_owed: owed.get(&root.owner).and_then(|roots| roots.first()).map(|(at, _)| *at),
        }
    } else {
        walk_step::BirthEvidence::Audited(clean(root, walks, owed))
    }
}

/// Whether one of the walks of the owner proves `root`. `owed` holds the owed roots of each database.
fn clean(root: NamedRoot, walks: &BTreeMap<Uuid, BTreeSet<Walk>>, owed: &BTreeMap<Uuid, Roots>) -> bool {
    walks.get(&root.owner).into_iter().flatten().any(|walk| {
        let held = walk.held.contains(&(root.at, root.digest));
        let owed: Vec<_> = owed.get(&root.owner).into_iter().flatten()
            .map(|root| OwedRoot { at: root.0, known: walk.knew.contains(root) }).collect();
        proves_birth(&owed, walk.newest, held, root.at)
    })
}

/// Databases of a scope no pass has walked, judged by the roots they were born on.
#[derive(Debug, Default, PartialEq, Eq)]
pub(in crate::passes) struct Joins {
    /// Born on a root the pass proved, so nothing they hold or will publish is covered.
    pub(in crate::passes) clean: BTreeSet<Uuid>,
    /// Those a pass has to walk.
    pub(in crate::passes) unproven: BTreeSet<Uuid>,
    /// What each walk that proved one of `clean` came after.
    answers: BTreeSet<[u8; 16]>,
}

impl Joins {
    /// Reads the scope again and judges every database that joined it. One that left it settled its disposal.
    /// The records are read after the scope: a birth names a published root, and an owed root is recorded before it is
    /// published. The caller has published the records of its own walks.
    pub(in crate::passes) async fn since(storage: &ErasureStorage, issuer: Uuid, position: u64, scope: &[Uuid]) -> Result<Self> {
        let read: BTreeSet<Uuid> = scope.iter().copied().collect();
        let now = ErasePlan::over(storage).scope(issuer).await?;
        let joined: Vec<Uuid> = now.into_iter().filter(|database| !read.contains(database)).collect();
        if joined.is_empty() { return Ok(Self::default()); }
        let store = storage.store().as_ref();
        let evidence = EraseProgressRecords::new(store, storage.domain_name()).evidence(issuer, position).await?;
        Self::of(store, joined.into_iter(), &evidence).await
    }

    /// Judges the databases of `scope` that no pass has proved anything of. `evidence` was read after `scope`.
    pub(in crate::passes) async fn unwalked(store: &UnitStore, scope: &[Uuid], evidence: &EraseEvidence) -> Result<Self> {
        let walks = &evidence.walks;
        // Before the first walk nothing is proven, so no birth needs reading.
        if walks.is_empty() { return Ok(Self::default()); }
        let unwalked = scope.iter().copied().filter(|database| !walks.contains_key(database));
        Self::of(store, unwalked, evidence).await
    }

    /// What the review of a settled erase asks of them. One that ended meanwhile is judged by the next review.
    pub(in crate::passes) fn answers_for(&self) -> Vec<Joined> {
        let of = |databases: &BTreeSet<Uuid>, proven| databases.iter().map(move |_| Joined { ended: false, proven }).collect::<Vec<_>>();
        [of(&self.clean, true), of(&self.unproven, false)].concat()
    }

    async fn of(store: &UnitStore, databases: impl Iterator<Item = Uuid>, evidence: &EraseEvidence) -> Result<Self> {
        let mut joined = BTreeMap::new();
        for database in databases {
            joined.insert(database, source(store, database).await?);
        }
        Ok(Self { answers: evidence.to_answer(), ..Self::judge(joined, &evidence.walks, &evidence.owed_roots) })
    }

    /// A database born clean proves its own roots up to one it owes, so its forks are judged after it.
    fn judge(
        mut joined: BTreeMap<Uuid, Inherits>, walks: &BTreeMap<Uuid, BTreeSet<Walk>>, owed: &BTreeMap<Uuid, Roots>,
    ) -> Self {
        let mut clean = BTreeSet::new();
        loop {
            let proven: Vec<Uuid> = joined.iter()
                .filter(|(_, source)| proven(**source, &clean, walks, owed))
                .map(|(database, _)| *database).collect();
            if proven.is_empty() { break; }
            for database in proven {
                joined.remove(&database);
                clean.insert(database);
            }
        }
        Self { clean, unproven: joined.into_keys().collect(), answers: BTreeSet::new() }
    }
}

impl ErasureStorage {
    /// Records that the root `root` of `database` can name files written under masks that lack the erases of `issuer` past
    /// `masked`. The writer calls it for a root whose jobs it could only arm, before it publishes the root. On an error
    /// the root must stay unpublished: no pass, receipt or birth would know of the debt.
    ///
    /// The fact comes first and the count at the receipt's register second
    /// ([`PurgeArchive::owe`](rtdb_erase_ledger::purge_archive::PurgeArchive::owe)). So a disposal that gives the last word on
    /// an erase of an ended issuer reads the fact, or its word does not land. After the last word the register tells the debt
    /// beside it, and the root may be published.
    ///
    /// An erase with a published receipt is left out, since no pass runs for it any more. Its receipt found every upload of
    /// `database` that can lack its mask settled, so no later root names one.
    pub async fn owe_root(&self, issuer: Uuid, database: Uuid, root: (u64, [u8; 32]), masked: Option<u64>) -> Result<()> {
        let mut facts = Vec::new();
        for position in erase_ledger::listed(self.store().as_ref(), self.domain_name(), issuer).await? {
            if walk_step::is_masked(masked, position) { continue; }
            if let Some((erase, (at, digest))) = self.root_debt(issuer, position, root).await? {
                facts.push((erase, EraseProgress::RootOwed { db: *database.as_bytes(), at, root: digest }));
            }
        }
        self.record_progress(issuer, &facts).await?;
        self.archive_debts(issuer, database, &facts).await
    }

    async fn root_debt(
        &self, issuer: Uuid, position: u64, root: (u64, [u8; 32]),
    ) -> Result<Option<(u64, (u64, [u8; 32]))>> {
        let receipt = match self.purge_archive() {
            Some(archive) => archive.read(issuer, position).await,
            None => Ok(None),
        };
        walk_step::debt(position, root, receipt)
    }

    async fn archive_debts(&self, issuer: Uuid, database: Uuid, facts: &[(u64, EraseProgress)]) -> Result<()> {
        if let Some(archive) = self.purge_archive() {
            let at = Timestamp(self.options().wall.now().as_micros());
            for (position, _) in facts { archive.owe(issuer, *position, database, at).await?; }
        }
        Ok(())
    }
}

impl Collector {
    /// Records the pending and owed roots of each database in `reached` that the pass's audit judged. `evidence` was read
    /// before the pass, and says which roots are owed. A root that the audit did not open stays unjudged, whatever the plan
    /// of the pass read: a takeover can drop it from the register and the next writer can register it again. `at_micros` is a
    /// witnessed upper bound read after the audit.
    pub(super) async fn record_judged(
        &self, progress: &EraseProgressRecords<'_>, erased: &Erased<'_>, audited: &AuditedRoots, reached: &BTreeSet<Uuid>,
        evidence: &EraseEvidence, at_micros: i64,
    ) -> Result<()> {
        for &database in reached {
            let mut roots = audited.judged(database, &evidence.owed_of(database));
            roots.extend(audited.judged_pending(database));
            if super::joins::all_judged(&evidence.judged(database, &roots)) { continue; }
            progress.write(erased.issuer, erased.position, &EraseProgress::RootsJudged { db: *database.as_bytes(), roots, at_micros }).await?;
        }
        Ok(())
    }

    /// What the audit of `pass` answers. Another pass that wrote or failed since this one began is not among it.
    async fn answered(&self, erased: &Erased<'_>, pass: [u8; 16], evidence: &EraseEvidence) -> Result<BTreeSet<[u8; 16]>> {
        let mut answers = evidence.to_answer();
        let now = EraseProgressRecords::new(self.storage.store().as_ref(), self.storage.domain_name())
            .evidence(erased.issuer, erased.position).await?;
        if now.wrote(pass) { answers.insert(pass); }
        Ok(answers)
    }

    /// Proves and records the roots of each database in `reached` that `walks` does not hold yet, or that owes a root no
    /// walk of it knew. Call it once the walk's audit passed: a root listed now was retained through the walk or is newer
    /// than the one the walk opened. `evidence` was read before the walk. The walk knew an owed root only if its audit judged it.
    ///
    /// The audit answers the writes of `pass` as well. So the walks of the databases that it did not reach still stand, and
    /// are recorded again under what it answers.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn record_walks(
        &self, progress: &EraseProgressRecords<'_>, erased: &Erased<'_>, pass: [u8; 16], members: &[Member], audited: &AuditedRoots,
        reached: &BTreeSet<Uuid>, evidence: &EraseEvidence, walks: &mut BTreeMap<Uuid, BTreeSet<Walk>>,
    ) -> Result<()> {
        let answers = self.answered(erased, pass, evidence).await?;
        for member in members.iter().filter(|member| reached.contains(&member.database)) {
            let knew = audited.judged(member.database, &evidence.owed_of(member.database));
            if Self::already_audited(walks.get(&member.database), &knew, &answers) { continue; }
            self.add_walk(progress, erased, member, knew, &answers, walks).await?;
        }
        self.repeat_walks(progress, erased, reached, &answers, walks).await
    }

    async fn add_walk(
        &self, progress: &EraseProgressRecords<'_>, erased: &Erased<'_>, member: &Member, knew: Roots,
        answers: &BTreeSet<[u8; 16]>, walks: &mut BTreeMap<Uuid, BTreeSet<Walk>>,
    ) -> Result<()> {
        let Some(walk) = self.walk(erased, member).await? else { return Ok(()) };
        let walk = Walk { knew, answers: answers.clone(), ..walk };
        self.record_walk(progress, erased, member.database, &walk).await?;
        walks.entry(member.database).or_default().insert(walk);
        Ok(())
    }

    fn already_audited(earlier: Option<&BTreeSet<Walk>>, knew: &Roots, answers: &BTreeSet<[u8; 16]>) -> bool {
        earlier.is_some_and(|earlier| earlier.iter().any(|walk| {
            walk_step::covers_audit(knew.is_subset(&walk.knew), answers.is_subset(&walk.answers))
        }))
    }

    /// Records the walks of the databases that the pass did not reach again, under what its audit answers.
    async fn repeat_walks(
        &self, progress: &EraseProgressRecords<'_>, erased: &Erased<'_>, reached: &BTreeSet<Uuid>, answers: &BTreeSet<[u8; 16]>,
        walks: &mut BTreeMap<Uuid, BTreeSet<Walk>>,
    ) -> Result<()> {
        for (&database, walks) in walks.iter_mut() {
            let reached = reached.contains(&database);
            let earlier: Vec<Walk> = walks.iter()
                .filter(|walk| walk_step::stands_again(reached, answers.is_subset(&walk.answers))).cloned().collect();
            for walk in earlier {
                let walk = Walk { answers: answers.clone(), ..walk };
                self.record_walk(progress, erased, database, &walk).await?;
                walks.insert(walk);
            }
        }
        Ok(())
    }

    /// Records each database of `joins` that was born clean as proven, for this pass and every later one.
    pub(super) async fn record_joins(
        &self, progress: &EraseProgressRecords<'_>, erased: &Erased<'_>, joins: &Joins, walks: &mut BTreeMap<Uuid, BTreeSet<Walk>>,
    ) -> Result<()> {
        for &database in &joins.clean {
            let walk = Walk { answers: joins.answers.clone(), ..Walk::default() };
            self.record_walk(progress, erased, database, &walk).await?;
            walks.entry(database).or_default().insert(walk);
        }
        Ok(())
    }

    async fn record_walk(
        &self, progress: &EraseProgressRecords<'_>, erased: &Erased<'_>, database: Uuid, walk: &Walk,
    ) -> Result<()> {
        progress.write(erased.issuer, erased.position, &EraseProgress::Walked {
            db: *database.as_bytes(), newest: walk.newest, held: walk.held.clone(), knew: walk.knew.clone(), answers: walk.answers.clone(),
        }).await
    }

    /// What the walk of `member` proves, or `None` while its history has not resolved the erase: until then it can still
    /// publish a root that holds what the erase covers.
    async fn walk(&self, erased: &Erased<'_>, member: &Member) -> Result<Option<Walk>> {
        let closed: BTreeSet<KeyId> = erased.closed_units.iter().copied().map(KeyId).collect();
        let resolutions = self.resolutions(member.database, erased.issuer, erased.position).await?;
        let opened = OpenedRoot {
            at: member.through.0, digest: member.root_digest(), published: member.published,
            resolved: !member.owing && self.resolves(&member.catalog, &resolutions, &closed).await?,
        };
        if !needs_listing(opened.resolved, opened.published) { return Ok(collect(&opened, &[]).map(Walk::from)); }

        let listed = self.listed_roots(member.database, &opened, &resolutions, &closed).await?;
        Ok(collect(&opened, &listed).map(Walk::from))
    }

    async fn listed_roots(
        &self, database: Uuid, opened: &OpenedRoot, resolutions: &images::Resolutions, closed: &BTreeSet<KeyId>,
    ) -> Result<Vec<ListedRoot>> {
        let store = self.storage.store();
        let settled = settled_roots(store, database).await?;
        let retained = current_roots_unbounded(store, database, self.storage.disposed(database).await?).await?;
        let names = self.storage.object_names(database).await?;
        let cache = crate::storage::page_cache(self.storage.options());
        let mut listed = Vec::new();
        for (owner, at, digest) in retained.cut.live {
            let mut root = ListedRoot { at, digest, own: owner == database, settled: settled.contains(&(at, digest)), resolved: false };
            if walk_step::opens_listed(at, opened.at, digest == opened.digest, root.is_readable(opened.at)) {
                let catalog = BoundedCatalog::install(
                    root_ref(owner, Lsn(at), digest), store.clone(), names.clone(), std::sync::Arc::clone(&cache), self.storage.head_codec(),
                ).await?;
                root.resolved = self.resolves(&catalog, resolutions, closed).await?;
            }
            listed.push(root);
        }
        Ok(listed)
    }

    /// Whether the image `catalog` names has resolved the erase, carries no inline row of its units and stages none.
    async fn resolves(&self, catalog: &BoundedCatalog, resolutions: &images::Resolutions, closed: &BTreeSet<KeyId>) -> Result<bool> {
        let image = self.storage.open_head(catalog)?;
        let resolution = match &image {
            Some(image) => images::resolved(image, resolutions, closed)?,
            None => None,
        };
        match inspect_image(resolution, closed.len()) {
            Inspection::Finished(clean) => Ok(clean),
            Inspection::Staging(check) => {
                let reader = StagingPageReader::new(self.storage.store().as_ref());
                check.finish(catalog.staging_image()?.carries_units(&reader, &self.storage.options().memory, closed).await)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PARENT: Uuid = Uuid::from_u128(1);
    const CHILD: Uuid = Uuid::from_u128(2);
    const GRANDCHILD: Uuid = Uuid::from_u128(3);

    fn born(owner: Uuid, at: u64, digest: u8) -> Inherits { Inherits::Root(NamedRoot { owner, at, digest: [digest; 32] }) }

    fn walked() -> BTreeMap<Uuid, BTreeSet<Walk>> {
        let walk = Walk { newest: Some(9), held: BTreeSet::from([(9, [9; 32]), (4, [4; 32])]), ..Walk::default() };
        BTreeMap::from([(PARENT, BTreeSet::from([walk]))])
    }

    fn judge(joined: BTreeMap<Uuid, Inherits>) -> Joins { Joins::judge(joined, &walked(), &BTreeMap::new()) }

    /// A job was only armed for root 11, whose files were written before the erase. Each root from there on names them.
    #[test]
    fn a_fork_of_a_root_above_an_owed_one_waits_for_a_walk_that_knew_it() {
        let owed = BTreeMap::from([(PARENT, BTreeSet::from([(11, [1; 32])]))]);
        for (at, digest, clean) in [(9, 9, true), (4, 4, true), (10, 2, true), (11, 1, false), (12, 3, false)] {
            let joined = BTreeMap::from([(CHILD, born(PARENT, at, digest))]);
            assert_eq!(Joins::judge(joined, &walked(), &owed).clean.contains(&CHILD), clean, "a fork at {at}");
        }
        let mut walks = walked();
        walks.get_mut(&PARENT).unwrap().insert(Walk {
            newest: Some(12), held: BTreeSet::from([(12, [3; 32])]), knew: owed[&PARENT].clone(), ..Walk::default()
        });
        for (at, digest, clean) in [(12, 3, true), (13, 5, true), (11, 1, false)] {
            let joined = BTreeMap::from([(CHILD, born(PARENT, at, digest))]);
            assert_eq!(Joins::judge(joined, &walks, &owed).clean.contains(&CHILD), clean, "a fork at {at} after the second walk");
        }
        let own = BTreeMap::from([(CHILD, BTreeSet::from([(2, [7; 32])]))]);
        let joined = BTreeMap::from([(CHILD, born(PARENT, 9, 9)), (GRANDCHILD, born(CHILD, 2, 7))]);
        assert_eq!(Joins::judge(joined, &walked(), &own).unproven, BTreeSet::from([GRANDCHILD]), "a clean birth does not prove what its writer owes");
    }

    #[test]
    fn a_descendant_inherits_only_below_its_parents_first_debt() {
        let owed = BTreeMap::from([(CHILD, BTreeSet::from([(8, [4; 32]), (3, [5; 32]), (3, [2; 32])]))]);
        for at in [2, 3, 4, u64::MAX] {
            let joined = BTreeMap::from([(CHILD, Inherits::Nothing), (GRANDCHILD, born(CHILD, at, 9))]);
            let result = Joins::judge(joined, &walked(), &owed);
            assert!(result.clean.contains(&CHILD));
            assert_eq!(result.clean.contains(&GRANDCHILD), at < 3);
            assert_eq!(result.unproven.contains(&GRANDCHILD), at >= 3);
        }
        let cycle = BTreeMap::from([(CHILD, born(GRANDCHILD, 1, 1)), (GRANDCHILD, born(CHILD, 1, 1))]);
        assert_eq!(judge(cycle).unproven, BTreeSet::from([CHILD, GRANDCHILD]));
    }

    #[test]
    fn a_fork_of_a_proven_root_joins_with_every_fork_below_it() {
        for (at, digest) in [(9, 9), (4, 4), (12, 1)] {
            let joined = BTreeMap::from([(CHILD, born(PARENT, at, digest)), (GRANDCHILD, born(CHILD, 1, 7))]);
            assert_eq!(judge(joined), Joins { clean: BTreeSet::from([CHILD, GRANDCHILD]), ..Joins::default() });
        }
    }

    #[test]
    fn a_fork_of_a_root_released_before_the_walk_waits_with_every_fork_below_it() {
        let joined = BTreeMap::from([(CHILD, born(PARENT, 6, 6)), (GRANDCHILD, born(CHILD, 11, 7))]);
        assert_eq!(judge(joined), Joins { unproven: BTreeSet::from([CHILD, GRANDCHILD]), ..Joins::default() });
    }

    /// Unrun. The register alone answers: no birth object is stored, as after the successor's first own root, and the lost
    /// database is gone. The successor and a fork as of a time are judged by the digest of the root that they were born with.
    #[tokio::test]
    async fn a_successor_and_a_capped_fork_are_judged_by_the_root_that_their_registers_name() {
        use rtdb_lineage::{Birth, BornOn};

        let store = rtdb_unit_store::memory::units();
        let on = |owner, at, digest: u8| {
            let root = NamedRoot { owner, at, digest: [digest; 32] };
            BornOn { source: Inherits::Root(root), borrowed: Some(root) }
        };
        lineage::record_loss(&store, PARENT, CHILD, 12, None, on(PARENT, 4, 4)).await.unwrap();
        lineage::record_child(&store, PARENT, GRANDCHILD, Birth::fork(9, Some(7), None), None, on(PARENT, 3, 4)).await.unwrap();
        let joined = BTreeMap::from([
            (CHILD, source(&store, CHILD).await.unwrap()), (GRANDCHILD, source(&store, GRANDCHILD).await.unwrap()),
        ]);
        assert_eq!(judge(joined), Joins { clean: BTreeSet::from([CHILD]), unproven: BTreeSet::from([GRANDCHILD]), ..Joins::default() });
        assert_eq!(source(&store, PARENT).await.unwrap(), Inherits::Unstated);
    }

    #[test]
    fn a_birth_that_states_no_rows_is_never_proven_and_one_that_has_none_always_is() {
        assert_eq!(judge(BTreeMap::from([(CHILD, Inherits::Nothing)])).clean, BTreeSet::from([CHILD]));
        assert_eq!(judge(BTreeMap::from([(CHILD, Inherits::Unstated)])).unproven, BTreeSet::from([CHILD]));
    }
}

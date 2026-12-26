//! Rebuilds fence registers after an operator declares their loss, and freezes the lineage's member census.

#[path = "fence_rebuild_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fence_rebuild_step;

use std::collections::{BTreeMap, BTreeSet};

use logkeeper_contract::Lsn;
use rtdb_cell_records::fences::{
    FenceEnrollment, FenceEnrollments, FenceLineages, after_write, invalid_record, registers_unavailable, rebuild::FenceRebuild,
    census::{CensusMember, CensusState, FenceCensus, FenceRebuildIdentity, MemberStanding},
    set_aside::{LedgerMark, waits},
};
use rtdb_store::register::Pool;
use rtdb_typed::fence::{FenceAuthority, FenceIssuer, FenceNamespace, FenceRegister, LineageStamp};
use rtdb_value::{coord::{DatabaseId, WriterEpoch}, error::{Anomaly, Result}};
use uuid::Uuid;

#[derive(Clone, Debug)]
pub struct FenceHome {
    pub pool: Pool,
    pub database: DatabaseId,
    pub writer_epoch: WriterEpoch,
    pub presence: FenceHomePresence,
}

pub use fence_rebuild_step::FenceHomePresence;

pub struct FenceLedgerListing {
    pub database: DatabaseId,
    pub through: Lsn,
    pub fences: FenceRegister,
}

/// A database whose head is damaged. The rebuild uses it for nothing.
#[derive(Clone, Copy, Debug)]
pub struct SetAside {
    pub database: DatabaseId,
    /// What its annex says of the lineage.
    pub mark: LedgerMark,
}

/// What one reading of every head gave of a lineage's ledgers.
pub struct MarkedLedgers {
    pub listings: Vec<FenceLedgerListing>,
    pub set_aside: Vec<SetAside>,
}

/// The cell's pool-facing recovery port. Holds the loss admission while the namespace is being rebuilt.
#[async_trait::async_trait]
pub trait FenceRebuildPools: Send + Sync {
    /// Enumerates checked hot home heads with presence from each pool's current PoolView. A damaged head is none, and the
    /// operator is told of it.
    async fn homes(&self) -> Result<Vec<FenceHome>>;

    /// Relays an idempotent drain through the database's pool to the writer that owns the named epoch.
    async fn drain(&self, home: &FenceHome, namespace: FenceNamespace, rebuild: Uuid) -> Result<Lsn>;

    /// Conditionally fences the still-observed head of a writer positively reported Absent by the pool.
    async fn fence_absent(&self, home: &FenceHome) -> Result<Lsn>;

    /// Opens only heads whose annex marks this namespace, including the roots of parked ledgers. A damaged head is not opened.
    /// It is answered with what its annex says.
    async fn marked_ledgers(&self, namespace: FenceNamespace, drained: &BTreeMap<DatabaseId, Lsn>) -> Result<MarkedLedgers>;

    /// Projects enrollment from every observed born, unended head, routed or not.
    /// An observed head whose directory cannot be read refuses the census unsettled. Only a damaged head is passed over, and
    /// [`Self::standings`] names it.
    async fn census_enrollments(&self, namespace: FenceNamespace) -> Result<Vec<FenceEnrollment>>;

    /// The standing of every observed head, by database, in the pool that the head names.
    /// A database with no observed head is absent from the answer.
    async fn standings(&self) -> Result<BTreeMap<DatabaseId, MemberStanding>>;

    async fn resume(&self, home: &FenceHome, namespace: FenceNamespace, rebuild: Uuid) -> Result<()>;
}

/// Owns the recovery sequence under the operator's namespace loss admission.
pub struct FenceRebuilder<'a> {
    pub lineages: &'a FenceLineages,
    pub directory: &'a FenceEnrollments,
    pub census: &'a FenceCensus,
    pub pools: &'a dyn FenceRebuildPools,
}

/// What one rebuild settled: the published lineage and its census state.
#[derive(Clone, Debug)]
pub struct FenceRebuildOutcome {
    pub stamp: LineageStamp,
    pub census: CensusState,
}

/// The census members and the directory entries a rebuild restores from them.
struct TakenCensus {
    members: Vec<CensusMember>,
    directory: Vec<FenceEnrollment>,
}

impl FenceRebuilder<'_> {
    /// Binds the rebuild identity, freezes the lineage, drains it, freezes its census at one ordered cut, then
    /// publishes the recovered lineage. A retry under the same identity observes or resumes the same rebuild.
    ///
    /// The ledgers are asked once before anything is marked. A rebuild that they give nothing to end with, or that waits for a
    /// damaged head, is refused there, and its identity stays free. Once the identity is bound, no error says that nothing was applied: the lineage may be
    /// frozen, and the retry goes on.
    pub async fn rebuild_declared_loss(&self, identity: &FenceRebuildIdentity, now_millis: i64) -> Result<FenceRebuildOutcome> {
        let namespace = identity.namespace();
        if !self.lineages.rebuild_began(namespace, identity.rebuild).await? {
            let nothing_drained = BTreeMap::new();
            let known = self.known_ledgers(namespace, &nothing_drained).await?;
            self.lineages.require_known(namespace, recover_lineage(namespace, &nothing_drained, &known)?.as_ref()).await?;
        }
        let bound = self.census.bind(identity).await?;
        self.rebuild_bound(identity, bound, now_millis).await.map_err(after_write)
    }

    async fn rebuild_bound(&self, identity: &FenceRebuildIdentity, bound: CensusState, now_millis: i64) -> Result<FenceRebuildOutcome> {
        let (namespace, rebuild) = (identity.namespace(), identity.rebuild);
        let rebuild_state = self.lineages.begin_rebuild(namespace, rebuild).await?;
        let homes = self.pools.homes().await?;
        let drain = match rebuild_state {
            FenceRebuild::Draining(drain) => drain,
            FenceRebuild::Published(lineage) => {
                self.resume_live(&homes, namespace, rebuild).await?;
                return Ok(FenceRebuildOutcome { stamp: lineage.stamp()?, census: bound });
            }
        };
        let mut drained = BTreeMap::<_, Lsn>::new();
        for home in &homes {
            let through = match home.presence {
                FenceHomePresence::Live => self.pools.drain(home, namespace, rebuild).await?,
                FenceHomePresence::Absent => self.pools.fence_absent(home).await?,
                FenceHomePresence::Unknown => return Err(registers_unavailable()),
            };
            drained.entry(home.database).and_modify(|previous| {
                previous.0 = fence_rebuild_step::drained_through(previous.0, through.0);
            }).or_insert(through);
        }
        let scanned = self.known_ledgers(namespace, &drained).await?;
        let recovered = recover_lineage(namespace, &drained, &scanned)?;
        let taken = self.take_census(namespace).await?;
        let census = self.census.freeze(identity, taken.members, now_millis).await?;
        drain.prepare_directory(self.directory).await?;
        for enrollment in taken.directory {
            drain.enroll(self.directory, enrollment).await?;
        }
        let stamp = drain.publish(recovered.as_ref()).await?;
        self.resume_live(&homes, namespace, rebuild).await?;
        Ok(FenceRebuildOutcome { stamp, census })
    }

    /// The ledgers of the lineage. A damaged head that may be one of them stops this lineage and no other: without what it
    /// recorded, the lineage that is published could be behind it.
    async fn known_ledgers(&self, namespace: FenceNamespace, drained: &BTreeMap<DatabaseId, Lsn>) -> Result<Vec<FenceLedgerListing>> {
        let MarkedLedgers { listings, set_aside } = self.pools.marked_ledgers(namespace, drained).await?;
        if !set_aside.is_empty() {
            let mut enrollments = self.directory.indexed_enrollments(namespace).await?;
            enrollments.extend(self.pools.census_enrollments(namespace).await?);
            let named: BTreeSet<_> = enrollments.into_iter().map(|enrollment| enrollment.ledger).collect();
            if let Some(ledger) = set_aside.iter().find(|member| waits(member.mark, named.contains(&member.database))) {
                return Err(damaged_ledger(ledger.database));
            }
        }
        Ok(listings)
    }

    /// The union of the disposal index, which holds every enrollment attempt made before the drain admission, and
    /// the complete fold projection of every observed head, with each member's standing at this cut. Every damaged head is
    /// listed too, because nobody can ask it whether it is a member.
    async fn take_census(&self, namespace: FenceNamespace) -> Result<TakenCensus> {
        let indexed = self.directory.indexed_enrollments(namespace).await?;
        let projected = self.pools.census_enrollments(namespace).await?;
        let standings = self.pools.standings().await?;
        Ok(census_of(indexed.into_iter().chain(projected), &standings))
    }

    async fn resume_live(&self, homes: &[FenceHome], namespace: FenceNamespace, rebuild: Uuid) -> Result<()> {
        for home in homes {
            if fence_rebuild_step::resume(home.presence).ok_or_else(registers_unavailable)? {
                self.pools.resume(home, namespace, rebuild).await?;
            }
        }
        Ok(())
    }
}

fn damaged_ledger(database: DatabaseId) -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::HEAD_DAMAGED,
        "A database whose head contradicts itself is, or may be, a ledger of this lineage. The lineage waits for it, and other lineages do not")
        .with_context("database", database.hex().into())
}

fn census_of(
    enrollments: impl IntoIterator<Item = FenceEnrollment>, standings: &BTreeMap<DatabaseId, MemberStanding>,
) -> TakenCensus {
    let mut ledgers = BTreeMap::<DatabaseId, BTreeSet<DatabaseId>>::new();
    for enrollment in enrollments {
        ledgers.entry(enrollment.database).or_default().insert(enrollment.ledger);
    }
    let mut directory = Vec::new();
    let mut members = Vec::with_capacity(ledgers.len());
    let mut enrolled = ledgers.into_iter().peekable();
    let mut heads = standings.iter().peekable();
    // DatabaseId orders its bytes lexicographically. Big-endian keys preserve that order.
    while let Some((id, take_ledgers, take_head)) = fence_rebuild_step::advance(
        enrolled.peek().map(|(db, _)| u128::from_be_bytes(db.0)),
        heads.peek().map(|(db, _)| u128::from_be_bytes(db.0)),
    ) {
        let database = DatabaseId(id.to_be_bytes());
        let observed = heads.next_if(|_| take_head).map(|(_, head)| head);
        let damaged = matches!(observed, Some(MemberStanding::Damaged { .. }));
        let Some(standing) = fence_rebuild_step::member_standing(take_ledgers, damaged, observed, &MemberStanding::Unborn)
            else { continue };
        let ledgers = enrolled.next_if(|_| take_ledgers).map_or_else(BTreeSet::new, |(_, set)| set);
        directory.extend(ledgers.iter().map(|ledger| FenceEnrollment { ledger: *ledger, database }));
        members.push(CensusMember::pending(database, standing.clone(), ledgers));
    }
    TakenCensus { members, directory }
}

/// The lineage that the ledgers give, one store epoch above the highest that they recorded. `None` where no ledger recorded
/// it: then nothing was written under it, and a lineage that stands is not lost.
fn recover_lineage(
    namespace: FenceNamespace, drained: &BTreeMap<DatabaseId, Lsn>, ledgers: &[FenceLedgerListing],
) -> Result<Option<LineageStamp>> {
    let mut authority: Option<FenceAuthority> = None;
    for ledger in ledgers {
        if drained.get(&ledger.database).is_some_and(|through| ledger.through < *through) {
            return Err(registers_unavailable());
        }
        if let Some(observed) = ledger.fences.authority(namespace) {
            authority = Some(match authority {
                None => observed.clone(),
                Some(before) => before.join(observed).map_err(|_| invalid_record())?,
            });
        }
    }
    let Some(authority) = authority else { return Ok(None) };
    recovered_stamp(&authority).map(Some)
}

fn recovered_stamp(authority: &FenceAuthority) -> Result<LineageStamp> {
    let stamped = authority.highest_stamp().filter(|stamp| stamp.issuer() == authority.floor())
        .ok_or_else(registers_unavailable)?;
    let issuer = stamped.issuer();
    let store_epoch = issuer.store_epoch.checked_add(1).ok_or_else(invalid_record)?;
    LineageStamp::new(
        FenceIssuer { store_epoch, ..issuer },
        stamped.sealed_ids().clone(),
        stamped.sealed_below(),
    ).ok_or_else(invalid_record)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{collections::BTreeSet, num::NonZeroU64};
    use rtdb_typed::fence::{FenceLineage, FenceWrite};

    #[test]
    fn the_census_is_the_union_of_the_index_and_the_projection_in_database_order() {
        let (ledger, other) = (DatabaseId([1; 16]), DatabaseId([9; 16]));
        let enrollment = |database: u8, ledger| FenceEnrollment { ledger, database: DatabaseId([database; 16]) };
        let routed = MemberStanding::Routed { pool: Pool::new("blue"), writer_epoch: 2 };
        let parked = MemberStanding::Unrouted { pool: Pool::new("blue"), writer_epoch: 1 };
        let ended = MemberStanding::Ended { pool: Pool::new("blue") };
        let damaged = MemberStanding::Damaged { pool: Pool::new("blue") };
        let standings = BTreeMap::from([
            (DatabaseId([3; 16]), routed.clone()), (DatabaseId([4; 16]), parked.clone()), (DatabaseId([5; 16]), ended.clone()),
            (DatabaseId([7; 16]), damaged.clone()), (DatabaseId([8; 16]), routed.clone()),
        ]);
        let index = [enrollment(5, ledger), enrollment(6, ledger), enrollment(3, ledger)];
        let projection = [enrollment(4, ledger), enrollment(3, other), enrollment(3, ledger)];
        let taken = census_of(index.into_iter().chain(projection), &standings);
        let members: Vec<_> = taken.members.iter().map(|member| (member.database, member.standing.clone(), member.ledgers.len())).collect();
        assert_eq!(members, vec![
            (DatabaseId([3; 16]), routed, 2),
            (DatabaseId([4; 16]), parked, 1),
            (DatabaseId([5; 16]), ended, 1),
            (DatabaseId([6; 16]), MemberStanding::Unborn, 1),
            (DatabaseId([7; 16]), damaged, 0),
        ], "an index-only member with no observed head is unborn, every enrolled database is a member once, and a damaged head is named");
        assert_eq!(taken.directory.len(), 5);
    }

    #[test]
    fn fence_rebuild_reads_through_the_drain_and_uses_the_highest_complete_stamp() {
        let ns = FenceNamespace([5; 32]);
        let db = DatabaseId([6; 16]);
        let lineage = FenceLineage::first(db);
        let old = FenceIssuer { store_epoch: 7, generation: NonZeroU64::MIN, lineage };
        let latest = FenceIssuer { generation: NonZeroU64::new(4).unwrap(), ..old };
        let stamp = |issuer| LineageStamp::new(issuer, BTreeSet::new(), lineage).unwrap();
        let write = |issuer| FenceWrite::Stamp { stamp: stamp(issuer), ledger: true };
        let mut floors = FenceRegister::default();
        floors.record_issuer(ns, &write(old)).unwrap();
        floors.record_issuer(ns, &write(latest)).unwrap();
        let drained = BTreeMap::from([(db, Lsn(12))]);
        let mut listings = [FenceLedgerListing { database: db, through: Lsn(11), fences: floors }];
        assert!(recover_lineage(ns, &drained, &listings).is_err());
        assert_eq!(recover_lineage(ns, &drained, &[]).unwrap(), None, "no ledger recorded the lineage");
        listings[0].through = Lsn(12);
        let recovered = recover_lineage(ns, &drained, &listings).unwrap().unwrap();
        assert_eq!(recovered.issuer(), FenceIssuer { store_epoch: 8, ..latest });

        let unstamped = FenceIssuer { generation: NonZeroU64::new(5).unwrap(), ..latest };
        listings[0].fences.record_issuer(ns, &FenceWrite::Confirm { lineage, issued_under: unstamped }).unwrap();
        assert!(recover_lineage(ns, &drained, &listings).is_err());
    }

    /// Answers the ledgers that hold the lineage. A rebuild that asks for its homes has set its mark.
    struct LedgersOnly {
        held: Option<FenceRegister>,
        set_aside: Option<SetAside>,
        /// What the other members name as their ledger.
        enrolled: Option<DatabaseId>,
    }

    impl LedgersOnly {
        fn holding(held: Option<FenceRegister>) -> Self { Self { held, set_aside: None, enrolled: None } }
    }

    #[async_trait::async_trait]
    impl FenceRebuildPools for LedgersOnly {
        async fn homes(&self) -> Result<Vec<FenceHome>> { Err(registers_unavailable()) }

        async fn drain(&self, _: &FenceHome, _: FenceNamespace, _: Uuid) -> Result<Lsn> { Err(registers_unavailable()) }

        async fn fence_absent(&self, _: &FenceHome) -> Result<Lsn> { Err(registers_unavailable()) }

        async fn marked_ledgers(&self, _: FenceNamespace, _: &BTreeMap<DatabaseId, Lsn>) -> Result<MarkedLedgers> {
            let listings = self.held.iter().map(|fences| FenceLedgerListing {
                database: DatabaseId([6; 16]), through: Lsn(12), fences: fences.clone(),
            }).collect();
            Ok(MarkedLedgers { listings, set_aside: self.set_aside.into_iter().collect() })
        }

        async fn census_enrollments(&self, _: FenceNamespace) -> Result<Vec<FenceEnrollment>> {
            Ok(self.enrolled.iter().map(|ledger| FenceEnrollment { ledger: *ledger, database: DatabaseId([5; 16]) }).collect())
        }

        async fn standings(&self) -> Result<BTreeMap<DatabaseId, MemberStanding>> { Err(registers_unavailable()) }

        async fn resume(&self, _: &FenceHome, _: FenceNamespace, _: Uuid) -> Result<()> { Err(registers_unavailable()) }
    }

    /// A wrong name, and a highest issuer that no ledger holds the stamp of, would leave a mark that no repeat ends.
    #[tokio::test]
    async fn a_rebuild_that_could_not_end_is_refused_before_it_marks_anything() {
        use rtdb_store::register::{Cell, RegisterStore};
        use rtdb_typed::fence::{FenceActor, FenceLineageName};
        use rtdb_value::error::OutcomeEffect;

        let store = RegisterStore::in_memory();
        let cell = Cell::new("cell");
        let lineages = FenceLineages::new(store.clone(), cell.clone());
        let directory = FenceEnrollments::new(store.clone(), cell.clone());
        let census = FenceCensus::new(store, cell);
        let identity = |name| FenceRebuildIdentity {
            rebuild: Uuid::from_u128(7), actor: FenceActor::new([4; 32]), lineage: FenceLineageName::new(name).unwrap(),
        };
        let (wrong, right) = (identity("ordres"), identity("orders"));
        let lineage = FenceLineage::first(DatabaseId([6; 16]));
        let issuer = FenceIssuer { store_epoch: 7, generation: NonZeroU64::MIN, lineage };
        let stamp = LineageStamp::new(issuer, BTreeSet::new(), lineage).unwrap();
        let mut stamped = FenceRegister::default();
        stamped.record_issuer(right.namespace(), &FenceWrite::Stamp { stamp, ledger: true }).unwrap();
        let mut unstamped = stamped.clone();
        let later = FenceIssuer { generation: NonZeroU64::new(2).unwrap(), ..issuer };
        unstamped.record_issuer(right.namespace(), &FenceWrite::Confirm { lineage, issued_under: later }).unwrap();

        for (identity, held, code) in [
            (&wrong, None, rtdb_typed::errors::FENCE_REBUILD_UNKNOWN),
            (&right, Some(unstamped), rtdb_typed::errors::FENCE_REGISTERS_UNAVAILABLE),
        ] {
            let pools = LedgersOnly::holding(held);
            let rebuilder = FenceRebuilder { lineages: &lineages, directory: &directory, census: &census, pools: &pools };
            let refused = rebuilder.rebuild_declared_loss(identity, 1).await.unwrap_err();
            assert_eq!((refused.code.clone(), refused.effect()), (code, OutcomeEffect::NotApplied));
            assert!(lineages.open_rebuilds().await.unwrap().is_empty());
            assert!(census.identity(identity.rebuild).await.is_err(), "the rebuild id is still free for the right name");
        }

        // A damaged head stops the one lineage that may have its ledger there.
        let damaged = DatabaseId([8; 16]);
        for (mark, enrolled) in [
            (LedgerMark::Marked, None), (LedgerMark::Unreadable, None), (LedgerMark::Unmarked, Some(damaged)),
        ] {
            let pools = LedgersOnly { held: Some(stamped.clone()), set_aside: Some(SetAside { database: damaged, mark }), enrolled };
            let rebuilder = FenceRebuilder { lineages: &lineages, directory: &directory, census: &census, pools: &pools };
            let waiting = rebuilder.rebuild_declared_loss(&right, 1).await.unwrap_err();
            assert_eq!(waiting.code, rtdb_log::errors::HEAD_DAMAGED, "{mark:?}");
            assert!(lineages.open_rebuilds().await.unwrap().is_empty());
            assert!(census.identity(right.rebuild).await.is_err(), "the rebuild id is still free");
        }

        // The ledgers know this one, and the damaged head is no ledger of it, so it sets its mark and goes on. A repeat finds
        // the mark and asks no ledger first.
        for held in [Some(stamped), None] {
            let set_aside = Some(SetAside { database: damaged, mark: LedgerMark::Unmarked });
            let pools = LedgersOnly { held, set_aside, enrolled: Some(DatabaseId([6; 16])) };
            let rebuilder = FenceRebuilder { lineages: &lineages, directory: &directory, census: &census, pools: &pools };
            let stopped = rebuilder.rebuild_declared_loss(&right, 1).await.unwrap_err();
            assert_eq!(stopped.effect(), OutcomeEffect::MayHaveApplied);
            assert_eq!(lineages.open_rebuilds().await.unwrap(), BTreeSet::from([right.rebuild]));
        }
    }
}

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
const PPM: u128 = 1_000_000;

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn withheld_decision(
        cut: nat, applied: nat, erase_at: nat, now: int, due: int, inherited: bool,
    ) -> bool {
        now >= due && (inherited || cut < erase_at || applied < erase_at)
    }

    pub open spec fn inherited_bound_spec(bound: nat, fork_at: nat) -> nat {
        if bound <= fork_at + 1 { bound } else { fork_at + 1 }
    }

    pub open spec fn rearm_due_spec(previous: int, candidate: int) -> int {
        if previous >= candidate { previous } else { candidate }
    }

    pub open spec fn arm_timely_spec(elapsed_ns: nat, budget_ns_scaled: nat) -> bool {
        elapsed_ns * 1000000 <= budget_ns_scaled
    }

    pub open spec fn publication_tag_spec(current: nat, generation: nat, dirty: bool) -> nat {
        if current != generation { 1 } else if dirty { 2 } else { 0 }
    }

    pub open spec fn receipt_order_spec(erase_at: nat, rotation_cut: nat, receipt_at: nat) -> bool {
        erase_at <= rotation_cut && rotation_cut < receipt_at
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == withheld_decision(cut as nat, applied as nat, erase_at as nat, now as int, due as int, inherited),
))]
pub fn should_withhold(
    cut: u64,
    applied: u64,
    erase_at: u64,
    now: i64,
    due: i64,
    inherited: bool,
) -> bool {
    now >= due && (inherited || cut < erase_at || applied < erase_at)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as nat == inherited_bound_spec(bound as nat, fork_at as nat),
))]
pub fn inherited_bound(bound: u64, fork_at: u64) -> u64 {
    if bound <= fork_at { bound } else { fork_at + 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == rearm_due_spec(previous as int, candidate as int),
))]
pub(crate) fn rearm_due(previous: i64, candidate: i64) -> i64 {
    if previous >= candidate {
        previous
    } else {
        candidate
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == arm_timely_spec(elapsed_ns as nat, budget_ns_scaled as nat),
))]
pub(crate) fn arm_timely(elapsed_ns: u64, budget_ns_scaled: u128) -> bool {
    (elapsed_ns as u128) * PPM <= budget_ns_scaled
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PublicationDecision {
    Admissible,
    Stale,
    Tainted,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (match out {
        PublicationDecision::Admissible => 0nat,
        PublicationDecision::Stale => 1nat,
        PublicationDecision::Tainted => 2nat,
    }) == publication_tag_spec(current as nat, generation as nat, dirty),
))]
pub(crate) fn classify_publication(
    current: u64,
    generation: u64,
    dirty: bool,
) -> PublicationDecision {
    if current != generation {
        PublicationDecision::Stale
    } else if dirty {
        PublicationDecision::Tainted
    } else {
        PublicationDecision::Admissible
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == receipt_order_spec(erase_at as nat, rotation_cut as nat, receipt_at as nat),
))]
pub(crate) fn receipt_is_after_rotation(erase_at: u64, rotation_cut: u64, receipt_at: u64) -> bool {
    erase_at <= rotation_cut && rotation_cut < receipt_at
}

#[cfg(not(verus_keep_ghost))]
pub use model::*;

#[cfg(not(verus_keep_ghost))]
mod model {
    use std::collections::{BTreeMap, BTreeSet};

    use rtdb_types::{
        Iid, TableRef,
        kernel::{DatabaseId as HistoryDatabaseId, ErasureProfile, KeyName, Op, Pos, Receipt},
    };

    use super::{
        PPM, PublicationDecision, arm_timely, classify_publication, inherited_bound, rearm_due,
        receipt_is_after_rotation, should_withhold,
    };

    pub const DEFAULT_ERASURE_DELAY_MICROS: i64 = 120_000_000;

    const NANOS_PER_MICRO: u128 = 1_000;

    #[derive(Clone, Debug, Eq, PartialEq)]
    pub struct Scope {
        tables: BTreeMap<TableRef, BTreeSet<Iid>>,
    }

    impl Scope {
        pub fn from_entities(entities: impl IntoIterator<Item = (TableRef, Iid)>) -> Self {
            let mut tables = BTreeMap::<_, BTreeSet<_>>::new();
            for (table, iid) in entities {
                tables.entry(table).or_default().insert(iid);
            }
            Self { tables }
        }

        pub fn tables(&self) -> impl Iterator<Item = (&TableRef, &BTreeSet<Iid>)> {
            self.tables.iter()
        }

        pub fn iids(&self, table: &TableRef) -> Option<&BTreeSet<Iid>> {
            self.tables.get(table)
        }
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    pub struct Erase {
        pub at: u64,
        pub scope: Scope,
        pub bound: u64,
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    pub struct ErasureState {
        identity: ErasureIdentity,
        current: u64,
        profile: ErasureProfile,
        armed: BTreeMap<u64, ArmedErase>,
        inherited: Vec<InheritedErase>,
        disposal: Option<ArmedDisposal>,
    }

    pub type ErasureIdentity = HistoryDatabaseId;

    fn key_name(domain: HistoryDatabaseId, generation: u64) -> crate::Name {
        crate::Name::Key(KeyName { domain, generation })
    }

    impl ErasureState {
        /// Use the database id from the authenticated database opening.
        pub fn new(identity: ErasureIdentity, current: u64, profile: ErasureProfile) -> Self {
            Self {
                identity,
                current,
                profile,
                armed: BTreeMap::new(),
                inherited: Vec::new(),
                disposal: None,
            }
        }

        pub fn identity(&self) -> ErasureIdentity {
            self.identity
        }

        pub fn profile(&self) -> ErasureProfile {
            self.profile
        }

        pub fn current(&self) -> u64 {
            self.current
        }

        pub fn armed(&self) -> &BTreeMap<u64, ArmedErase> {
            &self.armed
        }

        pub fn inherited(&self) -> &[InheritedErase] {
            &self.inherited
        }

        pub fn disposal(&self) -> Option<&ArmedDisposal> {
            self.disposal.as_ref()
        }
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    pub struct ArmedErase {
        pub erase: Erase,
        pub deadline: Deadline,
        pub from: u64,
        pub to: u64,
        rotation: Option<Rotation>,
        clip: Option<ClippedErase>,
        receipt: Option<CommittedReceipt>,
    }

    impl ArmedErase {
        pub fn rotation(&self) -> Option<u64> {
            self.rotation.map(|rotation| rotation.cut)
        }
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    struct Rotation {
        cut: u64,
        generation: u64,
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    pub struct DisposalPlan {
        pub through: u64,
        pub destroy: BTreeSet<u64>,
        pub retain: BTreeMap<u64, BTreeSet<HistoryDatabaseId>>,
        pub delay_micros: i64,
    }

    impl DisposalPlan {
        pub fn plan_bytes(&self, database_id: HistoryDatabaseId) -> Vec<u8> {
            let mut fields = b"RTDB-disposal-plan\x01".to_vec();
            fields.extend_from_slice(&database_id.0);
            fields.extend_from_slice(&self.through.to_be_bytes());
            fields.extend_from_slice(&self.delay_micros.to_be_bytes());
            fields.extend_from_slice(&(self.destroy.len() as u64).to_be_bytes());
            for generation in &self.destroy {
                fields.extend_from_slice(&generation.to_be_bytes());
            }
            fields.extend_from_slice(&(self.retain.len() as u64).to_be_bytes());
            for (generation, db_writers) in &self.retain {
                fields.extend_from_slice(&generation.to_be_bytes());
                fields.extend_from_slice(&(db_writers.len() as u64).to_be_bytes());
                for db_writer in db_writers {
                    fields.extend_from_slice(&db_writer.0);
                }
            }
            fields
        }

        pub fn disposal_op<V>(
            &self,
            database_id: HistoryDatabaseId,
            digest: impl FnOnce(&[u8]) -> crate::Digest,
        ) -> Op<V> {
            Op::Receipt(Receipt::DisposalPlan {
                database_id,
                plan: digest(&self.plan_bytes(database_id)),
            })
        }
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    pub struct DisposalRecord {
        plan: DisposalPlan,
        database_id: HistoryDatabaseId,
        position: u64,
        digest: crate::Digest,
    }

    impl DisposalRecord {
        pub fn from_readback<V>(
            plan: DisposalPlan,
            position: u64,
            record_digest: crate::Digest,
            operation: &Op<V>,
            digest: impl FnOnce(&[u8]) -> crate::Digest,
        ) -> Option<Self> {
            let Op::Receipt(Receipt::DisposalPlan {
                database_id,
                plan: evidence,
            }) = operation
            else {
                return None;
            };
            (plan.through.checked_add(1) == Some(position)
                && digest(&plan.plan_bytes(*database_id)) == *evidence)
                .then_some(Self {
                    plan,
                    database_id: *database_id,
                    position,
                    digest: record_digest,
                })
        }

        pub fn plan(&self) -> &DisposalPlan {
            &self.plan
        }
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub struct TerminalReadback {
        pub database_id: HistoryDatabaseId,
        pub final_database_position: u64,
        pub last_record_digest: [u8; 32],
        pub terminal_digest: [u8; 32],
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    pub struct ArmedDisposal {
        receipt: DisposalRecord,
        terminal: TerminalReadback,
        deadline: Deadline,
    }

    impl ArmedDisposal {
        pub fn plan_receipt(&self) -> &DisposalRecord {
            &self.receipt
        }

        pub fn deadline(&self) -> Deadline {
            self.deadline
        }
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    pub struct ErasureStateImage {
        pub identity: ErasureIdentity,
        pub current: u64,
        pub profile: ErasureProfile,
        pub armed: BTreeMap<u64, ErasureArmImage>,
        pub inherited: Vec<InheritedErase>,
        pub disposal: Option<DisposalArmImage>,
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    pub struct ErasureArmImage {
        pub erase: Erase,
        pub deadline: DeadlineImage,
        pub from: u64,
        pub to: u64,
        pub rotation_cut_and_generation: Option<(u64, u64)>,
        pub scoped_generations: Option<BTreeSet<u64>>,
        pub receipt: Option<CommittedReceipt>,
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub struct DeadlineImage {
        pub identity: CommittedErase,
        pub attempt: u64,
        pub due_micros: i64,
        pub acknowledged: bool,
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    pub struct DisposalArmImage {
        pub plan: DisposalPlan,
        pub plan_record_position: u64,
        pub plan_record_digest: crate::Digest,
        pub terminal: TerminalReadback,
        pub deadline: DeadlineImage,
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub enum EraseRestoreError {
        Identity,
        MissingCurrentGeneration,
        InvalidArm(u64),
        InvalidInherited,
        InvalidDisposal,
    }

    impl ErasureState {
        pub fn erasure_image(&self) -> ErasureStateImage {
            let armed = self
                .armed
                .iter()
                .map(|(&at, arm)| {
                    (
                        at,
                        ErasureArmImage {
                            erase: arm.erase.clone(),
                            deadline: arm.deadline.deadline_image(),
                            from: arm.from,
                            to: arm.to,
                            rotation_cut_and_generation: arm
                                .rotation
                                .map(|r| (r.cut, r.generation)),
                            scoped_generations: arm
                                .clip
                                .as_ref()
                                .map(|clip| clip.scoped_generations.clone()),
                            receipt: arm.receipt,
                        },
                    )
                })
                .collect();
            let disposal = self.disposal.as_ref().map(|arm| DisposalArmImage {
                plan: arm.receipt.plan.clone(),
                plan_record_position: arm.receipt.position,
                plan_record_digest: arm.receipt.digest,
                terminal: arm.terminal,
                deadline: arm.deadline.deadline_image(),
            });
            ErasureStateImage {
                identity: self.identity,
                current: self.current,
                profile: self.profile,
                armed,
                inherited: self.inherited.clone(),
                disposal,
            }
        }

        /// Both images are decoded from the same authenticated ledger revision.
        pub fn restore_erasure(
            ledger: &crate::State,
            identity: ErasureIdentity,
            image: ErasureStateImage,
        ) -> Result<Self, EraseRestoreError> {
            if identity != image.identity || identity != ledger.database() {
                return Err(EraseRestoreError::Identity);
            }
            let allocated = |generation| {
                ledger
                    .allocations
                    .contains_key(&key_name(identity, generation))
            };
            if !allocated(image.current) {
                return Err(EraseRestoreError::MissingCurrentGeneration);
            }
            let mut armed = BTreeMap::new();
            for (at, arm) in image.armed {
                if arm.erase.at != at
                    || arm.erase.bound > at
                    || at > ledger.head()
                    || arm.deadline.identity.position != at
                    || arm.deadline.identity.database_id != identity
                    || arm.from.checked_add(1) != Some(arm.to)
                    || arm.to > image.current
                    || !allocated(arm.from)
                    || !allocated(arm.to)
                {
                    return Err(EraseRestoreError::InvalidArm(at));
                }
                let rotation = arm
                    .rotation_cut_and_generation
                    .map(|(cut, generation)| Rotation { cut, generation });
                if rotation.is_some_and(|r| {
                    !(at..=ledger.head()).contains(&r.cut)
                        || !(arm.to..=image.current).contains(&r.generation)
                        || !allocated(r.generation)
                }) {
                    return Err(EraseRestoreError::InvalidArm(at));
                }
                let clip = arm
                    .scoped_generations
                    .map(|scoped_generations| ClippedErase { scoped_generations });
                if clip.as_ref().is_some_and(|clip| {
                    !arm.deadline.acknowledged
                        || rotation.is_none_or(|r| ledger.cut_floor() < r.cut)
                        || clip
                            .scoped_generations
                            .iter()
                            .copied()
                            .ne(predecessor_generations(ledger, arm.to))
                }) || arm.receipt.is_some_and(|receipt| {
                    clip.as_ref().is_none_or(|clip| {
                        clip.scoped_generations
                            .iter()
                            .any(|&key| !ledger.is_settled(key_name(identity, key)))
                    }) || receipt.erase != arm.deadline.identity
                        || rotation.is_none_or(|r| {
                            receipt.rotation_cut != r.cut
                                || receipt.rotation_generation != r.generation
                        })
                        || !(receipt.rotation_cut < receipt.receipt_position
                            && receipt.receipt_position <= ledger.head())
                }) {
                    return Err(EraseRestoreError::InvalidArm(at));
                }
                armed.insert(
                    at,
                    ArmedErase {
                        erase: arm.erase,
                        deadline: arm.deadline.restored_deadline(),
                        from: arm.from,
                        to: arm.to,
                        rotation,
                        clip,
                        receipt: arm.receipt,
                    },
                );
            }
            let mut inherited = BTreeSet::new();
            if image.inherited.iter().any(|pending| {
                let origin = pending.op.origin;
                origin.database_id == identity
                    || pending.op.bound > origin.position
                    || !inherited.insert((origin.database_id, origin.position))
            }) {
                return Err(EraseRestoreError::InvalidInherited);
            }
            let disposal = image
                .disposal
                .map(|arm| {
                    let source = arm.deadline.identity;
                    let terminal = arm.terminal;
                    let receipt = DisposalRecord {
                        plan: arm.plan,
                        database_id: identity,
                        position: arm.plan_record_position,
                        digest: arm.plan_record_digest,
                    };
                    if terminal.database_id != identity
                        || source.database_id != identity
                        || source.position != terminal.final_database_position
                        || source.digest != terminal.terminal_digest
                        || terminal.final_database_position != ledger.head()
                        || disposal_receipt(&receipt, terminal).is_none()
                        || !disposal_inventory_matches(ledger, receipt.plan())
                    {
                        return Err(EraseRestoreError::InvalidDisposal);
                    }
                    Ok(ArmedDisposal {
                        receipt,
                        terminal,
                        deadline: arm.deadline.restored_deadline(),
                    })
                })
                .transpose()?;
            Ok(Self {
                identity,
                current: image.current,
                profile: image.profile,
                armed,
                inherited: image.inherited,
                disposal,
            })
        }
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    pub enum Arm {
        Acknowledged(i64),
        Propose {
            next: Box<ErasureState>,
            attempt: ArmAttempt,
            born: Option<u64>,
        },
    }

    pub fn arm(
        state: &ErasureState,
        erase: Erase,
        readback: CommittedErase,
        sample: ArmSample,
        policy: ArmPolicy,
    ) -> Result<Arm, ArmRefusal> {
        if readback.database_id != state.identity
            || erase.at != readback.position
            || erase.bound > erase.at
        {
            return Err(ArmRefusal::AnotherErasure);
        }
        let mut next = state.clone();
        if let Some(previous) = next.armed.get_mut(&erase.at) {
            if previous.erase != erase || previous.deadline.proposal.erase != readback {
                return Err(ArmRefusal::AnotherErasure);
            }
            if let Some(due) = previous.deadline.acknowledged_at() {
                return Ok(Arm::Acknowledged(due));
            }
            let (deadline, attempt) =
                ArmAttempt::propose(readback, Some(previous.deadline), sample, policy)?;
            previous.deadline = deadline;
            return Ok(Arm::Propose {
                next: Box::new(next),
                attempt,
                born: None,
            });
        }
        if state.disposal.is_some() {
            return Err(ArmRefusal::AnotherErasure);
        }
        let to = state.current.checked_add(1).ok_or(ArmRefusal::Exhausted)?;
        let at = erase.at;
        let (deadline, attempt) = ArmAttempt::propose(readback, None, sample, policy)?;
        next.current = to;
        next.armed.insert(
            at,
            ArmedErase {
                erase,
                deadline,
                from: state.current,
                to,
                rotation: None,
                clip: None,
                receipt: None,
            },
        );
        Ok(Arm::Propose {
            next: Box::new(next),
            attempt,
            born: Some(to),
        })
    }

    pub fn confirm_arm(
        state: &ErasureState,
        attempt: ArmAttempt,
        monotonic_end_ns: u64,
    ) -> Result<ErasureState, ArmRefusal> {
        let mut next = state.clone();
        let entry = next
            .armed
            .get_mut(&attempt.proposal.erase.position)
            .ok_or(ArmRefusal::ReplacedAttempt)?;
        entry.deadline = attempt.confirm(entry.deadline, monotonic_end_ns)?;
        Ok(next)
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub struct TableCoverage<'a> {
        pub table: &'a TableRef,
        pub first_position: u64,
        pub iid_range: Option<(Iid, Iid)>,
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub enum Summary<'a> {
        Opaque,
        Known(&'a [TableCoverage<'a>]),
    }

    pub fn tainted(summary: Summary<'_>, erase: &Erase) -> bool {
        match summary {
            Summary::Opaque => true,
            Summary::Known(tables) => tables.iter().any(|coverage| {
                coverage.first_position < erase.bound
                    && erase.scope.iids(coverage.table).is_some_and(|iids| {
                        if let Some((lo, hi)) = coverage.iid_range.filter(|(lo, hi)| lo <= hi) {
                            iids.range(lo..=hi).next().is_some()
                        } else {
                            !iids.is_empty()
                        }
                    })
            }),
        }
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    pub struct RotationPlan<N> {
        generation: u64,
        armed: BTreeSet<u64>,
        rewrite: BTreeSet<N>,
        rewrap: BTreeSet<N>,
    }

    impl<N> RotationPlan<N> {
        pub fn key_generation(&self) -> u64 {
            self.generation
        }

        pub fn rewrite(&self) -> &BTreeSet<N> {
            &self.rewrite
        }

        pub fn rewrap(&self) -> &BTreeSet<N> {
            &self.rewrap
        }
    }

    pub fn plan_rotation<N: Clone + Ord>(
        state: &ErasureState,
        live: &BTreeMap<N, Summary<'_>>,
    ) -> Option<RotationPlan<N>> {
        let armed: BTreeSet<_> = state
            .armed
            .values()
            .filter(|arm| arm.rotation.is_none())
            .map(|arm| arm.erase.at)
            .collect();
        if armed.is_empty() {
            return None;
        }
        let (rewrite, rewrap) = live.keys().cloned().partition(|unit| {
            armed
                .iter()
                .any(|at| tainted(live[unit], &state.armed[at].erase))
        });
        Some(RotationPlan {
            generation: state.current,
            armed,
            rewrite,
            rewrap,
        })
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub struct ManifestEntry<'a> {
        pub wrapped_under: u64,
        pub summary: Summary<'a>,
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub enum PublishRefusal<'a, N> {
        Tainted(&'a N),
        Uncovered(&'a N),
        StaleGeneration(&'a N),
        StalePlan,
    }

    pub type PublishRotation<'a, N> = (&'a RotationPlan<N>, &'a BTreeMap<N, BTreeSet<N>>);

    pub fn admit_publish<'a, N: Ord>(
        state: &ErasureState,
        manifest: &'a BTreeMap<N, ManifestEntry<'_>>,
        rotation: Option<PublishRotation<'a, N>>,
    ) -> Result<(), PublishRefusal<'a, N>> {
        for (unit, entry) in manifest {
            let dirty = state
                .armed
                .values()
                .any(|arm| tainted(entry.summary, &arm.erase));
            match classify_publication(state.current, entry.wrapped_under, dirty) {
                PublicationDecision::Admissible => (),
                PublicationDecision::Stale => return Err(PublishRefusal::StaleGeneration(unit)),
                PublicationDecision::Tainted => return Err(PublishRefusal::Tainted(unit)),
            }
        }
        if let Some((plan, replacements)) = rotation {
            if plan.generation != state.current
                || state
                    .armed
                    .values()
                    .filter(|arm| arm.rotation.is_none())
                    .map(|arm| arm.erase.at)
                    .ne(plan.armed.iter().copied())
            {
                return Err(PublishRefusal::StalePlan);
            }
            for unit in &plan.rewrap {
                if manifest
                    .get(unit)
                    .is_none_or(|entry| entry.wrapped_under != plan.generation)
                {
                    return Err(PublishRefusal::Uncovered(unit));
                }
            }
            for unit in &plan.rewrite {
                if manifest.contains_key(unit)
                    || replacements.get(unit).is_none_or(|outputs| {
                        outputs.iter().any(|output| {
                            manifest
                                .get(output)
                                .is_none_or(|entry| entry.wrapped_under != plan.generation)
                        })
                    })
                {
                    return Err(PublishRefusal::Uncovered(unit));
                }
            }
        }
        Ok(())
    }

    fn record_rotation<'a, N: Ord>(
        state: &ErasureState,
        applied_cut: u64,
        manifest: &'a BTreeMap<N, ManifestEntry<'_>>,
        plan: &'a RotationPlan<N>,
        replacements: &'a BTreeMap<N, BTreeSet<N>>,
    ) -> Result<ErasureState, PublishRefusal<'a, N>> {
        admit_publish(state, manifest, Some((plan, replacements)))?;
        if plan.armed.last().is_some_and(|at| *at > applied_cut) {
            return Err(PublishRefusal::StalePlan);
        }
        let mut next = state.clone();
        for at in &plan.armed {
            if let Some(arm) = next.armed.get_mut(at) {
                arm.rotation = Some(Rotation {
                    cut: applied_cut,
                    generation: plan.generation,
                });
            }
        }
        Ok(next)
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    pub struct RotationReadback {
        pub database_id: HistoryDatabaseId,
        pub through: u64,
        pub generation: u64,
        pub manifest: crate::Name,
        pub manifest_digest: crate::Digest,
    }

    pub fn record_applied_rotation<'a>(
        state: &ErasureState,
        ledger: &crate::State,
        edges: &dyn crate::Edges,
        readback: RotationReadback,
        manifest: &'a BTreeMap<crate::Name, ManifestEntry<'_>>,
        plan: &'a RotationPlan<crate::Name>,
        replacements: &'a BTreeMap<crate::Name, BTreeSet<crate::Name>>,
    ) -> Result<ErasureState, PublishRefusal<'a, crate::Name>> {
        use crate::{Cuts, Name, Owner};

        if state.identity != ledger.database()
            || state.identity != readback.database_id
            || plan.generation != readback.generation
            || ledger.head() < readback.through
            || !matches!(readback.manifest, Name::Obj(..))
            || ledger
                .allocations
                .get(&readback.manifest)
                .and_then(|entry| entry.digest)
                != Some(readback.manifest_digest)
        {
            return Err(PublishRefusal::StalePlan);
        }
        let generation = key_name(ledger.database(), readback.generation);
        let retained = ledger.roots().any(|(_, root)| {
            if !matches!(root.owner, Owner::Recovery(_))
                || root.target.cuts != Some(Cuts::point(readback.through))
            {
                return false;
            }
            let closure = crate::graph::reach_target(ledger, edges, &root.target);
            closure.known() && closure.contains(&readback.manifest) && closure.contains(&generation)
        });
        if !retained {
            return Err(PublishRefusal::StalePlan);
        }
        record_rotation(state, readback.through, manifest, plan, replacements)
    }

    pub fn clip_cut(state: &ErasureState, erase_at: u64, now_micros: i64) -> Option<u64> {
        let arm = state.armed.get(&erase_at)?;
        let due = arm.deadline.acknowledged_at()?;
        if now_micros < due {
            return None;
        }
        arm.rotation()
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    pub struct ClipRoot<R> {
        pub root: R,
        pub reaches_pre_rotation: bool,
        pub fork_cut: Option<u64>,
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    pub enum ClipOp<R> {
        Clip {
            root: R,
            before: u64,
            erased_at: u64,
        },
        RetargetFork {
            root: R,
            rotation: u64,
            inherited_through: u64,
        },
        EndDisposed(R),
    }

    pub fn clip_plan<R>(
        state: &ErasureState,
        erase_at: u64,
        now_micros: i64,
        live_roots: impl IntoIterator<Item = ClipRoot<R>>,
    ) -> Option<Vec<ClipOp<R>>> {
        let rotation = clip_cut(state, erase_at, now_micros)?;
        Some(
            live_roots
                .into_iter()
                .filter(|root| root.reaches_pre_rotation)
                .map(|root| match root.fork_cut {
                    Some(inherited_through) => ClipOp::RetargetFork {
                        root: root.root,
                        rotation,
                        inherited_through,
                    },
                    None => ClipOp::Clip {
                        root: root.root,
                        before: rotation,
                        erased_at: erase_at,
                    },
                })
                .collect(),
        )
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    struct ClippedErase {
        scoped_generations: BTreeSet<u64>,
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    pub enum EraseProgressError {
        ClipPending,
        InconsistentKeyScope,
        ReceiptMismatch,
        ForkNeedsRetarget(crate::RootId),
        DirtyRetarget(crate::RootId),
        UnknownForkCoverage(crate::RootId),
        Reclaim(crate::Refusal),
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    pub struct ForkRetarget {
        pub replacement: crate::RootId,
        pub target: crate::Target,
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    pub struct EraseClip {
        pub at: u64,
        pub now_micros: i64,
    }

    /// The fork targets restrict the authenticated rotation checkpoint to each captured prefix.
    /// Every possible wrap of erased material is under a generation that preceded the arm.
    pub fn clip_in_ledger(
        installed: crate::Installed<'_>,
        state: &ErasureState,
        edges: &dyn crate::Edges,
        plan: EraseClip,
        fork_targets: &BTreeMap<crate::RootId, ForkRetarget>,
    ) -> Result<(crate::State, ErasureState), EraseProgressError> {
        use crate::{Name, Owner, Reason};

        let ledger = installed.state;
        let rotation =
            clip_cut(state, plan.at, plan.now_micros).ok_or(EraseProgressError::ClipPending)?;
        let arm = &state.armed[&plan.at];
        let scoped_generations: BTreeSet<_> = predecessor_generations(ledger, arm.to).collect();
        if state.identity != ledger.database() || !scoped_generations.contains(&arm.from) {
            return Err(EraseProgressError::InconsistentKeyScope);
        }
        let epoch = ledger.epoch().ok_or(EraseProgressError::ClipPending)?;
        let reaches_scoped = |closure: &crate::Reach| {
            scoped_generations
                .iter()
                .any(|&generation| closure.contains(key_name(ledger.database(), generation)))
        };
        let mut next = ledger.clone();
        for (root_id, root) in ledger.roots() {
            let closure = crate::graph::reach_target(ledger, edges, &root.target);
            let reaches_keys = reaches_scoped(&closure);
            let old_cut = root.target.cuts.is_some_and(|cuts| cuts.first() < rotation)
                || root
                    .target
                    .names
                    .iter()
                    .any(|name| matches!(name, Name::Cut(cut) if cut.through.0 < rotation));
            if matches!(root.owner, Owner::Fork(_)) && (old_cut || reaches_keys) {
                let replacement = fork_targets
                    .get(&root_id)
                    .ok_or(EraseProgressError::ForkNeedsRetarget(root_id))?;
                let closure = crate::graph::reach_target(ledger, edges, &replacement.target);
                if replacement.target.cuts.is_none_or(|cuts| {
                    cuts.first() < rotation.max(ledger.cut_floor())
                        || cuts.last() != Some(cuts.first())
                }) || !closure.known()
                    || reaches_scoped(&closure)
                {
                    return Err(EraseProgressError::DirtyRetarget(root_id));
                }
                next = crate::retain(
                    next.require_installed(epoch)
                        .map_err(EraseProgressError::Reclaim)?,
                    edges,
                    root.owner,
                    replacement.replacement,
                    replacement.target.clone(),
                )
                .map_err(EraseProgressError::Reclaim)?;
                next = crate::release(&next, root_id, Reason::Erased(plan.at))
                    .map_err(EraseProgressError::Reclaim)?;
            } else if reaches_keys {
                next = crate::release(&next, root_id, Reason::Erased(plan.at))
                    .map_err(EraseProgressError::Reclaim)?;
            }
        }
        next = crate::clip(
            next.require_installed(epoch)
                .map_err(EraseProgressError::Reclaim)?,
            rotation,
            plan.at,
        )
        .map_err(EraseProgressError::Reclaim)?;
        let erasure = record_clip(
            state,
            &next,
            plan.at,
            plan.now_micros,
            scoped_generations.clone(),
        )?;
        for generation in scoped_generations {
            let name = key_name(next.database(), generation);
            let producer = next.allocations[&name].producer;
            next = crate::release_allocation(&next, producer, &name)
                .map_err(EraseProgressError::Reclaim)?;
        }
        Ok((next, erasure))
    }

    pub struct ClippedLedger<'a> {
        original: &'a crate::State,
        next: crate::State,
    }

    impl ClippedLedger<'_> {
        pub fn for_snapshot(self, snapshot: &crate::State) -> Option<crate::State> {
            std::ptr::eq(self.original, snapshot).then_some(self.next)
        }
    }

    pub fn clip_for_commit<'a>(
        installed: crate::Installed<'a>,
        state: &ErasureState,
        edges: &dyn crate::Edges,
        plan: EraseClip,
        forks: &BTreeMap<crate::RootId, ForkRetarget>,
    ) -> Result<(ClippedLedger<'a>, ErasureState), EraseProgressError> {
        let original = installed.state;
        let (next, erase) = clip_in_ledger(installed, state, edges, plan, forks)?;
        Ok((ClippedLedger { original, next }, erase))
    }
    fn record_clip(
        state: &ErasureState,
        ledger: &crate::State,
        at: u64,
        now_micros: i64,
        scoped_generations: BTreeSet<u64>,
    ) -> Result<ErasureState, EraseProgressError> {
        let rotation = clip_cut(state, at, now_micros).ok_or(EraseProgressError::ClipPending)?;
        if ledger.cut_floor() < rotation
            || !ledger.roots().any(|(_, root)| {
                matches!(root.owner, crate::Owner::Recovery(_))
                    && root
                        .target
                        .cuts
                        .is_some_and(|cuts| cuts.first() >= rotation)
            })
        {
            return Err(EraseProgressError::ClipPending);
        }
        let mut next = state.clone();
        let arm = next
            .armed
            .get_mut(&at)
            .ok_or(EraseProgressError::ClipPending)?;
        let scope = ClippedErase { scoped_generations };
        match &arm.clip {
            Some(prior) if prior != &scope => return Err(EraseProgressError::InconsistentKeyScope),
            Some(_) => (),
            None => arm.clip = Some(scope),
        }
        Ok(next)
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    pub struct ErasureReceipt {
        erase: CommittedErase,
        deadline: i64,
        rotation: Rotation,
        settlements: BTreeMap<u64, u64>,
        qualified: bool,
    }

    impl ErasureReceipt {
        pub fn canonical_bytes(&self) -> Vec<u8> {
            let mut fields = b"RTDB-erasure-receipt\x01".to_vec();
            fields.extend_from_slice(&self.erase.database_id.0);
            fields.extend_from_slice(&self.erase.position.to_be_bytes());
            fields.extend_from_slice(&self.erase.digest);
            fields.extend_from_slice(&self.deadline.to_be_bytes());
            fields.extend_from_slice(&self.rotation.cut.to_be_bytes());
            fields.extend_from_slice(&self.rotation.generation.to_be_bytes());
            fields.push(u8::from(self.qualified));
            for (&generation, &version) in &self.settlements {
                fields.extend_from_slice(&generation.to_be_bytes());
                fields.extend_from_slice(&version.to_be_bytes());
            }
            fields
        }

        pub fn erasure_op<V>(&self, digest: impl FnOnce(&[u8]) -> crate::Digest) -> Op<V> {
            Op::Receipt(Receipt::Erasure {
                erase_at: Pos(self.erase.position),
                evidence: digest(&self.canonical_bytes()),
            })
        }
    }

    /// Settlement versions come from the durable ledger revision that first confirmed destruction.
    pub fn receipt(
        state: &ErasureState,
        ledger: &crate::State,
        at: u64,
        settlement_version: impl FnMut(crate::Name) -> Option<u64>,
    ) -> Option<ErasureReceipt> {
        let arm = state.armed.get(&at)?;
        let erase = arm.deadline.proposal.erase;
        let clip = arm.clip.as_ref()?;
        if state.identity != ledger.database() {
            return None;
        }
        let settlements =
            settlement_versions(ledger, &clip.scoped_generations, settlement_version)?;
        Some(ErasureReceipt {
            erase,
            deadline: arm.deadline.acknowledged_at()?,
            rotation: arm.rotation?,
            settlements,
            qualified: state.profile == ErasureProfile::Qualified,
        })
    }

    fn settlement_versions(
        ledger: &crate::State,
        scope: &BTreeSet<u64>,
        mut settlement_version: impl FnMut(crate::Name) -> Option<u64>,
    ) -> Option<BTreeMap<u64, u64>> {
        scope
            .iter()
            .map(|&generation| {
                let name = key_name(ledger.database(), generation);
                if !ledger.is_settled(&name) {
                    return None;
                }
                Some((generation, settlement_version(name)?))
            })
            .collect()
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub struct CommittedReceipt {
        erase: CommittedErase,
        rotation_cut: u64,
        rotation_generation: u64,
        receipt_position: u64,
        evidence: crate::Digest,
    }

    impl CommittedReceipt {
        pub fn stored_evidence(&self) -> (u64, crate::Digest) {
            (self.receipt_position, self.evidence)
        }

        pub fn from_erasure_op<V>(
            erase: CommittedErase,
            rotation_cut: u64,
            rotation_generation: u64,
            receipt_position: u64,
            operation: &Op<V>,
        ) -> Option<Self> {
            let Op::Receipt(Receipt::Erasure { erase_at, evidence }) = operation else {
                return None;
            };
            (erase_at.0 == erase.position
                && receipt_is_after_rotation(erase.position, rotation_cut, receipt_position))
            .then_some(Self {
                erase,
                rotation_cut,
                rotation_generation,
                receipt_position,
                evidence: *evidence,
            })
        }
    }

    /// The readback names the matching ERASE, rotation checkpoint and `Op.Receipt` in one history.
    pub fn verify_receipt(
        receipt: &ErasureReceipt,
        readback: CommittedReceipt,
        digest: impl FnOnce(&[u8]) -> crate::Digest,
    ) -> bool {
        readback.erase == receipt.erase
            && readback.rotation_cut == receipt.rotation.cut
            && readback.rotation_generation == receipt.rotation.generation
            && receipt_is_after_rotation(
                readback.erase.position,
                readback.rotation_cut,
                readback.receipt_position,
            )
            && readback.evidence == digest(&receipt.canonical_bytes())
    }

    pub fn record_receipt(
        state: &ErasureState,
        ledger: &crate::State,
        readback: CommittedReceipt,
        settlement_version: impl FnMut(crate::Name) -> Option<u64>,
        digest: impl FnOnce(&[u8]) -> crate::Digest,
    ) -> Result<ErasureState, EraseProgressError> {
        let at = readback.erase.position;
        let expected = receipt(state, ledger, at, settlement_version)
            .ok_or(EraseProgressError::ReceiptMismatch)?;
        if ledger.head() < readback.receipt_position || !verify_receipt(&expected, readback, digest)
        {
            return Err(EraseProgressError::ReceiptMismatch);
        }
        let mut next = state.clone();
        let arm = next
            .armed
            .get_mut(&at)
            .ok_or(EraseProgressError::ReceiptMismatch)?;
        match arm.receipt {
            Some(prior) if prior != readback => return Err(EraseProgressError::ReceiptMismatch),
            Some(_) => (),
            None => arm.receipt = Some(readback),
        }
        Ok(next)
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub enum ErasePhase {
        Arming,
        Rotation,
        Clip,
        Receipt,
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub enum EraseStatus {
        Pending(ErasePhase),
        Overdue(ErasePhase),
        Complete {
            evidence: crate::Digest,
            qualified: bool,
        },
    }

    pub fn status(
        state: &ErasureState,
        at: u64,
        now_micros: i64,
        physical_bound_micros: u64,
    ) -> Option<EraseStatus> {
        let arm = state.armed.get(&at)?;
        if let Some(receipt) = arm.receipt {
            return Some(EraseStatus::Complete {
                evidence: receipt.evidence,
                qualified: state.profile == ErasureProfile::Qualified,
            });
        }
        let Some(deadline) = arm.deadline.acknowledged_at() else {
            return Some(EraseStatus::Pending(ErasePhase::Arming));
        };
        let phase = if arm.rotation.is_none() {
            ErasePhase::Rotation
        } else if arm.clip.is_none() {
            ErasePhase::Clip
        } else {
            ErasePhase::Receipt
        };
        let overdue =
            i128::from(now_micros) >= i128::from(deadline) + i128::from(physical_bound_micros);
        Some(if overdue {
            EraseStatus::Overdue(phase)
        } else {
            EraseStatus::Pending(phase)
        })
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub struct EraseProgress {
        pub deadline: Option<i64>,
        pub profile: ErasureProfile,
        pub status: EraseStatus,
    }

    pub fn erasure_progress(
        state: &ErasureState,
        at: u64,
        now_micros: i64,
        physical_bound_micros: u64,
    ) -> Option<EraseProgress> {
        let arm = state.armed.get(&at)?;
        Some(EraseProgress {
            deadline: arm.deadline.acknowledged_at(),
            profile: state.profile,
            status: status(state, at, now_micros, physical_bound_micros)?,
        })
    }

    pub fn key_generations(
        ledger: &crate::State,
    ) -> impl Iterator<Item = (u64, crate::AllocationStatus)> + '_ {
        ledger
            .allocations
            .iter()
            .filter_map(|(name, allocation)| match name {
                crate::Name::Key(key) if key.domain == ledger.database() => {
                    Some((key.generation, allocation.status))
                }
                _ => None,
            })
    }

    fn predecessor_generations(
        ledger: &crate::State,
        successor: u64,
    ) -> impl Iterator<Item = u64> + '_ {
        let domain = ledger.database();
        ledger
            .allocations
            .range(key_name(domain, 0)..key_name(domain, successor))
            .filter_map(|(name, _)| match name {
                crate::Name::Key(key) => Some(key.generation),
                _ => None,
            })
    }

    /// The collector still checks each candidate against the current rooted graph.
    pub fn clipped_key_candidates(
        state: &ErasureState,
        ledger: &crate::State,
    ) -> BTreeSet<crate::Name> {
        if state.identity != ledger.database() {
            return BTreeSet::new();
        }
        state
            .armed
            .values()
            .filter_map(|arm| arm.clip.as_ref())
            .flat_map(|clip| clip.scoped_generations.iter())
            .map(|&generation| key_name(ledger.database(), generation))
            .filter(|key| !ledger.is_settled(key))
            .collect()
    }

    pub fn disposal_inventory(
        through: u64,
        born_keys: impl IntoIterator<Item = u64>,
        mut retained_by_fork: impl FnMut(u64) -> BTreeSet<HistoryDatabaseId>,
    ) -> DisposalPlan {
        let mut retain = BTreeMap::new();
        let mut destroy = BTreeSet::new();
        for generation in born_keys.into_iter().collect::<BTreeSet<_>>() {
            let db_writers = retained_by_fork(generation);
            if db_writers.is_empty() {
                destroy.insert(generation);
            } else {
                retain.insert(generation, db_writers);
            }
        }
        DisposalPlan {
            through,
            destroy,
            retain,
            delay_micros: DEFAULT_ERASURE_DELAY_MICROS,
        }
    }

    fn live_fork_coverages(
        ledger: &crate::State,
        edges: &dyn crate::Edges,
    ) -> Result<Vec<(HistoryDatabaseId, crate::Reach)>, EraseProgressError> {
        ledger
            .roots()
            .filter_map(|(root_id, root)| {
                let crate::Owner::Fork(child) = root.owner else {
                    return None;
                };
                let closure = crate::graph::reach_target(ledger, edges, &root.target);
                Some(if closure.known() {
                    Ok((child, closure))
                } else {
                    Err(EraseProgressError::UnknownForkCoverage(root_id))
                })
            })
            .collect()
    }

    pub fn fork_domain_in_ledger(
        state: &ErasureState,
        ledger: &crate::State,
        edges: &dyn crate::Edges,
    ) -> Result<BTreeSet<HistoryDatabaseId>, EraseProgressError> {
        if state.identity != ledger.database() {
            return Err(EraseProgressError::InconsistentKeyScope);
        }
        let forks = live_fork_coverages(ledger, edges)?;
        Ok(forks
            .into_iter()
            .filter(|(_, closure)| {
                key_generations(ledger).any(|(generation, _)| {
                    closure.contains(key_name(ledger.database(), generation))
                })
            })
            .map(|(database_id, _)| database_id)
            .chain([state.identity])
            .collect())
    }

    pub fn plan_disposal_in_ledger(
        ledger: &crate::State,
        edges: &dyn crate::Edges,
    ) -> Result<DisposalPlan, EraseProgressError> {
        let forks = live_fork_coverages(ledger, edges)?;
        let keys = key_generations(ledger).map(|(generation, _)| generation);
        Ok(disposal_inventory(ledger.head(), keys, |generation| {
            let key = key_name(ledger.database(), generation);
            forks
                .iter()
                .filter(|(_, closure)| closure.contains(&key))
                .map(|(database_id, _)| *database_id)
                .collect()
        }))
    }

    pub fn disposal_receipt(
        receipt: &DisposalRecord,
        terminal: TerminalReadback,
    ) -> Option<&DisposalRecord> {
        let plan = &receipt.plan;
        (plan.through.checked_add(1) == Some(receipt.position)
            && plan.delay_micros == DEFAULT_ERASURE_DELAY_MICROS
            && plan.retain.iter().all(|(generation, db_writers)| {
                !db_writers.is_empty() && !plan.destroy.contains(generation)
            })
            && receipt.database_id == terminal.database_id
            && receipt.position == terminal.final_database_position
            && receipt.digest == terminal.last_record_digest)
            .then_some(receipt)
    }

    pub fn arm_disposal(
        state: &ErasureState,
        receipt: DisposalRecord,
        end: TerminalReadback,
        sample: ArmSample,
        policy: ArmPolicy,
    ) -> Result<Arm, ArmRefusal> {
        if end.database_id != state.identity {
            return Err(ArmRefusal::AnotherErasure);
        }
        disposal_receipt(&receipt, end).ok_or(ArmRefusal::AnotherErasure)?;
        let previous = match state.disposal() {
            Some(arm) if arm.plan_receipt() == &receipt && arm.terminal == end => {
                Some(arm.deadline())
            }
            Some(_) => return Err(ArmRefusal::AnotherErasure),
            None => None,
        };
        if let Some(due) = previous.and_then(Deadline::acknowledged_at) {
            return Ok(Arm::Acknowledged(due));
        }
        let identity = CommittedErase {
            database_id: end.database_id,
            position: end.final_database_position,
            digest: end.terminal_digest,
        };
        let (deadline, attempt) = ArmAttempt::propose(identity, previous, sample, policy)?;
        let mut next = state.clone();
        next.disposal = Some(ArmedDisposal {
            receipt,
            terminal: end,
            deadline,
        });
        Ok(Arm::Propose {
            next: Box::new(next),
            attempt,
            born: None,
        })
    }

    pub fn confirm_disposal(
        state: &ErasureState,
        attempt: ArmAttempt,
        monotonic_end_ns: u64,
    ) -> Result<ErasureState, ArmRefusal> {
        let mut next = state.clone();
        let armed = next.disposal.as_mut().ok_or(ArmRefusal::ReplacedAttempt)?;
        armed.deadline = attempt.confirm(armed.deadline, monotonic_end_ns)?;
        Ok(next)
    }

    pub fn dispose_plan<R>(
        state: &ErasureState,
        now_micros: i64,
        live_roots: impl IntoIterator<Item = ClipRoot<R>>,
    ) -> Option<Vec<ClipOp<R>>> {
        let due = state.disposal()?.deadline().acknowledged_at()?;
        (now_micros >= due).then(|| {
            live_roots
                .into_iter()
                .filter(|root| root.fork_cut.is_none())
                .map(|root| ClipOp::EndDisposed(root.root))
                .collect()
        })
    }

    fn disposal_inventory_matches(ledger: &crate::State, plan: &DisposalPlan) -> bool {
        let planned: BTreeSet<_> = plan
            .destroy
            .iter()
            .chain(plan.retain.keys())
            .copied()
            .collect();
        key_generations(ledger)
            .map(|(generation, _)| generation)
            .eq(planned)
    }

    pub struct DisposalAuthorization<'a> {
        ledger: &'a crate::State,
        terminal: TerminalReadback,
        deadline: i64,
    }

    impl DisposalAuthorization<'_> {
        pub fn authorizes(&self, ledger: &crate::State) -> bool {
            std::ptr::eq(self.ledger, ledger)
        }

        pub fn terminal(&self) -> TerminalReadback {
            self.terminal
        }

        pub fn deadline(&self) -> i64 {
            self.deadline
        }
    }

    pub fn authorize_disposal<'a>(
        installed: crate::Installed<'a>,
        state: &ErasureState,
        now_micros: i64,
    ) -> Option<DisposalAuthorization<'a>> {
        let ledger = installed.state;
        let (disposal, deadline) = due_disposal(state, ledger, now_micros)?;
        Some(DisposalAuthorization {
            ledger,
            terminal: disposal.terminal,
            deadline,
        })
    }

    fn due_disposal<'a>(
        state: &'a ErasureState,
        ledger: &crate::State,
        now_micros: i64,
    ) -> Option<(&'a ArmedDisposal, i64)> {
        let disposal = state.disposal()?;
        let deadline = disposal.deadline().acknowledged_at()?;
        (state.identity == ledger.database()
            && now_micros >= deadline
            && ledger.head() == disposal.terminal.final_database_position
            && disposal_inventory_matches(ledger, disposal.plan_receipt().plan()))
        .then_some((disposal, deadline))
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    pub struct DisposalCompletion {
        pub plan: DisposalPlan,
        pub final_database_position: u64,
        pub terminal_digest: crate::Digest,
        pub deadline: i64,
        pub settlement_versions: BTreeMap<u64, u64>,
        pub qualified: bool,
    }

    pub fn disposal_completion(
        state: &ErasureState,
        ledger: &crate::State,
        now_micros: i64,
        settlement_version: impl FnMut(crate::Name) -> Option<u64>,
    ) -> Option<DisposalCompletion> {
        let (disposal, deadline) = due_disposal(state, ledger, now_micros)?;
        if ledger
            .roots()
            .any(|(_, root)| !matches!(root.owner, crate::Owner::Fork(_)))
        {
            return None;
        }
        let plan = disposal.plan_receipt().plan();
        let settlement_versions = settlement_versions(ledger, &plan.destroy, settlement_version)?;
        Some(DisposalCompletion {
            plan: plan.clone(),
            final_database_position: disposal.terminal.final_database_position,
            terminal_digest: disposal.terminal.terminal_digest,
            deadline,
            settlement_versions,
            qualified: state.profile == ErasureProfile::Qualified,
        })
    }

    pub fn backup_erased(
        in_domain: bool,
        cut: u64,
        erase_at: u64,
        bound_reached: bool,
        clipped: bool,
    ) -> bool {
        in_domain && cut < erase_at && (bound_reached || clipped)
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub struct ArmPolicy {
        budget_ns_scaled: u128,
        minimum_rate: u128,
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub enum ArmRefusal {
        DeadlineTooShort,
        Exhausted,
        AlreadyConfirmed,
        AnotherErasure,
        MixedEraseBounds,
        ReplacedAttempt,
        MonotonicClockRegressed,
        Late,
    }

    impl ArmPolicy {
        pub fn for_lease(
            lease_micros: u64,
            drift_ppm: u32,
            wall_error_micros: u64,
        ) -> Result<Self, ArmRefusal> {
            let min_rate = PPM
                .checked_sub(u128::from(drift_ppm))
                .filter(|rate| *rate > 0)
                .ok_or(ArmRefusal::DeadlineTooShort)?;
            let delay_after_skew = (DEFAULT_ERASURE_DELAY_MICROS as u128)
                .checked_sub(2 * u128::from(wall_error_micros))
                .ok_or(ArmRefusal::DeadlineTooShort)?;
            let budget_micros_scaled = (delay_after_skew * min_rate)
                .checked_sub(u128::from(lease_micros) * PPM)
                .filter(|margin| *margin > 0)
                .ok_or(ArmRefusal::DeadlineTooShort)?;
            Ok(Self {
                budget_ns_scaled: budget_micros_scaled * NANOS_PER_MICRO,
                minimum_rate: min_rate,
            })
        }

        pub fn commit_slack_micros(self) -> u64 {
            (self.budget_ns_scaled / (NANOS_PER_MICRO * self.minimum_rate)) as u64
        }
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub struct ArmSample {
        pub wall_micros: i64,
        pub monotonic_ns: u64,
    }

    #[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
    pub struct CommittedErase {
        pub database_id: HistoryDatabaseId,
        pub position: u64,
        pub digest: [u8; 32],
    }

    /// Call with the batch and stored digest from the same applied log record.
    pub fn committed_batch_erase<V>(
        database_id: HistoryDatabaseId,
        position: Pos,
        stored_digest: crate::Digest,
        batch: &rtdb_types::kernel::Batch<V>,
    ) -> Result<Option<(Erase, CommittedErase)>, ArmRefusal> {
        let mut operations = batch.ops.iter().filter_map(|operation| match operation {
            Op::Erase { scope, bound } => Some((scope, *bound)),
            _ => None,
        });
        let Some((first, bound)) = operations.next() else {
            return Ok(None);
        };
        let mut scopes = vec![first];
        for (scope, scope_bound) in operations {
            if scope_bound != bound {
                return Err(ArmRefusal::MixedEraseBounds);
            }
            scopes.push(scope);
        }
        if bound > position {
            return Err(ArmRefusal::MixedEraseBounds);
        }
        let scope = Scope::from_entities(scopes.into_iter().flat_map(|scope| {
            scope
                .iids
                .iter()
                .copied()
                .map(|iid| (scope.table.clone(), iid))
        }));
        let erase = Erase {
            at: position.0,
            scope,
            bound: bound.0,
        };
        let readback = CommittedErase {
            database_id,
            position: position.0,
            digest: stored_digest,
        };
        Ok(Some((erase, readback)))
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    struct Proposal {
        erase: CommittedErase,
        attempt: u64,
        due_micros: i64,
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub struct Deadline {
        proposal: Proposal,
        ready: bool,
    }

    impl Deadline {
        pub fn proposed_at(self) -> i64 {
            self.proposal.due_micros
        }

        pub fn acknowledged_at(self) -> Option<i64> {
            self.ready.then_some(self.proposed_at())
        }

        /// The log port supplies a conservative lower bound on true commit time for this record.
        pub fn certify_commit_bound(
            self,
            committed: CommittedErase,
            commit_not_before_micros: i64,
            policy: ArmPolicy,
        ) -> Option<i64> {
            if self.proposal.erase != committed {
                return None;
            }
            let deadline = self.acknowledged_at()?;
            let end = i128::from(commit_not_before_micros)
                + i128::from(DEFAULT_ERASURE_DELAY_MICROS)
                + i128::from(policy.commit_slack_micros());
            (i128::from(deadline) <= end).then_some(deadline)
        }

        fn deadline_image(self) -> DeadlineImage {
            DeadlineImage {
                identity: self.proposal.erase,
                attempt: self.proposal.attempt,
                due_micros: self.proposed_at(),
                acknowledged: self.ready,
            }
        }
    }

    impl DeadlineImage {
        fn restored_deadline(self) -> Deadline {
            Deadline {
                proposal: Proposal {
                    erase: self.identity,
                    attempt: self.attempt,
                    due_micros: self.due_micros,
                },
                ready: self.acknowledged,
            }
        }
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub struct ArmAttempt {
        proposal: Proposal,
        lease_and_skew: ArmPolicy,
        monotonic_start_ns: u64,
    }

    impl ArmAttempt {
        pub fn propose(
            erase: CommittedErase,
            previous: Option<Deadline>,
            sample: ArmSample,
            policy: ArmPolicy,
        ) -> Result<(Deadline, Self), ArmRefusal> {
            let due_micros = sample
                .wall_micros
                .checked_add(DEFAULT_ERASURE_DELAY_MICROS)
                .ok_or(ArmRefusal::Exhausted)?;
            let proposal = match previous {
                None => Proposal {
                    erase,
                    attempt: 0,
                    due_micros,
                },
                Some(previous) if previous.proposal.erase != erase => {
                    return Err(ArmRefusal::AnotherErasure);
                }
                Some(previous) if previous.ready => return Err(ArmRefusal::AlreadyConfirmed),
                Some(previous) => Proposal {
                    erase,
                    attempt: previous
                        .proposal
                        .attempt
                        .checked_add(1)
                        .ok_or(ArmRefusal::Exhausted)?,
                    due_micros: rearm_due(previous.proposed_at(), due_micros),
                },
            };
            Ok((
                Deadline {
                    proposal,
                    ready: false,
                },
                Self {
                    proposal,
                    lease_and_skew: policy,
                    monotonic_start_ns: sample.monotonic_ns,
                },
            ))
        }

        /// The end stamp is taken after acknowledgement of the exact proposal CAS.
        pub fn confirm(
            self,
            installed: Deadline,
            monotonic_end_ns: u64,
        ) -> Result<Deadline, ArmRefusal> {
            if installed.proposal != self.proposal {
                return Err(ArmRefusal::ReplacedAttempt);
            }
            if installed.ready {
                return Ok(installed);
            }
            let elapsed_ns = monotonic_end_ns
                .checked_sub(self.monotonic_start_ns)
                .ok_or(ArmRefusal::MonotonicClockRegressed)?;
            if !arm_timely(elapsed_ns, self.lease_and_skew.budget_ns_scaled) {
                return Err(ArmRefusal::Late);
            }
            Ok(Deadline {
                ready: true,
                ..installed
            })
        }
    }

    #[derive(Clone, Copy, Debug)]
    pub struct TimedErase<'a> {
        pub erase: &'a Erase,
        pub due_micros: i64,
    }

    pub fn withheld(
        armed: &[TimedErase<'_>],
        inherited: &[InheritedErase],
        cut: u64,
        applied: u64,
        now_micros: i64,
        mut meets: impl FnMut(&Scope) -> bool,
    ) -> Option<u64> {
        for arm in armed {
            if should_withhold(
                cut,
                applied,
                arm.erase.at,
                now_micros,
                arm.due_micros,
                false,
            ) && meets(&arm.erase.scope)
            {
                return Some(arm.erase.at);
            }
        }
        for arm in inherited {
            if should_withhold(
                cut,
                applied,
                arm.op.origin.position,
                now_micros,
                arm.due_micros,
                true,
            ) && meets(&arm.op.scope)
            {
                return Some(arm.op.origin.position);
            }
        }
        None
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    pub struct InheritedOp {
        pub origin: CommittedErase,
        pub scope: Scope,
        pub bound: u64,
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    pub struct InheritedErase {
        pub op: InheritedOp,
        pub due_micros: i64,
    }

    pub fn inherited_for(
        erase: &Erase,
        origin: CommittedErase,
        due_micros: i64,
        fork_at: u64,
        meets_prefix: impl FnOnce(&Scope, u64) -> bool,
    ) -> Option<InheritedErase> {
        let bound = inherited_bound(erase.bound, fork_at);
        (origin.position == erase.at && meets_prefix(&erase.scope, bound)).then(|| InheritedErase {
            op: InheritedOp {
                origin,
                scope: erase.scope.clone(),
                bound,
            },
            due_micros,
        })
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub enum AppendRefusal<'a> {
        PendingInherited(&'a InheritedOp),
        UnexpectedInherited,
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub struct ChangedInheritedErase(pub CommittedErase);

    pub fn pull_inherited(
        state: &ErasureState,
        observed: impl IntoIterator<Item = InheritedErase>,
        already_committed: &BTreeSet<CommittedErase>,
    ) -> Result<ErasureState, ChangedInheritedErase> {
        let mut next = state.clone();
        next.inherited
            .retain(|pending| !already_committed.contains(&pending.op.origin));
        for observed in observed {
            let origin = observed.op.origin;
            if origin.database_id == state.identity || observed.op.bound > origin.position {
                return Err(ChangedInheritedErase(origin));
            }
            let same_coordinate = |other: CommittedErase| {
                other.database_id == origin.database_id && other.position == origin.position
            };
            if already_committed.contains(&origin) {
                continue;
            }
            if already_committed.iter().copied().any(same_coordinate) {
                return Err(ChangedInheritedErase(origin));
            }
            if let Some(pending) = next
                .inherited
                .iter_mut()
                .find(|item| same_coordinate(item.op.origin))
            {
                if observed.op != pending.op {
                    return Err(ChangedInheritedErase(origin));
                }
                pending.due_micros = pending.due_micros.max(observed.due_micros);
            } else {
                next.inherited.push(observed);
            }
        }
        Ok(next)
    }

    pub fn admit_append<'a>(
        pending: &'a [InheritedErase],
        inherited: Option<&InheritedOp>,
    ) -> Result<(), AppendRefusal<'a>> {
        match (pending.first(), inherited) {
            (None, None) => Ok(()),
            (None, Some(_)) => Err(AppendRefusal::UnexpectedInherited),
            (Some(first), Some(op)) if first.op == *op => Ok(()),
            (Some(first), _) => Err(AppendRefusal::PendingInherited(&first.op)),
        }
    }

    pub fn fork_domain<DatabaseId: Ord>(
        source: DatabaseId,
        databases: impl IntoIterator<Item = DatabaseId>,
        reaches_scope: impl FnMut(&DatabaseId) -> bool,
    ) -> BTreeSet<DatabaseId> {
        databases
            .into_iter()
            .filter(reaches_scope)
            .chain(std::iter::once(source))
            .collect()
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    pub struct CondemnedKey {
        grant: crate::Grant,
        domain: crate::DatabaseId,
        generation: u64,
    }

    impl rtdb_types::kernel::RetirementGrant for CondemnedKey {
        fn condemned_key(&self) -> KeyName {
            KeyName { domain: self.domain, generation: self.generation }
        }
    }

    impl CondemnedKey {
        pub fn from_committed(
            state: &crate::State,
            grant: crate::Grant,
        ) -> Result<Self, crate::Refusal> {
            let &crate::Name::Key(KeyName { domain, generation }) = grant.name() else {
                return Err(crate::Refusal::InvalidGrant);
            };
            if state.retry_grant(grant.name()).as_ref() != Some(&grant) {
                return Err(crate::Refusal::InvalidGrant);
            }
            Ok(Self {
                grant,
                domain,
                generation,
            })
        }

        pub fn grant(&self) -> &crate::Grant {
            &self.grant
        }
        pub fn domain(&self) -> crate::DatabaseId {
            self.domain
        }
        pub fn generation(&self) -> u64 {
            self.generation
        }
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    pub enum LedgerArmRefusal {
        Erasure(ArmRefusal),
        Ledger(crate::Refusal),
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    pub enum LedgerArm {
        Acknowledged(i64),
        Propose {
            ledger: Box<crate::State>,
            erase: Box<ErasureState>,
            attempt: ArmAttempt,
        },
    }

    pub fn plan_committed_arm(
        installed: crate::Installed<'_>,
        state: &ErasureState,
        erase: Erase,
        readback: CommittedErase,
        sample: ArmSample,
        policy: ArmPolicy,
    ) -> Result<Arm, LedgerArmRefusal> {
        let ledger = installed.state;
        if state.identity != ledger.database() {
            return Err(LedgerArmRefusal::Ledger(crate::Refusal::WrongKeyDomain));
        }
        if readback.position > ledger.head() {
            return Err(LedgerArmRefusal::Ledger(crate::Refusal::BeyondHead {
                head: ledger.head(),
            }));
        }
        arm(state, erase, readback, sample, policy).map_err(LedgerArmRefusal::Erasure)
    }

    pub fn arm_in_ledger(
        installed: crate::Installed<'_>,
        state: &ErasureState,
        producer: crate::DatabaseId,
        erase: Erase,
        readback: CommittedErase,
        sample: ArmSample,
        policy: ArmPolicy,
    ) -> Result<LedgerArm, LedgerArmRefusal> {
        let ledger = installed.state;
        match plan_committed_arm(installed, state, erase, readback, sample, policy)? {
            Arm::Acknowledged(due) => Ok(LedgerArm::Acknowledged(due)),
            Arm::Propose {
                next,
                attempt,
                born,
            } => {
                let ledger = match born {
                    Some(generation) => ledger
                        .allocate_key(installed, producer, ledger.database(), generation)
                        .map_err(LedgerArmRefusal::Ledger)?,
                    None => ledger.clone(),
                };
                Ok(LedgerArm::Propose {
                    ledger: Box::new(ledger),
                    erase: next,
                    attempt,
                })
            }
        }
    }

    #[cfg(test)]
    mod tests {
        use rtdb_types::kernel::{Edge, Settled};
        use super::*;

        const IDENTITY: ErasureIdentity = HistoryDatabaseId([1; 32]);

        const ERASE: CommittedErase = CommittedErase {
            database_id: IDENTITY,
            position: 9,
            digest: [2; 32],
        };

        fn sample(wall_micros: i64, monotonic_ns: u64) -> ArmSample {
            ArmSample {
                wall_micros,
                monotonic_ns,
            }
        }

        fn scope() -> Scope {
            Scope::from_entities([(TableRef::new("public", "people"), Iid([1; 16]))])
        }

        #[test]
        fn erase_readback_unions_resolved_entities_at_one_bound() {
            use rtdb_types::kernel::{Batch, EraseScope};

            let people = TableRef::new("public", "people");
            let books = TableRef::new("public", "books");
            let at = Pos(9);
            let mut batch = Batch::<()> {
                t: rtdb_types::Timestamp(10),
                ops: vec![
                    Op::Erase {
                        scope: EraseScope {
                            table: people.clone(),
                            iids: vec![Iid([1; 16])],
                        },
                        bound: at,
                    },
                    Op::Erase {
                        scope: EraseScope {
                            table: books.clone(),
                            iids: vec![Iid([2; 16])],
                        },
                        bound: at,
                    },
                    Op::Erase {
                        scope: EraseScope {
                            table: people.clone(),
                            iids: vec![Iid([1; 16]), Iid([3; 16])],
                        },
                        bound: at,
                    },
                ],
                key: None,
                intake: None,
            };
            let (erase, readback) = committed_batch_erase(IDENTITY, at, ERASE.digest, &batch)
                .unwrap()
                .unwrap();
            assert_eq!(readback, ERASE);
            assert_eq!(
                erase.scope.iids(&people),
                Some(&[Iid([1; 16]), Iid([3; 16])].into())
            );
            assert_eq!(erase.scope.iids(&books), Some(&[Iid([2; 16])].into()));
            if let Op::Erase { bound, .. } = &mut batch.ops[1] {
                *bound = Pos(8);
            }
            assert_eq!(
                committed_batch_erase(IDENTITY, at, ERASE.digest, &batch),
                Err(ArmRefusal::MixedEraseBounds)
            );
            batch.ops.clear();
            assert_eq!(
                committed_batch_erase(IDENTITY, at, ERASE.digest, &batch),
                Ok(None)
            );
        }

        #[test]
        fn erase_arm_reserves_the_next_key_in_the_same_ledger_proposal() {
            let domain = IDENTITY;
            let producer = HistoryDatabaseId([7; 32]);
            let mut ledger = crate::install(&crate::State::new(domain), 3).unwrap();
            let state = ErasureState::new(IDENTITY, 5, ErasureProfile::Qualified);
            let erase = Erase {
                at: ERASE.position,
                scope: scope(),
                bound: ERASE.position,
            };
            let policy = ArmPolicy::for_lease(30_000_000, 1_000, 1_000_000).unwrap();
            let installed = ledger.require_installed(3).unwrap();
            assert!(matches!(
                arm_in_ledger(
                    installed,
                    &state,
                    producer,
                    erase.clone(),
                    ERASE,
                    sample(0, 0),
                    policy
                ),
                Err(LedgerArmRefusal::Ledger(crate::Refusal::BeyondHead {
                    head: 0
                }))
            ));

            ledger.head = ERASE.position;
            let installed = ledger.require_installed(3).unwrap();
            let mut other_history = ERASE;
            other_history.database_id.0[31] ^= 1;
            assert!(matches!(
                arm_in_ledger(
                    installed,
                    &state,
                    producer,
                    erase.clone(),
                    other_history,
                    sample(0, 0),
                    policy,
                ),
                Err(LedgerArmRefusal::Erasure(ArmRefusal::AnotherErasure))
            ));
            let LedgerArm::Propose {
                ledger: next,
                erase: armed,
                ..
            } = arm_in_ledger(
                installed,
                &state,
                producer,
                erase,
                ERASE,
                sample(0, 0),
                policy,
            )
            .unwrap()
            else {
                panic!()
            };
            assert_eq!(armed.current(), 6);
            let key = key_name(domain, armed.current());
            assert!(!ledger.allocations.contains_key(&key));
            assert_eq!(next.allocations[&key].producer, producer);
            assert!(next.retry_grant(key).is_none());
        }

        #[test]
        fn erase_rearms_one_generation_and_acknowledges_the_confirmed_deadline_on_retry() {
            let erase = Erase {
                at: ERASE.position,
                scope: scope(),
                bound: ERASE.position,
            };
            let policy = ArmPolicy::for_lease(30_000_000, 1_000, 1_000_000).unwrap();
            let Arm::Propose {
                next: first,
                attempt,
                born: Some(6),
            } = arm(
                &ErasureState::new(IDENTITY, 5, ErasureProfile::Qualified),
                erase.clone(),
                ERASE,
                sample(0, 0),
                policy,
            )
            .unwrap()
            else {
                panic!()
            };
            assert_eq!(
                confirm_arm(&first, attempt, 90_000_000_000),
                Err(ArmRefusal::Late)
            );
            let Arm::Propose {
                next: second,
                attempt,
                born: None,
            } = arm(
                &first,
                erase.clone(),
                ERASE,
                sample(90_000_000, 90_000_000_000),
                policy,
            )
            .unwrap()
            else {
                panic!()
            };
            assert_eq!(second.current(), 6);
            assert_eq!(second.armed()[&ERASE.position].from, 5);
            let confirmed = confirm_arm(&second, attempt, 90_000_000_001).unwrap();
            assert_eq!(
                arm(
                    &confirmed,
                    erase,
                    ERASE,
                    sample(91_000_000, 91_000_000_000),
                    policy
                ),
                Ok(Arm::Acknowledged(210_000_000))
            );
        }

        #[test]
        fn erase_rotation_rejects_tainted_publications_and_covers_the_live_inventory() {
            let erase = Erase {
                at: ERASE.position,
                scope: scope(),
                bound: ERASE.position,
            };
            let policy = ArmPolicy::for_lease(30_000_000, 1_000, 1_000_000).unwrap();
            let Arm::Propose { next, attempt, .. } = arm(
                &ErasureState::new(IDENTITY, 5, ErasureProfile::Qualified),
                erase,
                ERASE,
                sample(0, 0),
                policy,
            )
            .unwrap() else {
                panic!()
            };
            let state = confirm_arm(&next, attempt, 1).unwrap();
            let people = TableRef::new("public", "people");
            let books = TableRef::new("public", "books");
            let unrelated = [TableCoverage {
                table: &books,
                first_position: 1,
                iid_range: None,
            }];
            let dirty = [TableCoverage {
                table: &people,
                first_position: 1,
                iid_range: None,
            }];
            let rewritten = [TableCoverage {
                table: &people,
                first_position: ERASE.position,
                iid_range: None,
            }];
            let live = [
                (1, Summary::Opaque),
                (2, Summary::Known(&unrelated)),
                (3, Summary::Known(&dirty)),
            ]
            .into();
            let plan = plan_rotation(&state, &live).unwrap();
            assert_eq!(plan.rewrite(), &[1, 3].into());
            assert_eq!(plan.rewrap(), &[2].into());

            let mut manifest = BTreeMap::new();
            manifest.insert(
                1,
                ManifestEntry {
                    wrapped_under: 6,
                    summary: Summary::Opaque,
                },
            );
            assert_eq!(
                admit_publish(&state, &manifest, None),
                Err(PublishRefusal::Tainted(&1))
            );
            let replacements = [(1, BTreeSet::new()), (3, [4].into())].into();
            manifest.clear();
            manifest.insert(
                4,
                ManifestEntry {
                    wrapped_under: 6,
                    summary: Summary::Known(&rewritten),
                },
            );
            assert_eq!(
                admit_publish(&state, &manifest, Some((&plan, &replacements))),
                Err(PublishRefusal::Uncovered(&2))
            );
            manifest.insert(
                2,
                ManifestEntry {
                    wrapped_under: 6,
                    summary: Summary::Known(&unrelated),
                },
            );
            assert_eq!(
                record_rotation(&state, 8, &manifest, &plan, &replacements),
                Err(PublishRefusal::StalePlan)
            );
            let recorded = record_rotation(&state, 12, &manifest, &plan, &replacements).unwrap();
            let mut late = BTreeMap::from([(
                1,
                ManifestEntry {
                    wrapped_under: 5,
                    summary: Summary::Known(&dirty),
                },
            )]);
            assert_eq!(
                admit_publish(&recorded, &late, None),
                Err(PublishRefusal::StaleGeneration(&1))
            );
            late.get_mut(&1).unwrap().wrapped_under = 6;
            assert_eq!(
                admit_publish(&recorded, &late, None),
                Err(PublishRefusal::Tainted(&1))
            );
            assert_eq!(clip_cut(&state, ERASE.position, 120_000_000), None);
            assert_eq!(clip_cut(&recorded, ERASE.position, 119_999_999), None);
            assert_eq!(clip_cut(&recorded, ERASE.position, 120_000_000), Some(12));
        }

        #[test]
        fn erase_receipt_requires_clip_settlement_and_matching_history() {
            use std::ops::RangeInclusive;

            use crate::{
                Cuts, EdgeSet, Edges, Name, Owner, RecoveryEdges, RootId,
                SourcePosition, SourceWatermarks, Src, State, Target, advance_head, create, grant,
                install, retain, retain_recovery, settle,
            };

            struct Edgeless(BTreeMap<Src, SourcePosition>);

            impl SourceWatermarks for Edgeless {
                fn intake_at(&self, _: &Src, _: u64) -> Option<SourcePosition> {
                    None
                }
            }

            impl Edges for Edgeless {
                fn catalog(&self, _: RangeInclusive<u64>) -> EdgeSet {
                    EdgeSet::Known(Vec::new())
                }
                fn replica(&self, _: RangeInclusive<u64>) -> EdgeSet {
                    EdgeSet::Known(Vec::new())
                }
                fn source(&self, _: &Src, _: RangeInclusive<SourcePosition>) -> EdgeSet {
                    EdgeSet::Known(Vec::new())
                }
                fn source_heads(&self) -> Option<&BTreeMap<Src, SourcePosition>> {
                    Some(&self.0)
                }
            }

            struct Checkpoint(Edge);

            impl RecoveryEdges for Checkpoint {
                fn cover_edges(&self) -> EdgeSet {
                    EdgeSet::Known(vec![self.0.clone()])
                }
            }

            let edges = Edgeless(BTreeMap::new());
            let database = IDENTITY;
            let producer = HistoryDatabaseId([27; 32]);
            let older = key_name(database, 3);
            let old = key_name(database, 5);
            let next_key = key_name(database, 6);
            let checkpoint_manifest = Edge {
                name: Name::Obj(rtdb_types::kernel::ObjectName {
                    database_id: producer,
                    seq: 1,
                }),
                digest: [9; 32],
            };
            let mut ledger = install(&State::new(database), 1).unwrap();
            for generation in [3, 5, 6] {
                ledger = ledger
                    .allocate_key(
                        ledger.require_installed(1).unwrap(),
                        producer,
                        database,
                        generation,
                    )
                    .unwrap();
            }
            ledger = advance_head(ledger.require_installed(1).unwrap(), &edges, 13).unwrap();
            ledger = create(
                &ledger,
                &edges,
                producer,
                &checkpoint_manifest.name,
                checkpoint_manifest.digest,
                &[Edge {
                    name: next_key.clone(),
                    digest: [0; 32],
                }],
            )
            .unwrap();
            ledger = retain(
                ledger.require_installed(1).unwrap(),
                &edges,
                Owner::Hold(1),
                RootId(1),
                Target {
                    names: [old.clone()].into(),
                    cuts: Some(Cuts::point(8)),
                    from: None,
                },
            )
            .unwrap();
            let fork = Owner::Fork(HistoryDatabaseId([83; 32]));
            ledger = retain(
                ledger.require_installed(1).unwrap(),
                &edges,
                fork,
                RootId(3),
                Target {
                    names: [old.clone()].into(),
                    cuts: Some(Cuts::point(8)),
                    from: None,
                },
            )
            .unwrap();
            ledger = retain_recovery(
                ledger.require_installed(1).unwrap(),
                &edges,
                2,
                RootId(2),
                12,
                &Checkpoint(checkpoint_manifest.clone()),
            )
            .unwrap();

            let erase = Erase {
                at: ERASE.position,
                scope: scope(),
                bound: ERASE.position,
            };
            let policy = ArmPolicy::for_lease(30_000_000, 1_000, 1_000_000).unwrap();
            let Arm::Propose { next, attempt, .. } = arm(
                &ErasureState::new(IDENTITY, 5, ErasureProfile::Qualified),
                erase,
                ERASE,
                sample(0, 0),
                policy,
            )
            .unwrap() else {
                panic!()
            };
            let armed = confirm_arm(&next, attempt, 1).unwrap();
            let fork_history = HistoryDatabaseId([83; 32]);
            assert_eq!(
                fork_domain_in_ledger(&armed, &ledger, &edges),
                Ok([IDENTITY, fork_history].into())
            );
            let disposal = plan_disposal_in_ledger(&ledger, &edges).unwrap();
            assert_eq!(disposal.retain, [(5, [fork_history].into())].into());
            assert_eq!(disposal.destroy, [3, 6].into());
            assert_eq!(
                key_generations(&ledger)
                    .map(|(generation, _)| generation)
                    .collect::<Vec<_>>(),
                [3, 5, 6]
            );
            let manifest = BTreeMap::<Name, _>::new();
            let plan = plan_rotation(&armed, &BTreeMap::<Name, _>::new()).unwrap();
            let readback = RotationReadback {
                database_id: IDENTITY,
                through: 12,
                generation: 6,
                manifest: checkpoint_manifest.name,
                manifest_digest: checkpoint_manifest.digest,
            };
            assert_eq!(
                record_applied_rotation(
                    &armed,
                    &ledger,
                    &edges,
                    RotationReadback {
                        manifest_digest: [8; 32],
                        ..readback.clone()
                    },
                    &manifest,
                    &plan,
                    &BTreeMap::new(),
                ),
                Err(PublishRefusal::StalePlan)
            );
            let rotated = record_applied_rotation(
                &armed,
                &ledger,
                &edges,
                readback,
                &manifest,
                &plan,
                &BTreeMap::new(),
            )
            .unwrap();
            assert_eq!(
                record_clip(&rotated, &ledger, 9, 120_000_000, [5].into()),
                Err(EraseProgressError::ClipPending)
            );
            assert!(
                grant(
                    ledger.require_installed(1).unwrap(),
                    &edges,
                    std::slice::from_ref(&old)
                )
                .1
                .is_empty()
            );

            let plan = EraseClip {
                at: 9,
                now_micros: 120_000_000,
            };
            let installed = ledger.require_installed(1).unwrap();
            assert_eq!(
                clip_in_ledger(installed, &rotated, &edges, plan.clone(), &BTreeMap::new()),
                Err(EraseProgressError::ForkNeedsRetarget(RootId(3)))
            );
            let mut retargets: BTreeMap<_, _> = [(
                RootId(3),
                ForkRetarget {
                    replacement: RootId(4),
                    target: Target {
                        names: [old.clone()].into(),
                        cuts: Some(Cuts::point(12)),
                        from: None,
                    },
                },
            )]
            .into();
            assert_eq!(
                clip_in_ledger(installed, &rotated, &edges, plan.clone(), &retargets),
                Err(EraseProgressError::DirtyRetarget(RootId(3)))
            );
            retargets.get_mut(&RootId(3)).unwrap().target.names = [next_key.clone()].into();
            let (proposal, clipped) =
                clip_for_commit(installed, &rotated, &edges, plan.clone(), &retargets).unwrap();
            assert!(proposal.for_snapshot(&ledger.clone()).is_none());
            let (proposal, _) =
                clip_for_commit(installed, &rotated, &edges, plan, &retargets).unwrap();
            let ledger = proposal.for_snapshot(&ledger).unwrap();
            assert!(
                ledger
                    .roots()
                    .any(|(id, root)| (id, root.owner) == (RootId(4), fork))
            );
            assert!(!ledger.roots().any(|(id, _)| id == RootId(3)));
            assert_eq!(
                ledger.allocations[&old].status,
                crate::AllocationStatus::Released
            );
            assert_eq!(
                ledger.allocations[&next_key].status,
                crate::AllocationStatus::Allocated
            );
            assert!(clipped_key_candidates(&rotated, &ledger).is_empty());
            assert_eq!(
                clipped_key_candidates(&clipped, &ledger),
                [older.clone(), old.clone()].into()
            );
            let mut incomplete = clipped.erasure_image();
            incomplete.armed.get_mut(&9).unwrap().scoped_generations = Some([5].into());
            assert_eq!(
                ErasureState::restore_erasure(&ledger, IDENTITY, incomplete),
                Err(EraseRestoreError::InvalidArm(9))
            );
            assert!(clipped_key_candidates(&clipped, &State::new(producer)).is_empty());
            assert!(receipt(&clipped, &ledger, 9, |_| Some(10)).is_none());
            let (granted, grants) = grant(
                ledger.require_installed(1).unwrap(),
                &edges,
                std::slice::from_ref(&old),
            );
            assert!(receipt(&clipped, &granted, 9, |_| Some(10)).is_none());
            assert_eq!(
                clipped_key_candidates(&clipped, &granted),
                [older.clone(), old].into()
            );
            let ledger = settle(&granted, &grants[0], Settled::Deleted).unwrap();
            assert_eq!(
                clipped_key_candidates(&clipped, &ledger),
                [older.clone()].into()
            );
            assert!(receipt(&clipped, &ledger, 9, |_| Some(10)).is_none());
            let (ledger, grants) = grant(ledger.require_installed(1).unwrap(), &edges, &[older]);
            let ledger = settle(&ledger, &grants[0], Settled::Deleted).unwrap();
            assert!(clipped_key_candidates(&clipped, &ledger).is_empty());
            let receipt = receipt(&clipped, &ledger, 9, |_| Some(10)).unwrap();
            assert_eq!(receipt.settlements, BTreeMap::from([(3, 10), (5, 10)]));
            assert_eq!(
                status(&clipped, 9, 121_000_000, 1_000_000),
                Some(EraseStatus::Overdue(ErasePhase::Receipt))
            );

            let digest = |bytes: &[u8]| {
                let mut digest = [0u8; 32];
                for (i, &byte) in bytes.iter().enumerate() {
                    digest[i % 32] ^= byte;
                }
                digest
            };
            let operation = receipt.erasure_op::<()>(digest);
            assert!(CommittedReceipt::from_erasure_op(ERASE, 12, 6, 12, &operation).is_none());
            let committed =
                CommittedReceipt::from_erasure_op(ERASE, 12, 6, 13, &operation).unwrap();
            assert_eq!(
                committed.stored_evidence(),
                (13, digest(&receipt.canonical_bytes()))
            );
            assert_eq!(
                record_receipt(
                    &clipped,
                    &ledger,
                    CommittedReceipt {
                        rotation_generation: 5,
                        ..committed
                    },
                    |_| Some(10),
                    digest
                ),
                Err(EraseProgressError::ReceiptMismatch)
            );
            let complete =
                record_receipt(&clipped, &ledger, committed, |_| Some(10), digest).unwrap();
            assert_eq!(
                status(&complete, 9, 121_000_000, 1_000_000),
                Some(EraseStatus::Complete {
                    evidence: committed.evidence,
                    qualified: true
                })
            );
            let progress = erasure_progress(&complete, 9, 121_000_000, 1_000_000).unwrap();
            assert_eq!(progress.deadline, Some(120_000_000));
            assert_eq!(progress.profile, ErasureProfile::Qualified);
            assert_eq!(
                record_receipt(&complete, &ledger, committed, |_| Some(10), digest),
                Ok(complete.clone())
            );
            assert_eq!(
                ErasureState::restore_erasure(&granted, IDENTITY, complete.erasure_image()),
                Err(EraseRestoreError::InvalidArm(9))
            );
            assert_eq!(
                ErasureState::restore_erasure(&ledger, IDENTITY, complete.erasure_image()),
                Ok(complete)
            );
        }

        #[test]
        fn erase_disposal_arms_from_terminal_readback_and_preserves_fork_roots() {
            let db_writer = HistoryDatabaseId([7; 32]);
            let plan = disposal_inventory(10, [2, 3, 4], |key| {
                (key == 2).then_some(db_writer).into_iter().collect()
            });
            assert_eq!(plan.destroy, [3, 4].into());
            assert_eq!(plan.retain, [(2, [db_writer].into())].into());
            let operation = plan.disposal_op::<()>(IDENTITY, |_| [8; 32]);
            assert!(
                DisposalRecord::from_readback(plan.clone(), 11, [2; 32], &operation, |_| [9; 32])
                    .is_none()
            );
            let receipt =
                DisposalRecord::from_readback(plan, 11, [2; 32], &operation, |_| [8; 32]).unwrap();
            let end = TerminalReadback {
                database_id: IDENTITY,
                final_database_position: 11,
                last_record_digest: [2; 32],
                terminal_digest: [3; 32],
            };
            assert!(
                disposal_receipt(
                    &receipt,
                    TerminalReadback {
                        final_database_position: 12,
                        ..end
                    }
                )
                .is_none()
            );
            assert_eq!(disposal_receipt(&receipt, end), Some(&receipt));

            let policy = ArmPolicy::for_lease(30_000_000, 1_000, 1_000_000).unwrap();
            let Arm::Propose {
                next,
                attempt,
                born: None,
            } = arm_disposal(
                &ErasureState::new(IDENTITY, 4, ErasureProfile::Qualified),
                receipt,
                end,
                sample(10_000_000, 500),
                policy,
            )
            .unwrap()
            else {
                panic!()
            };
            let confirmed = confirm_disposal(&next, attempt, 501).unwrap();
            let roots = [
                ClipRoot {
                    root: 1,
                    reaches_pre_rotation: false,
                    fork_cut: None,
                },
                ClipRoot {
                    root: 2,
                    reaches_pre_rotation: true,
                    fork_cut: Some(5),
                },
            ];
            assert_eq!(dispose_plan(&next, 130_000_000, roots.clone()), None);
            assert_eq!(dispose_plan(&confirmed, 129_999_999, roots.clone()), None);
            assert_eq!(
                dispose_plan(&confirmed, 130_000_000, roots),
                Some(vec![ClipOp::EndDisposed(1)])
            );

            use crate::{AllocationStatus, State, install};

            let writer = HistoryDatabaseId([31; 32]);
            let mut ledger = install(&State::new(IDENTITY), 1).unwrap();
            ledger.head = end.final_database_position;
            for generation in [2, 3, 4] {
                ledger = ledger
                    .allocate_key(
                        ledger.require_installed(1).unwrap(),
                        writer,
                        IDENTITY,
                        generation,
                    )
                    .unwrap();
            }
            assert!(disposal_completion(&confirmed, &ledger, 130_000_000, |_| Some(7)).is_none());
            assert!(
                authorize_disposal(ledger.require_installed(1).unwrap(), &next, 130_000_000)
                    .is_none()
            );
            assert!(
                authorize_disposal(
                    ledger.require_installed(1).unwrap(),
                    &confirmed,
                    129_999_999
                )
                .is_none()
            );
            let authority = authorize_disposal(
                ledger.require_installed(1).unwrap(),
                &confirmed,
                130_000_000,
            )
            .unwrap();
            assert!(authority.authorizes(&ledger));
            assert!(!authority.authorizes(&ledger.clone()));
            assert_eq!(authority.terminal(), end);
            assert_eq!(authority.deadline(), 130_000_000);
            for generation in [3, 4] {
                ledger
                    .allocations
                    .get_mut(&key_name(IDENTITY, generation))
                    .unwrap()
                    .status = AllocationStatus::Settled;
            }
            assert!(disposal_completion(&confirmed, &ledger, 129_999_999, |_| Some(7)).is_none());
            let completed =
                disposal_completion(&confirmed, &ledger, 130_000_000, |_| Some(7)).unwrap();
            assert_eq!(completed.settlement_versions, [(3, 7), (4, 7)].into());
            assert_eq!(completed.plan.retain, [(2, [db_writer].into())].into());
            assert_eq!(completed.terminal_digest, end.terminal_digest);
            let wrong_inventory = ledger
                .allocate_key(ledger.require_installed(1).unwrap(), writer, IDENTITY, 5)
                .unwrap();
            assert!(
                disposal_completion(&confirmed, &wrong_inventory, 130_000_000, |_| Some(7))
                    .is_none()
            );
        }

        #[test]
        fn erase_arm_replaces_a_slow_attempt_and_preserves_a_confirmed_deadline() {
            let policy = ArmPolicy::for_lease(30_000_000, 1_000, 1_000_000).unwrap();
            let (first, slow) = ArmAttempt::propose(ERASE, None, sample(0, 0), policy).unwrap();
            assert_eq!(first.acknowledged_at(), None);
            assert_eq!(slow.confirm(first, 90_000_000_000), Err(ArmRefusal::Late));

            let (second, fast) = ArmAttempt::propose(
                ERASE,
                Some(first),
                sample(90_000_000, 90_000_000_000),
                policy,
            )
            .unwrap();
            assert_eq!(
                slow.confirm(second, 90_000_000_000),
                Err(ArmRefusal::ReplacedAttempt)
            );
            assert_eq!(second.proposed_at(), 210_000_000);
            let confirmed = fast.confirm(second, 90_000_000_001).unwrap();
            assert_eq!(confirmed.acknowledged_at(), Some(210_000_000));
            assert!(matches!(
                ArmAttempt::propose(
                    ERASE,
                    Some(confirmed),
                    sample(100_000_000, 100_000_000_000),
                    policy
                ),
                Err(ArmRefusal::AlreadyConfirmed)
            ));
        }

        #[test]
        fn erase_arm_budget_accounts_for_slow_writer_and_slow_reader_clocks() {
            let policy = ArmPolicy::for_lease(30_000_000, 1_000, 1_000_000).unwrap();
            let (deadline, arm) = ArmAttempt::propose(ERASE, None, sample(0, 0), policy).unwrap();
            assert!(arm.confirm(deadline, 87_882_000_000).is_ok());
            assert_eq!(arm.confirm(deadline, 87_882_000_001), Err(ArmRefusal::Late));
            assert_eq!(
                ArmPolicy::for_lease(30_000_000, 250_000, 40_000_000),
                Err(ArmRefusal::DeadlineTooShort)
            );
        }

        #[test]
        fn erase_commit_deadline_certificate_needs_more_than_a_timely_cas() {
            let policy = ArmPolicy::for_lease(30_000_000, 1_000, 1_000_000).unwrap();
            let slack = policy.commit_slack_micros() as i64;
            assert_eq!(slack, 87_969_969);
            let (pending, attempt) =
                ArmAttempt::propose(ERASE, None, sample(slack, 0), policy).unwrap();
            assert_eq!(pending.certify_commit_bound(ERASE, 0, policy), None);
            let timed = attempt.confirm(pending, 1).unwrap();
            assert_eq!(
                timed.certify_commit_bound(ERASE, 0, policy),
                Some(slack + 120_000_000)
            );
            assert_eq!(
                timed.certify_commit_bound(
                    CommittedErase {
                        digest: [3; 32],
                        ..ERASE
                    },
                    0,
                    policy
                ),
                None
            );
            let (pending, attempt) =
                ArmAttempt::propose(ERASE, None, sample(slack + 1, 0), policy).unwrap();
            let acknowledged = attempt.confirm(pending, 1).unwrap();
            assert_eq!(acknowledged.acknowledged_at(), Some(slack + 120_000_001));
            assert_eq!(acknowledged.certify_commit_bound(ERASE, 0, policy), None);
        }

        #[test]
        fn erase_arm_proof_cannot_confirm_a_different_commit_at_the_same_wall_time() {
            let policy = ArmPolicy::for_lease(30_000_000, 1_000, 1_000_000).unwrap();
            let sample = sample(0, 0);
            let (first, attempt) = ArmAttempt::propose(ERASE, None, sample, policy).unwrap();
            let other = CommittedErase {
                position: 10,
                ..ERASE
            };
            let (second, _) = ArmAttempt::propose(other, None, sample, policy).unwrap();
            assert_eq!(attempt.confirm(second, 1), Err(ArmRefusal::ReplacedAttempt));
            assert_eq!(
                ArmAttempt::propose(other, Some(first), sample, policy),
                Err(ArmRefusal::AnotherErasure)
            );
        }

        #[test]
        fn erase_lagging_and_inherited_reads_refuse_only_the_touched_scope_after_deadline() {
            let erase = Erase {
                at: 9,
                scope: scope(),
                bound: 9,
            };
            let armed = [TimedErase {
                erase: &erase,
                due_micros: 500,
            }];
            let inherited = [inherited_for(&erase, ERASE, 500, 7, |_, _| true).unwrap()];
            let table = TableRef::new("public", "people");
            let touched = |scope: &Scope| {
                scope
                    .iids(&table)
                    .is_some_and(|iids| iids.contains(&Iid([1; 16])))
            };
            assert_eq!(withheld(&armed, &[], 9, 8, 499, touched), None);
            assert_eq!(withheld(&armed, &[], 9, 8, 500, touched), Some(9));
            assert_eq!(withheld(&armed, &[], 9, 9, 500, touched), None);
            assert_eq!(withheld(&armed, &[], 8, 9, 500, touched), Some(9));
            assert_eq!(withheld(&[], &inherited, 19, 19, 500, touched), Some(9));
            assert_eq!(withheld(&armed, &inherited, 8, 8, 500, |_| false), None);
        }

        #[test]
        fn erase_fork_caps_inherited_material_and_applies_before_ordinary_writes() {
            let erase = Erase {
                at: ERASE.position,
                scope: scope(),
                bound: ERASE.position,
            };
            let inherited = inherited_for(&erase, ERASE, 500, 3, |_, cut| cut > 1).unwrap();
            assert_eq!(inherited.op.bound, 4);
            assert!(inherited_for(&erase, ERASE, 500, 1, |_, _| false).is_none());
            assert_eq!(inherited_bound(u64::MAX, u64::MAX), u64::MAX);

            let pending = [inherited];
            assert_eq!(
                admit_append(&pending, None),
                Err(AppendRefusal::PendingInherited(&pending[0].op))
            );
            assert_eq!(admit_append(&pending, Some(&pending[0].op)), Ok(()));
            assert_eq!(
                admit_append(&[], Some(&pending[0].op)),
                Err(AppendRefusal::UnexpectedInherited)
            );
            assert_eq!(
                fork_domain(1, [1, 2, 3, 4], |db_id| db_id % 2 == 0),
                [1, 2, 4].into()
            );
        }

        #[test]
        fn erase_pull_preserves_pending_order_and_never_resurrects_inherited_commits() {
            let erase = Erase {
                at: ERASE.position,
                scope: scope(),
                bound: ERASE.position,
            };
            let inherited = inherited_for(&erase, ERASE, 500, 7, |_, _| true).unwrap();
            let empty = BTreeSet::new();
            let child = HistoryDatabaseId([5; 32]);
            let state = pull_inherited(
                &ErasureState::new(child, 0, ErasureProfile::Qualified),
                [inherited.clone()],
                &empty,
            )
            .unwrap();
            let later = InheritedErase {
                due_micros: 600,
                ..inherited.clone()
            };
            let state = pull_inherited(&state, [later.clone(), inherited.clone()], &empty).unwrap();
            assert_eq!(state.inherited(), &[later]);
            let mut conflicting = inherited.clone();
            conflicting.op.origin.digest[0] ^= 1;
            let origin = conflicting.op.origin;
            assert_eq!(
                pull_inherited(&state, [conflicting], &empty),
                Err(ChangedInheritedErase(origin))
            );
            let state = pull_inherited(&state, [inherited], &[ERASE].into()).unwrap();
            assert_eq!(admit_append(state.inherited(), None), Ok(()));
        }

        #[test]
        fn erase_differential() {
            let fixtures =
                include_str!("../../../../verification/rtdb/link/areas/erase_kernel/fixtures.tsv");
            let policy = ArmPolicy::for_lease(30_000_000, 1_000, 1_000_000).unwrap();
            assert_eq!(fixtures.lines().count(), 4096);
            for (seed, line) in fixtures.lines().enumerate() {
                let columns: Vec<u64> = line
                    .split('\t')
                    .map(|value| value.parse().unwrap())
                    .collect();
                let [
                    wall,
                    latency,
                    retry_wall,
                    at,
                    cut,
                    applied,
                    fork_cut,
                    touches,
                    inherited,
                    due,
                    rotated,
                    is_fork,
                    final_position,
                    expected_deadline,
                    expected_gate,
                    expected_bound,
                    expected_clip,
                    expected_disposal,
                    expected_backup,
                ]: [u64; 19] = columns.try_into().unwrap();
                let scope = scope();
                let erase = Erase {
                    at,
                    scope,
                    bound: at,
                };
                let readback = CommittedErase {
                    position: at,
                    ..ERASE
                };
                let Arm::Propose { next, attempt, .. } = arm(
                    &ErasureState::new(IDENTITY, 0, ErasureProfile::Qualified),
                    erase.clone(),
                    readback,
                    sample(wall as i64, 0),
                    policy,
                )
                .unwrap() else {
                    panic!()
                };
                let mut state = match confirm_arm(&next, attempt, latency) {
                    Ok(confirmed) => confirmed,
                    Err(ArmRefusal::Late) => {
                        let Arm::Propose {
                            next,
                            attempt,
                            born: None,
                        } = arm(
                            &next,
                            erase.clone(),
                            readback,
                            sample(retry_wall as i64, latency + 1),
                            policy,
                        )
                        .unwrap()
                        else {
                            panic!()
                        };
                        confirm_arm(&next, attempt, latency + 2).unwrap()
                    }
                    Err(error) => panic!("trace {seed}: {error:?}"),
                };
                let rotation = at + 3;
                if rotated == 1 {
                    let live: BTreeMap<u64, Summary<'_>> = BTreeMap::new();
                    let plan = plan_rotation(&state, &live).unwrap();
                    state = record_rotation(
                        &state,
                        rotation,
                        &BTreeMap::new(),
                        &plan,
                        &BTreeMap::new(),
                    )
                    .unwrap();
                }

                let deadline = state.armed()[&at].deadline.acknowledged_at().unwrap();
                let now = deadline - i64::from(due == 0);
                let local = [TimedErase {
                    erase: &erase,
                    due_micros: deadline,
                }];
                let pulled =
                    [inherited_for(&erase, readback, deadline, fork_cut, |_, _| true).unwrap()];
                let gate = if inherited == 1 {
                    withheld(&[], &pulled, cut, applied, now, |_| touches == 1)
                } else {
                    withheld(&local, &[], cut, applied, now, |_| touches == 1)
                };
                let roots = [ClipRoot {
                    root: 1,
                    reaches_pre_rotation: cut < rotation,
                    fork_cut: (is_fork == 1).then_some(fork_cut),
                }];
                let clip = match clip_plan(&state, at, now, roots).as_deref() {
                    Some([ClipOp::RetargetFork { .. }]) => 1,
                    Some([ClipOp::Clip { .. }]) => 2,
                    Some([]) | None => 0,
                    other => panic!("trace {seed}: {other:?}"),
                };
                let record = DisposalRecord {
                    plan: disposal_inventory(rotation, [0, 1], |k| {
                        (k == 0).then_some(IDENTITY).into_iter().collect()
                    }),
                    database_id: IDENTITY,
                    position: rotation + 1,
                    digest: [17; 32],
                };
                let terminal = TerminalReadback {
                    database_id: ERASE.database_id,
                    final_database_position: final_position,
                    last_record_digest: [17; 32],
                    terminal_digest: [18; 32],
                };
                let matches_disposal = disposal_receipt(&record, terminal).is_some();
                let backup = backup_erased(is_fork == 0, cut, at, due == 1, rotated == 1);
                assert_eq!(
                    [
                        deadline as u64,
                        u64::from(gate.is_some()),
                        pulled[0].op.bound,
                        clip,
                        u64::from(matches_disposal),
                        u64::from(backup)
                    ],
                    [
                        expected_deadline,
                        expected_gate,
                        expected_bound,
                        expected_clip,
                        expected_disposal,
                        expected_backup
                    ],
                    "trace {seed}",
                );
            }
        }
    }
}

//! The frozen member census of one fence lineage rebuild and its durable disposal receipts.
//!
//! A passive register directory keyed by the operator's rebuild identity.
//! The census head binds the identity to one fence actor and lineage name, and each take writes its members under its
//! own take number, so a racing or interrupted take can never overwrite the members of the take that froze.
//! A frozen census is immutable apart from each member's disposal, which advances Pending, Disposing, Frozen, Disposed by CAS
//! and keeps the first receipt for the life of the Cell.
//! Terminal disposal of a database removes its enrollment directory entries and never touches a census.

use std::collections::BTreeSet;

use rtdb_effects::{page_read, plan::drive};
use rtdb_store::register::{CasOutcome, Cell, Pool, Register, RegisterStore, Tagged};
use rtdb_typed::fence::{FenceActor, FenceLineageName, FenceNamespace};
use rtdb_value::{coord::{DatabaseId, Version}, error::{Anomaly, Result}, page::PageSize};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{invalid_record, register_error, registers_unavailable};
use crate::records::ControlFamily;

const CENSUS: &str = "census";
const HEAD: &str = "head";
const TAKE: &str = "take";

/// The upper bound of one census page.
pub const MAX_CENSUS_PAGE: usize = 1024;

/// The operator's rebuild identity and the one lineage it names.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FenceRebuildIdentity {
    pub rebuild: Uuid,
    pub actor: FenceActor,
    pub lineage: FenceLineageName,
}

impl FenceRebuildIdentity {
    pub fn namespace(&self) -> FenceNamespace {
        FenceNamespace::of_lineage(self.actor, &self.lineage)
    }
}

/// Whether the census has been frozen at its ordered cut.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum CensusState {
    /// Bound to its lineage; no take has frozen yet.
    Taking,
    /// Taken once under the frozen lineage; the member set never changes again.
    Frozen { members: u64, taken_at_millis: i64 },
}

/// A member's standing at the census cut, with exactly the facts that standing has.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum MemberStanding {
    /// A born head the Cell routes under a name: an attached database.
    Routed { pool: Pool, writer_epoch: u64 },
    /// A born head no route names: a parked fork child awaiting Attach or DiscardFork.
    Unrouted { pool: Pool, writer_epoch: u64 },
    /// Enrolled before the freeze, with no born head observed at the cut.
    Unborn,
    /// A terminal head whose directory entries terminal disposal has not yet removed.
    Ended { pool: Pool },
}

/// What one member's disposal did, recorded once and returned to every retry.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum DisposalKind {
    /// The census disposal dropped the member.
    Dropped,
    /// The member was already terminal when its disposal ran.
    AlreadyEnded,
    /// The member's reservation was permanently retired before birth.
    RetiredUnborn,
}

/// How a member that was already ended had ended, as its head states it.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum MemberEnd {
    Dropped,
    /// A terminal seal, whose order names the databases that carry the data on.
    TerminalSeal,
    Split,
    /// A declared loss.
    Lost { successor: DatabaseId },
}

/// A member's durable disposal receipt.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DisposalReceipt {
    pub kind: DisposalKind,
    /// The Drop's legal unreadability deadline; present exactly for [`DisposalKind::Dropped`].
    pub unreadable_by_micros: Option<i64>,
    pub caller_label: Vec<u8>,
    pub disposed_at_millis: i64,
    /// How the member had ended, only for [`DisposalKind::AlreadyEnded`]. `None` where its head did not say, and in a receipt
    /// from before this was kept.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end: Option<MemberEnd>,
}

/// A member whose writer was suspended. No hold can be committed to it until a resume, so the owner of the holds looks at
/// them now, and its decision names `writer_epoch`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FrozenMember {
    pub caller_label: Vec<u8>,
    /// The epoch that the suspension names, and that the Drop names.
    pub writer_epoch: u64,
    /// The version of the suspension's fence. A decision that read a list of holds carries it.
    pub fence_version: Version,
    pub frozen_at_millis: i64,
    /// The first order of the Drop bound this issuance time. Every retry replays the same lifecycle receipt key.
    pub drop_issued_at_millis: Option<i64>,
}

/// One member's disposal progress.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum MemberDisposal {
    Pending,
    /// The first disposal bound its caller label. The member's writer is not known to be frozen yet.
    Disposing { caller_label: Vec<u8> },
    /// The member is suspended and waits for the decision of the owner of its legal holds.
    Frozen(FrozenMember),
    Disposed(DisposalReceipt),
}

/// One certified member of a frozen census.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CensusMember {
    pub database: DatabaseId,
    pub standing: MemberStanding,
    /// Every ledger of the lineage this member is enrolled under or inherited.
    pub ledgers: BTreeSet<DatabaseId>,
    pub disposal: MemberDisposal,
}

impl CensusMember {
    pub fn pending(database: DatabaseId, standing: MemberStanding, ledgers: BTreeSet<DatabaseId>) -> Self {
        Self { database, standing, ledgers, disposal: MemberDisposal::Pending }
    }
}

/// One page of a census in ascending database order.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CensusPage {
    pub identity: FenceRebuildIdentity,
    pub state: CensusState,
    pub members: Vec<CensusMember>,
    pub next_after: Option<DatabaseId>,
}

/// The next step of one member's disposal.
#[derive(Debug, Eq, PartialEq)]
pub enum DisposalStep {
    /// The first receipt, returned unchanged.
    Settled(CensusMember),
    /// The disposal is bound to this caller label and has not settled.
    Run(CensusMember),
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct HeldCensus {
    identity: FenceRebuildIdentity,
    take: u64,
    state: CensusState,
}

/// A passive directory of rebuild censuses over the cell's conditional register store.
#[derive(Clone)]
pub struct FenceCensus {
    heads: Register<HeldCensus>,
    members: Register<CensusMember>,
    cell: Cell,
}

impl FenceCensus {
    pub fn new(store: RegisterStore, cell: Cell) -> Self {
        let family = ControlFamily::FenceRebuild.declaration();
        Self { heads: Register::new(store.clone(), family), members: Register::new(store, family), cell }
    }

    fn head_key(&self, rebuild: Uuid) -> Result<rtdb_store::register::RegisterKey> {
        self.heads.key(self.cell.as_str(), &[CENSUS, &rebuild.simple().to_string(), HEAD])
    }

    fn take_segment(take: u64) -> String {
        format!("{take:020}")
    }

    fn member_key(&self, rebuild: Uuid, take: u64, database: DatabaseId) -> Result<rtdb_store::register::RegisterKey> {
        self.members.key(self.cell.as_str(), &[CENSUS, &rebuild.simple().to_string(), TAKE, &Self::take_segment(take), &database.hex()])
    }

    fn take_prefix(&self, rebuild: Uuid, take: u64) -> Result<rtdb_store::register::RegisterPrefix> {
        self.members.prefix(self.cell.as_str(), &[CENSUS, &rebuild.simple().to_string(), TAKE, &Self::take_segment(take)])
    }

    async fn held(&self, rebuild: Uuid) -> Result<Option<Tagged<HeldCensus>>> {
        self.heads.read(&self.head_key(rebuild)?).await.map_err(register_error)
    }

    /// The lineage a rebuild identity is bound to; an unknown identity is refused.
    pub async fn identity(&self, rebuild: Uuid) -> Result<FenceRebuildIdentity> {
        Ok(self.held(rebuild).await?.ok_or_else(rebuild_unknown)?.value.identity)
    }

    /// Binds the rebuild identity to its lineage before any rebuild effect, or confirms the same binding.
    /// A rebuild identity already bound to another actor or lineage name is refused.
    pub async fn bind(&self, identity: &FenceRebuildIdentity) -> Result<CensusState> {
        let key = self.head_key(identity.rebuild)?;
        loop {
            if let Some(held) = self.held(identity.rebuild).await? {
                if held.value.identity != *identity {
                    return Err(rebuild_conflict("The rebuild identity names another fence lineage"));
                }
                return Ok(held.value.state);
            }
            let fresh = HeldCensus { identity: identity.clone(), take: 0, state: CensusState::Taking };
            if let CasOutcome::Applied(_) = self.heads.create(&key, &fresh).await.map_err(register_error)? {
                return Ok(CensusState::Taking);
            }
        }
    }

    /// Freezes `members` as the census of `identity` at `taken_at_millis`, unless a take already froze.
    /// The caller holds the lineage's drain admission, so no enrollment can join the lineage while it takes.
    /// Each take claims a fresh take number before writing, and only the take whose claim is still current freezes.
    pub async fn freeze(
        &self, identity: &FenceRebuildIdentity, members: Vec<CensusMember>, taken_at_millis: i64,
    ) -> Result<CensusState> {
        let key = self.head_key(identity.rebuild)?;
        let held = self.held(identity.rebuild).await?.ok_or_else(registers_unavailable)?;
        if held.value.identity != *identity {
            return Err(rebuild_conflict("The rebuild identity names another fence lineage"));
        }
        if let CensusState::Frozen { .. } = held.value.state {
            return Ok(held.value.state);
        }
        let take = held.value.take.checked_add(1).ok_or_else(invalid_record)?;
        let claim = HeldCensus { take, ..held.value.clone() };
        let CasOutcome::Applied(claimed) = self.heads.cas(&key, Some(&held.tag), &claim).await.map_err(register_error)? else {
            return self.settled_take(identity).await;
        };
        let mut count = 0u64;
        let mut previous = None;
        for member in members {
            if previous.is_some_and(|previous| previous >= member.database) || member.disposal != MemberDisposal::Pending {
                return Err(invalid_record());
            }
            previous = Some(member.database);
            let member_key = self.member_key(identity.rebuild, take, member.database)?;
            if let CasOutcome::Conflict = self.members.create(&member_key, &member).await.map_err(register_error)? {
                return Err(invalid_record());
            }
            count += 1;
        }
        let frozen = HeldCensus { state: CensusState::Frozen { members: count, taken_at_millis }, ..claim };
        match self.heads.cas(&key, Some(&claimed), &frozen).await.map_err(register_error)? {
            CasOutcome::Applied(_) => Ok(frozen.state),
            CasOutcome::Conflict => self.settled_take(identity).await,
        }
    }

    /// A take that lost its claim succeeds only if another take froze the same identity.
    async fn settled_take(&self, identity: &FenceRebuildIdentity) -> Result<CensusState> {
        match self.held(identity.rebuild).await? {
            Some(held) if held.value.identity == *identity && matches!(held.value.state, CensusState::Frozen { .. }) =>
                Ok(held.value.state),
            Some(held) if held.value.identity != *identity =>
                Err(rebuild_conflict("The rebuild identity names another fence lineage")),
            _ => Err(registers_unavailable()),
        }
    }

    /// One page of the census in ascending database order after `after`.
    /// An unknown rebuild identity is refused; a census still taking answers its binding with no members.
    pub async fn page(&self, rebuild: Uuid, after: Option<DatabaseId>, limit: usize) -> Result<CensusPage> {
        let held = self.held(rebuild).await?.ok_or_else(rebuild_unknown)?.value;
        let CensusState::Frozen { .. } = held.state else {
            return Ok(CensusPage { identity: held.identity, state: held.state, members: Vec::new(), next_after: None });
        };
        let limit = limit.clamp(1, MAX_CENSUS_PAGE);
        let prefix = self.take_prefix(rebuild, held.take)?;
        let after = after.map(|after| self.member_key(rebuild, held.take, after)).transpose()?;
        let listed = drive(
            page_read::begin(after.as_ref().map(|key| key.as_str()), PageSize(limit)),
            |asked| self.members.list_page(&prefix, asked.after, asked.count),
        ).await.map_err(register_error)?;
        let database_of = |key: &String| {
            key.strip_prefix(prefix.as_str()).and_then(super::parse_database).ok_or_else(invalid_record)
        };
        let next_after = listed.resume().map(database_of).transpose()?;
        let mut members = Vec::with_capacity(limit);
        for key in listed.into_items() {
            let database = database_of(&key)?;
            let member = self.members.read(&self.member_key(rebuild, held.take, database)?).await.map_err(register_error)?
                .ok_or_else(invalid_record)?.value;
            if member.database != database { return Err(invalid_record()); }
            members.push(member);
        }
        Ok(CensusPage { identity: held.identity, state: held.state, members, next_after })
    }

    async fn frozen_member(&self, rebuild: Uuid, database: DatabaseId) -> Result<(rtdb_store::register::RegisterKey, Tagged<CensusMember>)> {
        let held = self.held(rebuild).await?.ok_or_else(rebuild_unknown)?.value;
        let CensusState::Frozen { .. } = held.state else { return Err(census_unsettled("The rebuild census is not frozen yet")) };
        let key = self.member_key(rebuild, held.take, database)?;
        let member = self.members.read(&key).await.map_err(register_error)?.ok_or_else(rebuild_unknown)?;
        Ok((key, member))
    }

    /// Binds a member's disposal to `caller_label` once, or returns the bound step for an identical retry.
    /// A retry under another label is refused and changes nothing.
    pub async fn begin_disposal(
        &self, rebuild: Uuid, database: DatabaseId, caller_label: &[u8],
    ) -> Result<DisposalStep> {
        loop {
            let (key, held) = self.frozen_member(rebuild, database).await?;
            match &held.value.disposal {
                MemberDisposal::Disposed(receipt) if receipt.caller_label == caller_label => {
                    return Ok(DisposalStep::Settled(held.value));
                }
                MemberDisposal::Disposing { caller_label: bound } | MemberDisposal::Frozen(FrozenMember { caller_label: bound, .. })
                    if bound == caller_label =>
                {
                    return Ok(DisposalStep::Run(held.value));
                }
                MemberDisposal::Disposed(_) | MemberDisposal::Disposing { .. } | MemberDisposal::Frozen(_) => {
                    return Err(rebuild_conflict("The member's disposal is bound to another caller label"));
                }
                MemberDisposal::Pending => {
                    let bound = MemberDisposal::Disposing { caller_label: caller_label.to_vec() };
                    let member = CensusMember { disposal: bound, ..held.value.clone() };
                    if let CasOutcome::Applied(_) = self.members.cas(&key, Some(&held.tag), &member).await.map_err(register_error)? {
                        return Ok(DisposalStep::Run(member));
                    }
                }
            }
        }
    }

    /// Records that the member is suspended at `writer_epoch`, with its fence at `fence_version`. A member found frozen at the same epoch
    /// stays as it is, with the Drop that was ordered over it: that Drop may still end the member, and its receipt then says who
    /// did. A resume retires the epoch and refuses that Drop for good. The next freeze has a later epoch, and its Drop is a new
    /// order with a receipt of its own.
    pub async fn record_frozen(
        &self, rebuild: Uuid, database: DatabaseId, caller_label: &[u8], writer_epoch: u64, fence_version: Version, now_millis: i64,
    ) -> Result<CensusMember> {
        loop {
            let (key, held) = self.frozen_member(rebuild, database).await?;
            match &held.value.disposal {
                MemberDisposal::Disposed(first) if first.caller_label == caller_label => return Ok(held.value),
                MemberDisposal::Frozen(frozen) if frozen.caller_label == caller_label && frozen.writer_epoch == writer_epoch => {
                    return Ok(held.value);
                }
                MemberDisposal::Disposing { caller_label: bound } | MemberDisposal::Frozen(FrozenMember { caller_label: bound, .. })
                    if bound == caller_label => {}
                MemberDisposal::Pending | MemberDisposal::Disposing { .. } | MemberDisposal::Frozen(_) | MemberDisposal::Disposed(_) => {
                    return Err(rebuild_conflict("The member's disposal is bound to another caller label"));
                }
            }
            let member = CensusMember {
                disposal: MemberDisposal::Frozen(FrozenMember {
                    caller_label: caller_label.to_vec(), writer_epoch, fence_version, frozen_at_millis: now_millis, drop_issued_at_millis: None,
                }),
                ..held.value.clone()
            };
            if let CasOutcome::Applied(_) = self.members.cas(&key, Some(&held.tag), &member).await.map_err(register_error)? {
                return Ok(member);
            }
        }
    }

    /// Orders the Drop of a frozen member once and answers its issuance time. `writer_epoch` is the frozen epoch that the
    /// hold decision was taken over. A decision from before the freeze cannot name it.
    pub async fn order_drop(
        &self, rebuild: Uuid, database: DatabaseId, caller_label: &[u8], writer_epoch: u64, now_millis: i64,
    ) -> Result<i64> {
        loop {
            let (key, held) = self.frozen_member(rebuild, database).await?;
            let frozen = match &held.value.disposal {
                MemberDisposal::Frozen(frozen) if frozen.caller_label == caller_label => frozen,
                MemberDisposal::Pending | MemberDisposal::Disposing { .. } => {
                    return Err(census_unsettled("The member is not frozen yet. Freeze it without a hold decision, and then look at its holds"));
                }
                MemberDisposal::Frozen(_) | MemberDisposal::Disposed(_) => {
                    return Err(rebuild_conflict("The member's disposal is bound to another caller label"));
                }
            };
            if frozen.writer_epoch != writer_epoch {
                return Err(rebuild_conflict("The hold decision names another writer epoch than the one that is frozen"));
            }
            if let Some(issued) = frozen.drop_issued_at_millis { return Ok(issued); }
            let ordered = FrozenMember { drop_issued_at_millis: Some(now_millis), ..frozen.clone() };
            let member = CensusMember { disposal: MemberDisposal::Frozen(ordered), ..held.value.clone() };
            if let CasOutcome::Applied(_) = self.members.cas(&key, Some(&held.tag), &member).await.map_err(register_error)? {
                return Ok(now_millis);
            }
        }
    }

    /// Records the first receipt of a bound disposal and returns the settled member.
    pub async fn settle_disposal(&self, rebuild: Uuid, database: DatabaseId, receipt: DisposalReceipt) -> Result<CensusMember> {
        loop {
            let (key, held) = self.frozen_member(rebuild, database).await?;
            match &held.value.disposal {
                MemberDisposal::Disposed(first) if first.caller_label == receipt.caller_label => return Ok(held.value),
                MemberDisposal::Disposing { caller_label } | MemberDisposal::Frozen(FrozenMember { caller_label, .. })
                    if *caller_label == receipt.caller_label =>
                {
                    let member = CensusMember { disposal: MemberDisposal::Disposed(receipt.clone()), ..held.value.clone() };
                    if let CasOutcome::Applied(_) = self.members.cas(&key, Some(&held.tag), &member).await.map_err(register_error)? {
                        return Ok(member);
                    }
                }
                MemberDisposal::Pending | MemberDisposal::Disposing { .. } | MemberDisposal::Frozen(_) | MemberDisposal::Disposed(_) => {
                    return Err(rebuild_conflict("The member's disposal is bound to another caller label"));
                }
            }
        }
    }
}

pub fn rebuild_conflict(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_typed::errors::FENCE_REBUILD_CONFLICT, message)
}

pub fn rebuild_unknown() -> Anomaly {
    Anomaly::from_code(rtdb_typed::errors::FENCE_REBUILD_UNKNOWN, "No fence rebuild census names this rebuild and database")
}

pub fn census_unsettled(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_typed::errors::FENCE_CENSUS_UNSETTLED, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::error::{BusyKind, ConflictKind, Kind, NotFoundKind};

    fn identity(rebuild: u128, lineage: &str) -> FenceRebuildIdentity {
        FenceRebuildIdentity {
            rebuild: Uuid::from_u128(rebuild),
            actor: FenceActor::new([5; 32]),
            lineage: FenceLineageName::new(lineage).unwrap(),
        }
    }

    fn member(byte: u8, standing: MemberStanding) -> CensusMember {
        CensusMember::pending(DatabaseId([byte; 16]), standing, BTreeSet::from([DatabaseId([1; 16])]))
    }

    fn routed() -> MemberStanding {
        MemberStanding::Routed { pool: Pool::new("blue"), writer_epoch: 3 }
    }

    #[tokio::test]
    async fn a_rebuild_identity_binds_one_lineage_and_freezes_once() {
        let census = FenceCensus::new(RegisterStore::in_memory(), Cell::new("cell"));
        let first = identity(1, "installation-a");
        assert_eq!(census.bind(&first).await.unwrap(), CensusState::Taking);
        assert_eq!(census.bind(&first).await.unwrap(), CensusState::Taking);
        let reused = census.bind(&identity(1, "installation-b")).await.unwrap_err();
        assert_eq!(reused.kind, Kind::Conflict(ConflictKind::FenceRebuildConflict));

        let taking = census.page(first.rebuild, None, 10).await.unwrap();
        assert_eq!((taking.state, taking.members.len()), (CensusState::Taking, 0));

        let frozen = census.freeze(&first, vec![member(2, routed()), member(3, MemberStanding::Unborn)], 70).await.unwrap();
        assert_eq!(frozen, CensusState::Frozen { members: 2, taken_at_millis: 70 });
        let later = census.freeze(&first, vec![member(4, routed())], 90).await.unwrap();
        assert_eq!(later, frozen, "a frozen census never takes again");
        let page = census.page(first.rebuild, None, 10).await.unwrap();
        assert_eq!(page.members.iter().map(|member| member.database).collect::<Vec<_>>(), vec![DatabaseId([2; 16]), DatabaseId([3; 16])]);

        let unknown = census.page(Uuid::from_u128(9), None, 10).await.unwrap_err();
        assert_eq!(unknown.kind, Kind::NotFound(NotFoundKind::FenceRebuildUnknown));
    }

    #[tokio::test]
    async fn census_pages_advance_in_database_order() {
        let census = FenceCensus::new(RegisterStore::in_memory(), Cell::new("cell"));
        let id = identity(1, "installation-a");
        census.bind(&id).await.unwrap();
        census.freeze(&id, (2..7).map(|byte| member(byte, routed())).collect(), 1).await.unwrap();
        let first = census.page(id.rebuild, None, 2).await.unwrap();
        assert_eq!(first.next_after, Some(DatabaseId([3; 16])));
        let second = census.page(id.rebuild, first.next_after, 2).await.unwrap();
        assert_eq!(second.members.first().unwrap().database, DatabaseId([4; 16]));
        let last = census.page(id.rebuild, Some(DatabaseId([5; 16])), 2).await.unwrap();
        assert_eq!((last.members.len(), last.next_after), (1, None));
    }

    #[tokio::test]
    async fn an_unsorted_or_disposed_take_is_refused() {
        let census = FenceCensus::new(RegisterStore::in_memory(), Cell::new("cell"));
        let id = identity(1, "installation-a");
        census.bind(&id).await.unwrap();
        assert!(census.freeze(&id, vec![member(3, routed()), member(2, routed())], 1).await.is_err());
        let mut disposed = member(4, routed());
        disposed.disposal = MemberDisposal::Disposing { caller_label: vec![1] };
        assert!(census.freeze(&id, vec![disposed], 1).await.is_err());
        assert_eq!(census.freeze(&id, vec![member(5, routed())], 2).await.unwrap(),
            CensusState::Frozen { members: 1, taken_at_millis: 2 });
        let page = census.page(id.rebuild, None, 10).await.unwrap();
        assert_eq!(page.members, vec![member(5, routed())], "only the take that froze is the census");
    }

    #[tokio::test]
    async fn a_drop_is_ordered_only_over_the_epoch_that_the_member_is_frozen_at() {
        let census = FenceCensus::new(RegisterStore::in_memory(), Cell::new("cell"));
        let id = identity(1, "installation-a");
        census.bind(&id).await.unwrap();
        census.freeze(&id, vec![member(2, routed()), member(3, routed())], 1).await.unwrap();
        let (database, conflict) = (DatabaseId([2; 16]), Kind::Conflict(ConflictKind::FenceRebuildConflict));
        census.begin_disposal(id.rebuild, database, b"label").await.unwrap();
        assert_eq!(census.order_drop(id.rebuild, database, b"label", 4, 5).await.unwrap_err().kind,
            Kind::Busy(BusyKind::FenceCensusUnsettled), "a decision from before the freeze orders nothing");

        let frozen = census.record_frozen(id.rebuild, database, b"label", 4, Version(40), 6).await.unwrap();
        assert_eq!(census.record_frozen(id.rebuild, database, b"label", 4, Version(40), 7).await.unwrap(), frozen, "a retry keeps the first freeze");
        assert_eq!(census.page(id.rebuild, None, 10).await.unwrap().members, vec![frozen, member(3, routed())],
            "an operator reads which member waits, and the others go on");
        assert_eq!(census.order_drop(id.rebuild, database, b"label", 3, 8).await.unwrap_err().kind, conflict);
        assert_eq!(census.order_drop(id.rebuild, database, b"other", 4, 8).await.unwrap_err().kind, conflict);
        assert_eq!(census.order_drop(id.rebuild, database, b"label", 4, 8).await.unwrap(), 8);
        assert_eq!(census.order_drop(id.rebuild, database, b"label", 4, 9).await.unwrap(), 8, "a retry replays the first issuance time");
        let MemberDisposal::Frozen(again) = census.record_frozen(id.rebuild, database, b"label", 4, Version(40), 10).await.unwrap().disposal
        else { panic!("the member waits for its Drop") };
        assert_eq!(again.drop_issued_at_millis, Some(8), "a call without the order keeps the Drop that may still end the member");
        assert_eq!(census.order_drop(id.rebuild, database, b"label", 4, 11).await.unwrap(), 8);

        // It was resumed, and frozen again at a newer epoch.
        census.record_frozen(id.rebuild, database, b"label", 9, Version(40), 20).await.unwrap();
        assert_eq!(census.order_drop(id.rebuild, database, b"label", 4, 21).await.unwrap_err().kind, conflict,
            "the decision over the first freeze is stale");
        assert_eq!(census.order_drop(id.rebuild, database, b"label", 9, 22).await.unwrap(), 22);
    }

    #[tokio::test]
    async fn a_disposal_keeps_its_first_receipt_and_refuses_another_label() {
        let census = FenceCensus::new(RegisterStore::in_memory(), Cell::new("cell"));
        let id = identity(1, "installation-a");
        census.bind(&id).await.unwrap();
        let database = DatabaseId([2; 16]);
        assert_eq!(census.begin_disposal(id.rebuild, database, b"label").await.unwrap_err().kind,
            Kind::Busy(BusyKind::FenceCensusUnsettled), "no disposal before the census freezes");
        census.freeze(&id, vec![member(2, routed())], 1).await.unwrap();

        let DisposalStep::Run(bound) = census.begin_disposal(id.rebuild, database, b"label").await.unwrap()
        else { panic!("a pending member runs its disposal") };
        assert_eq!(census.begin_disposal(id.rebuild, database, b"label").await.unwrap(), DisposalStep::Run(bound));
        assert_eq!(census.begin_disposal(id.rebuild, database, b"other").await.unwrap_err().kind,
            Kind::Conflict(ConflictKind::FenceRebuildConflict));

        let receipt = DisposalReceipt {
            kind: DisposalKind::Dropped, unreadable_by_micros: Some(40), caller_label: b"label".to_vec(), disposed_at_millis: 6, end: None,
        };
        let settled = census.settle_disposal(id.rebuild, database, receipt.clone()).await.unwrap();
        assert_eq!(settled.disposal, MemberDisposal::Disposed(receipt.clone()));
        let later = DisposalReceipt { disposed_at_millis: 99, ..receipt.clone() };
        assert_eq!(census.settle_disposal(id.rebuild, database, later).await.unwrap().disposal,
            MemberDisposal::Disposed(receipt.clone()), "the first receipt is kept");
        let DisposalStep::Settled(again) = census.begin_disposal(id.rebuild, database, b"label").await.unwrap()
        else { panic!("a settled disposal answers its receipt") };
        assert_eq!(again.disposal, MemberDisposal::Disposed(receipt));
        assert_eq!(census.page(id.rebuild, None, 10).await.unwrap().members, vec![again]);

        assert_eq!(census.begin_disposal(id.rebuild, DatabaseId([8; 16]), b"label").await.unwrap_err().kind,
            Kind::NotFound(NotFoundKind::FenceRebuildUnknown), "a database outside the census is unknown");
    }

    #[test]
    fn a_receipt_without_the_kind_of_its_end_still_reads_and_writes_the_same_bytes() {
        let old = r#"{"kind":"AlreadyEnded","unreadable_by_micros":null,"caller_label":[1],"disposed_at_millis":6}"#;
        let read: DisposalReceipt = serde_json::from_str(old).unwrap();
        assert_eq!(read.end, None);
        assert_eq!(serde_json::to_string(&read).unwrap(), old);
        let told = DisposalReceipt { end: Some(MemberEnd::Lost { successor: DatabaseId([4; 16]) }), ..read };
        assert_eq!(serde_json::from_slice::<DisposalReceipt>(&serde_json::to_vec(&told).unwrap()).unwrap(), told);
    }
}

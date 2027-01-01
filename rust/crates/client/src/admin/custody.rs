//! Convergent orders. A receipt is returned only after checking the exact birth or parked cut.
use bytes::Bytes;
use prost::Message;
use rtdb_adapter_api::{
    evidence::{certificate::PageRecord, lineage::LineageEvidence},
    peer::observation::v1 as peer, v1::tables,
};
use rtdb_history::lineage::{Birth, ForkOrigin};
use rtdb_storage_encoding::coord::{Cut, DatabaseId, Version, WriterEpoch};
use rtdb_value::error::{Anomaly, ConflictKind, Kind, NotFoundKind, UnavailableKind, public};

use super::{
    AdminClient, CreateDatabase, DatabaseStatus, EvidenceSettlement, ForkDatabase, OrderKey, Standing,
    SuspendDatabase, Suspension, admin_step, messages, proto,
};
use crate::{TrustBundle, answers::{invalid, malformed}};

/// The signed birth record, including the statement and the lineage that its writer committed to.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BirthReceipt {
    pub birth: Birth,
    pub born_at: Version,
    pub digest: [u8; 32],
    proof: Bytes,
}

impl BirthReceipt {
    pub fn as_bytes(&self) -> &[u8] { &self.proof }

    pub(crate) fn verify(database: DatabaseId, proof: Bytes, trust: &TrustBundle) -> Result<Self, Anomaly> {
        let birth = peer::BirthEvidence::decode(proof.clone()).map_err(|_| malformed())?;
        let verified = trust.replies(database).lineage(&LineageEvidence { birth: Some(birth), ..Default::default() })?;
        if verified.birth.database() != database { return Err(malformed()); }
        Ok(Self { birth: verified.birth, born_at: verified.born_at, digest: verified.birth_digest, proof })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CreateOutcome {
    Created(BirthReceipt),
    AlreadyBorn(BirthReceipt),
    /// Retry this exact order. The first attempt may still be undecided.
    BirthInProgress,
    /// This caller's matching reservation ended unborn.
    IdSpent,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ForkReceipt {
    pub parent_cut: Cut,
    pub birth: BirthReceipt,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ForkOutcome {
    Forked(ForkReceipt),
    ParentCutGone,
    IdSpent,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FrozenWriter {
    pub epoch: WriterEpoch,
    pub fence_cut: Standing,
    pub suspension: Suspension,
    proof: Vec<u8>,
}

impl FrozenWriter {
    /// The original receipt, including the writer's seal when the fence has a record.
    pub fn as_bytes(&self) -> &[u8] { &self.proof }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FreezeOutcome {
    Frozen(FrozenWriter),
    AlreadySuspended(FrozenWriter),
    EpochEnded,
}

/// A pool-signed observation and the independently certified birth of the same database.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VerifiedLineage {
    pub database_id: DatabaseId,
    pub birth: BirthReceipt,
    pub writer_epoch: WriterEpoch,
    pub retained_floor: Version,
    pub head_cut: Cut,
}

impl VerifiedLineage {
    pub(crate) fn observed(
        database_id: DatabaseId, birth: BirthReceipt, retained_floor: Version, epoch: Option<u64>, head: Option<tables::Cut>,
    ) -> Result<Self, Anomaly> {
        let head = head.ok_or_else(malformed)?;
        let position = head.position.ok_or_else(malformed)?;
        let epoch = epoch.ok_or_else(malformed)?;
        let first = birth.birth.created().map_or(0, |(_, writer)| writer.0);
        if !admin_step::lineage_identity(
            birth.birth.database() == database_id, head.database_id.as_ref() == database_id.0, head.time_micros.is_some(),
        )
            || !admin_step::lineage_bounds(epoch, first, position, retained_floor.0, birth.born_at.0)
        { return Err(malformed()); }
        Ok(Self {
            database_id, birth, writer_epoch: WriterEpoch(epoch), retained_floor, head_cut: Cut::new(database_id.0, position),
        })
    }
}

/// The administrator's record of a single-successor seal, bound to the ended head revision.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TerminalEvidence {
    pub database_id: DatabaseId,
    pub head_version: u64,
    pub successor: DatabaseId,
    pub capture_digest: [u8; 32],
    pub evidence_digest: [u8; 32],
    pub final_cut: Standing,
    pub sealed_batch: Option<Vec<u8>>,
    pub retain_for_seconds: u64,
    pub retain_until_micros: Option<i64>,
}

impl AdminClient {
    /// Create or recognize the same signed birth under a caller-chosen id.
    pub async fn create(&self, order: &CreateDatabase, trust: &TrustBundle) -> Result<CreateOutcome, Anomaly> {
        let reply = match self.create_database_reply(order).await {
            Ok(reply) => reply,
            Err(error) => return create_refusal(error),
        };
        created(order, reply, |proof| BirthReceipt::verify(order.database, proof, trust))
    }

    /// The child's writer must have signed exactly the requested parent and version.
    pub async fn fork(&self, order: &ForkDatabase, trust: &TrustBundle) -> Result<ForkOutcome, Anomaly> {
        let mut reply = match self.fork_database_reply(order).await {
            Ok(reply) => reply,
            Err(error) => return fork_refusal(error),
        };
        let Some(proto::named_database::Birth::Forked(proof)) = reply.birth.take() else { return Err(malformed()) };
        messages::named(order.child, &order.name, reply)?;
        let birth = BirthReceipt::verify(order.child, proof.into(), trust).map_err(Anomaly::with_prior_use_unknown)?;
        forked(order, birth)
    }

    /// Freeze only this epoch. An existing suspension carries its own original key and fence, even after an erase.
    pub async fn freeze_writer(
        &self, order: &SuspendDatabase, epoch: WriterEpoch, trust: &TrustBundle,
    ) -> Result<FreezeOutcome, Anomaly> {
        if !admin_step::freeze_epoch(epoch.0) { return Err(invalid("A writer epoch must be positive")); }
        let reply = self.suspend_database_reply(order, Some(epoch.0)).await?;
        frozen(order, epoch, reply, trust).map_err(Anomaly::with_prior_use_unknown)
    }

    /// Inspect an existing single-successor seal through administrative database status.
    /// This checks the ended head and the shape of the record.
    /// It neither issues a seal nor verifies a writer signature.
    /// Administrative authority alone grants no history reads.
    /// Use [`crate::DatabaseEvidence`] for lineage and erasure checks under separate database authority.
    pub async fn seal_terminal(&self, database: DatabaseId) -> Result<EvidenceSettlement<TerminalEvidence>, Anomaly> {
        terminal(database, self.database_status_reply(database).await?)
    }
}

fn create_refusal(error: Anomaly) -> Result<CreateOutcome, Anomaly> {
    use admin_step::CreateRefusal;
    let unavailable = matches!(error.kind, Kind::Unavailable(UnavailableKind::Unavailable));
    match admin_step::create_refusal(error.has_detail(public::BIRTH_ENDED_UNBORN), unavailable) {
        CreateRefusal::Spent => Ok(CreateOutcome::IdSpent),
        CreateRefusal::InProgress => Ok(CreateOutcome::BirthInProgress),
        CreateRefusal::Propagate => Err(error),
    }
}

fn fork_refusal(error: Anomaly) -> Result<ForkOutcome, Anomaly> {
    use admin_step::ForkRefusal;
    let lost = matches!(error.kind,
        Kind::NotFound(NotFoundKind::NotRetained) | Kind::Conflict(ConflictKind::CutUndone | ConflictKind::EraseRetired)
    );
    match admin_step::fork_refusal(error.has_detail(public::FORK_ID_SPENT), error.has_detail(public::CUT_RETIRED), lost) {
        ForkRefusal::Spent => Ok(ForkOutcome::IdSpent),
        ForkRefusal::CutGone => Ok(ForkOutcome::ParentCutGone),
        ForkRefusal::Propagate => Err(error),
    }
}

fn created(
    order: &CreateDatabase, mut reply: proto::NamedDatabase, verify: impl FnOnce(Bytes) -> Result<BirthReceipt, Anomaly>,
) -> Result<CreateOutcome, Anomaly> {
    use proto::named_database::Birth as Answer;
    let birth = reply.birth.take().ok_or_else(malformed)?;
    messages::named(order.database, &order.name, reply)?;
    let (proof, outcome): (_, fn(BirthReceipt) -> CreateOutcome) = match birth {
        Answer::Created(proof) => (proof, CreateOutcome::Created),
        Answer::AlreadyBorn(proof) => (proof, CreateOutcome::AlreadyBorn),
        Answer::Forked(_) => return Err(malformed()),
    };
    let receipt = verify(proof.into()).map_err(Anomaly::with_prior_use_unknown)?;
    let (database, _) = receipt.birth.created().ok_or_else(malformed)?;
    if !admin_step::birth_matches(database == order.database, receipt.birth.statement().bytes() == order.statement) {
        return Err(malformed());
    }
    Ok(outcome(receipt))
}

fn forked(order: &ForkDatabase, birth: BirthReceipt) -> Result<ForkOutcome, Anomaly> {
    let fork = birth.birth.forked().ok_or_else(malformed)?;
    let ForkOrigin::Branch { from } = fork.origin() else { return Err(malformed()) };
    if !admin_step::birth_matches(birth.birth.database() == order.child, from.is_at(order.parent.0, order.at.0)) {
        return Err(malformed());
    }
    Ok(ForkOutcome::Forked(ForkReceipt { parent_cut: from, birth }))
}

fn frozen(
    order: &SuspendDatabase, epoch: WriterEpoch, mut reply: proto::Suspension, trust: &TrustBundle,
) -> Result<FreezeOutcome, Anomaly> {
    use proto::suspension::Freeze;
    let expected = tables::ScopeRef { database_id: Bytes::copy_from_slice(&order.database.0), writer_epoch: epoch.0 };
    let (proof, key, outcome): (_, _, fn(FrozenWriter) -> FreezeOutcome) = match reply.freeze.take().ok_or_else(malformed)? {
        Freeze::EpochEnded(scope) => return epoch_ended(&scope, &expected, &reply),
        Freeze::Frozen(proof) => (proof, order.key.clone(), FreezeOutcome::Frozen),
        Freeze::AlreadySuspended(proof) => {
            let key = OrderKey::from_bytes(reply.retry_key.clone()).map_err(|_| malformed())?;
            (proof, key, FreezeOutcome::AlreadySuspended)
        }
    };
    let receipt = suspension_receipt(&proof, &expected, &reply, &key, trust)?;
    let suspension = messages::suspended(&SuspendDatabase { database: order.database, key }, reply)?;
    let fence_cut = suspension.fence();
    verify_fence(order.database, fence_cut, receipt, trust)?;
    Ok(outcome(FrozenWriter { epoch, fence_cut, suspension, proof }))
}

/// The epoch ended before the order, so the reply names only its scope.
fn epoch_ended(scope: &[u8], expected: &tables::ScopeRef, reply: &proto::Suspension) -> Result<FreezeOutcome, Anomaly> {
    if !admin_step::ended_epoch(scope == expected.encode_to_vec(), reply.fence.is_some(), reply.token.len(), reply.retry_key.len()) {
        return Err(malformed());
    }
    Ok(FreezeOutcome::EpochEnded)
}

/// Decodes the receipt of a suspension, which has to name the scope, the cell and the key of the order.
fn suspension_receipt(
    proof: &[u8], expected: &tables::ScopeRef, reply: &proto::Suspension, key: &OrderKey, trust: &TrustBundle,
) -> Result<peer::SuspensionReceipt, Anomaly> {
    let receipt = peer::SuspensionReceipt::decode(proof).map_err(|_| malformed())?;
    let scope = receipt.scope.as_ref().ok_or_else(malformed)?;
    if !admin_step::freeze_scope(
        receipt.fence_head_version, scope.r#ref.as_ref() == Some(expected), scope.cell == trust.cell().as_str(),
        scope.pool.len(), reply.token == expected.encode_to_vec(), receipt.retry_key.as_ref() == key.as_bytes(),
    ) { return Err(malformed()); }
    Ok(receipt)
}

fn verify_fence(
    database: DatabaseId, fence_cut: Standing, receipt: peer::SuspensionReceipt, trust: &TrustBundle,
) -> Result<(), Anomaly> {
    let cut = receipt.fence_cut.ok_or_else(malformed)?;
    let mut evidence = receipt.cut_evidence.ok_or_else(malformed)?;
    if !admin_step::freeze_cut(
        cut.database_id.as_ref() == database.0, cut.position, fence_cut.version.0, cut.time_micros,
        fence_cut.time.map(|time| time.0), evidence.sealed.is_some(),
    ) { return Err(malformed()); }
    evidence.sealed = receipt.sealed;
    let page = tables::ReadPage { cut: Some(cut), evidence: Some(evidence), ..Default::default() };
    let record = record_kind(&trust.replies(database).page_record(&page)?);
    if !admin_step::fence_record(record, fence_cut.time.is_some()) { return Err(malformed()); }
    Ok(())
}

fn record_kind(record: &PageRecord) -> admin_step::FenceRecord {
    match record {
        PageRecord::Empty => admin_step::FenceRecord::Empty,
        PageRecord::Frame { .. } => admin_step::FenceRecord::Frame,
        PageRecord::Birth { .. } => admin_step::FenceRecord::Birth,
    }
}

fn terminal(database_id: DatabaseId, mut reply: proto::DatabaseStatus) -> Result<EvidenceSettlement<TerminalEvidence>, Anomaly> {
    use admin_step::TerminalAction;
    let answer = terminal_reply(reply.terminal.take());
    let head = messages::status(database_id, reply)?;
    match admin_step::terminal_action(head.state == DatabaseStatus::Ended, answer) {
        TerminalAction::Pending => Ok(EvidenceSettlement::Pending),
        TerminalAction::Ended => Err(Anomaly::ended()),
        TerminalAction::Malformed => Err(malformed()),
        TerminalAction::Check(seal) => sealed(database_id, head.head_version, seal).map(EvidenceSettlement::Settled),
    }
}

fn terminal_reply(terminal: Option<proto::database_status::Terminal>) -> admin_step::TerminalReply<proto::TerminalSeal> {
    use proto::database_status::Terminal;
    match terminal {
        None => admin_step::TerminalReply::Missing,
        Some(Terminal::AwaitingEvidence(waiting)) => admin_step::TerminalReply::Awaiting(waiting),
        Some(Terminal::Sealed(seal)) => admin_step::TerminalReply::Sealed(seal),
    }
}

/// The record of a single-successor seal, once its shape is checked.
fn sealed(database_id: DatabaseId, head_version: u64, seal: proto::TerminalSeal) -> Result<TerminalEvidence, Anomaly> {
    let successor = DatabaseId(seal.successor.try_into().map_err(|_| malformed())?);
    let final_cut = messages::standing(database_id, seal.final_cut)?;
    if !admin_step::terminal_seal(
        successor == database_id, successor.0 == [0; 16], seal.sealed_batch.as_ref().map(Vec::len),
        final_cut.version.0, final_cut.time.is_some(),
    ) { return Err(malformed()); }
    Ok(TerminalEvidence {
        database_id, head_version, successor, final_cut, sealed_batch: seal.sealed_batch,
        retain_for_seconds: seal.retain_for_seconds, retain_until_micros: seal.retain_until_micros,
        capture_digest: seal.capture_digest.try_into().map_err(|_| malformed())?,
        evidence_digest: seal.evidence_digest.try_into().map_err(|_| malformed())?,
    })
}

#[cfg(test)]
mod tests;

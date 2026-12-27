//! Capability-authorized placement orders. Only the SDK sees cell requests and evidence.
use bytes::Bytes;
use rtdb_adapter_api::{cell::v1 as cell, data::v1 as data, status::refused};
use rtdb_domain::tenant::{ExplicitCeiling, ExplicitCeilings, ExtendedRights, TenantSelector, TenantSelectors};
use rtdb_frame_evidence::fence_evidence::{DiscardOrder, ForkSource};
use rtdb_value::coord::TerminalCut;

use super::{AdminClient, OrderKey, Serving, Standing};
use crate::{
    CellName, CellTrustAnchors, Credentials, PoolName,
    answers::{from_database, invalid, malformed},
    api::{Anomaly, CommitProof, DatabaseId, Timestamp, Version},
    grants::Signer,
};

mod encode;

pub struct AdmittedKey {
    pub cell: CellName,
    pub digest: [u8; 32],
    pub erase: bool,
    pub export: bool,
}

pub struct Audience(Vec<AdmittedKey>);

impl Audience {
    pub fn new(keys: Vec<AdmittedKey>) -> Result<Self, Anomaly> {
        let audience = Self(keys);
        audience.terms()?;
        Ok(audience)
    }

    fn terms(&self) -> Result<(TenantSelectors, ExplicitCeilings), Anomaly> {
        let mut identities = std::collections::BTreeSet::new();
        let mut entries = Vec::new();
        for key in &self.0 {
            let identity = TenantSelector::CapabilityKey { cell: key.cell.clone(), key_digest: key.digest };
            if !identities.insert(identity.clone()) { return Err(invalid("Duplicate audience member")); }
            if key.erase || key.export {
                entries.push(ExplicitCeiling { identity, rights: ExtendedRights { erase: key.erase, export: key.export } });
            }
        }
        let identities = TenantSelectors::try_from(identities)?;
        let ceilings = ExplicitCeilings::declared(entries, &identities)?;
        Ok((identities, ceilings))
    }

    pub fn digest(&self) -> Result<[u8; 32], Anomaly> {
        let (identities, ceilings) = self.terms()?;
        Ok(rtdb_history::lineage::Audience::Restricted { identities: &identities, ceilings: &ceilings }.digest().bytes())
    }
}

pub struct Create {
    pub database: super::CreateDatabase,
    pub key: OrderKey,
    pub immutable: bool,
    pub standalone: bool,
    pub pool_class: String,
    pub feed_key: Vec<u8>,
    pub audience: Option<Audience>,
    pub window_micros: Option<u64>,
    pub stale_work_bound_micros: Option<u64>,
    pub custody_edep: Option<u64>,
}

pub enum Selector {
    Places(Vec<Vec<u8>>),
    Family(Vec<u8>),
}

pub struct Filter {
    pub schema: String,
    pub table: String,
    pub selector: Selector,
    pub ids: Option<(Option<Vec<u8>>, Option<Vec<u8>>)>,
}

pub enum Inherit {
    EveryRow,
    Filter(Vec<Filter>),
}

pub enum Purpose { Branch, Continue }
pub enum Mode { Order, Replay, ResolveExpiry }

pub struct Fork {
    pub parent: DatabaseId,
    pub version: Version,
    pub proof: CommitProof,
    pub child: DatabaseId,
    pub key: [u8; 32],
    pub feed_key: Vec<u8>,
    pub inherit: Inherit,
    pub purpose: Purpose,
    pub audience: Option<[u8; 32]>,
    pub statement: Option<[u8; 32]>,
    pub custody_edep: Option<u64>,
}

pub enum Publication<'a> {
    Preparer,
    Restricted(&'a Audience),
    Fresh(&'a Audience, &'a dyn Signer),
}

pub enum Cause {
    Successor(DatabaseId),
    Split { source: Standing, children: Vec<(DatabaseId, [u8; 32])> },
}

pub struct Terminal {
    pub database: DatabaseId,
    pub expected: Standing,
    pub key: OrderKey,
    pub cause: Cause,
    pub capture_digest: [u8; 32],
    pub retain_for: u64,
    pub replay: bool,
}

pub enum Assignment<'a> {
    Create(&'a Create),
    Fork(&'a Fork, Mode),
    Discard(&'a Fork),
    Attach { fork: &'a Fork, name: Option<String>, publication: Publication<'a> },
    Seal(&'a Terminal),
}

pub enum Assigned {
    Serving { serving: Serving, audience_salt: Option<[u8; 32]> },
    NeverAdmitted,
    NeverAttached,
    Spent,
    Lost { successor: DatabaseId, surviving: Option<Standing> },
    Discarded { reservation: [u8; 32], decision: [u8; 32] },
    Sealed(Standing),
}

impl AdminClient {
    /// The caller supplies the authorized destination, including the original reservation pool on discard.
    pub async fn apply_assignment(
        &self, pool: &PoolName, credentials: &dyn Credentials, anchors: &CellTrustAnchors, assignment: Assignment<'_>,
    ) -> Result<Assigned, Anomaly> {
        let chain = credentials.chain().await?.ok_or_else(|| invalid("An assignment requires a capability"))?;
        let order = encode::order(assignment, anchors)?;
        let mut request = tonic::Request::new(cell::AssignmentRequest { order: Some(order.clone()) });
        rtdb_wire::grpc::pool::target(&mut request, pool);
        crate::credentials::admit(&mut request, Some(&chain));
        let mut client = self.connections.admin(self.connections.turn());
        let reply = self.in_time(client.apply_assignment(request)).await?;
        answer(anchors, pool, order, reply.result.ok_or_else(malformed)?)
    }
}

fn database(bytes: &Bytes) -> Result<DatabaseId, Anomaly> {
    Ok(DatabaseId(bytes.as_ref().try_into().map_err(|_| malformed())?))
}

fn standing(id: DatabaseId, cut: &data::Cut) -> Result<Standing, Anomaly> {
    from_database(id, &cut.database_id)?;
    Ok(Standing { version: Version(cut.position.ok_or_else(malformed)?), time: cut.time_micros.map(Timestamp) })
}

fn check_birth(
    anchors: &CellTrustAnchors, id: DatabaseId, birth: cell::BirthEvidence, parent: Option<&data::Cut>, filtered: Option<bool>,
) -> Result<(), Anomaly> {
    let birth = anchors.replies(id).birth(&birth)?;
    if birth.database() != id { return Err(malformed()); }
    match (parent, birth.forked()) {
        (None, None) => Ok(()),
        (Some(cut), Some(fork)) => {
            let point = fork.branch().ok_or_else(malformed)?;
            if cut.database_id.as_ref() != point.cut.basis.database.0 || cut.position != Some(point.cut.basis.version().0)
                || cut.time_micros != point.time_micros() || filtered.is_some_and(|f| f != point.filter.is_some())
            { return Err(malformed()); }
            Ok(())
        }
        _ => Err(malformed()),
    }
}

fn serving(
    anchors: &CellTrustAnchors, id: DatabaseId, created: cell::Created, parent: Option<&data::Cut>, filtered: Option<bool>,
) -> Result<Assigned, Anomaly> {
    from_database(id, &created.database_id)?;
    let scope = created.scope.ok_or_else(malformed)?;
    let named = scope.r#ref.ok_or_else(malformed)?;
    from_database(id, &named.database_id)?;
    if named.writer_epoch == 0 || scope.cell != anchors.cell().as_str() { return Err(malformed()); }
    check_birth(anchors, id, created.birth.ok_or_else(malformed)?, parent, filtered)?;
    let serving = Serving {
        database: id, writer_epoch: named.writer_epoch, cell: anchors.cell().clone(), pool: PoolName::try_from(scope.pool)?,
    };
    let audience_salt = created.audience_salt.map(|salt| salt.as_ref().try_into().map_err(|_| malformed())).transpose()?;
    Ok(Assigned::Serving { serving, audience_salt })
}

fn fork_birth(birth: cell::ForkBirthEvidence) -> cell::BirthEvidence {
    cell::BirthEvidence { birth: Some(cell::birth_evidence::Birth::Forked(birth)) }
}

fn answer(
    anchors: &CellTrustAnchors, pool: &PoolName, order: cell::assignment_request::Order, reply: cell::assignment_reply::Result,
) -> Result<Assigned, Anomaly> {
    use cell::{assignment_request::Order, assignment_reply::Result as Reply};
    match (order, reply) {
        (Order::Create(asked), Reply::Created(reply)) => {
            use cell::create_reply::Outcome;
            let id = database(&asked.database_id)?;
            from_database(id, &reply.database_id)?;
            match reply.outcome.ok_or_else(malformed)? {
                Outcome::Refusal(r) => Err(refused(&r)),
                Outcome::Created(c) => serving(anchors, id, c, None, None),
            }
        }
        (Order::Attach(asked), Reply::Attached(reply)) => {
            use cell::attach_reply::Outcome;
            let id = database(&asked.child_database_id)?;
            from_database(id, &reply.database_id)?;
            match reply.outcome.ok_or_else(malformed)? {
                Outcome::Refusal(r) => Err(refused(&r)),
                Outcome::Attached(c) => serving(anchors, id, c, asked.parent_cut.as_ref(), None),
            }
        }
        (Order::Fork(asked), Reply::Forked(reply)) => {
            use cell::fork_reply::Outcome;
            use rtdb_adapter_api::evidence::fork_discard::ForkEnd;
            let id = database(&asked.child_database_id)?;
            match asked.admit_fork_reply(reply)? {
                Outcome::Refusal(r) => Err(refused(&r)),
                Outcome::NeverAdmitted(_) => Ok(Assigned::NeverAdmitted),
                Outcome::NeverAttached(_) => Ok(Assigned::NeverAttached),
                Outcome::EndedChild(end) => match asked.admit_ended_child(&id.0, end)? {
                    ForkEnd::Spent => Ok(Assigned::Spent),
                    ForkEnd::Lost { successor, surviving_prefix } => Ok(Assigned::Lost {
                        successor: DatabaseId(successor), surviving: surviving_prefix.as_ref().map(|cut| standing(id, cut)).transpose()?,
                    }),
                },
                Outcome::Forked(f) => {
                    if f.at != asked.parent_cut || f.sealed != asked.parent_seal { return Err(malformed()); }
                    let filtered = matches!(asked.inherits, Some(cell::fork_request::Inherits::Filter(_)));
                    serving(anchors, id, cell::Created {
                        database_id: f.database_id, scope: f.scope, birth: f.birth.map(fork_birth), audience_salt: f.audience_salt,
                    }, asked.parent_cut.as_ref(), Some(filtered))
                }
            }
        }
        (Order::DiscardFork(asked), Reply::Discarded(reply)) => {
            use cell::{fork_discard_reply::Outcome, fork_discarded::Fence, discarded_fork_head::Birth};
            let id = database(&asked.child_database_id)?;
            from_database(id, &reply.database_id)?;
            let receipt = match reply.outcome.ok_or_else(malformed)? {
                Outcome::Refusal(r) => return Err(refused(&r)),
                Outcome::Discarded(receipt) => receipt,
            };
            let parent = asked.parent_cut.as_ref().ok_or_else(malformed)?;
            let source = ForkSource {
                parent: database(&parent.database_id)?.0,
                cut: TerminalCut { position: parent.position.ok_or_else(malformed)?, time_micros: parent.time_micros },
                filtered: matches!(asked.inherits, Some(cell::fork_request::Inherits::Filter(_))),
            };
            let (digests, fence) = rtdb_adapter_api::evidence::fork_discard::verify(DiscardOrder {
                cell: anchors.cell().as_str(), pool: pool.as_str(), child: id.0, feed_key: &asked.feed_key,
                retry_key: asked.retry_key.as_ref().try_into().map_err(|_| malformed())?, source,
            }, receipt)?;
            if let Fence::Ended(head) = fence {
                match head.birth.ok_or_else(malformed)? {
                    Birth::Sealed(birth) => check_birth(anchors, id, fork_birth(birth), Some(parent), Some(source.filtered))?,
                    Birth::EndedBeforeBirthSeal(_) => {}
                }
            }
            Ok(Assigned::Discarded { reservation: digests.reservation, decision: digests.decision })
        }
        (Order::SealTerminal(asked), Reply::Sealed(reply)) => {
            use cell::seal_terminal_reply::Outcome;
            let id = database(&asked.database_id)?;
            from_database(id, &reply.database_id)?;
            let sealed = match reply.outcome.ok_or_else(malformed)? {
                Outcome::Refusal(r) => return Err(refused(&r)),
                Outcome::Sealed(sealed) => sealed,
            };
            let at = standing(id, sealed.r#final.as_ref().ok_or_else(malformed)?)?;
            let expected = asked.expected_head.ok_or_else(malformed)?;
            if sealed.capture_digest != asked.capture_digest || sealed.retain_for != asked.retain_for
                || sealed.cause != asked.cause.as_ref().map(cell::terminal_sealed::Cause::from)
                || expected.position != Some(at.version.0) || expected.time_micros != at.time.map(|v| v.0)
            { return Err(malformed()); }
            anchors.replies(id).terminal_version(&sealed)?;
            Ok(Assigned::Sealed(at))
        }
        _ => Err(malformed()),
    }
}

use rtdb_grpc::status;
use rtdb_trust::capability::{PoolRoots, RootCeiling, RootRule, RootSet, RootTransition};
use rtdb_domain::names::RootId;
use tonic::Status;
use rtdb_cell_registers::records::Pool;
use rtdb_adapter_api::{data::v1::{Empty, Refusal, refusal::Reason}, evidence::pool_signer::POOL_SIGNER_ROOT, status::invalid_request_status};
use crate::protocol::{Verb, anomaly_refusal, status::{RefusalVerbExt, WriteRefused}};

use rtdb_adapter_api::operator::v1 as proto;

use super::cell_operator::told;
use crate::protocol::status::{RefusalEffect, WriteStatus, internal_status};

#[path = "grant_roots_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod grant_roots_step;
use grant_roots_step as step;

/// The published grant root set of the cell. `ReadGrantRoots` gets this port alone, which edits nothing.
#[async_trait::async_trait]
pub trait GrantRootReads: Send + Sync + 'static {
    /// The shared roots and this pool's signer read together at Control.
    async fn for_pool(&self, pool: Pool) -> rtdb_value::error::Result<PoolRoots>;
    /// The cell's published root set, or [`RootSet::genesis`] when it has published none.
    async fn current(&self) -> rtdb_value::error::Result<RootSet>;
}

/// The cell control process's administration of the cell's grant root set (Pass M §3.2 `TrustRootAdmin`), as
/// `rtdb.operator.v1` reaches it. Every pool of the cell admits chains under the one set.
#[async_trait::async_trait]
pub trait GrantRootAdmin: GrantRootReads {
    async fn rotate(&self, rotation: rtdb_trust::rotation::Rotation) -> rtdb_value::error::Result<u64>;
    async fn edit(&self, version: u64, transition: RootTransition) -> rtdb_value::error::Result<()>;
}

/// Answers `ReadGrantRoots`: the cell's published set, each root in root id order. Pool signers are each pool's own
/// and are not in it.
pub async fn read(backend: &dyn GrantRootReads, _: proto::ReadGrantRootsRequest) -> Result<proto::GrantRootSet, Status> {
    let roots = backend.current().await.map_err(rtdb_wire::grpc::anomaly)?;
    published(&roots, None)
}

fn pool_name(pool: String) -> Result<Pool, Status> {
    if !crate::protocol::fields::feed_component(&pool) {
        return Err(invalid_request_status("GrantRoots requires a pool name"));
    }
    Ok(Pool::new(pool))
}

pub(super) async fn for_pool(backend: &dyn GrantRootReads, request: proto::GrantRootsRequest) -> Result<proto::GrantRootsReply, Status> {
    use proto::grant_roots_reply::Outcome;
    let outcome = match backend.for_pool(pool_name(request.pool)?).await {
        Ok(roots) => Outcome::Roots(pool_set(&roots)?),
        Err(error) => Outcome::Refusal(Refusal::for_verb(Verb::GrantRoots, reason(&error), true)),
    };
    Ok(proto::GrantRootsReply { outcome: Some(outcome) })
}

pub(crate) fn pool_set(held: &PoolRoots) -> Result<proto::GrantRootSet, Status> {
    let signer = if let Some(slot) = held.pool_signer() {
        let ceiling = held.pool_signer_ceiling().ok_or_else(|| internal_status("Missing pool signer ceiling", RefusalEffect::NotApplied))?;
        let encode = |_| internal_status("A pool signer does not encode", RefusalEffect::NotApplied);
        Some(proto::GrantRoot {
            root_id: POOL_SIGNER_ROOT.into(), version: slot.version(),
            rule: serde_json::to_vec(&slot.rule()).map_err(encode)?,
            maximum_scope: serde_json::to_vec(&ceiling).map_err(encode)?,
        })
    } else {
        None
    };
    published(held.roots(), signer)
}

fn published(roots: &RootSet, signer: Option<proto::GrantRoot>) -> Result<proto::GrantRootSet, Status> {
    let encode = |_| internal_status("A grant root does not encode", RefusalEffect::NotApplied);
    let mut published = Vec::with_capacity(step::grant_roots_capacity(roots.roots().len(), signer.is_some()));
    published.extend(signer);
    for (id, root) in roots.roots() {
        published.push(proto::GrantRoot {
            root_id: id.as_str().to_owned(),
            version: root.version(),
            rule: step::encoded(serde_json::to_vec(root.rule())).map_err(encode)?,
            maximum_scope: step::encoded(serde_json::to_vec(root.ceiling())).map_err(encode)?,
        });
    }
    Ok(proto::GrantRootSet { version: roots.version(), roots: published })
}

fn reason(error: &rtdb_value::error::Anomaly) -> Reason {
    super::operator::operator_step::refusal(anomaly_refusal(error), Reason::Unavailable(Empty {}))
}

fn rotation(body: proto::RotateGrantRootRequest) -> Result<rtdb_trust::rotation::Rotation, WriteRefused> {
    let invalid = || WriteRefused::settled(Reason::InvalidRequest(Default::default()));
    let root_id = RootId::try_from(body.root_id).map_err(|_| invalid())?;
    if !step::rotation_from_version_valid(body.from_version) {
        return Err(invalid());
    }
    Ok(rtdb_trust::rotation::Rotation {
        root_id,
        from_version: body.from_version,
        ceiling: serde_json::from_slice(&body.maximum_scope).map_err(|_| invalid())?,
        rule: serde_json::from_slice(&body.next_rule).map_err(|_| invalid())?,
        signatures: body.signatures,
    })
}

pub(super) async fn rotate(backend: &dyn GrantRootAdmin, request: proto::RotateGrantRootRequest) -> Result<proto::RotateGrantRootReply, WriteStatus> {
    use proto::rotate_grant_root_reply::Outcome;
    let result = match rotation(request) {
        Ok(order) => backend.rotate(order).await.map_err(|error| WriteRefused::of(reason(&error), &error)),
        Err(refused) => Err(refused),
    };
    let outcome = match result {
        Ok(version) => Outcome::Rotated(proto::GrantRootRotated { set_version: version, root_version: version }),
        Err(refused) => Outcome::Refusal(Refusal::for_write(Verb::RotateGrantRoot, refused)),
    };
    Ok(proto::RotateGrantRootReply { outcome: Some(outcome) })
}

pub(super) enum Edit {
    Register(proto::RegisterGrantRootRequest),
    Remove(proto::RemoveGrantRootRequest),
    Widen(proto::WidenGrantRootRequest),
}

pub(super) async fn edit(backend: &dyn GrantRootAdmin, action: Edit) -> Result<proto::GrantRootsEdited, WriteStatus> {
    let (version, transition) = told(|| transition(action))?;
    let version = step::acknowledged(version, backend.edit(version, transition).await).map_err(WriteStatus::edited)?;
    Ok(proto::GrantRootsEdited { version })
}

/// The change that `action` asks for, over the set at its version.
fn transition(action: Edit) -> Result<(u64, RootTransition), Status> {
    let (version, name, change) = match action {
        Edit::Register(r) => step::register(r.version, r.root_id, r.rule, r.maximum_scope),
        Edit::Remove(r) => step::remove(r.version, r.root_id),
        Edit::Widen(r) => step::widen(r.version, r.root_id, r.maximum_scope),
    };
    let id = step::checked_id(RootId::try_from(name)).map_err(invalid)?;
    let transition = match change {
        step::Change::Register { rule, ceiling } => {
            let rule = step::checked_rule(serde_json::from_slice::<RootRule>(&rule)).map_err(invalid)?;
            RootTransition::Register { id, rule, ceiling: decoded_ceiling(&ceiling)? }
        }
        step::Change::Remove => RootTransition::Remove { id },
        step::Change::Widen { ceiling } => RootTransition::Widen { id, ceiling: decoded_ceiling(&ceiling)? },
    };
    Ok((version, transition))
}

fn decoded_ceiling(bytes: &[u8]) -> Result<RootCeiling, Status> {
    step::checked_ceiling(serde_json::from_slice(bytes)).map_err(invalid)
}

fn invalid(field: step::Invalid) -> Status {
    status::incorrect(match field {
        step::Invalid::Id => "Invalid grant root id",
        step::Invalid::Rule => "Invalid grant root rule",
        step::Invalid::Ceiling => "Invalid grant root ceiling",
    })
}

#[cfg(test)]
mod tests {
    use rtdb_crypto::PublicKey;
    use rtdb_trust::{
        capability::{Coverage, PoolSigner},
        rights::{Right, RightSet},
    };

    use super::*;

    #[test]
    fn grant_roots_decodes_the_pool_component() {
        assert_eq!(pool_name("pool-blue_1".into()).unwrap().as_str(), "pool-blue_1");
        for invalid in ["", ".", "..", "p/q"] {
            assert!(pool_name(invalid.into()).is_err());
        }
    }

    #[test]
    fn the_largest_rotation_fits_its_request() {
        use prost::Message;
        let request = proto::RotateGrantRootRequest {
            root_id: "r".repeat(128), from_version: u64::MAX,
            next_rule: vec![b' '; 4 * 16 * 1024], maximum_scope: vec![b' '; 4 * 16 * 1024],
            signatures: vec![vec![1; rtdb_trust::rotation::Rotation::MAX_SIGNATURE_BYTES]; rtdb_trust::capability::MAX_KEYS],
        };
        assert!(request.encoded_len() <= rtdb_trust::rotation::Rotation::MAX_REQUEST_BYTES);
    }

    #[test]
    fn a_cell_with_no_published_set_reads_as_version_zero() {
        assert_eq!(published(&RootSet::genesis(), None).unwrap(), proto::GrantRootSet { version: 0, roots: Vec::new() });
    }

    #[test]
    fn a_published_root_reads_back_as_its_registration_carried_it() {
        let issuer = PoolSigner::new(1, &[6; 32]).slot();
        let rule = RootRule::Single { key: PublicKey::from_spki(issuer.key().spki()).unwrap() };
        let ceiling = RootCeiling { pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide, coverage: Coverage::Cell, rights: RightSet::only(Right::Read) };
        let roots = RootSet::genesis()
            .apply(RootTransition::Register {
                id: RootId::try_from("issuer".to_owned()).unwrap(),
                ceiling: ceiling.clone(),
                rule: rule.clone(),
            })
            .unwrap();
        let read = published(&roots, None).unwrap();
        assert_eq!(read.version, 1);
        assert_eq!(read.roots.iter().map(|root| (root.root_id.as_str(), root.version)).collect::<Vec<_>>(), [("issuer", 1)]);
        assert_eq!(serde_json::from_slice::<RootRule>(&read.roots[0].rule).unwrap(), rule);
        assert_eq!(serde_json::from_slice::<RootCeiling>(&read.roots[0].maximum_scope).unwrap(), ceiling);
    }
}

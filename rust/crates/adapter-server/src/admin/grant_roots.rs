use rtdb_grpc::status;
use rtdb_trust::capability::{RootCeiling, RootRule, RootSet, RootTransition};
use rtdb_domain::names::RootId;
use tonic::Status;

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
    /// The cell's published root set; [`RootSet::genesis`] when it has published none.
    async fn current(&self) -> rtdb_value::error::Result<RootSet>;
}

/// The cell control process's administration of the cell's grant root set (Pass M §3.2 `TrustRootAdmin`), as
/// `rtdb.operator.v1` reaches it. Every pool of the cell admits chains under the one set.
#[async_trait::async_trait]
pub trait GrantRootAdmin: GrantRootReads {
    async fn edit(&self, version: u64, transition: RootTransition) -> rtdb_value::error::Result<()>;
}

/// Answers `ReadGrantRoots`: the cell's published set, each root in root id order. Pool signers are each pool's own
/// and are not in it.
pub async fn read(backend: &dyn GrantRootReads, _: proto::ReadGrantRootsRequest) -> Result<proto::GrantRootSet, Status> {
    let roots = backend.current().await.map_err(rtdb_wire::grpc::anomaly)?;
    published(&roots)
}

fn published(roots: &RootSet) -> Result<proto::GrantRootSet, Status> {
    let encode = |_| internal_status("A grant root does not encode", RefusalEffect::NotApplied);
    let mut published = Vec::with_capacity(roots.roots().len());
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
    fn a_cell_with_no_published_set_reads_as_version_zero() {
        assert_eq!(published(&RootSet::genesis()).unwrap(), proto::GrantRootSet { version: 0, roots: Vec::new() });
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
        let read = published(&roots).unwrap();
        assert_eq!(read.version, 1);
        assert_eq!(read.roots.iter().map(|root| (root.root_id.as_str(), root.version)).collect::<Vec<_>>(), [("issuer", 1)]);
        assert_eq!(serde_json::from_slice::<RootRule>(&read.roots[0].rule).unwrap(), rule);
        assert_eq!(serde_json::from_slice::<RootCeiling>(&read.roots[0].maximum_scope).unwrap(), ceiling);
    }
}

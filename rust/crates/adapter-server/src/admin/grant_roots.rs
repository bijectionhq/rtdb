use rtdb_grpc::status;
use bytes::Bytes;
use prost::Message as _;
use rtdb_trust::capability::{RootCeiling, RootRule, RootSet, RootTransition};
use rtdb_value::names::RootId;
use tonic::Status;

use rtdb_wire::admin::v1 as proto;

use super::installation::decode_admin_body;
use rtdb_adapter_protocol::status::{RefusalEffect, internal_status};

const REGISTER: &str = "rtdb.admin.v1.RegisterGrantRoot";
const REMOVE: &str = "rtdb.admin.v1.RemoveGrantRoot";
const WIDEN: &str = "rtdb.admin.v1.WidenGrantRoot";
pub const ACTIONS: [&str; 3] = [REGISTER, REMOVE, WIDEN];

/// The cell control process's administration of the cell's grant root set (Pass M §3.2 `TrustRootAdmin`), as
/// `rtdb.admin.v1` reaches it. Every pool of the cell admits chains under the one set.
#[async_trait::async_trait]
pub trait GrantRootAdmin: Send + Sync + 'static {
    /// The cell's published root set; [`RootSet::genesis`] when it has published none.
    async fn current(&self) -> rtdb_value::error::Result<RootSet>;
    async fn edit(&self, version: u64, transition: RootTransition) -> rtdb_value::error::Result<()>;
}

/// The root id under which a pool's node names that pool's own signer, as `rtdb.cell.v1.GrantRoots` does.
pub const POOL_SIGNER_ROOT: &str = "pool-signer";

/// Answers `ReadGrantRoots`: the cell's published set, each root in root id order. Pool signers are each pool's own
/// and are not in it.
pub async fn read(backend: &dyn GrantRootAdmin, _: proto::ReadGrantRootsRequest) -> Result<proto::GrantRootSet, Status> {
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
            rule: serde_json::to_vec(root.rule()).map_err(encode)?,
            maximum_scope: serde_json::to_vec(root.ceiling()).map_err(encode)?,
        });
    }
    Ok(proto::GrantRootSet { version: roots.version(), roots: published })
}

pub async fn dispatch(backend: &dyn GrantRootAdmin, action: &str, body: Bytes) -> Result<Vec<u8>, Status> {
    let (version, transition) = match action {
        REGISTER => {
            let request: proto::RegisterGrantRootRequest = decode_admin_body(body)?;
            let id = RootId::try_from(request.root_id).map_err(|_| status::incorrect("Invalid grant root id"))?;
            let rule: RootRule = serde_json::from_slice(&request.rule)
                .map_err(|_| status::incorrect("Invalid grant root rule"))?;
            let ceiling: RootCeiling = serde_json::from_slice(&request.maximum_scope)
                .map_err(|_| status::incorrect("Invalid grant root ceiling"))?;
            (request.version, RootTransition::Register { id, ceiling, rule })
        }
        REMOVE => {
            let request: proto::RemoveGrantRootRequest = decode_admin_body(body)?;
            let id = RootId::try_from(request.root_id).map_err(|_| status::incorrect("Invalid grant root id"))?;
            (request.version, RootTransition::Remove { id })
        }
        WIDEN => {
            let request: proto::WidenGrantRootRequest = decode_admin_body(body)?;
            let id = RootId::try_from(request.root_id).map_err(|_| status::incorrect("Invalid grant root id"))?;
            let ceiling: RootCeiling = serde_json::from_slice(&request.maximum_scope)
                .map_err(|_| status::incorrect("Invalid grant root ceiling"))?;
            (request.version, RootTransition::Widen { id, ceiling })
        }
        _ => return Err(status::unsupported("admin.grant-roots")),
    };
    backend.edit(version, transition).await.map_err(rtdb_wire::grpc::anomaly)?;
    Ok(proto::GrantRootsEdited { version }.encode_to_vec())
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
        let ceiling = RootCeiling { coverage: Coverage::Cell, rights: RightSet::only(Right::Read) };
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

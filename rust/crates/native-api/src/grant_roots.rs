use bytes::Bytes;
use prost::Message as _;
use rtdb_trust::capability::{RootCeiling, RootRule, RootTransition};
use rtdb_value::names::RootId;
use tonic::Status;

use crate::{admin::v1 as proto, deployment::decode_admin_body, error};

const REGISTER: &str = "rtdb.admin.v1.RegisterGrantRoot";
const REMOVE: &str = "rtdb.admin.v1.RemoveGrantRoot";
const WIDEN: &str = "rtdb.admin.v1.WidenGrantRoot";
pub const ACTIONS: [&str; 3] = [REGISTER, REMOVE, WIDEN];

#[async_trait::async_trait]
pub trait GrantRootAdmin: Send + Sync + 'static {
    async fn edit(&self, pool: &str, version: u64, transition: RootTransition) -> rtdb_value::error::Result<()>;
}

pub async fn dispatch(backend: &dyn GrantRootAdmin, action: &str, body: Bytes) -> Result<Vec<u8>, Status> {
    let (pool, version, transition) = match action {
        REGISTER => {
            let request: proto::RegisterGrantRootRequest = decode_admin_body(body)?;
            let id = RootId::try_from(request.root_id).map_err(|_| error::incorrect("Invalid grant root id"))?;
            let rule: RootRule = serde_json::from_slice(&request.rule)
                .map_err(|_| error::incorrect("Invalid grant root rule"))?;
            let ceiling: RootCeiling = serde_json::from_slice(&request.maximum_scope)
                .map_err(|_| error::incorrect("Invalid grant root ceiling"))?;
            (request.pool, request.version, RootTransition::Register { id, ceiling, rule })
        }
        REMOVE => {
            let request: proto::RemoveGrantRootRequest = decode_admin_body(body)?;
            let id = RootId::try_from(request.root_id).map_err(|_| error::incorrect("Invalid grant root id"))?;
            (request.pool, request.version, RootTransition::Remove { id })
        }
        WIDEN => {
            let request: proto::WidenGrantRootRequest = decode_admin_body(body)?;
            let id = RootId::try_from(request.root_id).map_err(|_| error::incorrect("Invalid grant root id"))?;
            let ceiling: RootCeiling = serde_json::from_slice(&request.maximum_scope)
                .map_err(|_| error::incorrect("Invalid grant root ceiling"))?;
            (request.pool, request.version, RootTransition::Widen { id, ceiling })
        }
        _ => return Err(error::unsupported("admin.grant-roots")),
    };
    backend.edit(&pool, version, transition).await.map_err(error::anomaly)?;
    Ok(proto::GrantRootsEdited { pool, version }.encode_to_vec())
}

use bytes::Bytes;
use prost::Message as _;
use rtdb_identity::capability::{RootDefinition, RootEdit};
use tonic::Status;

use crate::{admin::v1 as proto, deployment::decode_admin_body, error};

const REGISTER: &str = "rtdb.admin.v1.RegisterGrantRoot";
const REMOVE: &str = "rtdb.admin.v1.RemoveGrantRoot";
const WIDEN: &str = "rtdb.admin.v1.WidenGrantRoot";
pub const ACTIONS: [&str; 3] = [REGISTER, REMOVE, WIDEN];

#[async_trait::async_trait]
pub trait GrantRootAdmin: Send + Sync + 'static {
    async fn edit(&self, pool: &str, version: u64, edit: RootEdit) -> rtdb_value::error::Result<()>;
}

pub async fn dispatch(backend: &dyn GrantRootAdmin, action: &str, body: Bytes) -> Result<Vec<u8>, Status> {
    let (pool, version, edit) = match action {
        REGISTER => {
            let request: proto::RegisterGrantRootRequest = decode_admin_body(body)?;
            let definition = RootDefinition {
                rule: serde_json::from_slice(&request.rule).map_err(|_| error::incorrect("Invalid grant root rule"))?,
                maximum_scope: serde_json::from_slice(&request.maximum_scope)
                    .map_err(|_| error::incorrect("Invalid maximum grant scope"))?,
            };
            (request.pool, request.version, RootEdit::Register { root_id: request.root_id, definition })
        }
        REMOVE => {
            let request: proto::RemoveGrantRootRequest = decode_admin_body(body)?;
            (request.pool, request.version, RootEdit::Remove { root_id: request.root_id })
        }
        WIDEN => {
            let request: proto::WidenGrantRootRequest = decode_admin_body(body)?;
            let maximum_scope = serde_json::from_slice(&request.maximum_scope)
                .map_err(|_| error::incorrect("Invalid maximum grant scope"))?;
            (request.pool, request.version, RootEdit::Widen { root_id: request.root_id, maximum_scope })
        }
        _ => return Err(error::unsupported("admin.grant-roots")),
    };
    backend.edit(&pool, version, edit).await.map_err(error::anomaly)?;
    Ok(proto::GrantRootsEdited { pool, version }.encode_to_vec())
}

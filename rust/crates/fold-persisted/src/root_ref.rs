use rtdb_catalog::{page_names::{database_id, root_name}, publish::RootPublish};
use rtdb_storage_encoding::object::ObjectRef;
use uuid::Uuid;

/// The root an `RootPublish` names: the top page named for its cut `through`.
pub fn root(database: Uuid, root_publish: &RootPublish) -> ObjectRef {
    ObjectRef { name: root_name(database_id(database), root_publish.through), digest: root_publish.root }
}

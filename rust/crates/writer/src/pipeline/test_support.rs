pub(crate) mod cases;
pub(crate) mod cell;
pub(crate) mod cell_logs;
mod core_logs;
pub(crate) mod gated;
pub(crate) mod region;
pub(crate) mod replayed;
pub(crate) mod typed_docs;
pub(crate) mod watched;

pub use cell::{CHILD, Cell, DATABASE, Marks, OTHER, SIBLING, collect_all, open_leaf};

/// The newest publisher's root object of `db` at `through`: what a fixture that names a position alone reads.
pub async fn root_object_at(store: &rtdb_unit_store::unit_store::UnitStore, db: uuid::Uuid, through: rtdb_storage_encoding::coord::Lsn) -> rtdb_fold_persisted::durable_roots::ColdImage {
    let key = root_object_key_at(store, db, through).await;
    let bytes = store.read_object(&key, rtdb_store::ObjectRead::Whole).await.expect("a root object at the position");
    rtdb_fold_persisted::durable_roots::RootObject::stored(db, &key, &bytes).unwrap()
}

/// The key of the newest publisher's root object of `db` at `through`.
pub async fn root_object_key_at(store: &rtdb_unit_store::unit_store::UnitStore, db: uuid::Uuid, through: rtdb_storage_encoding::coord::Lsn) -> rtdb_unit_contract::key::ObjectKey {
    rtdb_fold_persisted::durable_roots::object_keys_at(store, db, through).await.unwrap().into_iter().next()
        .expect("a root object at the position")
}

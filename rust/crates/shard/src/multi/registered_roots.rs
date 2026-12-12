//! Root admission for placed history (R104 RC-K11 G1).

use logkeeper_contract::Lsn;
use rtdb_fold_persisted::{
    catalog::{BoundedCatalog, ShardRoot, root_ref},
    head::HeadState,
    placed_roots::retained::RegisteredRetainedRoot,
};
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

pub(super) fn retired() -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::BASIS_RETIRED, "The root is absent from the retained-root inventory")
}

/// The exact Home catalog named by a registered root. Its authenticated top page lists the
/// owner catalogs that K11 walks, including owners whose physical log is in another database.
pub(crate) struct RegisteredHomeRoot {
    catalog: BoundedCatalog,
}

impl RegisteredHomeRoot {
    pub(crate) async fn open(home: &BoundedCatalog, registered: RegisteredRetainedRoot) -> Result<Self> {
        let (through, digest) = registered.identity();
        let catalog = home.install_listed(root_ref(registered.database(), through, digest)).await?;
        Ok(Self { catalog })
    }

    pub(crate) fn catalog(&self) -> &BoundedCatalog { &self.catalog }

    pub(crate) fn head(&self, home: &HeadState) -> Result<HeadState> {
        home.clone().with_catalog(std::sync::Arc::new(self.catalog.clone())).flushed_image()?.ok_or_else(retired)
    }

    pub(crate) fn listings(&self) -> impl Iterator<Item = RegisteredOwnerRoot> + '_ {
        self.catalog.shard_roots().iter().cloned().map(RegisteredOwnerRoot)
    }

    pub(crate) fn owner(&self, root: &ShardRoot) -> Result<RegisteredOwnerRoot> {
        self.listings().find(|listed| listed.root() == root).ok_or_else(retired)
    }

    /// The physical database of this listing is judged at the same Home publication.
    pub(crate) fn owner_in(&self, shard: rtdb_format::log_record::shard::ShardId, database: Uuid) -> Result<Option<RegisteredOwnerRoot>> {
        let Some(head) = self.catalog.head_image()? else { return Err(retired()) };
        let map = head.shard_placement();
        let owner = map.stream_of(shard).map(|stream| stream.database())
            .or_else(|| map.merged_streams().find(|(_, merged)| merged.shard() == shard).map(|(database, _)| database));
        if owner != Some(database) {
            return Ok(None);
        }
        Ok(self.listings().filter(|root| root.root().shard == shard)
            .max_by_key(|root| (root.root().frontier, root.root().through)))
    }
}

/// A physical owner catalog attested by an exact registered Home listing.
#[derive(Clone, Debug)]
pub(crate) struct RegisteredOwnerRoot(ShardRoot);

impl RegisteredOwnerRoot {
    pub(crate) fn root(&self) -> &ShardRoot { &self.0 }

    pub(crate) async fn head(&self, home: &HeadState) -> Result<HeadState> {
        home.shard_root_head(self.root()).await
    }
}

pub(crate) async fn require_home(
    store: &rtdb_unit_store::unit_store::UnitStore, database: Uuid, root: &ShardRoot,
) -> Result<RegisteredRetainedRoot> {
    RegisteredRetainedRoot::require(store, database, Lsn(root.through.0), root.root.digest).await
}

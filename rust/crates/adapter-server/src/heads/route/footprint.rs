use rtdb_auth::CapabilityRoots;
use rtdb_cell::{grant_roots::RemoteFootprintRoots, head_access::{FootprintBound, FootprintInventory, FootprintUnknown}};
use rtdb_identity::capability::{RootSet, Target};

use super::*;
use proto::{retained_footprint::BoundReason, retained_footprint_entry::Outcome, work_bound::Bound};

impl NodeHeads {
    pub fn attach_footprint_inventory(&self, inventory: FootprintInventory) {
        let _ = self.footprint_inventory.set(inventory);
    }

    pub fn attach_remote_footprint_roots(&self, roots: RemoteFootprintRoots) {
        let _ = self.remote_footprint_roots.set(roots);
    }
}

struct FootprintGrant<'a> {
    grant: &'a VerifiedWorkloadGrant,
    pool: &'a str,
    roots: Arc<CapabilityRoots>,
    clock: &'static dyn rtdb_budget::runtime::HostClock,
}

impl BoundHeads {
    pub(super) async fn footprints(&self, queries: Vec<proto::HeadQuery>) -> Vec<proto::RetainedFootprintEntry> {
        if queries.is_empty() { return Vec::new(); }
        let grant = &self.footprint_grant().await;
        stream::iter(queries).map(|query| async move {
            let outcome = match self.footprint(&query.database_id, grant).await {
                Ok(footprint) => Outcome::Footprint(footprint),
                Err(reason) => Outcome::Refusal(proto::Refusal { reason: Some(reason), recorded_cut: None }),
            };
            proto::RetainedFootprintEntry { database_id: query.database_id, outcome: Some(outcome) }
        }).buffered(IN_FLIGHT).collect().await
    }

    async fn footprint_grant(&self) -> Reply<Option<FootprintGrant<'_>>> {
        let Some(grant) = self.principal.workload_grant() else { return Ok(None); };
        let node = &self.heads;
        let (pool, root_id, version) = grant.footprint_root(node.access.cell()).ok_or(Reason::Unauthorized(Empty {}))?;
        let watch = node.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
        let roots = if watch.serving_pool() == pool {
            watch.roots.for_version(version).await.map_err(|error| refusal(&error))?
        } else {
            let source = node.remote_footprint_roots.get().ok_or(Reason::Unavailable(Empty {}))?;
            let started = watch.clock.steady_now();
            let root = source.read(pool, root_id).await.map_err(|error| refusal(&error))?
                .ok_or(Reason::Unauthorized(Empty {}))?;
            let roots = Arc::new(CapabilityRoots::new(watch.clock));
            roots.install(RootSet { version: root.version, roots: [(root_id.to_owned(), root)].into() }, started);
            roots
        };
        Ok(Some(FootprintGrant { grant, pool, roots, clock: watch.clock }))
    }

    async fn footprint(&self, database_id: &Bytes, grant: &Reply<Option<FootprintGrant<'_>>>) -> Reply<proto::RetainedFootprint> {
        let database = uuid::Uuid::from_slice(database_id).map_err(|_|
            Reason::Unsupported(proto::refusal::Unsupported { feature: "a database id must be 16 bytes".into() }))?;
        let node = &self.heads;
        let unauthorized = || Reason::Unauthorized(Empty {});
        let grant = grant.as_ref().map_err(Clone::clone)?;
        let (binding, admitted) = if let Some(grant) = grant {
            let binding = node.access.footprint_binding(database)
                .await.map_err(|error| refusal(&error))?.map_err(|_| unauthorized())?;
            if binding.pool != grant.pool { return Err(unauthorized()); }
            let key = rtdb_log::feed_key::at_birth(&binding.feed_key, database);
            let capability = grant.grant.admit_footprint(&grant.roots, node.access.cell(), grant.pool,
                Target::Footprint(*database.as_bytes(), &key), (&grant.clock).now()).map_err(|_| unauthorized())?;
            (binding, Some((capability, grant.clock)))
        } else {
            (node.resolve(&self.principal, database_id, None).await.map_err(|error| refusal(&error))??, None)
        };
        let footprint = node.access.retained_footprint(&binding.pool, binding.database, node.footprint_inventory.get())
            .await.map_err(|error| refusal(&error))?;
        if let Some((capability, clock)) = admitted {
            capability.check((&clock).now()).map_err(|_| unauthorized())?;
        }
        let (bound, reason) = match footprint.bytes {
            FootprintBound::Exact(size) => (Bound::Exact(size), BoundReason::Unspecified),
            FootprintBound::Lower(size) => (Bound::LowerBound(size), BoundReason::IncompleteInventory),
            FootprintBound::Unknown(reason) => (Bound::Unknown(Empty {}), match reason {
                FootprintUnknown::WriterQuarantined => BoundReason::WriterQuarantined,
                FootprintUnknown::Awake => BoundReason::Awake,
                FootprintUnknown::InventoryUnavailable => BoundReason::InventoryUnavailable,
                FootprintUnknown::HeadChanged => BoundReason::HeadChanged,
            }),
        };
        let cut = |position, time_micros| Some(proto::Cut { database_id: database_id.clone(), position, time_micros });
        Ok(proto::RetainedFootprint {
            head_version: footprint.head_version,
            cut: cut(footprint.position, footprint.time_micros),
            restorable_floor: cut(footprint.restorable_floor.position, footprint.restorable_floor.time_micros),
            retained_bytes: Some(proto::WorkBound { bound: Some(bound) }),
            bound_reason: reason.into(),
        })
    }
}

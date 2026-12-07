use rtdb_auth::{CapabilityAdmission, CapabilityRoots};
use rtdb_cell::{grant_roots::RemoteFootprintRoots, head_access::{
    Census, CensusAt, CensusContents, CensusMetric, CensusUnknown, FootprintBound, FootprintInventory, FootprintUnknown,
}};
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

struct FootprintAccess {
    binding: Binding,
    capability: Option<(CapabilityAdmission, &'static dyn rtdb_budget::runtime::HostClock)>,
}

impl FootprintAccess {
    fn check(&self) -> Reply<()> {
        if let Some((capability, clock)) = &self.capability {
            capability.check(clock.now()).map_err(|_| Reason::Unauthorized(Empty {}))?;
        }
        Ok(())
    }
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

    async fn footprint_access(&self, database_id: &Bytes, grant: Option<&FootprintGrant<'_>>) -> Reply<FootprintAccess> {
        let database = uuid::Uuid::from_slice(database_id).map_err(|_|
            Reason::Unsupported(proto::refusal::Unsupported { feature: "a database id must be 16 bytes".into() }))?;
        let node = &self.heads;
        let unauthorized = || Reason::Unauthorized(Empty {});
        let (binding, capability) = if let Some(grant) = grant {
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
        Ok(FootprintAccess { binding, capability })
    }

    async fn footprint(&self, database_id: &Bytes, grant: &Reply<Option<FootprintGrant<'_>>>) -> Reply<proto::RetainedFootprint> {
        let access = self.footprint_access(database_id, grant.as_ref().map_err(Clone::clone)?.as_ref()).await?;
        let Binding { pool, database, .. } = &access.binding;
        let node = &self.heads;
        let footprint = node.access.retained_footprint(pool, *database, node.footprint_inventory.get()).await;
        access.check()?;
        let footprint = footprint.map_err(|error| refusal(&error))?;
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

    pub(super) async fn census(&self, request: proto::LogicalCensusRequest) -> Reply<proto::logical_census_reply::Outcome> {
        use proto::{logical_census::{Contents, Tables}, logical_census_reply::{HeadChanged, Outcome, SuspensionIdentity}};

        let grant = self.footprint_grant().await?;
        let access = self.footprint_access(&request.database_id, grant.as_ref()).await?;
        let Binding { pool, database, .. } = &access.binding;
        let node = &self.heads;
        let result = node.access.logical_census(pool, *database, request.expected_head_version, node.footprint_inventory.get()).await;
        access.check()?;
        let cut_message = |cut: rtdb_store::directory::registers::terminal::TerminalCut| proto::Cut {
            database_id: request.database_id.clone(), position: cut.position, time_micros: cut.time_micros,
        };
        Ok(match result.map_err(|error| refusal(&error))? {
            Census::HeadChanged(current) => Outcome::HeadChanged(HeadChanged {
                current_head_version: current.version,
                current_cut: Some(cut_message(current.cut)),
                held: current.held.map(|held| SuspensionIdentity {
                    retry_key: held.retry_key.into(),
                    scope: Some(proto::ServingScope {
                        r#ref: Some(proto::ScopeRef {
                            database_id: request.database_id.clone(), writer_epoch: held.scope.writer_epoch,
                        }),
                        pool: pool.clone(),
                        cell: node.access.cell().to_owned(),
                    }),
                }),
            }),
            Census::At(CensusAt { version, cut, contents }) => {
                let contents = match contents {
                    CensusContents::Unknown(reason) => Contents::Unknown(census_reason(reason) as i32),
                    CensusContents::Tables(tables) => Contents::Tables(Tables { tables: tables.into_iter().map(|table| proto::TableCensus {
                        schema: table.table.schema,
                        table: table.table.table,
                        live_keys: Some(census_metric(table.live_keys)),
                        logical_key_bytes: Some(census_metric(table.key_bytes)),
                        logical_value_bytes: Some(census_metric(table.value_bytes)),
                        index_bytes: Some(census_metric(table.index_bytes)),
                    }).collect() }),
                };
                Outcome::Census(proto::LogicalCensus {
                    head_version: version,
                    cut: Some(cut_message(cut)),
                    contents: Some(contents),
                })
            }
        })
    }
}

fn census_reason(reason: CensusUnknown) -> proto::CensusUnknown {
    match reason {
        CensusUnknown::WriterQuarantined => proto::CensusUnknown::WriterQuarantined,
        CensusUnknown::InventoryUnavailable => proto::CensusUnknown::InventoryUnavailable,
        CensusUnknown::IncompleteCoverage => proto::CensusUnknown::IncompleteCoverage,
    }
}

fn census_metric(metric: CensusMetric) -> proto::CensusMetric {
    use proto::census_metric::Value;
    proto::CensusMetric { value: Some(match metric {
        CensusMetric::Exact(value) => Value::Exact(value),
        CensusMetric::Unknown(reason) => Value::Unknown(census_reason(reason) as i32),
    }) }
}

use rtdb_effects::{Monotonic, WallClock};
use rtdb_trust::trust_roots::{AdmittedCapability, TrustRootFreshness};
use rtdb_cell::{grant_roots::RemoteFootprintRoots, head_access::{
    Census, CensusAt, CensusContents, FootprintBound, FootprintInventory, FootprintUnknown,
}, head_evidence::NameGone};
use rtdb_trust::capability::{AccessTarget, LabelCoverage};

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
    roots: Arc<TrustRootFreshness>,
    wall: Arc<dyn WallClock>,
}

struct FootprintAccess {
    binding: Binding,
    capability: Option<(AdmittedCapability, Arc<dyn WallClock>)>,
}

impl FootprintAccess {
    fn check(&self) -> Reply<()> {
        if let Some((capability, wall)) = &self.capability {
            capability.check(wall.now()).map_err(|_| Reason::Unauthorized(Empty {}))?;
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
                Err(reason) => Outcome::Refusal(proto::Refusal::new(reason, crate::protocol::RefusalEffect::NotApplied)),
            };
            proto::RetainedFootprintEntry { database_id: query.database_id, outcome: Some(outcome) }
        }).buffered(IN_FLIGHT).collect().await
    }

    async fn footprint_grant(&self) -> Reply<Option<FootprintGrant<'_>>> {
        let Some(grant) = self.principal.workload_grant() else { return Ok(None); };
        let node = &self.heads;
        let (pool, version) = grant.footprint_root(node.access.cell()).ok_or(Reason::Unauthorized(Empty {}))?;
        let watch = node.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
        let roots = if watch.serving_pool() == pool {
            watch.roots.for_version(version).await.map_err(|error| refusal(&error))?
        } else {
            let source = node.remote_footprint_roots.get().ok_or(Reason::Unavailable(Empty {}))?;
            let started = watch.monotonic.now();
            let root_set = source.read(pool).await.map_err(|error| refusal(&error))?
                .ok_or(Reason::Unauthorized(Empty {}))?;
            let roots = Arc::new(TrustRootFreshness::new(Arc::clone(&watch.monotonic)));
            roots.install(root_set, started);
            roots
        };
        Ok(Some(FootprintGrant { grant, pool, roots, wall: Arc::clone(&watch.wall) }))
    }

    async fn footprint_access(&self, database_id: &Bytes, grant: Option<&FootprintGrant<'_>>) -> Reply<FootprintAccess> {
        let database = uuid::Uuid::from_slice(database_id).map_err(|_|
            Reason::InvalidRequest(Empty {}))?;
        let node = &self.heads;
        let unauthorized = || Reason::Unauthorized(Empty {});
        let (binding, capability) = if let Some(grant) = grant {
            let admit = |key: &[u8]| grant.grant.admit_footprint(
                &grant.roots,
                node.access.cell(),
                grant.pool,
                AccessTarget::Database { id: *database.as_bytes(), birth_key: key, labels: &LabelCoverage::All },
                grant.wall.now(),
            );
            match node.access.footprint_binding(database).await.map_err(|error| refusal(&error))? {
                Ok(binding) if binding.pool == grant.pool => {
                    let key = rtdb_log::feed_key::at_birth(&binding.feed_key, database);
                    let capability = admit(&key).map_err(|_| unauthorized())?;
                    (binding, Some((capability, Arc::clone(&grant.wall))))
                }
                Ok(binding) => {
                    let key = rtdb_log::feed_key::at_birth(&binding.feed_key, database);
                    admit(&key).map_err(|_| unauthorized())?;
                    let Some(_) = node.access.moved_from(grant.pool, database).await.map_err(|error| refusal(&error))? else {
                        return Err(unauthorized());
                    };
                    return Err(crate::heads::name_gone(NameGone::Moved(binding.pool)));
                }
                Err(_) => {
                    let Some((key, destination)) = node.access.moved_from(grant.pool, database).await.map_err(|error| refusal(&error))? else {
                        return Err(unauthorized());
                    };
                    admit(&key).map_err(|_| unauthorized())?;
                    return Err(crate::heads::name_gone(NameGone::Moved(destination)));
                }
            }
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

    pub(super) async fn censuses(&self, queries: Vec<proto::LogicalCensusQuery>) -> Vec<proto::LogicalCensusEntry> {
        use proto::logical_census_entry::Outcome;

        if queries.is_empty() { return Vec::new(); }
        let grant = &self.footprint_grant().await;
        stream::iter(queries).map(|query| async move {
            let outcome = self.census(&query, grant).await.unwrap_or_else(|reason| {
                Outcome::Refusal(proto::Refusal::new(reason, crate::protocol::RefusalEffect::NotApplied))
            });
            proto::LogicalCensusEntry { database_id: query.database_id, outcome: Some(outcome) }
        }).buffered(IN_FLIGHT).collect().await
    }

    async fn census(
        &self, query: &proto::LogicalCensusQuery, grant: &Reply<Option<FootprintGrant<'_>>>,
    ) -> Reply<proto::logical_census_entry::Outcome> {
        use proto::{SuspensionIdentity, logical_census::{Contents, Group, Groups}, logical_census_entry::{HeadChanged, Outcome}};

        let access = self.footprint_access(&query.database_id, grant.as_ref().map_err(Clone::clone)?.as_ref()).await?;
        let Binding { pool, database, .. } = &access.binding;
        let node = &self.heads;
        let result = node.access.logical_census(pool, *database, query.expected_head_version, node.footprint_inventory.get()).await;
        access.check()?;
        let cut_message = |cut: rtdb_store::directory::registers::terminal::TerminalCut| proto::Cut {
            database_id: query.database_id.clone(), position: cut.position, time_micros: cut.time_micros,
        };
        Ok(match result.map_err(|error| refusal(&error))? {
            Census::HeadChanged(current) => Outcome::HeadChanged(HeadChanged {
                current_head_version: current.version,
                current_cut: Some(cut_message(current.cut)),
                register_version: current.register.version(),
                register_digest: current.register.digest().to_vec().into(),
                held: current.held.map(|held| SuspensionIdentity {
                    retry_key: held.retry_key.into(),
                    scope: Some(proto::ServingScope {
                        r#ref: Some(proto::ScopeRef {
                            database_id: query.database_id.clone(), writer_epoch: held.scope.writer_epoch,
                        }),
                        pool: pool.clone(),
                        cell: node.access.cell().to_owned(),
                    }),
                }),
            }),
            Census::At(CensusAt { version, cut, register, as_of, contents }) => {
                let contents = match contents {
                    CensusContents::WriterQuarantined => Contents::Unknown(proto::CensusUnknown::WriterQuarantined.into()),
                    CensusContents::Exact(aggregate) => Contents::Groups(Groups {
                        groups: aggregate.group_moments().map(|(name, group)| Group {
                            name: name.to_owned(), totals: Some(census_totals(group)),
                        }).collect(),
                        ungrouped: Some(census_totals(aggregate.ungrouped_moments())),
                        counters: aggregate.counters().map(|(name, total)| proto::logical_census::Counter {
                            name: name.to_owned(),
                            value: total.value,
                            moment: total.moment.to_be_bytes().to_vec().into(),
                        }).collect(),
                    }),
                };
                Outcome::Census(proto::LogicalCensus {
                    head_version: version,
                    cut: Some(cut_message(cut)),
                    register_version: register.version(),
                    register_digest: register.digest().to_vec().into(),
                    as_of_micros: as_of.0,
                    contents: Some(contents),
                })
            }
        })
    }
}

fn census_totals(group: rtdb_fold_persisted::census::GroupTotals) -> proto::CensusTotals {
    proto::CensusTotals {
        live_keys: group.totals.live_keys,
        logical_key_bytes: group.totals.logical_key_bytes,
        logical_value_bytes: group.totals.logical_value_bytes,
        index_bytes: group.totals.index_bytes,
        live_keys_moment: group.moments[0].to_be_bytes().to_vec().into(),
        logical_key_bytes_moment: group.moments[1].to_be_bytes().to_vec().into(),
        logical_value_bytes_moment: group.moments[2].to_be_bytes().to_vec().into(),
        index_bytes_moment: group.moments[3].to_be_bytes().to_vec().into(),
    }
}

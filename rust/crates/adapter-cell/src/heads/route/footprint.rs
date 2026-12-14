use rtdb_effects::WallClock;
use rtdb_trust::trust_roots::AdmittedCapability;
use rtdb_cell::{head_access::{
    Census, CensusAt, CensusContents, FootprintBound, FootprintInventory, FootprintUnknown, Incarnation, IncarnationFloors,
}};
use rtdb_trust::{capability::{AccessTarget, LabelCoverage}, rights::Right};

use super::*;
use proto::{retained_footprint::BoundReason, retained_footprint_entry::Outcome, work_bound::Bound};

impl NodeHeads {
    pub fn attach_footprint_inventory(&self, inventory: FootprintInventory) {
        let _ = self.footprint_inventory.set(inventory);
    }
}

struct FootprintGrant<'a> {
    capability: &'a AdmittedCapability,
    pool: &'a str,
    wall: Arc<dyn WallClock>,
}

struct FootprintAccess {
    binding: Binding,
    capability: Option<(AdmittedCapability, Arc<dyn WallClock>)>,
}

impl FootprintAccess {
    fn check(&self) -> Reply<()> {
        if let Some((capability, wall)) = &self.capability {
            capability.check(wall.now()).map_err(|error| refusal(&error))?;
        }
        Ok(())
    }
}

impl BoundHeads {
    pub(super) async fn footprints(&self, queries: Vec<FootprintQuery>) -> Vec<proto::RetainedFootprintEntry> {
        if queries.is_empty() { return Vec::new(); }
        let grant = &self.footprint_grant().await;
        stream::iter(queries).map(|query| async move {
            let (database_id, answer) = match query {
                FootprintQuery::Database(database) => {
                    let database_id = Bytes::copy_from_slice(&database.0);
                    let answer = self.footprint(database, &database_id, grant).await;
                    (database_id, answer)
                }
                FootprintQuery::InvalidIdentity(database_id) => {
                    let reason = grant.as_ref().err().cloned().unwrap_or_else(|| Reason::InvalidRequest(Empty {}));
                    (database_id, Err(reason))
                }
            };
            let outcome = match answer {
                Ok(footprint) => Outcome::Footprint(footprint),
                Err(reason) => Outcome::Refusal(proto::Refusal::new(reason, rtdb_adapter_protocol::RefusalEffect::NotApplied)),
            };
            proto::RetainedFootprintEntry { database_id, outcome: Some(outcome) }
        }).buffered(IN_FLIGHT).collect().await
    }

    async fn footprint_grant(&self) -> Reply<Option<FootprintGrant<'_>>> {
        let Some(capability) = self.principal.capability() else { return Ok(None); };
        let node = &self.heads;
        if capability.cell().as_str() != node.access.cell()
            || !capability.rights().contains(Right::ReadFootprint)
            || !matches!(capability.label_coverage(), LabelCoverage::All)
        {
            return Err(Reason::Unauthorized(Default::default()));
        }
        let watch = node.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
        Ok(Some(FootprintGrant {
            capability,
            pool: capability.pool().as_str(),
            wall: Arc::clone(&watch.wall),
        }))
    }

    async fn footprint_access(&self, database: uuid::Uuid, grant: Option<&FootprintGrant<'_>>) -> Reply<FootprintAccess> {
        let node = &self.heads;
        let unauthorized = || Reason::Unauthorized(Default::default());
        let (binding, capability) = if let Some(grant) = grant {
            let admit = |key: &[u8]| {
                let target = AccessTarget::Database {
                    id: *database.as_bytes(),
                    birth_key: key,
                    labels: &LabelCoverage::All,
                };
                grant.capability
                    .rights_on(target, grant.wall.now())
                    .ok()
                    .filter(|rights| rights.contains(Right::ReadFootprint))
                    .map(|_| grant.capability.clone())
                    .ok_or_else(unauthorized)
            };
            // A chain names no pool: it covers the database in whichever pool of the cell binds it. A covered database
            // another pool binds, whether it moved there or was born there, is redirected to the route's pool and
            // generation (round 28 G3: the route says where a database lives).
            match node.access.footprint_binding(database).await.map_err(|_| Reason::Unavailable(Empty {}))? {
                Ok(binding) if binding.pool.as_str() == grant.pool => {
                    let key = rtdb_log::feed_key::at_birth(&binding.feed_key, database);
                    let capability = admit(&key)?;
                    (binding.into(), Some((capability, Arc::clone(&grant.wall))))
                }
                Ok(binding) => {
                    let key = rtdb_log::feed_key::at_birth(&binding.feed_key, database);
                    admit(&key)?;
                    node.access.confirm_database_route(database, &rtdb_cell::head_access::DatabaseRoute {
                        pool: binding.pool.clone(), generation: binding.route_generation,
                    }).await.map_err(|error| refusal(&error))?;
                    return Err(crate::heads::moved(binding.pool, binding.route_generation));
                }
                Err(_) => {
                    let Some((key, route)) = node.access.moved_from(grant.pool, database, self.principal.tenant_member())
                        .await.map_err(|_| Reason::Unavailable(Empty {}))? else {
                        return Err(unauthorized());
                    };
                    admit(&key)?;
                    node.access.confirm_database_route(database, &rtdb_cell::head_access::DatabaseRoute {
                        pool: route.pool.clone(), generation: route.generation,
                    }).await.map_err(|error| refusal(&error))?;
                    return Err(crate::heads::moved(route.pool, route.generation));
                }
            }
        } else {
            let binding = node.access.binding(database, self.principal.tenant_member(), |name| {
                authorize_whole_name(&self.principal, name, Right::ReadFootprint)
            }).await.map_err(|error| refusal(&error))?.map_err(|_| unauthorized())?;
            (binding, None)
        };
        Ok(FootprintAccess { binding, capability })
    }

    async fn footprint(
        &self, database: DatabaseId, database_id: &Bytes, grant: &Reply<Option<FootprintGrant<'_>>>,
    ) -> Reply<proto::RetainedFootprint> {
        let grant = grant.as_ref().map_err(Clone::clone)?.as_ref();
        let access = self.footprint_access(uuid::Uuid::from_bytes(database.0), grant).await?;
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

    /// The restorable floor of every writer incarnation of one database, admitted as its footprint is, sealed by the
    /// pool signer of a capability's pool (wave 46 R2).
    pub(super) async fn incarnation_floors(&self, database: DatabaseId) -> Reply<proto::RestorableFloors> {
        let grant = self.footprint_grant().await?;
        let access = self.footprint_access(uuid::Uuid::from_bytes(database.0), grant.as_ref()).await?;
        let database_id = Bytes::copy_from_slice(&database.0);
        let Binding { pool, database, .. } = &access.binding;
        let read = self.heads.floors_at(pool, *database, &database_id).await;
        access.check()?;
        let mut floors = read?;
        FloorsSealer::of(grant.as_ref())?.seal(&mut floors)?;
        Ok(floors)
    }

    /// Admits this call to read one database's restorable floors as `RestorableFloors` admits it, and answers what
    /// seals them for it; refused as that read is refused.
    pub async fn floors_sealer(&self, database_id: &Bytes) -> Reply<FloorsSealer> {
        let grant = self.footprint_grant().await?;
        let database = uuid::Uuid::from_slice(database_id).map_err(|_| Reason::InvalidRequest(Empty {}))?;
        let access = self.footprint_access(database, grant.as_ref()).await?;
        access.check()?;
        FloorsSealer::of(grant.as_ref())
    }

    pub(super) async fn retained_history_floor(&self, database: DatabaseId) -> Reply<proto::RetainedFloor> {
        let grant = self.footprint_grant().await?;
        let access = self.footprint_access(uuid::Uuid::from_bytes(database.0), grant.as_ref()).await?;
        let database_id = Bytes::copy_from_slice(&database.0);
        let Binding { pool, database, .. } = &access.binding;
        let retained = self.heads.retained_floor_at(pool, *database, &database_id).await;
        access.check()?;
        let mut retained = retained?;
        FloorsSealer::of(grant.as_ref())?.seal_retained(&mut retained)?;
        Ok(retained)
    }

    pub(super) async fn censuses(&self, queries: Vec<CensusQuery>) -> Vec<proto::LogicalCensusEntry> {
        use proto::logical_census_entry::Outcome;

        if queries.is_empty() { return Vec::new(); }
        let grant = &self.footprint_grant().await;
        stream::iter(queries).map(|query| async move {
            let database_id = Bytes::copy_from_slice(&query.database.0);
            let outcome = self.census(query, &database_id, grant).await.unwrap_or_else(|reason| {
                Outcome::Refusal(proto::Refusal::new(reason, rtdb_adapter_protocol::RefusalEffect::NotApplied))
            });
            proto::LogicalCensusEntry { database_id, outcome: Some(outcome) }
        }).buffered(IN_FLIGHT).collect().await
    }

    async fn census(
        &self, query: CensusQuery, database_id: &Bytes, grant: &Reply<Option<FootprintGrant<'_>>>,
    ) -> Reply<proto::logical_census_entry::Outcome> {
        use proto::{SuspensionIdentity, logical_census::{Contents, Group, Groups}, logical_census_entry::{HeadChanged, Outcome}};

        let access = self.footprint_access(uuid::Uuid::from_bytes(query.database.0), grant.as_ref().map_err(Clone::clone)?.as_ref()).await?;
        let Binding { pool, database, .. } = &access.binding;
        let node = &self.heads;
        let result = node.access.logical_census(pool, *database, query.expected_head_version.get(), node.footprint_inventory.get()).await;
        access.check()?;
        let cut_message = |cut: rtdb_value::coord::TerminalCut| proto::Cut {
            database_id: database_id.clone(), position: cut.position, time_micros: cut.time_micros,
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
                            database_id: database_id.clone(), writer_epoch: held.scope.writer_epoch,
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

fn census_totals(group: rtdb_cell::head_access::GroupTotals) -> proto::CensusTotals {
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

impl NodeHeads {
    /// The restorable floors of `database_id`, unsealed and admitted to no caller: what a change feed compares its
    /// advances with (wave 46 R6), delivered only under an interest's own admission ([`BoundHeads::floors_sealer`]).
    pub async fn restorable_floors_unsealed(&self, database_id: &Bytes) -> Reply<proto::RestorableFloors> {
        let database = uuid::Uuid::from_slice(database_id).map_err(|_| Reason::InvalidRequest(Empty {}))?;
        let binding = self.access.footprint_binding(database).await.map_err(|error| refusal(&error))?
            .map_err(|_| Reason::Unauthorized(Default::default()))?;
        self.floors_at(binding.pool.as_str(), database, database_id).await
    }

    /// One unsealed head observation for a held change feed.
    /// The feed checks its own interests before delivery.
    pub async fn retained_floor_unsealed(&self, database_id: &Bytes) -> Reply<proto::RetainedFloor> {
        let database = uuid::Uuid::from_slice(database_id).map_err(|_| Reason::InvalidRequest(Empty {}))?;
        let binding = self.access.footprint_binding(database).await.map_err(|error| refusal(&error))?
            .map_err(|_| Reason::Unauthorized(Default::default()))?;
        self.retained_floor_at(binding.pool.as_str(), database, database_id).await
    }

    async fn retained_floor_at(&self, pool: &str, database: uuid::Uuid, database_id: &Bytes) -> Reply<proto::RetainedFloor> {
        let history = self.access.retained_floor(pool, database).await.map_err(|error| refusal(&error))?;
        Ok(proto::RetainedFloor {
            floor: Some(proto::Cut {
                database_id: database_id.clone(),
                position: history.in_force.position,
                time_micros: history.in_force.time_micros,
            }),
            collected_before: history.collected_before,
            seal: Bytes::new(),
        })
    }

    async fn floors_at(&self, pool: &str, database: uuid::Uuid, database_id: &Bytes) -> Reply<proto::RestorableFloors> {
        let history = self.seal_history.get().ok_or(Reason::Unavailable(Empty {}))?;
        let read = self.access.incarnation_floors(pool, database, history).await
            .map_err(|error| super::seal_history::chain_refusal(database_id, None, error))?;
        Ok(restorable_floors(database_id, &read))
    }
}

/// What seals a database's restorable floors for one admitted call: the pool signer of its capability's pool, or
/// nothing for a configured principal, whose deployment has no pool signer.
pub struct FloorsSealer(Option<(String, String, Arc<rtdb_trust::capability::PoolSigner>)>);

impl FloorsSealer {
    fn of(grant: Option<&FootprintGrant<'_>>) -> Reply<Self> {
        let Some(grant) = grant else { return Ok(Self(None)) };
        let signer = grant.capability.pool_signer().ok_or(Reason::Unavailable(Empty {}))?;
        Ok(Self(Some((grant.capability.cell().as_str().to_owned(), grant.pool.to_owned(), signer))))
    }

    /// Whether it seals: a capability's call.
    pub fn signs(&self) -> bool { self.0.is_some() }

    /// Seals `floors` as `RestorableFloors` seals them; a configured principal's leaves them unsealed.
    pub fn seal(&self, floors: &mut proto::RestorableFloors) -> Reply<()> {
        if let Some((cell, pool, signer)) = &self.0 {
            rtdb_adapter_api::evidence::floors::seal(floors, cell, pool, signer).map_err(|error| refusal(&error))?;
        }
        Ok(())
    }

    /// Seals a retained-floor snapshot for the same footprint authority.
    pub fn seal_retained(&self, retained: &mut proto::RetainedFloor) -> Reply<()> {
        if let Some((cell, pool, signer)) = &self.0 {
            rtdb_adapter_api::evidence::floors::seal_retained(retained, cell, pool, signer).map_err(|error| refusal(&error))?;
        }
        Ok(())
    }
}

/// The wire form of `read`, the floors of the database `database_id`, unsealed.
pub(crate) fn restorable_floors(database_id: &Bytes, read: &IncarnationFloors) -> proto::RestorableFloors {
    use proto::incarnation::Opened;
    let cut = |position, time_micros| Some(proto::Cut { database_id: database_id.clone(), position, time_micros });
    let floor = |floor: rtdb_log::restorable_floor::RestorableFloor| cut(floor.position, floor.time_micros);
    proto::RestorableFloors {
        head_version: read.head_version,
        database_floor: floor(read.database),
        incarnations: read.incarnations.iter().map(|entry| proto::IncarnationFloor {
            incarnation: Some(proto::Incarnation {
                opened: Some(match entry.incarnation {
                    Incarnation::Birth => Opened::Birth(Empty {}),
                    Incarnation::Restored { marker } => Opened::RestoredAt(marker.0),
                }),
            }),
            retired: entry.retired.map(|retired| proto::Retirement {
                marker: retired.marker.0,
                marker_version: (retired.marker_version.0 != retired.marker.0).then_some(retired.marker_version.0),
                cap: cut(retired.cap.0, retired.cap_time_micros),
            }),
            floor: floor(entry.floor),
        }).collect(),
        targets: read.targets.iter().map(|target| Bytes::copy_from_slice(target.as_bytes())).collect(),
        seal: Bytes::new(),
    }
}

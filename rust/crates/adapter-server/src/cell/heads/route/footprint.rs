use crate::protocol::release::UnaryAnswer;
use rtdb_auth::{AnswerRelease, ConfiguredFootprint};
use rtdb_trust::trust_roots::AdmittedCapability;
use rtdb_cell::{head_access::{
    Census, CensusAsk, CensusAt, CensusContents, CensusCut, FootprintBound, FootprintUnknown, Incarnation, IncarnationFloors,
}};
use rtdb_database::serving::AttachmentAccess;
use std::num::NonZeroU64;
use rtdb_trust::{capability::{AccessTarget, LabelCoverage, RootRef}, rights::Right};

use super::*;
use proto::{retained_footprint::BoundReason, retained_footprint_entry::Outcome, work_bound::Bound};

#[derive(Clone, Copy)]
enum FootprintGrant<'a> {
    Capability { capability: &'a AdmittedCapability, watch: &'a PoolWatch },
    Configured,
}

impl FootprintGrant<'_> {
    fn release(self, renewed: Renewed<'_>, binding: &Binding) -> Reply<AnswerRelease> {
        match self {
            Self::Capability { watch, .. } => {
                let capability = renewed.capability().ok_or_else(|| Reason::Unauthorized(Default::default()))?;
                let key = rtdb_log::feed_key::at_birth(&binding.feed_key, binding.database.uuid());
                let (sampled, now) = (watch.monotonic.now(), watch.wall.now());
                capability.authorize_footprint(&binding.pool, *binding.database.uuid().as_bytes(), &key, now)
                    .and_then(|permit| permit.into_answer_release(sampled, now))
                    .map_err(|error| refusal(&error))
            }
            Self::Configured => {
                let name = binding.name.as_deref().ok_or_else(|| Reason::Unauthorized(Default::default()))?;
                renewed.principal().configured_footprint(name).map(ConfiguredFootprint::into_answer_release)
                    .map_err(|error| refusal(&error))
            }
        }
    }
}

/// Whose databases one read may name.
#[derive(Clone, Copy)]
enum Reach {
    /// Only those that name the caller in their audience.
    Audience,
    /// Also the others, for a chain under a root that the configuration of this process names as a census client.
    CensusClient,
}

/// What a caller with the right to footprints hears of a database outside its reach, and of one that does not exist.
fn outside_reach() -> Reason {
    Reason::Unauthorized(proto::refusal::Unauthorized { outside_footprint_audience: true, ..Default::default() })
}

impl BoundHeads {
    pub(super) async fn footprints(&self, queries: Vec<FootprintQuery>) -> UnaryAnswer<Vec<proto::RetainedFootprintEntry>> {
        let grant = &self.footprint_grant();
        let entries = stream::iter(queries).map(|query| async move {
            let (database_id, answer) = match query {
                FootprintQuery::Database(database) => {
                    let database_id = Bytes::copy_from_slice(&database.0);
                    let answer = self.footprint(database, &database_id, grant).await;
                    (database_id, answer)
                }
                FootprintQuery::InvalidIdentity(database_id) => {
                    let reason = grant.as_ref().err().cloned().unwrap_or_else(|| Reason::InvalidRequest(Default::default()));
                    (database_id, Err(reason))
                }
            };
            let entry = |outcome| proto::RetainedFootprintEntry { database_id, outcome: Some(outcome) };
            match answer {
                Ok((footprint, release)) => UnaryAnswer::cleared(Cleared::unerasable(entry(Outcome::Footprint(footprint)), NoErasable::Footprint), release),
                Err(reason) => UnaryAnswer::refused(entry(Outcome::Refusal(proto::Refusal::for_verb(Verb::RetainedFootprint, within_ceiling(&self.principal, reason), true)))),
            }
        }).buffered(IN_FLIGHT).collect().await;
        UnaryAnswer::batch(entries)
    }

    /// Whether the caller may read the footprint of any database at all, which is judged before what it asks for.
    pub(crate) fn footprint_right(&self) -> Reply<()> { self.footprint_grant().map(|_| ()) }

    fn footprint_grant(&self) -> Reply<FootprintGrant<'_>> {
        let Some(capability) = self.principal.capability() else {
            if !self.principal.reads_some_footprint().map_err(|error| refusal(&error))? {
                return Err(Reason::Unauthorized(Default::default()));
            }
            return Ok(FootprintGrant::Configured);
        };
        let node = &self.heads;
        if capability.cell().as_str() != node.access.cell()
            || !capability.rights().contains(Right::ReadFootprint)
            || !matches!(capability.label_coverage(), LabelCoverage::All)
        {
            return Err(Reason::Unauthorized(Default::default()));
        }
        let watch = node.pool_watch.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
        Ok(FootprintGrant::Capability { capability, watch })
    }

    /// The reach of the four footprint reads under `grant`. The caller can neither state nor widen it.
    fn footprint_reach(&self, grant: FootprintGrant<'_>) -> Reach {
        match grant {
            FootprintGrant::Capability { capability, .. } => match capability.root() {
                RootRef::Operator(root) if self.heads.census_client_roots.contains(root) => Reach::CensusClient,
                RootRef::Operator(_) | RootRef::PoolSigner { .. } => Reach::Audience,
            },
            FootprintGrant::Configured => Reach::Audience,
        }
    }

    async fn footprint_access(&self, database: uuid::Uuid, grant: FootprintGrant<'_>, reach: Reach) -> Reply<Binding> {
        let node = &self.heads;
        if let FootprintGrant::Capability { capability, watch } = grant {
            let pool = capability.pool().as_str();
            let covers = |_: &Pool, birth_key: &[u8]| {
                let target = AccessTarget::Database { id: *database.as_bytes(), birth_key, labels: &LabelCoverage::All };
                Ok(capability.rights_on(target, watch.wall.now()).is_ok_and(|rights| rights.contains(Right::ReadFootprint)))
            };
            let audience = match reach {
                Reach::Audience => FootprintAudience::Member(self.principal.tenant_member()),
                Reach::CensusClient => FootprintAudience::CensusClient,
            };
            // A chain names no pool: it covers the database in whichever pool of the cell binds it. A covered database
            // another pool binds, whether it moved there or was born there, is redirected to the route's pool and
            // generation (round 28 G3: the route says where a database lives).
            match node.access.footprint_binding(database, audience, covers).await.map_err(|_| Reason::Unavailable(Empty {}))? {
                Ok((binding, _)) if binding.pool.as_str() == pool => Ok(binding),
                Ok((binding, generation)) => {
                    let placed = Pool::new(binding.pool);
                    node.access.confirm_database_route(database, &rtdb_cell::head_access::DatabaseRoute {
                        pool: placed.clone(), generation,
                    }).await.map_err(|error| refusal(&error))?.map_err(crate::cell::heads::name_gone)?;
                    Err(crate::cell::heads::moved(placed, generation))
                }
                Err(_) => {
                    let Some(route) = node.access.moved_from(pool, database, |access: &AttachmentAccess| audience.admits(access), covers)
                        .await.map_err(|_| Reason::Unavailable(Empty {}))? else {
                        return Err(outside_reach());
                    };
                    node.access.confirm_database_route(database, &rtdb_cell::head_access::DatabaseRoute {
                        pool: route.pool.clone(), generation: route.generation,
                    }).await.map_err(|error| refusal(&error))?.map_err(crate::cell::heads::name_gone)?;
                    Err(crate::cell::heads::moved(route.pool, route.generation))
                }
            }
        } else {
            node.access.binding(database, self.principal.tenant_member(), |name| {
                authorize_whole_name(&self.principal, name, Right::ReadFootprint)
            }).await.map_err(|error| refusal(&error))?.map_err(|_| outside_reach())
        }
    }

    async fn footprint(
        &self, database: DatabaseId, database_id: &Bytes, grant: &Reply<FootprintGrant<'_>>,
    ) -> Reply<(proto::RetainedFootprint, AnswerRelease)> {
        let grant = *grant.as_ref().map_err(Clone::clone)?;
        let binding = self.footprint_access(uuid::Uuid::from_bytes(database.0), grant, self.footprint_reach(grant)).await?;
        let Binding { pool, database, .. } = &binding;
        let node = &self.heads;
        let footprint = node.access.retained_footprint(pool, *database, node.footprint_inventory.as_ref()).await;
        let release = grant.release(self.renewed().await?, &binding)?;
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
        Ok((proto::RetainedFootprint {
            head_version: footprint.head_version,
            cut: cut(footprint.position, footprint.time_micros),
            restorable_floor: cut(footprint.restorable_floor.position, footprint.restorable_floor.time_micros),
            retained_bytes: Some(proto::WorkBound { bound: Some(bound) }),
            bound_reason: reason.into(),
            order_time_micros: footprint.order_time.map(|time| time.as_micros()),
        }, release))
    }

    /// The restorable floor of every writer incarnation of one database, admitted as its footprint is, sealed by the
    /// pool signer of a capability's pool (wave 46 R2).
    pub(super) async fn incarnation_floors(&self, database: DatabaseId) -> Reply<(proto::RestorableFloors, AnswerRelease)> {
        let grant = self.footprint_grant()?;
        let binding = self.footprint_access(uuid::Uuid::from_bytes(database.0), grant, self.footprint_reach(grant)).await?;
        let database_id = Bytes::copy_from_slice(&database.0);
        let Binding { pool, database, .. } = &binding;
        let read = self.heads.floors_at(pool, *database, &database_id).await;
        let release = grant.release(self.renewed().await?, &binding)?;
        let mut floors = read?;
        FloorsSealer::of(grant, self.heads.pool_watch.as_ref())?.seal(&mut floors)?;
        Ok((floors, release))
    }

    /// Re-admits one interest authority after observing the floors, returning its signer and release together.
    /// A change feed asks the audience of every caller, a census client included.
    pub async fn floors_sealer(&self, database_id: &Bytes) -> Reply<(FloorsSealer, AnswerRelease)> {
        let grant = self.footprint_grant()?;
        let database = uuid::Uuid::from_slice(database_id).map_err(|_| Reason::InvalidRequest(Default::default()))?;
        let binding = self.footprint_access(database, grant, Reach::Audience).await?;
        let release = grant.release(self.renewed().await?, &binding)?;
        Ok((FloorsSealer::of(grant, self.heads.pool_watch.as_ref())?, release))
    }

    pub(super) async fn retained_history_floor(&self, database: DatabaseId) -> Reply<(proto::RetainedFloor, AnswerRelease)> {
        let grant = self.footprint_grant()?;
        let binding = self.footprint_access(uuid::Uuid::from_bytes(database.0), grant, self.footprint_reach(grant)).await?;
        let database_id = Bytes::copy_from_slice(&database.0);
        let Binding { pool, database, .. } = &binding;
        let retained = self.heads.retained_floor_at(pool, *database, &database_id).await;
        let release = grant.release(self.renewed().await?, &binding)?;
        let mut retained = retained?;
        FloorsSealer::of(grant, self.heads.pool_watch.as_ref())?.seal_retained(&mut retained)?;
        Ok((retained, release))
    }

    pub(super) async fn censuses(&self, queries: Vec<CensusQuery>) -> UnaryAnswer<Vec<proto::LogicalCensusEntry>> {
        use proto::logical_census_entry::Outcome;

        let grant = &self.footprint_grant();
        let entries = stream::iter(queries).map(|query| async move {
            let database_id = Bytes::copy_from_slice(&query.database.0);
            let answer = self.census(query, &database_id, grant).await;
            let entry = |outcome| proto::LogicalCensusEntry { database_id, outcome: Some(outcome) };
            match answer {
                Ok((outcome, release)) => {
                    let (outcome, closure) = outcome.split();
                    UnaryAnswer::cleared(closure.over(entry(outcome)), release)
                }
                Err(reason) => UnaryAnswer::refused(entry(Outcome::Refusal(proto::Refusal::for_verb(Verb::LogicalCensus, within_ceiling(&self.principal, reason), true)))),
            }
        }).buffered(IN_FLIGHT).collect().await;
        UnaryAnswer::batch(entries)
    }

    async fn census(
        &self, query: CensusQuery, database_id: &Bytes, grant: &Reply<FootprintGrant<'_>>,
    ) -> Reply<(Cleared<proto::logical_census_entry::Outcome>, AnswerRelease)> {
        use proto::{SuspensionIdentity, logical_census::{Contents, Group, Groups}, logical_census_entry::{HeadChanged, NotFinal, Outcome}};

        let grant = *grant.as_ref().map_err(Clone::clone)?;
        let binding = self.footprint_access(uuid::Uuid::from_bytes(query.database.0), grant, self.footprint_reach(grant)).await?;
        let Binding { pool, database, .. } = &binding;
        let node = &self.heads;
        let ask = CensusAsk { expected: query.expected_head_version.map(NonZeroU64::get), final_at: query.final_at };
        let result = node.access.logical_census(pool, *database, ask, node.footprint_inventory.as_ref()).await;
        let release = grant.release(self.renewed().await?, &binding)?;
        let cut_message = |cut: CensusCut| proto::Cut {
            database_id: database_id.clone(), position: cut.version.0, time_micros: cut.time_micros,
        };
        let log_cut = |cut: CensusCut| cut.log_position.map(|position| proto::LogCut {
            database_id: database_id.clone(), log_position: position.0, time_micros: cut.time_micros,
        });
        let (census, closure) = result.map_err(|error| refusal(&error))?.split();
        let outcome = match census {
            Census::HeadChanged(current) => Outcome::HeadChanged(HeadChanged {
                current_head_version: current.version,
                current_cut: Some(cut_message(current.cut)),
                current_log_cut: log_cut(current.cut),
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
            Census::NotFinal { version, cut, as_of } => Outcome::NotFinal(NotFinal {
                head_version: version, cut: Some(cut_message(cut)), as_of_micros: as_of.0,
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
                    log_cut: log_cut(cut),
                    register_version: register.version(),
                    register_digest: register.digest().to_vec().into(),
                    as_of_micros: as_of.0,
                    contents: Some(contents),
                })
            }
        };
        Ok((closure.over(outcome), release))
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
        let database = uuid::Uuid::from_slice(database_id).map_err(|_| Reason::InvalidRequest(Default::default()))?;
        let (binding, _) = self.access.footprint_binding(database, FootprintAudience::Unreleased, |_, _| Ok(true)).await.map_err(|error| refusal(&error))?
            .map_err(|_| Reason::Unauthorized(Default::default()))?;
        self.floors_at(binding.pool.as_str(), binding.database, database_id).await
    }

    /// One unsealed head observation for a held change feed.
    /// The feed checks its own interests before delivery.
    pub async fn retained_floor_unsealed(&self, database_id: &Bytes) -> Reply<proto::RetainedFloor> {
        let database = uuid::Uuid::from_slice(database_id).map_err(|_| Reason::InvalidRequest(Default::default()))?;
        let (binding, _) = self.access.footprint_binding(database, FootprintAudience::Unreleased, |_, _| Ok(true)).await.map_err(|error| refusal(&error))?
            .map_err(|_| Reason::Unauthorized(Default::default()))?;
        self.retained_floor_at(binding.pool.as_str(), binding.database, database_id).await
    }

    async fn retained_floor_at(&self, pool: &str, database: AdmittedDatabase, database_id: &Bytes) -> Reply<proto::RetainedFloor> {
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

    async fn floors_at(&self, pool: &str, database: AdmittedDatabase, database_id: &Bytes) -> Reply<proto::RestorableFloors> {
        let history = self.seal_history.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
        let read = self.access.incarnation_floors(pool, database, history).await
            .map_err(|error| super::seal_history::chain_refusal(database_id, None, error))?;
        Ok(restorable_floors(database_id, &read))
    }
}

/// What seals a database's restorable floors for one admitted call: the pool signer of its capability's pool, or the
/// local pool's signer for a configured principal when the deployment has one.
pub struct FloorsSealer(Option<(String, String, Arc<rtdb_trust::capability::PoolSigner>)>);

impl FloorsSealer {
    fn of(grant: FootprintGrant<'_>, pool_watch: Option<&pool_watch::PoolWatch>) -> Reply<Self> {
        if let FootprintGrant::Capability { capability, .. } = grant {
            let signer = capability.pool_signer().ok_or(Reason::Unavailable(Empty {}))?;
            return Ok(Self(Some((capability.cell().as_str().to_owned(), capability.pool().as_str().to_owned(), signer))));
        }
        if let Some(watch) = pool_watch
            && let Ok(roots) = watch.roots.observed()
            && let Some(signer) = watch.roots.signer()
        {
            return Ok(Self(Some((roots.cell().as_str().to_owned(), watch.pool.clone(), signer))));
        }
        Ok(Self(None))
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

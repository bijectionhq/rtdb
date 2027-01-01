use rtdb_trust::session::DatabaseSession;
use rtdb_cell::head_access::{Incarnation, IncarnationFloors};
use rtdb_history::attachment::access::AttachmentAccess;
use rtdb_trust::{acl::{AccessTarget}, rights::Right};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod footprint_step;

use footprint_step as step;

use super::*;

#[derive(Clone, Copy)]
enum FootprintGrant<'a> {
    Capability { capability: &'a DatabaseSession, watch: &'a PoolWatch },
    Configured,
}

impl FootprintGrant<'_> {
    fn release(self, renewed: Renewed<'_>, binding: &Binding) -> Reply<()> {
        match self {
            Self::Capability { watch, .. } => {
                let capability = renewed.role_session().ok_or_else(|| Reason::Unauthorized(Default::default()))?;
                let key = rtdb_domain::feed_key::at_birth(&binding.feed_key, binding.database.uuid());
                let (sampled, now) = (watch.monotonic.now(), watch.wall.now());
                capability.authorize_footprint(&binding.pool, *binding.database.uuid().as_bytes(), &key, now)
                    .and_then(|permit| permit.check_page(sampled, now))
                    .map_err(|error| refusal(&error))
            }
            Self::Configured => {
                let name = binding.name.as_deref().ok_or_else(|| Reason::Unauthorized(Default::default()))?;
                renewed.principal().configured_footprint(name).map(drop)
                    .map_err(|error| refusal(&error))
            }
        }
    }
}

/// What a caller with the right to footprints hears of a database outside its reach, and of one that does not exist.
fn outside_reach() -> Reason {
    Reason::Unauthorized(proto::refusal::Unauthorized { outside_footprint_audience: true, ..Default::default() })
}

impl BoundHeads {
    /// Whether the caller may read the footprint of any database at all, which is judged before what it asks for.
    pub(crate) fn footprint_right(&self) -> Reply<()> { self.footprint_grant().map(|_| ()) }

    fn footprint_grant(&self) -> Reply<FootprintGrant<'_>> {
        let Some(capability) = self.principal.role_session() else {
            if !self.principal.reads_some_footprint().map_err(|error| refusal(&error))? {
                return Err(Reason::Unauthorized(Default::default()));
            }
            return Ok(FootprintGrant::Configured);
        };
        let node = &self.heads;
        node.reaches_cell(CellRead::Footprint, Some(capability), capability.rights().contains(Right::ReadFootprint))?;
        let watch = node.pool_watch.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
        Ok(FootprintGrant::Capability { capability, watch })
    }

    async fn footprint_access(&self, database: uuid::Uuid, grant: FootprintGrant<'_>) -> Reply<Binding> {
        if let FootprintGrant::Capability { capability, watch } = grant {
            return self.covered_binding(database, capability, watch).await;
        }
        self.heads.access.binding(database, self.principal.tenant_member(), |name| {
            authorize_whole_name(&self.principal, name, Right::ReadFootprint)
        }).await.map_err(|error| refusal(&error))?.map_err(|_| outside_reach())
    }

    /// The binding of a database that a chain covers.
    /// A chain names no pool: it covers the database in whichever pool of the cell binds it. A covered database
    /// another pool binds, whether it moved there or was born there, is redirected to the route's pool and
    /// generation (round 28 G3: the route says where a database lives).
    async fn covered_binding(
        &self, database: uuid::Uuid, capability: &DatabaseSession, watch: &PoolWatch,
    ) -> Reply<Binding> {
        let access = &self.heads.access;
        let pool = capability.pool().as_str();
        let covers = |_: &Pool, birth_key: &[u8]| {
            let target = AccessTarget::Database { id: *database.as_bytes(), birth_key };
            Ok(step::footprint_covered(capability.rights_on(target, watch.wall.now()).map(|rights| rights.contains(Right::ReadFootprint))))
        };
        let found = access.metadata_binding(database, |held| held.admits(self.principal.tenant_member()), covers).await.map_err(|_| Reason::Unavailable(Empty {}))?;
        let (pool, generation) = match route_step::known_route(found) {
            Some((binding, _)) if in_pool(&binding.pool, pool) => return Ok(binding),
            Some((binding, generation)) => (Pool::new(binding.pool), generation),
            None => access.moved_from(pool, database, |held: &AttachmentAccess| held.admits(self.principal.tenant_member()), covers)
                .await.map_err(|_| Reason::Unavailable(Empty {}))?
                .map(|route| (route.pool, route.generation)).ok_or_else(outside_reach)?,
        };
        access.confirm_database_route(database, &rtdb_cell::head_access::DatabaseRoute { pool: pool.clone(), generation })
            .await.map_err(|error| refusal(&error))?.map_err(crate::cell::heads::name_gone)?;
        Err(crate::cell::heads::moved(pool, generation))
    }

    /// The restorable floor of every writer incarnation of one database, admitted as its footprint is, sealed by the
    /// pool signer of a capability's pool (wave 46 R2).
    pub(super) async fn incarnation_floors(&self, database: DatabaseId) -> Reply<proto::RestorableFloors> {
        let grant = self.footprint_grant()?;
        let binding = self.footprint_access(uuid::Uuid::from_bytes(database.0), grant).await?;
        let database_id = Bytes::copy_from_slice(&database.0);
        let Binding { pool, database, .. } = &binding;
        let read = self.heads.floors_at(pool, *database, &database_id).await;
        grant.release(self.renewed().await?, &binding)?;
        let mut floors = read?;
        FloorsSealer::of(grant, self.heads.pool_watch.as_ref())?.seal(&mut floors)?;
        Ok(floors)
    }

    /// Re-admits one interest authority after observing the floors, returning its signer and release together.
    pub async fn floors_sealer(&self, database_id: &Bytes) -> Reply<FloorsSealer> {
        let grant = self.footprint_grant()?;
        let database = uuid::Uuid::from_slice(database_id).map_err(|_| Reason::InvalidRequest(Default::default()))?;
        let binding = self.footprint_access(database, grant).await?;
        grant.release(self.renewed().await?, &binding)?;
        Ok(FloorsSealer::of(grant, self.heads.pool_watch.as_ref())?)
    }

    pub(super) async fn retained_history_floor(&self, database: DatabaseId, challenge: Option<[u8; 16]>) -> Reply<proto::RetainedFloor> {
        let grant = self.footprint_grant()?;
        let binding = self.footprint_access(uuid::Uuid::from_bytes(database.0), grant).await?;
        let database_id = Bytes::copy_from_slice(&database.0);
        let Binding { pool, database, .. } = &binding;
        let retained = match challenge {
            None => self.heads.retained_floor_at(pool, *database, &database_id).await,
            Some(challenge) => self.lineage_at(pool, *database, database_id, challenge).await,
        };
        grant.release(self.renewed().await?, &binding)?;
        let mut retained = retained?;
        let sealer = FloorsSealer::of(grant, self.heads.pool_watch.as_ref())?;
        if !step::can_seal_retained(challenge.is_some(), sealer.signs()) { return Err(Reason::Unavailable(Empty {})); }
        sealer.seal_retained(&mut retained)?;
        Ok(retained)
    }

    async fn lineage_at(
        &self, pool: &str, database: AdmittedDatabase, database_id: Bytes, challenge: [u8; 16],
    ) -> Reply<proto::RetainedFloor> {
        self.directory_release(database.uuid(), pool).await?;
        let read = self.heads.access.lineage(pool, database, self.heads.seal_history.get()).await.map_err(|e| refusal(&e))?;
        let birth = crate::protocol::seal_evidence::birth_evidence_bytes(&read.birth).map_err(|e| refusal(&e))?;
        self.directory_release(database.uuid(), pool).await?;
        Ok(proto::RetainedFloor {
            floor: Some(proto::Cut {
                database_id: database_id.clone(), position: Some(read.retained.floor.position),
                time_micros: read.retained.floor.time_micros,
            }),
            collected_before: read.retained.collected_before, seal: Bytes::new(),
            lineage: Some(proto::LineageObservation {
                challenge: Bytes::copy_from_slice(&challenge), birth: birth.into(), writer_epoch: Some(read.writer_epoch),
                head: Some(proto::Cut { database_id, position: Some(read.head.0), time_micros: None }),
            }),
        })
    }
}

impl NodeHeads {
    /// The restorable floors of `database_id`, unsealed and admitted to no caller: what a change feed compares its
    /// advances with (wave 46 R6), delivered only under an interest's own admission ([`BoundHeads::floors_sealer`]).
    pub async fn restorable_floors_unsealed(&self, database_id: &Bytes) -> Reply<proto::RestorableFloors> {
        let database = uuid::Uuid::from_slice(database_id).map_err(|_| Reason::InvalidRequest(Default::default()))?;
        let (binding, _) = self.access.metadata_binding(database, |_| true, |_, _| Ok(true)).await.map_err(|error| refusal(&error))?
            .map_err(|_| Reason::Unauthorized(Default::default()))?;
        self.floors_at(binding.pool.as_str(), binding.database, database_id).await
    }

    /// One unsealed head observation for a held change feed.
    /// The feed checks its own interests before delivery.
    pub async fn retained_floor_unsealed(&self, database_id: &Bytes) -> Reply<proto::RetainedFloor> {
        let database = uuid::Uuid::from_slice(database_id).map_err(|_| Reason::InvalidRequest(Default::default()))?;
        let (binding, _) = self.access.metadata_binding(database, |_| true, |_, _| Ok(true)).await.map_err(|error| refusal(&error))?
            .map_err(|_| Reason::Unauthorized(Default::default()))?;
        self.retained_floor_at(binding.pool.as_str(), binding.database, database_id).await
    }

    async fn retained_floor_at(&self, pool: &str, database: AdmittedDatabase, database_id: &Bytes) -> Reply<proto::RetainedFloor> {
        let history = self.access.retained_floor(pool, database).await.map_err(|error| refusal(&error))?;
        Ok(proto::RetainedFloor {
            floor: Some(proto::Cut {
                database_id: database_id.clone(),
                position: Some(history.floor.position),
                time_micros: history.floor.time_micros,
            }),
            collected_before: history.collected_before, lineage: None,
            seal: Bytes::new(),
        })
    }

    async fn floors_at(&self, pool: &str, database: AdmittedDatabase, database_id: &Bytes) -> Reply<proto::RestorableFloors> {
        let history = self.seal_history.get().ok_or(Reason::Unavailable(Empty {}))?;
        let read = self.access.incarnation_floors(pool, database, history).await
            .map_err(|error| super::seal_history::history_refusal(database_id, super::page_step::HistoryQuestion::Floors, error))?;
        Ok(restorable_floors(database_id, &read))
    }
}

/// What seals a database's restorable floors for one admitted call: the pool signer of its capability's pool, or the
/// local pool's signer for a configured principal when the deployment has one.
pub struct FloorsSealer(Option<(String, String, Arc<rtdb_crypto::evidence::PoolSigner>)>);

impl FloorsSealer {
    fn of(grant: FootprintGrant<'_>, pool_watch: Option<&pool_watch::PoolWatch>) -> Reply<Self> {
        if let FootprintGrant::Capability { capability, .. } = grant {
            let signer = capability.pool_signer().ok_or(Reason::Unavailable(Empty {}))?;
            return Ok(Self(Some((capability.cell().as_str().to_owned(), capability.pool().as_str().to_owned(), signer))));
        }
        Ok(Self(pool_watch.and_then(|watch| {
            let roots = step::signing_roots(watch.roots.observed())?;
            let signer = watch.roots.signer()?;
            Some((roots.cell().as_str().to_owned(), watch.pool.clone(), signer))
        })))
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
    let cut = |position, time_micros| Some(proto::Cut { database_id: database_id.clone(), position: Some(position), time_micros });
    proto::RestorableFloors {
        head_version: read.head_version,
        database_floor: cut(read.database.position, read.database.time_micros),
        incarnations: read.incarnations.iter().map(|entry| proto::IncarnationFloor {
            incarnation: Some(proto::Incarnation {
                opened: Some(match entry.incarnation {
                    Incarnation::Birth => Opened::Birth(Empty {}),
                    Incarnation::Restored { marker } => Opened::RestoredAt(marker.0),
                }),
            }),
            retired: entry.retired.map(|retired| proto::Retirement {
                marker: retired.marker.0,
                marker_version: step::marker_version(retired.marker.0, retired.marker_version.0),
                cap: cut(retired.cap.0, retired.cap_time_micros),
            }),
            floor: cut(entry.floor.position, entry.floor.time_micros),
        }).collect(),
        targets: read.targets.iter().map(|target| Bytes::copy_from_slice(target.as_bytes())).collect(),
        seal: Bytes::new(),
    }
}

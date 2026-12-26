#[path = "transition_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod transition_step;

use super::{phase_step::{Act, Count, counted, phase_after, pool_takes}, *};

/// The action a database intent asks one partition to commit.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum RouteWrite {
    Claim { incarnation: Uuid },
    ReserveBirth,
    /// Reserves a prepared fork's own pool, which may drain already.
    KeepBirth,
    PublishBirth,
    Replace { database: Db },
    Reserve { to: Pool, relocation: Relocation },
    Admit,
    AbortAdmitted,
    Cancel,
    Finish,
    Vacate,
}

impl RouteWrite {
    fn act(&self, before: &RouteState) -> Act {
        match self {
            Self::Claim { .. } => transition_step::claim(),
            Self::ReserveBirth | Self::KeepBirth => self.reserve_birth_act(),
            Self::PublishBirth => transition_step::publish_birth(),
            Self::Replace { .. } | Self::Vacate => self.leave_route_act(),
            Self::Reserve { .. } => transition_step::reserve_move(),
            Self::Admit => transition_step::admit_move(),
            Self::AbortAdmitted | Self::Cancel => self.withdraw_act(),
            Self::Finish => Self::finish_act(before),
        }
    }

    fn reserve_birth_act(&self) -> Act {
        transition_step::reserve_birth(matches!(self, Self::KeepBirth))
    }

    fn leave_route_act(&self) -> Act {
        transition_step::leave_route(matches!(self, Self::Replace { .. }))
    }

    fn withdraw_act(&self) -> Act {
        transition_step::withdraw(matches!(self, Self::AbortAdmitted))
    }

    fn finish_act(before: &RouteState) -> Act {
        transition_step::finish_move(matches!(before, RouteState::Moving { relocation: Relocation::DirectoryMove, .. }))
    }
}

impl ControlRecords {
    pub(in crate::records) async fn transit_route<T>(
        &self, cell: &Cell, database: Db, local_pool: Option<&Pool>,
        mut decide: impl FnMut(&RouteState) -> Result<RouteStep<T>>,
    ) -> Result<T> {
        let key = self.route_key(cell, database)?;
        for _ in 0..APPEND_BUDGET {
            let slot = self.routes().read(&key).await?;
            if let Some(intent) = slot.as_ref().and_then(|slot| slot.value.intent.as_ref()) {
                if !phase_step::in_scope(local_pool.map(|pool| *pool == intent.pool)) {
                    return Err(conflict(database));
                }
                self.commit_route_intent(cell, database, intent).await?;
                continue;
            }
            let state = slot.as_ref().map_or(&RouteState::Vacant, |slot| &slot.value.state);
            let step = decide(state)?;
            let (pool, write) = match (step, state) {
                (RouteStep::Done(value), _) => return Ok(value),
                (RouteStep::Claim { pool }, RouteState::Vacant) => {
                    self.require_open_route_pool(cell, &pool).await?;
                    (pool, RouteWrite::Claim { incarnation: Uuid::from_bytes(rtdb_effects::entropy::random_uuid_bytes()) })
                }
                (RouteStep::ReserveBirth { pool }, RouteState::Vacant) => {
                    self.require_open_route_pool(cell, &pool).await?;
                    (pool, RouteWrite::ReserveBirth)
                }
                (RouteStep::KeepBirth { pool }, RouteState::Vacant) => {
                    if self.route_pool_retired(cell, &pool).await?.is_some() {
                        return Err(Anomaly::from_code(crate::errors::POOL_CLOSED, format!("Pool {pool} is retired")));
                    }
                    (pool, RouteWrite::KeepBirth)
                }
                (RouteStep::PublishBirth, RouteState::BirthReserved(reference)) => {
                    (reference.pool.clone(), RouteWrite::PublishBirth)
                }
                (RouteStep::Replace { database }, RouteState::Routed(placed)) => {
                    (placed.route.pool.clone(), RouteWrite::Replace { database })
                }
                (RouteStep::Reserve { to, relocation, name }, RouteState::Routed(placed)) if to != placed.route.pool => {
                    if placed.route.generation.next() == placed.route.generation {
                        return Err(unavailable("Route generations exhausted"));
                    }
                    self.require_no_open_attach(cell, database).await?;
                    if let Some(name) = name {
                        if self.name_birth_generation(cell, &name, database).await?.is_none()
                            || self.name(&placed.route.pool, &name).await?.and_then(|bound| bound.value.serving()) != Some(database)
                        {
                            return Err(Anomaly::from_code(crate::errors::MOVE_UNBOUND, format!("{name} no longer binds {database} in the source pool")));
                        }
                    }
                    self.require_open_route_pool(cell, &to).await?;
                    if let Relocation::Lifecycle(retry) = &relocation {
                        self.require_same_move_domain(&placed.route.pool, &to).await?;
                        let key = self.receipt_key(&placed.route.pool, retry)?;
                        if self.receipts().read(&key).await?.is_some_and(|receipt| receipt.value.outcome.is_some()) {
                            return Err(conflict(database));
                        }
                    }
                    (placed.route.pool.clone(), RouteWrite::Reserve { to, relocation })
                }
                (RouteStep::Admit, RouteState::Moving { source, to, admission: Admission::SourceReserved, .. }) => {
                    match self.require_open_route_pool(cell, to).await {
                        Ok(()) => (to.clone(), RouteWrite::Admit),
                        Err(error) if error.code == crate::errors::POOL_CLOSED => {
                            (source.route.pool.clone(), RouteWrite::Cancel)
                        }
                        Err(error) => return Err(error),
                    }
                }
                (RouteStep::AbortAdmitted, RouteState::Moving { to, admission: Admission::DestinationAdmitted { .. }, .. }) => {
                    (to.clone(), RouteWrite::AbortAdmitted)
                }
                (RouteStep::Finish, RouteState::Moving { to, admission: Admission::DestinationAdmitted { .. }, .. }) => {
                    (to.clone(), RouteWrite::Finish)
                }
                (RouteStep::Vacate, RouteState::Routed(placed)) => (placed.route.pool.clone(), RouteWrite::Vacate),
                (RouteStep::Vacate, RouteState::BirthReserved(reference)) => (reference.pool.clone(), RouteWrite::Vacate),
                _ => return Err(conflict(database)),
            };
            if !phase_step::in_scope(local_pool.map(|local| *local == pool)) {
                return Err(conflict(database));
            }
            let intent = RouteIntent { nonce: Uuid::from_bytes(rtdb_effects::entropy::random_uuid_bytes()), pool, write };
            let departed = slot.as_ref().map_or_else(Default::default, |slot| slot.value.departed.clone());
            let pending = RouteSlot { state: state.clone(), intent: Some(intent.clone()), departed };
            let tag = slot.as_ref().map(|slot| &slot.tag);
            if let CasOutcome::Applied(_) = self.routes().cas(Expected::at(&key, tag)?, &pending).await? {
                self.commit_route_intent(cell, database, &intent).await?;
            }
        }
        Err(conflict(database))
    }

    pub(super) async fn commit_route_intent(&self, cell: &Cell, database: Db, intent: &RouteIntent) -> Result<()> {
        let pool = &intent.pool;
        if let Some(appender) = &self.route_appender {
            return appender.commit(pool, database, intent.nonce).await;
        }
        let observed = self.settled_route_tip(cell, pool).await?;
        self.commit_route_batch(cell, pool, observed.as_ref(), None, vec![(database, intent.nonce)]).await
    }

    /// The caller settles the observed tip before this confirmation. A late helper cannot append
    /// the same intent again because its slot is cleared before a later page can be admitted.
    pub(super) async fn commit_route_batch(
        &self, cell: &Cell, pool: &Pool, observed: Option<&Tagged<RouteJournalBounds>>, tenure: Option<Uuid>,
        intents: Vec<(Db, Uuid)>,
    ) -> Result<()> {
        let closed = match self.require_open_route_pool(cell, pool).await {
            Ok(()) => false,
            Err(error) if error.code == crate::errors::POOL_CLOSED => true,
            Err(error) => return Err(error),
        };
        let retired = closed && self.route_pool_retired(cell, pool).await?.is_some();
        let mut entries = Vec::new();
        let mut confirmed = std::collections::BTreeSet::new();
        let mut pending = stream::iter(intents).map(|(database, nonce)| async move {
            let key = self.route_key(cell, database)?;
            let slot = self.routes().read(&key).await?;
            Ok::<_, Anomaly>((database, nonce, slot))
        }).buffered(ROUTE_READS);
        while let Some((database, nonce, slot)) = pending.try_next().await? {
            let Some(slot) = slot else { continue };
            let Some(intent) = slot.value.intent.as_ref() else { continue };
            if !phase_step::confirms(intent.nonce == nonce, intent.pool == *pool) || !confirmed.insert(nonce) {
                continue;
            }
            if !pool_takes(intent.write.act(&slot.value.state), closed, retired) {
                self.clear_route_intent(&slot, slot.value.state.clone()).await?;
                continue;
            }
            let first = next_position(observed)?.0;
            let position = phase_step::page_position(first, entries.len() as u64)
                .map(RoutePosition).ok_or_else(|| unavailable("Route journal positions exhausted"))?;
            entries.push(intent.entry(database, &slot.value.state, position)?);
        }
        let mut entries = entries.into_iter();
        if let Some(first) = entries.next() {
            let page = RouteJournalPage::new(first, entries.collect());
            self.append_route_page(cell, pool, observed, page, tenure).await?;
        }
        Ok(())
    }
}

impl RouteIntent {
    pub(super) fn entry(&self, database: Db, before: &RouteState, position: RoutePosition) -> Result<RouteEntry> {
        let act = self.write.act(before);
        let after = phase_after(before.phase(), act).ok_or_else(|| unavailable("Route intent does not apply to the database state"))?;
        let held = before.routed().map_or(RouteGeneration::FIRST, |route| route.generation);
        let generation = match counted(act) {
            Count::First => RouteGeneration::FIRST,
            Count::Same => held,
            Count::Next => held.next(),
        };
        let (event, state) = self.effect(database, before, position, generation)?;
        if state.phase() != after {
            return Err(unavailable("Route intent leads to another state than its act"));
        }
        let old = before.references();
        let new = state.references();
        let add = new.iter().flatten().find(|reference| !old.contains(&Some((*reference).clone()))).cloned();
        let remove = old.iter().flatten().find(|reference| !new.contains(&Some((*reference).clone()))).cloned();
        Ok(RouteEntry {
            position,
            event,
            projection: Some(RouteProjection { database, intent: self.nonce, state, add, remove }),
        })
    }

    fn effect(
        &self, database: Db, before: &RouteState, position: RoutePosition, generation: RouteGeneration,
    ) -> Result<(RouteEvent, RouteState)> {
        let (change, state) = match (&self.write, before) {
            (RouteWrite::ReserveBirth | RouteWrite::KeepBirth, RouteState::Vacant) => {
                let pool = self.pool.clone();
                let state = RouteState::BirthReserved(PoolReference { pool: pool.clone(), admitted: self.nonce });
                return Ok((RouteEvent::BirthReserved { pool }, state));
            }
            (RouteWrite::Claim { incarnation }, RouteState::Vacant) => {
                let pool = self.pool.clone();
                let state = RouteState::Routed(PlacedRoute {
                    route: RouteRecord { pool: pool.clone(), database, incarnation: *incarnation, generation, position },
                    admitted: self.nonce,
                });
                return Ok((RouteEvent::Route { database, generation, change: RouteChange::Claimed { pool } }, state));
            }
            (RouteWrite::PublishBirth, RouteState::BirthReserved(reference)) => {
                let pool = reference.pool.clone();
                let state = RouteState::Routed(PlacedRoute {
                    route: RouteRecord { pool: pool.clone(), database, incarnation: reference.admitted, generation, position },
                    admitted: reference.admitted,
                });
                return Ok((RouteEvent::Route { database, generation, change: RouteChange::Claimed { pool } }, state));
            }
            (RouteWrite::Vacate, RouteState::BirthReserved(reference)) => {
                let change = RouteChange::Gone { pool: reference.pool.clone() };
                return Ok((RouteEvent::Route { database, generation, change }, RouteState::Vacant));
            }
            (RouteWrite::Replace { database }, RouteState::Routed(placed)) => {
                (RouteChange::Gone { pool: self.pool.clone() },
                 RouteState::Replacing { reference: placed.reference(), database: *database })
            }
            (RouteWrite::Reserve { to, relocation }, RouteState::Routed(source)) => {
                (RouteChange::MoveReserved { from: self.pool.clone(), to: to.clone() },
                 RouteState::Moving {
                     source: source.clone(), to: to.clone(), relocation: relocation.clone(), admission: Admission::SourceReserved,
                 })
            }
            (RouteWrite::Admit, RouteState::Moving { source, to, relocation, admission: Admission::SourceReserved }) => {
                (RouteChange::MoveAdmitted { from: source.route.pool.clone(), to: to.clone() },
                 RouteState::Moving {
                     source: source.clone(), to: to.clone(), relocation: relocation.clone(),
                     admission: Admission::DestinationAdmitted { reference: self.nonce },
                 })
            }
            (RouteWrite::Cancel, RouteState::Moving { source, to, admission: Admission::SourceReserved, .. }) => {
                return Ok(Self::retain_move_source(database, source, generation, RouteChange::MoveCancelled {
                    from: source.route.pool.clone(), to: to.clone(),
                }));
            }
            (RouteWrite::AbortAdmitted, RouteState::Moving { source, to, admission: Admission::DestinationAdmitted { .. }, .. }) => {
                return Ok(Self::retain_move_source(database, source, generation, RouteChange::MoveAborted {
                    from: source.route.pool.clone(), to: to.clone(),
                }));
            }
            (RouteWrite::Finish, RouteState::Moving { source, to, relocation, admission: Admission::DestinationAdmitted { reference } }) => {
                let from = source.route.pool.clone();
                let to = to.clone();
                let destination = PlacedRoute {
                    route: RouteRecord { pool: to.clone(), generation, position, ..source.route.clone() },
                    admitted: *reference,
                };
                let state = match relocation {
                    Relocation::Lifecycle(_) | Relocation::Balance(_) => RouteState::Moving {
                        source: source.clone(), to: to.clone(), relocation: relocation.clone(),
                        admission: Admission::Published { destination },
                    },
                    Relocation::DirectoryMove => RouteState::Routed(destination),
                };
                return Ok((RouteEvent::Route { database, generation, change: RouteChange::Moved { from, to } }, state));
            }
            (RouteWrite::Vacate, RouteState::Routed(placed)) => {
                (RouteChange::Gone { pool: placed.route.pool.clone() }, RouteState::Vacant)
            }
            _ => return Err(unavailable("Route intent does not apply to the database state")),
        };
        Ok((RouteEvent::Route { database, generation, change }, state))
    }

    fn retain_move_source(
        database: Db, source: &PlacedRoute, generation: RouteGeneration, change: RouteChange,
    ) -> (RouteEvent, RouteState) {
        let route = RouteRecord { generation, ..source.route.clone() };
        (RouteEvent::Route { database, generation, change }, RouteState::Routed(PlacedRoute { route, admitted: source.admitted }))
    }

}

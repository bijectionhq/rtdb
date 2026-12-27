#[path = "transition_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod transition_step;
#[path = "transition_w33_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod transition_w33_step;

use transition_w33_step::Asked;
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

impl<T> RouteStep<T> {
    /// What the step asks of the route, or `None` for one that asks nothing more of it.
    fn asked(&self) -> Option<Asked> {
        Some(match self {
            Self::Done(_) => return None,
            Self::Claim { .. } | Self::ReserveBirth { .. } | Self::KeepBirth { .. } => Asked::Birth,
            Self::PublishBirth => Asked::PublishBirth,
            Self::Replace { .. } | Self::Reserve { .. } => Asked::Leave,
            Self::Admit => Asked::Admit,
            Self::AbortAdmitted | Self::Finish => Asked::Settle,
            Self::Vacate => Asked::Vacate,
        })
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
                Self::require_local_scope(database, local_pool, &intent.pool)?;
                self.commit_route_intent(cell, database, intent).await?;
                continue;
            }
            let state = slot.as_ref().map_or(&RouteState::Vacant, |slot| &slot.value.state);
            let step = match decide(state)? {
                RouteStep::Done(value) => return Ok(value),
                step => step,
            };
            let (pool, write) = self.route_write(cell, database, step, state).await?;
            Self::require_local_scope(database, local_pool, &pool)?;
            self.propose_route_intent(cell, database, slot.as_ref(), pool, write).await?;
        }
        Err(conflict(database))
    }

    fn require_local_scope(database: Db, local_pool: Option<&Pool>, pool: &Pool) -> Result<()> {
        if !phase_step::in_scope(local_pool.map(|local| local == pool)) {
            return Err(conflict(database));
        }
        Ok(())
    }

    /// The write that `step` makes over `state`, and the pool whose journal takes it.
    async fn route_write<T>(
        &self, cell: &Cell, database: Db, step: RouteStep<T>, state: &RouteState,
    ) -> Result<(Pool, RouteWrite)> {
        match step.asked() {
            Some(asked) if !transition_w33_step::is_proposed(asked, state.phase()) => Err(conflict(database)),
            Some(Asked::Birth | Asked::PublishBirth) => self.birth_write(cell, database, step, state).await,
            Some(Asked::Admit | Asked::Settle) => self.move_write(cell, database, step, state).await,
            _ => self.placed_write(cell, database, step, state).await,
        }
    }

    async fn birth_write<T>(
        &self, cell: &Cell, database: Db, step: RouteStep<T>, state: &RouteState,
    ) -> Result<(Pool, RouteWrite)> {
        Ok(match (step, state) {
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
            _ => return Err(conflict(database)),
        })
    }

    async fn placed_write<T>(
        &self, cell: &Cell, database: Db, step: RouteStep<T>, state: &RouteState,
    ) -> Result<(Pool, RouteWrite)> {
        Ok(match (step, state) {
            (RouteStep::Replace { database }, RouteState::Routed(placed)) => {
                (placed.route.pool.clone(), RouteWrite::Replace { database })
            }
            (RouteStep::Reserve { to, relocation, name }, RouteState::Routed(placed)) if to != placed.route.pool => {
                self.require_free_to_leave(cell, database, &placed.route, name.as_deref()).await?;
                self.reserve_write(cell, database, placed, to, relocation).await?
            }
            (RouteStep::Vacate, RouteState::Routed(placed)) => (placed.route.pool.clone(), RouteWrite::Vacate),
            (RouteStep::Vacate, RouteState::BirthReserved(reference)) => (reference.pool.clone(), RouteWrite::Vacate),
            _ => return Err(conflict(database)),
        })
    }

    async fn require_free_to_leave(
        &self, cell: &Cell, database: Db, route: &RouteRecord, name: Option<&str>,
    ) -> Result<()> {
        if !transition_w33_step::has_next(route.generation.0, route.generation.next().0) {
            return Err(unavailable("Route generations exhausted"));
        }
        self.require_no_open_attach(cell, database).await?;
        let Some(name) = name else { return Ok(()) };
        let born = self.name_birth_generation(cell, name, database).await?.is_some();
        let serves = born && self.name(&route.pool, name).await?.and_then(|bound| bound.value.serving()) == Some(database);
        if !transition_w33_step::is_bound(born, serves) {
            return Err(Anomaly::from_code(crate::errors::MOVE_UNBOUND, format!("{name} no longer binds {database} in the source pool")));
        }
        Ok(())
    }

    async fn reserve_write(
        &self, cell: &Cell, database: Db, placed: &PlacedRoute, to: Pool, relocation: Relocation,
    ) -> Result<(Pool, RouteWrite)> {
        self.require_open_route_pool(cell, &to).await?;
        if let Relocation::Lifecycle(retry) = &relocation {
            self.require_same_move_domain(&placed.route.pool, &to).await?;
            let key = self.receipt_key(&placed.route.pool, retry)?;
            if self.receipts().read(&key).await?.is_some_and(|receipt| receipt.value.outcome.is_some()) {
                return Err(conflict(database));
            }
        }
        Ok((placed.route.pool.clone(), RouteWrite::Reserve { to, relocation }))
    }

    async fn move_write<T>(
        &self, cell: &Cell, database: Db, step: RouteStep<T>, state: &RouteState,
    ) -> Result<(Pool, RouteWrite)> {
        Ok(match (step, state) {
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
            _ => return Err(conflict(database)),
        })
    }

    /// Puts the intent into the slot that was read, and commits it there. A slot that changed meanwhile is read again.
    async fn propose_route_intent(
        &self, cell: &Cell, database: Db, slot: Option<&Tagged<RouteSlot>>, pool: Pool, write: RouteWrite,
    ) -> Result<()> {
        let key = self.route_key(cell, database)?;
        let state = slot.map_or(&RouteState::Vacant, |slot| &slot.value.state);
        let intent = RouteIntent { nonce: Uuid::from_bytes(rtdb_effects::entropy::random_uuid_bytes()), pool, write };
        let departed = slot.as_ref().map_or_else(Default::default, |slot| slot.value.departed.clone());
        let pending = RouteSlot { state: state.clone(), intent: Some(intent.clone()), departed };
        let tag = slot.as_ref().map(|slot| &slot.tag);
        if let CasOutcome::Applied(_) = self.routes().cas(Expected::at(&key, tag)?, &pending).await? {
            self.commit_route_intent(cell, database, &intent).await?;
        }
        Ok(())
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
        let (closed, retired) = self.route_pool_ended(cell, pool).await?;
        let entries = self.confirmed_entries(cell, pool, observed, intents, closed, retired).await?;
        self.append_entries(cell, pool, observed, tenure, entries).await
    }

    /// Whether the pool is closed, and whether it is retired too.
    async fn route_pool_ended(&self, cell: &Cell, pool: &Pool) -> Result<(bool, bool)> {
        let closed = match self.require_open_route_pool(cell, pool).await {
            Ok(()) => false,
            Err(error) if error.code == crate::errors::POOL_CLOSED => true,
            Err(error) => return Err(error),
        };
        let retired = closed && self.route_pool_retired(cell, pool).await?.is_some();
        Ok((closed, retired))
    }

    /// The entries of the intents that still stand in their slots. One that the pool no longer takes is cleared instead.
    async fn confirmed_entries(
        &self, cell: &Cell, pool: &Pool, observed: Option<&Tagged<RouteJournalBounds>>, intents: Vec<(Db, Uuid)>,
        closed: bool, retired: bool,
    ) -> Result<Vec<RouteEntry>> {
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
        Ok(entries)
    }

    async fn append_entries(
        &self, cell: &Cell, pool: &Pool, observed: Option<&Tagged<RouteJournalBounds>>, tenure: Option<Uuid>,
        entries: Vec<RouteEntry>,
    ) -> Result<()> {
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
        match &self.write {
            RouteWrite::ReserveBirth | RouteWrite::KeepBirth => self.reservation_effect(before),
            RouteWrite::Claim { .. } | RouteWrite::PublishBirth => self.claim_effect(database, before, position, generation),
            RouteWrite::Replace { .. } | RouteWrite::Vacate => self.departure_effect(database, before, generation),
            RouteWrite::Reserve { .. } | RouteWrite::Admit => self.admission_effect(database, before, generation),
            RouteWrite::Cancel | RouteWrite::AbortAdmitted => self.withdrawal_effect(database, before, generation),
            RouteWrite::Finish => Self::publication_effect(database, before, position, generation),
        }
    }

    fn unapplied() -> Anomaly { unavailable("Route intent does not apply to the database state") }

    fn reservation_effect(&self, before: &RouteState) -> Result<(RouteEvent, RouteState)> {
        let RouteState::Vacant = before else { return Err(Self::unapplied()) };
        let pool = self.pool.clone();
        let state = RouteState::BirthReserved(PoolReference { pool: pool.clone(), admitted: self.nonce });
        Ok((RouteEvent::BirthReserved { pool }, state))
    }

    /// The first route of a claim. One that publishes a birth goes on under the admission of its reservation.
    fn claim_effect(
        &self, database: Db, before: &RouteState, position: RoutePosition, generation: RouteGeneration,
    ) -> Result<(RouteEvent, RouteState)> {
        let (pool, incarnation, admitted) = match (&self.write, before) {
            (RouteWrite::Claim { incarnation }, RouteState::Vacant) => (self.pool.clone(), *incarnation, self.nonce),
            (RouteWrite::PublishBirth, RouteState::BirthReserved(reference)) => {
                (reference.pool.clone(), reference.admitted, reference.admitted)
            }
            _ => return Err(Self::unapplied()),
        };
        let state = RouteState::Routed(PlacedRoute {
            route: RouteRecord { pool: pool.clone(), database, incarnation, generation, position },
            admitted,
        });
        Ok((RouteEvent::Route { database, generation, change: RouteChange::Claimed { pool } }, state))
    }

    fn departure_effect(
        &self, database: Db, before: &RouteState, generation: RouteGeneration,
    ) -> Result<(RouteEvent, RouteState)> {
        let (pool, state) = match (&self.write, before) {
            (RouteWrite::Vacate, RouteState::BirthReserved(reference)) => (reference.pool.clone(), RouteState::Vacant),
            (RouteWrite::Vacate, RouteState::Routed(placed)) => (placed.route.pool.clone(), RouteState::Vacant),
            (RouteWrite::Replace { database }, RouteState::Routed(placed)) => {
                (self.pool.clone(), RouteState::Replacing { reference: placed.reference(), database: *database })
            }
            _ => return Err(Self::unapplied()),
        };
        Ok((RouteEvent::Route { database, generation, change: RouteChange::Gone { pool } }, state))
    }

    fn admission_effect(
        &self, database: Db, before: &RouteState, generation: RouteGeneration,
    ) -> Result<(RouteEvent, RouteState)> {
        let (change, state) = match (&self.write, before) {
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
            _ => return Err(Self::unapplied()),
        };
        Ok((RouteEvent::Route { database, generation, change }, state))
    }

    fn withdrawal_effect(
        &self, database: Db, before: &RouteState, generation: RouteGeneration,
    ) -> Result<(RouteEvent, RouteState)> {
        Ok(match (&self.write, before) {
            (RouteWrite::Cancel, RouteState::Moving { source, to, admission: Admission::SourceReserved, .. }) => {
                Self::retain_move_source(database, source, generation, RouteChange::MoveCancelled {
                    from: source.route.pool.clone(), to: to.clone(),
                })
            }
            (RouteWrite::AbortAdmitted, RouteState::Moving { source, to, admission: Admission::DestinationAdmitted { .. }, .. }) => {
                Self::retain_move_source(database, source, generation, RouteChange::MoveAborted {
                    from: source.route.pool.clone(), to: to.clone(),
                })
            }
            _ => return Err(Self::unapplied()),
        })
    }

    fn publication_effect(
        database: Db, before: &RouteState, position: RoutePosition, generation: RouteGeneration,
    ) -> Result<(RouteEvent, RouteState)> {
        let RouteState::Moving { source, to, relocation, admission: Admission::DestinationAdmitted { reference } } = before else {
            return Err(Self::unapplied());
        };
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
        let change = RouteChange::Moved { from: source.route.pool.clone(), to: to.clone() };
        Ok((RouteEvent::Route { database, generation, change }, state))
    }

    fn retain_move_source(
        database: Db, source: &PlacedRoute, generation: RouteGeneration, change: RouteChange,
    ) -> (RouteEvent, RouteState) {
        let route = RouteRecord { generation, ..source.route.clone() };
        (RouteEvent::Route { database, generation, change }, RouteState::Routed(PlacedRoute { route, admitted: source.admitted }))
    }

}

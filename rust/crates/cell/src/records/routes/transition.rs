use super::*;

/// The action a name intent asks one partition to commit.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum RouteWrite {
    Claim { database: Db, incarnation: Uuid },
    Replace { database: Db },
    Reserve { to: Pool, relocation: Relocation },
    Admit,
    Cancel,
    Finish,
    Vacate,
}

impl ControlRecords {
    pub(in crate::records) async fn transit_route<T>(
        &self, cell: &Cell, name: &str, local_pool: Option<&Pool>,
        mut decide: impl FnMut(&RouteState) -> Result<RouteStep<T>>,
    ) -> Result<T> {
        let key = self.route_key_str(cell, name)?;
        for _ in 0..APPEND_BUDGET {
            let slot = self.routes().read(&key).await?;
            if let Some(intent) = slot.as_ref().and_then(|slot| slot.value.intent.as_ref()) {
                if local_pool.is_some_and(|pool| *pool != intent.pool) {
                    return Err(conflict(name));
                }
                self.commit_route_intent(cell, name, intent).await?;
                continue;
            }
            let state = slot.as_ref().map_or(&RouteState::Vacant, |slot| &slot.value.state);
            let step = match state {
                RouteState::Replacing { reference, database } => {
                    if local_pool.is_some_and(|pool| *pool != reference.pool) {
                        return Err(conflict(name));
                    }
                    RouteStep::Claim { pool: reference.pool.clone(), database: *database }
                }
                _ => decide(state)?,
            };
            let (pool, write) = match (step, state) {
                (RouteStep::Done(value), _) => return Ok(value),
                (RouteStep::Claim { pool, database }, RouteState::Vacant | RouteState::Replacing { .. }) => {
                    self.require_open_route_pool(cell, &pool).await?;
                    (pool, RouteWrite::Claim { database, incarnation: Uuid::new_v4() })
                }
                (RouteStep::Replace { database }, RouteState::Routed(placed)) => {
                    (placed.route.pool.clone(), RouteWrite::Replace { database })
                }
                (RouteStep::Reserve { to, relocation }, RouteState::Routed(placed)) if to != placed.route.pool => {
                    self.require_open_route_pool(cell, &to).await?;
                    if let Relocation::Lifecycle(retry) = &relocation {
                        let key = self.receipt_key(&placed.route.pool, retry)?;
                        if self.receipts().read(&key).await?.is_some_and(|receipt| receipt.value.outcome.is_some()) {
                            return Err(conflict(name));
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
                (RouteStep::Finish, RouteState::Moving { to, admission: Admission::DestinationAdmitted { .. }, .. }) => {
                    (to.clone(), RouteWrite::Finish)
                }
                (RouteStep::Vacate, RouteState::Routed(placed)) => (placed.route.pool.clone(), RouteWrite::Vacate),
                _ => return Err(conflict(name)),
            };
            if local_pool.is_some_and(|local| *local != pool) {
                return Err(conflict(name));
            }
            let intent = RouteIntent { nonce: Uuid::new_v4(), pool, write };
            let pending = RouteSlot { state: state.clone(), intent: Some(intent.clone()) };
            let tag = slot.as_ref().map(|slot| &slot.tag);
            if let CasOutcome::Applied(_) = self.routes().cas(&key, tag, &pending).await? {
                self.commit_route_intent(cell, name, &intent).await?;
            }
        }
        Err(conflict(name))
    }

    pub(super) async fn commit_route_intent(&self, cell: &Cell, name: &str, intent: &RouteIntent) -> Result<()> {
        let pool = &intent.pool;
        if let Some(appender) = &self.route_appender {
            return appender.commit(pool, name, intent.nonce).await;
        }
        let observed = self.settled_route_tip(cell, pool).await?;
        self.commit_route_batch(cell, pool, observed.as_ref(), None, vec![(name.to_owned(), intent.nonce)]).await
    }

    /// The caller settles the observed tip before this confirmation. A late helper cannot append
    /// the same intent again because its slot is cleared before a later page can be admitted.
    pub(super) async fn commit_route_batch(
        &self, cell: &Cell, pool: &Pool, observed: Option<&Tagged<RouteJournalBounds>>, tenure: Option<Uuid>,
        intents: Vec<(String, Uuid)>,
    ) -> Result<()> {
        let closed = match self.require_open_route_pool(cell, pool).await {
            Ok(()) => false,
            Err(error) if error.code == crate::errors::POOL_CLOSED => true,
            Err(error) => return Err(error),
        };
        let mut entries = Vec::new();
        let mut confirmed = std::collections::BTreeSet::new();
        let mut pending = stream::iter(intents).map(|(name, nonce)| async move {
            let key = self.route_key_str(cell, &name)?;
            let slot = self.routes().read(&key).await?;
            Ok::<_, Anomaly>((name, nonce, key, slot))
        }).buffered(ROUTE_READS);
        while let Some((name, nonce, key, slot)) = pending.try_next().await? {
            let Some(slot) = slot else { continue };
            let Some(intent) = slot.value.intent.as_ref() else { continue };
            if intent.nonce != nonce || intent.pool != *pool || !confirmed.insert(nonce) {
                continue;
            }
            if closed {
                self.clear_route_intent(&key, &slot, slot.value.state.clone()).await?;
                continue;
            }
            let first = next_position(observed)?.0;
            let position = first.checked_add(entries.len() as u64)
                .map(RoutePosition).ok_or_else(|| unavailable("Route journal positions exhausted"))?;
            entries.push(intent.entry(&name, &slot.value.state, position)?);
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
    pub(super) fn entry(&self, name: &str, before: &RouteState, position: RoutePosition) -> Result<RouteEntry> {
        let (database, generation, change, state) = self.effect(before, position)?;
        let old = before.references();
        let new = state.references();
        let add = new.iter().flatten().find(|reference| !old.contains(&Some((*reference).clone()))).cloned();
        let remove = old.iter().flatten().find(|reference| !new.contains(&Some((*reference).clone()))).cloned();
        Ok(RouteEntry {
            position,
            event: RouteEvent::Route { database, generation, change },
            projection: Some(RouteProjection { name: name.to_owned(), intent: self.nonce, state, add, remove }),
        })
    }

    fn effect(&self, before: &RouteState, position: RoutePosition) -> Result<(Db, RouteGeneration, RouteChange, RouteState)> {
        let route = before.routed();
        let (change, state) = match (&self.write, before) {
            (RouteWrite::Claim { database, incarnation }, RouteState::Vacant | RouteState::Replacing { .. }) => {
                let admitted = match before {
                    RouteState::Replacing { reference, .. } => reference.admitted,
                    _ => self.nonce,
                };
                let pool = self.pool.clone();
                let generation = RouteGeneration::FIRST;
                let state = RouteState::Routed(PlacedRoute {
                    route: RouteRecord { pool: pool.clone(), database: *database, incarnation: *incarnation, generation, position },
                    admitted,
                });
                return Ok((*database, generation, RouteChange::Claimed { pool }, state));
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
                (RouteChange::MoveCancelled { from: source.route.pool.clone(), to: to.clone() }, RouteState::Routed(source.clone()))
            }
            (RouteWrite::Finish, RouteState::Moving { source, to, relocation, admission: Admission::DestinationAdmitted { reference } }) => {
                let from = source.route.pool.clone();
                let to = to.clone();
                match relocation {
                    Relocation::DirectoryReplace { successor } => {
                        (RouteChange::Gone { pool: from },
                         RouteState::Replacing { reference: PoolReference { pool: to, admitted: *reference }, database: *successor })
                    }
                    Relocation::Lifecycle(_) | Relocation::DirectoryMove => {
                        let generation = source.route.generation.next();
                        let destination = PlacedRoute {
                            route: RouteRecord { pool: to.clone(), generation, position, ..source.route.clone() },
                            admitted: *reference,
                        };
                        let state = if matches!(relocation, Relocation::Lifecycle(_)) {
                            RouteState::Moving {
                                source: source.clone(), to: to.clone(), relocation: relocation.clone(),
                                admission: Admission::Published { destination },
                            }
                        } else {
                            RouteState::Routed(destination)
                        };
                        return Ok((source.route.database, generation, RouteChange::Moved { from, to }, state));
                    }
                }
            }
            (RouteWrite::Vacate, RouteState::Routed(placed)) => {
                (RouteChange::Gone { pool: placed.route.pool.clone() }, RouteState::Vacant)
            }
            _ => return Err(unavailable("Route intent does not apply to its name state")),
        };
        let route = route.ok_or_else(|| unavailable("Route intent names no database"))?;
        Ok((route.database, route.generation, change, state))
    }
}

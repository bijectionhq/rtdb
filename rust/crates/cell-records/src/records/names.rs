//! The name and route transitions every lifecycle act makes (Pass C §3.1): a pool name binds, drops, passes to a
//! declared loss's successor or moves out, and the cell route follows a pool move. Each is idempotent against the
//! record it finds, so a retried act finishes what an earlier attempt began.

use std::{convert::Infallible, num::NonZeroU64};

use logkeeper_contract::{Head, Versioned};
use rtdb_effects::plan::drive;
use rtdb_identity::issuer_records::PoolDomainRecord;
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_store::{removable_family, register::{CasOutcome, Register, RegisterKey, RemovableRegister, Tagged}};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;
use rtdb_value::error::{Anomaly, Result};

use super::routes::{Admission, MoveAdmission, MoveReservation, NamedMove, Relocation, RouteState, RouteStep, conflict};
use crate::departure::{DepartureStep, Routed, departure_step};
use crate::gone_answer::{GoneAnswer, HeadSeen, gone_answer};
use crate::standing::ReceiptKey;
use super::{ControlFamily, ControlRecords, NameRecord, RouteGeneration, RouteRecord, move_claim::{Claim, claim}};

mod name_bind_run;

/// How many losses in a row are followed from a lost database to the pool of its history.
const MAX_FOLLOWED_LOSSES: usize = 64;

/// Whether binding a name also claims its cell route for the binding pool.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RouteClaim {
    /// A create, fork or attach: the name routes to this pool, claimed for the bound database.
    Claim,
    /// A pool move's adopt: the route still names the pool the database left until the move moves it.
    Keep,
}

fn name_taken(name: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::NAME_TAKEN, format!("{name} is bound to another database"))
        .with_taken_name(name)
}

fn move_conflict(name: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::MOVE_CONFLICT, format!("{name} has a different route or move"))
}

/// The refusal of a call about `db` while its birth or its disposal is under way ([`GoneAnswer::UnderWay`]).
pub fn under_way(db: Db) -> Anomaly {
    Anomaly::from_code(crate::errors::DATABASE_UNDER_WAY, format!("The birth or the disposal of {db} is under way; retry"))
}

/// Where a name of the cell leads: the route of the cell, and then the binding in the pool of that route.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NamePlace {
    Bound { db: Db, route: RouteRecord },
    /// The name keeps that `db` ended. It is written after the End.
    Dropped { db: Db, route: RouteRecord },
    /// The pool of the route says that `Db` left it, and the route does not say so yet.
    Moving(Db),
    /// The name belongs to `db` and serves nothing: a birth binds it last, and a disposal takes it early. `pool` is where the
    /// route, or a birth that still claims it, puts `db`. `head` is `Ended` where a record that follows the End says so. Only
    /// [`gone_answer`] tells whether the database is gone.
    Unserved { db: Db, pool: Option<Pool>, head: HeadSeen },
    /// The name belongs to no database.
    Unrouted,
}

const NAME_BIND_BUDGET: usize = 64;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum RouteNameBinding {
    Vacant { generation: NonZeroU64 },
    Claiming {
        database: Db, pool: Pool,
        generation: NonZeroU64,
    },
    Bound {
        database: Db,
        generation: NonZeroU64,
    },
    Replacing {
        previous: Db, successor: Db, pool: Pool, predecessor: Predecessor,
        previous_generation: NonZeroU64,
        generation: NonZeroU64,
    },
}

impl RouteNameBinding {
    /// The database that the name belongs to. The successor of a lost one takes the name with its birth.
    /// The pool is the one that a claim reserved.
    fn belongs(self) -> Option<(Db, Option<Pool>)> {
        match self {
            Self::Vacant { .. } => None,
            Self::Bound { database, .. } => Some((database, None)),
            Self::Claiming { database, pool, .. } | Self::Replacing { successor: database, pool, .. } => Some((database, Some(pool))),
        }
    }
}

fn first_name_generation() -> NonZeroU64 { NonZeroU64::MIN }

fn next_name_generation(prior: NonZeroU64) -> Result<NonZeroU64> {
    prior.checked_add(1).ok_or_else(|| Anomaly::from_code(crate::errors::NAME_TRANSITION, "The name's generation line is exhausted"))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Predecessor { Retained, Lost }

#[derive(Clone, Copy)]
enum NameAuthority {
    Local { vacant: bool },
    Succession { lost: Db },
    Directory,
}

/// What one binding of a name is asked for.
struct NameBinding<'a> {
    cell: &'a Cell,
    pool: &'a Pool,
    name: &'a str,
    db: Db,
    authority: NameAuthority,
    key: RegisterKey,
}

/// A node's control-role port for publishing a database's cell route.
#[async_trait::async_trait]
pub trait RoutePublication: Send + Sync {
    async fn claim_route(&self, name: Option<&str>, db: Db, vacant: bool) -> Result<()>;
    async fn succeed_route(&self, name: &str, lost: Db, successor: Db) -> Result<()>;
}

impl ControlRecords {
    /// Records that `db` was bound to `name` in `pool`, so disposal finds every name the database held.
    pub async fn index_name(&self, cell: &Cell, db: Db, pool: &Pool, name: &str) -> Result<()> {
        let key = ControlFamily::NameIndex.key(cell.as_str(), &[&db.to_string(), pool.as_str(), name])?;
        let _ = self.name_indexes().create(&key, &()).await?;
        Ok(())
    }

    /// Binds `name` to `db` in `pool`, from absent, `Dropped` or `Moved`; a retry finds it bound. `rtdb/name-taken`
    /// when another database holds it, it is retiring, or another bind won the put.
    pub async fn bind_name(&self, cell: &Cell, pool: &Pool, name: &str, db: Db, route: RouteClaim) -> Result<()> {
        let observed = self.name(pool, name).await?;
        if observed.as_ref().is_some_and(|observed| matches!(observed.value, NameRecord::Retiring { .. })
            || observed.value.serving().is_some_and(|bound| bound != db))
        {
            return Err(name_taken(name));
        }
        self.index_name(cell, db, pool, name).await?;
        if route == RouteClaim::Claim {
            self.claim_route(cell, name, pool, db, observed.is_none()).await?;
        }
        if observed.as_ref().and_then(|observed| observed.value.serving()) != Some(db)
            && self.put_name(pool, name, observed.as_ref(), &NameRecord::bound(db)).await? == CasOutcome::Conflict
            && self.name(pool, name).await?.and_then(|current| current.value.serving()) != Some(db)
        {
            return Err(name_taken(name));
        }
        if route == RouteClaim::Claim {
            self.claim_route(cell, name, pool, db, false).await?;
        }
        Ok(())
    }

    pub async fn bind_adopted_name(&self, name: &str, guard: &super::MoveGuard<'_>) -> Result<()> {
        let db = guard.database;
        let pool = guard.to;
        let observed = self.name(pool, name).await?;
        guard.check().await?;
        if observed.as_ref().and_then(|current| current.value.serving()) == Some(db) {
            return Ok(());
        }
        if observed.as_ref().is_some_and(|current| matches!(current.value, NameRecord::Retiring { .. })
            || current.value.serving().is_some())
        {
            return Err(name_taken(name));
        }
        self.index_name(guard.cell, db, pool, name).await?;
        if self.put_name(pool, name, observed.as_ref(), &NameRecord::bound(db)).await? == CasOutcome::Conflict
            && self.name(pool, name).await?.and_then(|current| current.value.serving()) != Some(db)
        {
            return Err(name_taken(name));
        }
        Ok(())
    }

    pub async fn claim_route(&self, cell: &Cell, name: &str, pool: &Pool, db: Db, vacant: bool) -> Result<()> {
        if let Some(control) = &self.route_control {
            return control.claim_route(Some(name), db, vacant).await;
        }
        self.bind_route_name(cell, pool, name, db, NameAuthority::Local { vacant }).await?;
        Ok(())
    }

    pub async fn publish_unnamed_route(&self, cell: &Cell, pool: &Pool, db: Db) -> Result<()> {
        if let Some(control) = &self.route_control {
            return control.claim_route(None, db, true).await;
        }
        self.claim_database_route(cell, pool, db).await.map(drop)
    }

    /// Holds destination placement before the child can leave its preparation pool.
    pub async fn reserve_birth_pool(&self, cell: &Cell, pool: &Pool, db: Db) -> Result<Pool> {
        self.transit_route(cell, db, None, |current| Ok(match current {
            RouteState::Vacant => RouteStep::ReserveBirth { pool: pool.clone() },
            RouteState::BirthReserved(reference) => RouteStep::Done(reference.pool().clone()),
            RouteState::Routed(placed) => RouteStep::Done(placed.route.pool.clone()),
            _ => return Err(move_conflict(db)),
        })).await
    }

    /// [`Self::reserve_birth_pool`] in the pool `pool` that `db` was prepared in, also while that pool drains. The caller read
    /// the open attach of `db`, and no pool retires over one, so the reservation finds the pool until the attach ends.
    pub async fn reserve_prepared_pool(&self, cell: &Cell, pool: &Pool, db: Db) -> Result<Pool> {
        self.transit_route(cell, db, None, |current| Ok(match current {
            RouteState::Vacant => RouteStep::KeepBirth { pool: pool.clone() },
            RouteState::BirthReserved(reference) => RouteStep::Done(reference.pool().clone()),
            RouteState::Routed(placed) => RouteStep::Done(placed.route.pool.clone()),
            _ => return Err(move_conflict(db)),
        })).await
    }

    pub async fn birth_pool(&self, cell: &Cell, db: Db) -> Result<Option<Pool>> {
        let slot = self.routes().read(&self.route_key(cell, db)?).await?;
        Ok(slot.and_then(|slot| match slot.value.state() {
            RouteState::BirthReserved(reference) => Some(reference.pool().clone()),
            state => state.routed().map(|route| route.pool.clone()),
        }))
    }

    /// Gives up the placement and the name an attach held for `child`, whose prepared fork ended before any route named it.
    pub async fn release_fork_placement(&self, cell: &Cell, child: Db, name: Option<&str>) -> Result<()> {
        self.transit_route(cell, child, None, |current| Ok(match current {
            RouteState::BirthReserved(_) => RouteStep::Vacate,
            _ => RouteStep::Done(()),
        })).await?;
        match name {
            Some(name) => self.forget_route_name(cell, name, child).await,
            None => Ok(()),
        }
    }

    /// The route exists independently of a name.
    async fn claim_database_route(&self, cell: &Cell, pool: &Pool, db: Db) -> Result<RouteRecord> {
        self.transit_route(cell, db, Some(pool), |current| Ok(match current {
            RouteState::Vacant => RouteStep::Claim { pool: pool.clone() },
            RouteState::BirthReserved(reference) if reference.pool() == pool => RouteStep::PublishBirth,
            RouteState::Routed(placed) if placed.route.pool == *pool => RouteStep::Done(placed.route.clone()),
            _ => return Err(move_conflict(db)),
        })).await
    }

    pub fn route_name_key(&self, cell: &Cell, name: &str) -> Result<RegisterKey> {
        let [first, ..]: [u8; 32] = Sha256::digest(name.as_bytes()).into();
        let hash = format!("{first:02x}");
        ControlFamily::RouteName.key(cell.as_str(), &[&hash, name])
    }

    fn route_names(&self) -> Register<RouteNameBinding> {
        self.store().family(ControlFamily::RouteName.declaration())
    }

    /// Picks one cell-wide name binding before any pool starts a placed birth.
    pub async fn reserve_create_name(&self, cell: &Cell, pool: &Pool, name: &str, database: Db) -> Result<()> {
        let key = self.route_name_key(cell, name)?;
        for _ in 0..NAME_BIND_BUDGET {
            let current = self.route_names().read(&key).await?;
            let held = current.as_ref().map(|current| &current.value);
            let Some(pending) = self.next_create_name(cell, pool, name, database, held).await? else { return Ok(()) };
            if self.route_names().cas(&key, current.as_ref().map(|current| &current.tag), &pending).await?.applied().is_some() {
                return Ok(());
            }
        }
        Err(move_conflict(database))
    }

    /// Refuses a name that another database holds, and writes nothing.
    pub async fn require_create_name(&self, cell: &Cell, pool: &Pool, name: &str, database: Db) -> Result<()> {
        let current = self.route_names().read(&self.route_name_key(cell, name)?).await?;
        self.next_create_name(cell, pool, name, database, current.as_ref().map(|current| &current.value)).await.map(drop)
    }

    /// Whether `db` ended in `pool`, which claimed `name` for it and never bound it. Its claim no longer keeps the name, although
    /// its route and its birth record stay until its disposal.
    async fn ended_unbound(&self, pool: &Pool, name: &str, db: Db) -> Result<bool> {
        let serves_nothing = self.name(pool, name).await?.is_none_or(|held| matches!(held.value, NameRecord::Dropped { .. }));
        Ok(serves_nothing && self.dropped(pool, db).await?.is_some())
    }

    /// The binding that reserves `name` for the birth of `database`. `None` when `current` already does.
    async fn next_create_name(
        &self, cell: &Cell, pool: &Pool, name: &str, database: Db, current: Option<&RouteNameBinding>,
    ) -> Result<Option<RouteNameBinding>> {
        Ok(Some(match current {
            None => RouteNameBinding::Claiming { database, pool: pool.clone(), generation: first_name_generation() },
            Some(RouteNameBinding::Vacant { generation }) => RouteNameBinding::Claiming {
                database, pool: pool.clone(), generation: next_name_generation(*generation)?,
            },
            Some(RouteNameBinding::Claiming { database: chosen, pool: chosen_pool, .. })
                if *chosen == database && chosen_pool == pool => return Ok(None),
            Some(RouteNameBinding::Replacing { successor, pool: chosen_pool, .. })
                if *successor == database && chosen_pool == pool => return Ok(None),
            // The pool that this birth named first closed before it was reserved, and the route holds another one now.
            Some(RouteNameBinding::Claiming { database: chosen, generation, .. })
                if *chosen == database && self.birth_pool(cell, database).await?.as_ref() == Some(pool) =>
            {
                RouteNameBinding::Claiming { database, pool: pool.clone(), generation: *generation }
            }
            Some(RouteNameBinding::Replacing { previous, successor, predecessor, previous_generation, generation, .. })
                if *successor == database && self.birth_pool(cell, database).await?.as_ref() == Some(pool) =>
            {
                RouteNameBinding::Replacing {
                    previous: *previous, successor: database, pool: pool.clone(), predecessor: *predecessor,
                    previous_generation: *previous_generation, generation: *generation,
                }
            }
            Some(RouteNameBinding::Claiming { database: ended, pool: claimed, generation })
                if *ended != database && self.ended_unbound(claimed, name, *ended).await? =>
            {
                RouteNameBinding::Claiming { database, pool: pool.clone(), generation: next_name_generation(*generation)? }
            }
            Some(RouteNameBinding::Replacing {
                previous, successor: ended, pool: claimed, predecessor: Predecessor::Retained, previous_generation, generation,
            }) if *ended != database && self.ended_unbound(claimed, name, *ended).await? => RouteNameBinding::Replacing {
                previous: *previous, successor: database, pool: pool.clone(), predecessor: Predecessor::Retained,
                previous_generation: *previous_generation, generation: next_name_generation(*generation)?,
            },
            Some(RouteNameBinding::Bound { database: chosen, .. }) if *chosen == database => return Ok(None),
            Some(RouteNameBinding::Bound { database: previous, generation }) => {
                if let Some(route) = self.read_route(cell, *previous).await?
                    && !self.name(&route.value.pool, name).await?.is_some_and(|held| {
                        matches!(held.value, NameRecord::Dropped { db } if db == *previous)
                    })
                    && !self.ended_unbound(&route.value.pool, name, *previous).await?
                {
                    return Err(name_taken(name));
                }
                RouteNameBinding::Replacing {
                    previous: *previous, successor: database, pool: pool.clone(), predecessor: Predecessor::Retained,
                    previous_generation: *generation, generation: next_name_generation(*generation)?,
                }
            }
            Some(_) => return Err(name_taken(name)),
        }))
    }

    /// Resolves an optional name binding and then the identified database's route.
    pub async fn read_named_route(&self, cell: &Cell, name: &str) -> Result<Option<Tagged<RouteRecord>>> {
        let key = self.route_name_key(cell, name)?;
        let Some(binding) = self.route_names().read(&key).await? else { return Ok(None) };
        match binding.value {
            RouteNameBinding::Vacant { .. } => Ok(None),
            RouteNameBinding::Claiming { database, .. } | RouteNameBinding::Bound { database, .. } => {
                self.read_route(cell, database).await
            }
            RouteNameBinding::Replacing { previous, successor, .. } => {
                match self.read_route(cell, previous).await? {
                    Some(route) => Ok(Some(route)),
                    None => self.read_route(cell, successor).await,
                }
            }
        }
    }

    /// Where `name` leads. A name that a move just left is read again through its new route.
    pub async fn name_place(&self, cell: &Cell, name: &str) -> Result<NamePlace> {
        let mut left = None;
        for _ in 0..2 {
            let Some(route) = self.read_named_route(cell, name).await?.map(|route| route.value) else {
                let binding = self.route_names().read(&self.route_name_key(cell, name)?).await?;
                let Some((db, pool)) = binding.and_then(|binding| binding.value.belongs()) else { return Ok(NamePlace::Unrouted) };
                return self.unserved(cell, db, pool).await;
            };
            match self.name(&route.pool, name).await?.map(|observed| observed.value) {
                Some(NameRecord::Bound { db, .. }) => return Ok(NamePlace::Bound { db, route }),
                Some(NameRecord::Dropped { db }) => return Ok(NamePlace::Dropped { db, route }),
                Some(NameRecord::Moved { db, .. }) => left = Some(db),
                // A disposal retires the name, and it begins once the End is proven.
                Some(NameRecord::Retiring { db, .. }) =>
                    return Ok(NamePlace::Unserved { db, pool: Some(route.pool), head: HeadSeen::Ended }),
                None => return self.unserved(cell, route.database, Some(route.pool)).await,
            }
        }
        Ok(left.map_or(NamePlace::Unrouted, NamePlace::Moving))
    }

    /// A database that ended before its name was bound has no `Dropped` name. The record of its drop, of its loss or of its
    /// disposal tells of the End, which can stand long before the birth record goes.
    async fn unserved(&self, cell: &Cell, db: Db, pool: Option<Pool>) -> Result<NamePlace> {
        let dropped = match &pool {
            Some(pool) => self.dropped(pool, db).await?.is_some(),
            None => false,
        };
        let ended = dropped
            || self.loss_record(cell, db).await?.is_some_and(|loss| loss.stage == super::LossStage::Decided)
            || self.ended(cell, db).await?.is_some();
        Ok(NamePlace::Unserved { db, pool, head: if ended { HeadSeen::Ended } else { HeadSeen::Unread } })
    }

    /// The database that an operator's drop of `name` ends, and its pool. Besides [`Self::bound_database`] this is one whose
    /// birth stopped after it claimed the name and before it bound it, so that nobody waits for its timer. A fork that is
    /// being attached and the successor of a loss are finished by their own acts, which a drop would cut in two.
    pub async fn drop_target(&self, cell: &Cell, name: &str) -> Result<Option<(Pool, Db)>> {
        if let NamePlace::Unserved { db, pool: Some(pool), head: HeadSeen::Unread } = self.name_place(cell, name).await?
            && let Some(born) = self.named(cell, db).await?.map(|born| born.value)
            && born.name.as_deref() == Some(name) && born.succeeds.is_none() && born.fork_reservation_pool.is_none()
        {
            return Ok(Some((pool, db)));
        }
        self.bound_database(cell, name).await
    }

    /// The database that `name` serves and the pool that binds it. `None` once the name's database ended: its name says that
    /// it was dropped, or no name serves it and its birth record is gone. While the record stands without a name that serves,
    /// a birth or a disposal is under way, and the caller asks again.
    pub async fn bound_database(&self, cell: &Cell, name: &str) -> Result<Option<(Pool, Db)>> {
        match self.name_place(cell, name).await? {
            NamePlace::Bound { db, route } => Ok(Some((route.pool, db))),
            NamePlace::Dropped { .. } => Ok(None),
            NamePlace::Unserved { db, head, .. } => match gone_answer(head, false, self.named(cell, db).await?.is_some()) {
                GoneAnswer::Gone => Ok(None),
                GoneAnswer::Moved | GoneAnswer::UnderWay => Err(under_way(db)),
            },
            NamePlace::Moving(_) => Err(Anomaly::from_code(crate::errors::MOVE_IN_FLIGHT, format!("{name} is moving; retry"))),
            NamePlace::Unrouted => Err(Anomaly::from_code(crate::errors::UNKNOWN_NAME, format!("{name} has no route"))),
        }
    }

    /// The published birth generation for a specific name and database.
    pub async fn name_birth_generation(&self, cell: &Cell, name: &str, database: Db) -> Result<Option<NonZeroU64>> {
        let key = self.route_name_key(cell, name)?;
        Ok(self.route_names().read(&key).await?.and_then(|binding| match binding.value {
            RouteNameBinding::Bound { database: bound, generation } if bound == database => Some(generation),
            _ => None,
        }))
    }

    /// A name reservation picks one database and survives a crash between its route and the name publication.
    async fn bind_route_name(
        &self, cell: &Cell, pool: &Pool, name: &str, db: Db, authority: NameAuthority,
    ) -> Result<RouteRecord> {
        let place = &NameBinding { cell, pool, name, db, authority, key: self.route_name_key(cell, name)? };
        for _ in 0..NAME_BIND_BUDGET {
            let port = |act| async move {
                Ok::<_, Infallible>(self.bind_act(place, act).await.unwrap_or_else(name_bind_run::Told::Failed))
            };
            let Ok(end) = drive(name_bind_run::begin(), port).await;
            match end {
                Ok(route) => return Ok(route),
                Err(name_bind_run::Unfinished::Again) => {}
                Err(name_bind_run::Unfinished::Taken) => return Err(name_taken(name)),
                Err(name_bind_run::Unfinished::Failed(error)) => return Err(error),
                Err(name_bind_run::Unfinished::Mismatch) => break,
            }
        }
        Err(move_conflict(name))
    }

    /// Carries out one act of [`name_bind_run`]. An error says nothing of whether a write landed.
    async fn bind_act(
        &self, place: &NameBinding<'_>, act: name_bind_run::Act<Option<Tagged<RouteNameBinding>>, RouteRecord>,
    ) -> Result<name_bind_run::Told<Option<Tagged<RouteNameBinding>>, RouteRecord, Anomaly>> {
        use name_bind_run::{Act, Told};
        let &NameBinding { cell, pool, name, db, authority, ref key } = place;
        Ok(match act {
            Act::Read => {
                let current = self.route_names().read(key).await?;
                match current.as_ref().map(|current| &current.value) {
                    None | Some(RouteNameBinding::Vacant { .. }) => Told::Free(current),
                    Some(RouteNameBinding::Bound { database, .. }) if *database == db => Told::Serving,
                    Some(RouteNameBinding::Bound { database, .. }) => {
                        let old = self.read_route(cell, *database).await?;
                        let old_pool = old.as_ref().map(|route| &route.value.pool);
                        let can_replace = match authority {
                            NameAuthority::Local { vacant } => match old_pool {
                                None => true,
                                Some(old) => (!vacant && old == pool) || self.ended_unbound(old, name, *database).await?,
                            },
                            NameAuthority::Succession { lost } => *database == lost && old_pool.is_none_or(|old| old == pool),
                            NameAuthority::Directory => true,
                        };
                        if can_replace { Told::Free(current) } else { Told::Taken }
                    }
                    Some(RouteNameBinding::Claiming { database, pool: reserved, .. }
                        | RouteNameBinding::Replacing { successor: database, pool: reserved, .. })
                        if *database == db && reserved == pool => Told::Reserved(current),
                    Some(RouteNameBinding::Claiming { database: ended, pool: claimed, .. }
                        | RouteNameBinding::Replacing { successor: ended, pool: claimed, .. })
                        if matches!(authority, NameAuthority::Local { .. }) && *ended != db
                            && self.ended_unbound(claimed, name, *ended).await? => Told::Free(current),
                    Some(_) => Told::Taken,
                }
            }
            Act::Reserve(current) => {
                self.require_name_publication_pool(cell, pool, db).await?;
                let held = current.as_ref().map(|current| &current.value);
                let next = match held {
                    None => Some(RouteNameBinding::Claiming { database: db, pool: pool.clone(), generation: first_name_generation() }),
                    Some(RouteNameBinding::Vacant { generation }) => Some(RouteNameBinding::Claiming {
                        database: db, pool: pool.clone(), generation: next_name_generation(*generation)?,
                    }),
                    Some(RouteNameBinding::Bound { database, generation }) => {
                        let predecessor = match authority {
                            NameAuthority::Local { .. } | NameAuthority::Directory => Predecessor::Retained,
                            NameAuthority::Succession { .. } => Predecessor::Lost,
                        };
                        Some(RouteNameBinding::Replacing {
                            previous: *database, successor: db, pool: pool.clone(), predecessor,
                            previous_generation: *generation, generation: next_name_generation(*generation)?,
                        })
                    }
                    Some(RouteNameBinding::Claiming { .. } | RouteNameBinding::Replacing { .. }) =>
                        self.next_create_name(cell, pool, name, db, held).await?,
                };
                if let Some(next) = next {
                    self.route_names().cas(key, current.as_ref().map(|current| &current.tag), &next).await?;
                }
                Told::Sent
            }
            Act::Route => Told::Routed(match authority {
                NameAuthority::Directory => self.move_registered_route(cell, None, pool, db).await?,
                NameAuthority::Local { .. } | NameAuthority::Succession { .. } => {
                    match self.claim_database_route(cell, pool, db).await {
                        Err(error) if error.code == crate::errors::MOVE_CONFLICT => return Ok(Told::Failed(name_taken(name))),
                        result => result?,
                    }
                }
            }),
            Act::Claim(current) => match current.as_ref().map(|current| &current.value) {
                Some(RouteNameBinding::Claiming { .. }) => match self.claim_database_route(cell, pool, db).await {
                    Err(error) if error.code.is_one_of(&[crate::errors::POOL_CLOSED, crate::errors::MOVE_CONFLICT]) =>
                        Told::Closed(current, error),
                    result => Told::Claimed(current, result?),
                },
                Some(RouteNameBinding::Replacing { previous, predecessor, .. }) => {
                    let (previous, lost) = (*previous, *predecessor == Predecessor::Lost);
                    if lost { self.retire_lost_route(cell, previous, pool, db).await?; }
                    let result = match authority {
                        NameAuthority::Directory if self.read_route(cell, db).await?.is_some() => {
                            self.move_registered_route(cell, None, pool, db).await
                        }
                        _ => self.claim_database_route(cell, pool, db).await,
                    };
                    let route = match result {
                        Err(error) if error.code == crate::errors::POOL_CLOSED && !lost => return Ok(Told::Closed(current, error)),
                        result => result?,
                    };
                    if lost { self.release_route_replacement(cell, previous, db).await?; }
                    Told::Claimed(current, route)
                }
                None | Some(RouteNameBinding::Vacant { .. } | RouteNameBinding::Bound { .. }) => return Err(move_conflict(name)),
            },
            Act::Release(current) => {
                let former = match current.as_ref().map(|current| &current.value) {
                    Some(RouteNameBinding::Claiming { generation, .. }) => RouteNameBinding::Vacant { generation: *generation },
                    Some(RouteNameBinding::Replacing { previous, previous_generation, .. }) =>
                        RouteNameBinding::Bound { database: *previous, generation: *previous_generation },
                    None | Some(RouteNameBinding::Vacant { .. } | RouteNameBinding::Bound { .. }) => return Err(move_conflict(name)),
                };
                self.route_names().cas(key, current.as_ref().map(|current| &current.tag), &former).await?;
                Told::Released
            }
            Act::Bind(current, route) => {
                let Some(RouteNameBinding::Claiming { generation, .. } | RouteNameBinding::Replacing { generation, .. }) =
                    current.as_ref().map(|current| &current.value) else { return Err(move_conflict(name)) };
                let bound = RouteNameBinding::Bound { database: db, generation: *generation };
                let sent = self.route_names().cas(key, current.as_ref().map(|current| &current.tag), &bound).await?;
                if sent.applied().is_some() { Told::Bound(route) } else { Told::Moved }
            }
        })
    }

    async fn require_name_publication_pool(&self, cell: &Cell, pool: &Pool, db: Db) -> Result<()> {
        let slot = self.routes().read(&self.route_key(cell, db)?).await?;
        if slot.is_some_and(|slot| matches!(slot.value.state(), RouteState::BirthReserved(reference) if reference.pool() == pool)) {
            return Ok(());
        }
        self.require_open_route_pool(cell, pool).await
    }

    async fn retire_lost_route(&self, cell: &Cell, previous: Db, pool: &Pool, successor: Db) -> Result<()> {
        self.end_lost_attach(cell, previous).await?;
        self.transit_route(cell, previous, Some(pool), |current| Ok(match current {
            RouteState::Vacant => RouteStep::Done(()),
            RouteState::Replacing { database, .. } if *database == successor => RouteStep::Done(()),
            RouteState::Routed(placed) if placed.route.pool == *pool => RouteStep::Replace { database: successor },
            _ => return Err(move_conflict(previous)),
        })).await
    }

    pub async fn forget_route_name(&self, cell: &Cell, name: &str, database: Db) -> Result<()> {
        let key = self.route_name_key(cell, name)?;
        let Some(binding) = self.route_names().read(&key).await? else { return Ok(()) };
        if self.read_route(cell, database).await?.is_none() {
            match binding.value {
                RouteNameBinding::Bound { database: bound, generation } | RouteNameBinding::Claiming { database: bound, generation, .. }
                    if bound == database =>
                {
                    self.route_names().cas(&key, Some(&binding.tag), &RouteNameBinding::Vacant { generation }).await?;
                }
                RouteNameBinding::Replacing { previous, successor, predecessor: Predecessor::Retained, previous_generation, .. } if successor == database => {
                    self.route_names().cas(&key, Some(&binding.tag), &RouteNameBinding::Bound { database: previous, generation: previous_generation }).await?;
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Points an optional name at a confirmed pool binding. An existing database retains its route identity.
    pub async fn route_name_to(&self, cell: &Cell, name: &str, pool: &Pool, db: Db) -> Result<RouteRecord> {
        self.bind_route_name(cell, pool, name, db, NameAuthority::Directory).await
    }

    /// `Bound{db} → Dropped{db}`, if `name` still binds `db` in `pool`.
    pub async fn drop_name(&self, pool: &Pool, name: &str, db: Db) -> Result<()> {
        if let Some(observed) = self.name(pool, name).await?
            && observed.value.serving() == Some(db)
        {
            self.put_name(pool, name, Some(&observed), &NameRecord::Dropped { db }).await?;
        }
        Ok(())
    }

    pub(super) fn declared_losses(&self) -> RemovableRegister<super::LossRecord> {
        self.store().removable(removable_family!(ControlFamily::DeclaredLoss.declaration()))
    }

    pub(super) fn declared_loss_key(&self, cell: &Cell, lost: Db) -> Result<RegisterKey> {
        ControlFamily::DeclaredLoss.key(cell.as_str(), &[&lost.to_string()])
    }

    pub async fn loss_record(&self, cell: &Cell, lost: Db) -> Result<Option<super::LossRecord>> {
        let key = self.declared_loss_key(cell, lost)?;
        Ok(self.declared_losses().read(&key).await?.map(|record| record.value))
    }

    /// The pool that serves `db`, or the one whose head held its End. The history of a lost database is in the pool of its
    /// successor. `None` where nothing recorded shows a pool, as between the end of a route and the record of the end.
    pub async fn last_pool(&self, cell: &Cell, db: Db) -> Result<Option<Pool>> {
        let mut at = db;
        for _ in 0..MAX_FOLLOWED_LOSSES {
            if let Some(route) = self.read_route(cell, at).await? { return Ok(Some(route.value.pool)); }
            match self.loss_record(cell, at).await? {
                Some(loss) => at = loss.successor,
                None => return Ok(self.ended(cell, at).await?.and_then(|ended| ended.access).map(|access| access.pool)),
            }
        }
        Ok(None)
    }

    /// Records the successor and surviving cut picked by the loss seal. A late caller that can no longer tell the cut
    /// leaves the one that was recorded.
    pub async fn record_loss_cut(&self, cell: &Cell, lost: Db, cut: super::LossRecord) -> Result<()> {
        let pending = || Anomaly::from_code(
            rtdb_writer::errors::LOSS_DURABLE_PENDING, "The surviving placed cut has not been published",
        );
        if self.named(cell, lost).await?.is_none() {
            return Err(pending());
        }
        let key = self.declared_loss_key(cell, lost)?;
        if let CasOutcome::Applied(_) = self.declared_losses().create(&key, &cut).await? {
            return Ok(());
        }
        match self.loss_record(cell, lost).await? {
            Some(recorded) if recorded == cut => Ok(()),
            Some(recorded) if cut.surviving.is_none() && recorded.successor == cut.successor => Ok(()),
            Some(_) => Err(Anomaly::from_code(
                crate::errors::LOSS_DURABLE, "The lost database already names a different surviving cut",
            )),
            None => Err(pending()),
        }
    }

    /// `Bound{lost} → Bound{successor}`: a declared loss's name passes to its successor once the loss is sealed, and
    /// so does its route (the lost database's route is gone; the successor's is claimed in the same pool). A name
    /// that binds anything else is left as it is; a retry finishes the route.
    pub async fn succeed_name(&self, cell: &Cell, pool: &Pool, name: &str, lost: Db, successor: Db) -> Result<()> {
        let observed = self.name(pool, name).await?;
        match observed.as_ref().and_then(|observed| observed.value.serving()) {
            Some(bound) if bound == lost => {
                self.index_name(cell, successor, pool, name).await?;
                self.put_name(pool, name, observed.as_ref(), &NameRecord::bound(successor)).await?;
            }
            Some(bound) if bound == successor => {}
            _ => return Ok(()),
        }
        if let Some(control) = &self.route_control {
            return control.succeed_route(name, lost, successor).await;
        }
        self.succeed_route(cell, pool, name, lost, successor).await
    }

    pub async fn succeed_route(&self, cell: &Cell, pool: &Pool, name: &str, lost: Db, successor: Db) -> Result<()> {
        self.bind_route_name(cell, pool, name, successor, NameAuthority::Succession { lost }).await.map(drop)
    }

    /// `Bound{db} → Moved{db, to}` in `pool`, the pool a move left, once the route names `to`.
    pub async fn mark_name_moved(&self, name: &str, guard: &super::MoveGuard<'_>) -> Result<()> {
        let db = guard.database;
        if let Some(observed) = self.name(guard.from, name).await?
            && observed.value.serving() == Some(db)
        {
            guard.check().await?;
            if self.put_name(guard.from, name, Some(&observed), &NameRecord::Moved { db, pool: guard.to.clone() }).await?
                == CasOutcome::Conflict
            {
                return Err(Anomaly::from_code(rtdb_store::errors::CONTENDED, "Source name changed while marking the move"));
            }
        }
        Ok(())
    }

    pub async fn select_named_move(
        &self, cell: &Cell, name: &str, to: &Pool, principal: &str,
    ) -> Result<NamedMove> {
        let observed = self.read_named_route(cell, name).await?.ok_or_else(|| {
            Anomaly::from_code(crate::errors::UNKNOWN_NAME, format!("{name} has no route"))
        })?.value;
        let selected = self.transit_route(cell, observed.database, None, |state| {
            let selected = match state {
                RouteState::Routed(current) if current.route.incarnation == observed.incarnation => {
                    if &current.route.pool == to {
                        NamedMove::AtTarget(current.route.clone())
                    } else {
                        NamedMove::Open(current.route.clone())
                    }
                }
                RouteState::Moving { source, to: destination, relocation: Relocation::Lifecycle(receipt), .. }
                    if source.route.incarnation == observed.incarnation && destination == to && receipt.principal == principal =>
                {
                    NamedMove::Selected { source: source.route.clone(), receipt: receipt.clone() }
                }
                _ => return Err(move_conflict(name)),
            };
            Ok(RouteStep::Done(selected))
        }).await?;
        if self.name_birth_generation(cell, name, observed.database).await?.is_none() {
            return Err(move_conflict(name));
        }
        Ok(selected)
    }

    pub async fn require_same_move_domain(&self, source: &Pool, destination: &Pool) -> Result<()> {
        let source_domain = self.served_move_domain(source).await?;
        let destination_domain = self.served_move_domain(destination).await?;
        if source_domain == destination_domain {
            return Ok(());
        }
        Err(Anomaly::from_code(crate::errors::MOVE_DOMAIN, format!(
            "Pool {source} serves {source_domain} and pool {destination} serves {destination_domain}: a move stays inside one domain"
        )))
    }

    async fn served_move_domain(&self, pool: &Pool) -> Result<PoolDomainRecord> {
        self.pool_domain(pool).await?.ok_or_else(|| {
            Anomaly::from_code(crate::errors::POOL_DOMAIN_UNKNOWN, format!("Pool {pool} has not bound a storage domain: none of its nodes has started"))
        })
    }

    /// The exact route revision selects one relocation, even if its destination later closes. [`MoveReservation::Lost`] is
    /// final ([`claim`]). An order whose revision the route has not reached is refused with `LIFECYCLE_CONFLICT`, and the
    /// caller records nothing and asks again.
    pub async fn reserve_route_move(
        &self, cell: &Cell, from: &Pool, to: &Pool, db: Db, generation: RouteGeneration,
        relocation: &Relocation, request: MoveAdmission<'_>,
    ) -> Result<MoveReservation> {
        let name = match request {
            MoveAdmission::Order { name } => Some(name),
            MoveAdmission::Resume => None,
        };
        self.transit_route(cell, db, None, |state| {
            Ok(match (claim(state.place(from, to, relocation), generation.0, name.is_some()), state) {
                (Claim::Take, _) => RouteStep::Reserve {
                    to: to.clone(), relocation: relocation.clone(), name: name.flatten().map(str::to_owned),
                },
                (Claim::GoOn, RouteState::Moving { source, admission, .. }) => match admission {
                    Admission::SourceReserved => RouteStep::Admit,
                    Admission::DestinationAdmitted { reference } => RouteStep::Done(MoveReservation::Selected(
                        super::RouteMoveAdmission { source: source.route.stamp(), destination: *reference },
                    )),
                    Admission::Published { destination } => RouteStep::Done(MoveReservation::Selected(
                        super::RouteMoveAdmission { source: source.route.stamp(), destination: destination.admitted },
                    )),
                },
                (Claim::Lost, _) => RouteStep::Done(MoveReservation::Lost),
                (Claim::GoOn | Claim::Wait, _) => return Err(conflict(db)),
            })
        }).await
    }

    pub async fn holds_move_reservation(&self, cell: &Cell, db: Db, relocation: &Relocation) -> Result<bool> {
        let slot = self.routes().read(&self.route_key(cell, db)?).await?;
        Ok(slot.is_some_and(|slot| matches!(slot.value.state(),
            RouteState::Moving { relocation: owner, .. } if owner == relocation)))
    }

    /// Releases the exact admitted relocation after the desk has witnessed and settled its loss.
    pub async fn abort_admitted_move(&self, cell: &Cell, db: Db, from: &Pool, order: &Relocation) -> Result<()> {
        self.transit_route(cell, db, None, |state| Ok(match state {
            RouteState::Moving {
                source, relocation: held, admission: Admission::DestinationAdmitted { .. }, ..
            } if held == order && source.route.pool == *from => RouteStep::AbortAdmitted,
            _ => RouteStep::Done(()),
        })).await
    }

    /// Publishes an admitted move whose keeper result is already durable under its retry key.
    /// The published state still holds the source until its name has been marked moved.
    pub async fn publish_route_move(
        &self, cell: &Cell, from: &Pool, db: Db, relocation: &Relocation,
    ) -> Result<Option<super::RouteMoveAdmission>> {
        self.transit_route(cell, db, None, |state| {
            Ok(match state {
                RouteState::Moving { source, relocation: owner, admission, .. } if source.route.pool == *from && owner == relocation => {
                    match admission {
                        Admission::DestinationAdmitted { .. } => RouteStep::Finish,
                        Admission::Published { destination } => RouteStep::Done(Some(super::RouteMoveAdmission {
                            source: source.route.stamp(), destination: destination.admitted,
                        })),
                        Admission::SourceReserved => return Err(move_conflict(db)),
                    }
                }
                // The caller holds a recorded adoption. A source refuses no adopted move, so this one was published and released.
                _ => RouteStep::Done(None),
            })
        }).await
    }

    /// Routes an already bound database to another pool without a lifecycle act.
    pub async fn move_route(&self, cell: &Cell, name: &str, from: &Pool, to: &Pool, db: Db) -> Result<RouteRecord> {
        if self.name(to, name).await?.and_then(|observed| observed.value.serving()) != Some(db) {
            return Err(Anomaly::from_code(crate::errors::MOVE_UNBOUND, format!("{name} does not bind {db} in {to}")));
        }
        self.move_registered_route(cell, Some(from), to, db).await
    }

    async fn move_registered_route(&self, cell: &Cell, from: Option<&Pool>, to: &Pool, db: Db) -> Result<RouteRecord> {
        self.transit_route(cell, db, None, |state| {
            Ok(match state {
                RouteState::Routed(placed) if placed.route.pool == *to => {
                    RouteStep::Done(placed.route.clone())
                }
                RouteState::Routed(placed) if from.is_none_or(|from| placed.route.pool == *from) => {
                    RouteStep::Reserve { to: to.clone(), relocation: Relocation::DirectoryMove, name: None }
                }
                RouteState::Moving { source, to: reserved, relocation: Relocation::DirectoryMove, admission }
                    if from.is_none_or(|from| source.route.pool == *from) && reserved == to =>
                {
                    match admission {
                        Admission::SourceReserved => RouteStep::Admit,
                        Admission::DestinationAdmitted { .. } => RouteStep::Finish,
                        Admission::Published { .. } => return Err(move_conflict(db)),
                    }
                }
                RouteState::Vacant => {
                    return Err(Anomaly::from_code(crate::errors::UNKNOWN_DATABASE, format!("{db} has no route")));
                }
                _ => return Err(move_conflict(db)),
            })
        }).await
    }

}

/// Where a database that left a pool lives now (round 28 G3): its head says whether it ended, and the cell's route says
/// where it lives. The head or name of the pool it left names only the next pool of a chain of moves.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Departure {
    /// The route names the pool that holds the head, at its route generation.
    Moved(RouteRecord),
    /// The database ended after it left.
    Gone,
}

impl Departure {
    /// The refusal a request for the departed database answers: `Moved{pool, generation}` or `Gone`.
    pub fn refusal(self) -> Anomaly {
        match self {
            Self::Moved(route) => Anomaly::moved(route.pool.as_str(), route.generation.0),
            Self::Gone => Anomaly::gone("The database ended after it left this pool"),
        }
    }
}

impl ControlRecords {
    /// Where `db` lives now, when its confirmed `head` is not in `here` (`crate::departure`). A move that has not settled
    /// is refused `MOVE_IN_FLIGHT`, and a pool that never held the database is refused `DATABASE_NOT_HELD`, without the
    /// pool that does. The route and its departed pools come from one read.
    pub async fn departure(&self, cell: &Cell, here: &Pool, db: Db, head: &Versioned<Head>) -> Result<Departure> {
        let slot = self.routes().read(&self.route_key(cell, db)?).await?.map(|slot| slot.value);
        let route = slot.as_ref().and_then(|slot| slot.routed());
        let routed = match route {
            None => Routed::Nowhere,
            Some(route) if route.pool == *here => Routed::Here,
            Some(route) if route.pool.as_str() == head.pool.name.as_str() => Routed::AtHead,
            Some(_) => Routed::Other,
        };
        let left = slot.as_ref().is_some_and(|slot| slot.left(here));
        match (departure_step(matches!(&head.value, Head::End { .. }), routed, left), route) {
            (DepartureStep::Gone, _) => Ok(Departure::Gone),
            (DepartureStep::Moved, Some(route)) => Ok(Departure::Moved(route.clone())),
            (DepartureStep::NotHeld, _) => Err(Anomaly::from_code(
                rtdb_database::errors::DATABASE_NOT_HELD, format!("Pool {here} does not hold {db}"),
            )),
            (DepartureStep::InFlight | DepartureStep::Moved, _) => Err(Anomaly::from_code(
                crate::errors::MOVE_IN_FLIGHT, format!("{db} is moving out of {here}; retry"),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use uuid::Uuid;

    use super::*;

    fn records() -> (ControlRecords, Cell, Pool) {
        (ControlRecords::on(rtdb_store::register::RegisterStore::in_memory()), Cell::new("c1"), Pool::new("p1"))
    }

    #[tokio::test]
    async fn a_bind_claims_the_route_indexes_the_name_and_a_retry_finds_it_bound() {
        let (records, cell, pool) = records();
        let db = Db(Uuid::from_u128(1));
        records.bind_name(&cell, &pool, "orders", db, RouteClaim::Claim).await.unwrap();
        records.bind_name(&cell, &pool, "orders", db, RouteClaim::Claim).await.unwrap();
        assert_eq!(records.name(&pool, "orders").await.unwrap().unwrap().value.serving(), Some(db));
        let route = records.read_named_route(&cell, "orders").await.unwrap().unwrap().value;
        assert_eq!((route.pool, route.database), (pool.clone(), db));
        let index = ControlFamily::NameIndex.key("c1", &[&db.to_string(), "p1", "orders"]).unwrap();
        assert!(records.name_indexes().read(&index).await.unwrap().is_some());

        let other = Db(Uuid::from_u128(2));
        let taken = records.bind_name(&cell, &pool, "orders", other, RouteClaim::Claim).await.unwrap_err();
        assert_eq!(taken.code.name, "rtdb/name-taken");
    }

    /// Unrun. A generation that is missing would read as the first one, which another life of the name had.
    #[test]
    fn a_binding_without_its_generation_is_refused() {
        let bound = RouteNameBinding::Bound { database: Db(Uuid::from_u128(1)), generation: NonZeroU64::new(7).unwrap() };
        let mut stored = serde_json::to_value(&bound).unwrap();
        assert_eq!(serde_json::from_value::<RouteNameBinding>(stored.clone()).unwrap(), bound);
        stored["bound"].as_object_mut().unwrap().remove("generation").unwrap();
        assert!(serde_json::from_value::<RouteNameBinding>(stored).is_err());
    }

    #[tokio::test]
    async fn loss_successor_and_recreated_name_advance_the_durable_generation() {
        let (records, cell, pool) = records();
        let name = "orders";
        let original = Db(Uuid::from_u128(1));
        let successor = Db(Uuid::from_u128(2));
        let recreated = Db(Uuid::from_u128(3));
        let rebuilt = Db(Uuid::from_u128(4));
        records.bind_name(&cell, &pool, name, original, RouteClaim::Claim).await.unwrap();
        let first = records.name_birth_generation(&cell, name, original).await.unwrap().unwrap();
        records.succeed_name(&cell, &pool, name, original, successor).await.unwrap();
        let second = records.name_birth_generation(&cell, name, successor).await.unwrap().unwrap();
        assert!(second > first);
        assert!(records.name_birth_generation(&cell, name, original).await.unwrap().is_none());
        records.succeed_name(&cell, &pool, name, original, successor).await.unwrap();
        assert_eq!(records.name_birth_generation(&cell, name, successor).await.unwrap(), Some(second));

        let route = records.read_route(&cell, successor).await.unwrap().unwrap().value;
        records.drop_name(&pool, name, successor).await.unwrap();
        records.forget_route(&cell, &pool, successor, route.stamp()).await.unwrap();
        records.forget_route_name(&cell, name, successor).await.unwrap();
        assert!(records.read_named_route(&cell, name).await.unwrap().is_none());
        records.reserve_create_name(&cell, &pool, name, recreated).await.unwrap();
        records.bind_name(&cell, &pool, name, recreated, RouteClaim::Claim).await.unwrap();
        let third = records.name_birth_generation(&cell, name, recreated).await.unwrap().unwrap();
        assert!(third > second);
        records.drop_name(&pool, name, recreated).await.unwrap();
        records.bind_name(&cell, &pool, name, rebuilt, RouteClaim::Claim).await.unwrap();
        let fourth = records.name_birth_generation(&cell, name, rebuilt).await.unwrap().unwrap();
        assert!(fourth > third);
    }

    #[tokio::test]
    async fn an_adopt_binds_without_claiming_the_route() {
        let (records, cell, pool) = records();
        let db = Db(Uuid::from_u128(3));
        records.bind_name(&cell, &pool, "orders", db, RouteClaim::Keep).await.unwrap();
        assert_eq!(records.name(&pool, "orders").await.unwrap().unwrap().value.serving(), Some(db));
        assert!(records.read_named_route(&cell, "orders").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn concurrent_cross_pool_claims_reserve_the_name_before_claiming_either_id() {
        let (records, cell, a) = records();
        let b = Pool::new("p2");
        let first = Db(Uuid::from_u128(30));
        let second = Db(Uuid::from_u128(31));
        let (left, right) = tokio::join!(
            records.claim_route(&cell, "orders", &a, first, true),
            records.claim_route(&cell, "orders", &b, second, true),
        );
        let (winner, loser, refusal) = match (left, right) {
            (Ok(()), Err(error)) => (first, second, error),
            (Err(error), Ok(())) => (second, first, error),
            results => panic!("expected exactly one claimant, got {results:?}"),
        };
        assert_eq!(refusal.code, crate::errors::NAME_TAKEN);
        let by_name = records.read_named_route(&cell, "orders").await.unwrap().unwrap();
        let by_id = records.read_route(&cell, winner).await.unwrap().unwrap();
        let route_key = records.route_key(&cell, winner).unwrap();
        assert!(route_key.as_str().ends_with(format!("/route/{winner}").as_str()));
        assert_eq!(by_name, by_id);
        assert!(records.read_route(&cell, loser).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn drop_and_succession_change_only_a_name_that_still_binds_the_database() {
        let (records, cell, pool) = records();
        let (lost, successor, other) = (Db(Uuid::from_u128(4)), Db(Uuid::from_u128(5)), Db(Uuid::from_u128(6)));
        records.bind_name(&cell, &pool, "orders", lost, RouteClaim::Claim).await.unwrap();
        records.drop_name(&pool, "orders", other).await.unwrap();
        records.succeed_name(&cell, &pool, "orders", other, successor).await.unwrap();
        assert_eq!(records.name(&pool, "orders").await.unwrap().unwrap().value.serving(), Some(lost));

        let lost_route = records.read_named_route(&cell, "orders").await.unwrap().unwrap().value;
        records.succeed_name(&cell, &pool, "orders", lost, successor).await.unwrap();
        records.succeed_name(&cell, &pool, "orders", lost, successor).await.unwrap();
        assert_eq!(records.name(&pool, "orders").await.unwrap().unwrap().value.serving(), Some(successor));
        let route = records.read_named_route(&cell, "orders").await.unwrap().unwrap().value;
        assert_eq!((route.pool.clone(), route.database, route.generation), (pool.clone(), successor, super::super::RouteGeneration::FIRST));
        assert_ne!(route.incarnation, lost_route.incarnation, "the successor's route is a new claim");

        records.drop_name(&pool, "orders", successor).await.unwrap();
        records.drop_name(&pool, "orders", successor).await.unwrap();
        assert_eq!(records.name(&pool, "orders").await.unwrap().unwrap().value, NameRecord::Dropped { db: successor });
    }

    #[tokio::test]
    async fn a_move_routes_to_the_destination_only_once_it_binds_and_then_marks_the_old_name_moved() {
        let (records, cell, from) = records();
        let to = Pool::new("p2");
        let db = Db(Uuid::from_u128(7));
        records.bind_name(&cell, &from, "orders", db, RouteClaim::Claim).await.unwrap();

        let early = records.move_route(&cell, "orders", &from, &to, db).await.unwrap_err();
        assert_eq!(early.code, crate::errors::MOVE_UNBOUND);
        records.bind_name(&cell, &to, "orders", db, RouteClaim::Keep).await.unwrap();
        let moved = records.move_route(&cell, "orders", &from, &to, db).await.unwrap();
        assert_eq!(records.move_route(&cell, "orders", &from, &to, db).await.unwrap(), moved, "a retry answers the same route");
        assert_eq!(records.read_named_route(&cell, "orders").await.unwrap().unwrap().value, moved);
        assert_eq!((moved.pool.clone(), moved.generation), (to.clone(), super::super::RouteGeneration(2)));

        let observed = records.name(&from, "orders").await.unwrap();
        records.put_name(&from, "orders", observed.as_ref(), &NameRecord::Moved { db, pool: to.clone() }).await.unwrap();
        assert_eq!(records.name(&from, "orders").await.unwrap().unwrap().value, NameRecord::Moved { db, pool: to });
    }

    #[tokio::test]
    async fn a_moved_name_answers_its_database_or_a_retry_and_never_an_ended_one() {
        let (records, cell, from) = records();
        let to = Pool::new("p2");
        let db = Db(Uuid::from_u128(8));
        assert_eq!(records.bound_database(&cell, "orders").await.unwrap_err().code, crate::errors::UNKNOWN_NAME);
        records.bind_name(&cell, &from, "orders", db, RouteClaim::Claim).await.unwrap();
        assert_eq!(records.bound_database(&cell, "orders").await.unwrap(), Some((from.clone(), db)));

        let observed = records.name(&from, "orders").await.unwrap();
        records.put_name(&from, "orders", observed.as_ref(), &NameRecord::Moved { db, pool: to.clone() }).await.unwrap();
        assert_eq!(records.bound_database(&cell, "orders").await.unwrap_err().code, crate::errors::MOVE_IN_FLIGHT);

        records.bind_name(&cell, &to, "orders", db, RouteClaim::Keep).await.unwrap();
        records.move_route(&cell, "orders", &from, &to, db).await.unwrap();
        assert_eq!(records.bound_database(&cell, "orders").await.unwrap(), Some((to.clone(), db)));

        records.drop_name(&to, "orders", db).await.unwrap();
        assert_eq!(records.bound_database(&cell, "orders").await.unwrap(), None);
    }

    #[tokio::test]
    async fn a_name_that_serves_nothing_is_ended_only_without_the_birth_record() {
        let (records, cell, pool) = records();
        let db = Db(Uuid::from_u128(9));
        let born = super::super::NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap());
        records.create_named(&cell, db, &born).await.unwrap();
        records.claim_route(&cell, "orders", &pool, db, true).await.unwrap();
        assert_eq!(records.name_place(&cell, "orders").await.unwrap(), NamePlace::Unserved { db, pool: Some(pool.clone()), head: HeadSeen::Unread },
            "a birth binds the name last");
        assert_eq!(records.bound_database(&cell, "orders").await.unwrap_err().code, crate::errors::DATABASE_UNDER_WAY);
        assert_eq!(records.drop_target(&cell, "orders").await.unwrap(), Some((pool.clone(), db)), "an operator ends a birth that stopped");

        records.bind_name(&cell, &pool, "orders", db, RouteClaim::Claim).await.unwrap();
        let bound = records.name(&pool, "orders").await.unwrap();
        records.put_name(&pool, "orders", bound.as_ref(), &NameRecord::Retiring { db, route: None }).await.unwrap();
        assert_eq!(records.bound_database(&cell, "orders").await.unwrap(), None, "only a proven End retires a name");
        records.forget_named(&cell, db).await.unwrap();
        assert_eq!(records.bound_database(&cell, "orders").await.unwrap(), None);
        assert_eq!(records.bound_database(&cell, "never").await.unwrap_err().code, crate::errors::UNKNOWN_NAME);
    }

    #[tokio::test]
    async fn a_birth_that_ended_before_its_name_was_bound_is_gone_while_its_disposal_waits() {
        let (records, cell, pool) = records();
        let db = Db(Uuid::from_u128(9));
        let born = super::super::NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap());
        records.create_named(&cell, db, &born).await.unwrap();
        records.claim_route(&cell, "orders", &pool, db, true).await.unwrap();
        let unbound = super::super::DropRecord::stamp(0, std::time::Duration::from_secs(60),
            super::super::DropOrigin::default(), super::super::DropHolds::Unbound);
        records.record_drop(&pool, db, &unbound).await.unwrap();
        assert_eq!(records.bound_database(&cell, "orders").await.unwrap(), None);
        assert_eq!(records.drop_target(&cell, "orders").await.unwrap(), None);
    }

    #[tokio::test]
    async fn a_name_that_an_ended_birth_claimed_and_never_bound_can_be_created_again_before_its_disposal() {
        let (records, cell, pool) = records();
        let [stopped, second, third, fourth] = [11, 12, 13, 14].map(|id| Db(Uuid::from_u128(id)));
        let unbound = super::super::DropRecord::stamp(0, std::time::Duration::from_secs(60),
            super::super::DropOrigin::default(), super::super::DropHolds::Unbound);
        let taken = crate::errors::NAME_TAKEN;

        records.claim_route(&cell, "orders", &pool, stopped, true).await.unwrap();
        assert_eq!(records.require_create_name(&cell, &pool, "orders", second).await.unwrap_err().code, taken, "its birth can still finish");
        assert_eq!(records.bind_name(&cell, &pool, "orders", second, RouteClaim::Claim).await.unwrap_err().code, taken);
        records.record_drop(&pool, stopped, &unbound).await.unwrap();
        records.require_create_name(&cell, &pool, "orders", second).await.unwrap();
        records.bind_name(&cell, &pool, "orders", second, RouteClaim::Claim).await.unwrap();
        assert_eq!(records.bound_database(&cell, "orders").await.unwrap(), Some((pool.clone(), second)));
        assert_eq!(records.bind_name(&cell, &pool, "orders", stopped, RouteClaim::Claim).await.unwrap_err().code, taken, "the ended one stays out");

        // A birth that stopped between its reservation and its route, first over a dropped name and then over none.
        records.drop_name(&pool, "orders", second).await.unwrap();
        for name in ["orders", "invoices"] {
            records.reserve_create_name(&cell, &pool, name, third).await.unwrap();
            assert_eq!(records.reserve_create_name(&cell, &pool, name, fourth).await.unwrap_err().code, taken);
        }
        records.record_drop(&pool, third, &unbound).await.unwrap();
        records.reserve_create_name(&cell, &pool, "orders", fourth).await.unwrap();
        for name in ["orders", "invoices"] {
            records.bind_name(&cell, &pool, name, fourth, RouteClaim::Claim).await.unwrap();
            assert_eq!(records.bound_database(&cell, name).await.unwrap(), Some((pool.clone(), fourth)));
        }
    }
}

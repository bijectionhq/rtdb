use std::collections::BTreeMap;

use logkeeper_contract::{CheckpointEvidence, Predecessor, RootBasis, chain_base};
use rtdb_adapter_server::protocol::seal_evidence::{VerifiedSeal, decode, verify};
use rtdb_keys::storage::{
    ObjectStore,
    crypt::lineage::{Birth, lineage},
};

use super::*;
use proto::pool_watch_change::Outcome;

const NAMES_PER_PAGE: usize = 32;
const SEALS_PER_DATABASE: usize = 16;

/// Passive access to one pool's retained seals through its storage domain.
pub(super) struct PoolWatch {
    pool: Pool,
    domain: String,
    store: Arc<dyn ObjectStore>,
}

impl NodeHeads {
    pub(crate) fn attach_pool_watch(&self, pool: Pool, domain: &str, store: Arc<dyn ObjectStore>) {
        let _ = self.pool_watch.set(PoolWatch {
            pool,
            domain: domain.to_owned(),
            store,
        });
    }
}

impl PoolWatch {
    pub(super) async fn poll(
        &self,
        node: &NodeHeads,
        principal: &Principal,
        request: proto::PoolWatchRequest,
    ) -> Reply<proto::PoolWatchPage> {
        if request.pool != self.pool.as_str() {
            return Err(Reason::Unsupported(proto::refusal::Unsupported {
                feature: "pool watch on another pool".into(),
            }));
        }
        let cursors: BTreeMap<_, _> = request
            .cursors
            .into_iter()
            .map(|cursor| (cursor.database_id, cursor.last))
            .collect();
        let names = self
            .names(&node.registers, &node.cell, principal, request.after_name)
            .await
            .map_err(|error| refusal(&error))?;
        let next_name = (names.len() == NAMES_PER_PAGE).then(|| names[NAMES_PER_PAGE - 1].clone());
        let dbs: Vec<_> = stream::iter(names)
            .map(|name| async move {
                let Some(db) = node
                    .registers
                    .names()
                    .name(&self.pool, &name)
                    .await?
                    .and_then(|name| name.value.serving())
                else {
                    return Ok(None);
                };
                let resolved = node
                    .resolve(principal, db.0.as_bytes(), Some(&name))
                    .await?;
                Ok(match resolved {
                    Ok((resolved, pool)) if pool == self.pool => Some((name, resolved)),
                    _ => None,
                })
            })
            .buffered(IN_FLIGHT)
            .collect::<Vec<Result<Option<(String, Db)>>>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>>>()
            .map_err(|error| refusal(&error))?
            .into_iter()
            .flatten()
            .collect();
        if dbs.is_empty() {
            return Ok(proto::PoolWatchPage {
                next_name,
                changes: Vec::new(),
            });
        }

        let pool = node.logs.of(&self.pool).map_err(|error| refusal(&error))?;
        let logs: Vec<_> = dbs
            .into_iter()
            .map(|(name, db)| (name, pool.database(db.0)))
            .collect();
        let addresses: Vec<_> = logs.iter().map(|(_, log)| log.db.clone()).collect();
        let heads = pool.reads.heads(&addresses).await;
        if heads.len() != logs.len() {
            return Err(Reason::Unavailable(Empty {}));
        }
        let changes = stream::iter(logs.into_iter().zip(heads))
            .map(|((name, log), head)| {
                let cursors = &cursors;
                async move {
                    let database_id = Bytes::copy_from_slice(log.database().as_bytes());
                    let last = cursors.get(&database_id).and_then(Option::as_ref);
                    let result = match head {
                        Ok(Some(head)) => self.batches(&log, head.value, last).await,
                        Ok(None) => Err(Reason::Unavailable(Empty {})),
                        Err(error) => Err(refusal(&log_error(error))),
                    };
                    let outcome = match result {
                        Ok(batches) if batches.is_empty() => return None,
                        Ok(batches) => Outcome::Changed(proto::PoolWatchSeals { batches }),
                        Err(reason) => Outcome::Refusal(proto::Refusal {
                            reason: Some(reason),
                            recorded_cut: None,
                        }),
                    };
                    Some(proto::PoolWatchChange {
                        database_id,
                        name,
                        outcome: Some(outcome),
                    })
                }
            })
            .buffered(IN_FLIGHT)
            .filter_map(std::future::ready)
            .collect()
            .await;
        Ok(proto::PoolWatchPage { next_name, changes })
    }

    async fn names(
        &self,
        registers: &Registers,
        cell: &Cell,
        principal: &Principal,
        mut after: Option<String>,
    ) -> Result<Vec<String>> {
        let mut visible = Vec::new();
        loop {
            let names = registers
                .names()
                .page(&self.pool, after.as_deref(), NAMES_PER_PAGE)
                .await?;
            after = names.last().cloned();
            let end = names.len() < NAMES_PER_PAGE;
            for name in names {
                if principal.authorize_database(&name, DatabaseAccess::Read).is_err() {
                    continue;
                }
                let Some(db) = registers.names().name(&self.pool, &name).await?.and_then(|name| name.value.serving()) else {
                    continue;
                };
                if registers.named_records().admits(cell, db, principal.user_id()).await? {
                    visible.push(name);
                    if visible.len() == NAMES_PER_PAGE { break; }
                }
            }
            if end || visible.len() == NAMES_PER_PAGE {
                return Ok(visible);
            }
        }
    }

    async fn batches(
        &self,
        log: &DatabaseLog,
        head: Head,
        last: Option<&proto::SealEvidence>,
    ) -> Reply<Vec<proto::SealEvidence>> {
        log.check_head(&head)
            .map_err(|error| refusal(&log_error(error)))?;
        if let Head::Hot {
            segment, genesis, ..
        } = &head
            && (!genesis.well_formed() || genesis.db != log.db || genesis.id() != *segment)
        {
            return Err(incomplete());
        }
        let resume = last.map(|last| cursor(log, last)).transpose()?;
        let cursor = resume.as_ref().map(|(_, seal)| *seal);
        let after = match cursor {
            Some(cursor) => cursor.seal.last,
            None => {
                let birth = lineage(self.store.as_ref(), log.database())
                    .await
                    .map_err(|error| refusal(&error))?
                    .born_of;
                match birth.map(|parent| parent.birth) {
                    Some(Birth::Fork { at, .. }) => Lsn(at),
                    _ => Lsn(0),
                }
            }
        };
        let recorded = head.recorded();
        if after < recorded {
            let archived = self.archived(log, cursor, after, recorded).await?;
            if !archived.is_empty() {
                return Ok(archived);
            }
        }

        let Some(mut segment) = head.segment() else {
            return match after.cmp(&recorded) {
                std::cmp::Ordering::Equal => Ok(Vec::new()),
                std::cmp::Ordering::Less => self.archive_after_reclaim(log, resume.as_ref(), after, recorded).await,
                std::cmp::Ordering::Greater => Err(regressed(log, recorded)),
            };
        };
        if cursor.is_some_and(|cursor| cursor.segment != segment.id) && after > recorded {
            return Err(regressed(log, recorded));
        }
        while after < segment.genesis.predecessor_end() {
            segment = match log.reads.predecessor(&segment).await {
                Ok(Some(previous))
                    if previous.consistent()
                        && previous.genesis.well_formed()
                        && previous.db() == &log.db =>
                {
                    previous
                }
                Ok(_) | Err(Refusal::NotFound | Refusal::Punctured) => {
                    return self
                        .archive_after_reclaim(log, resume.as_ref(), after, recorded)
                        .await;
                }
                Err(error) => return Err(refusal(&log_error(error))),
            };
        }
        let path = match log
            .reads
            .seals_after(&segment, after, SEALS_PER_DATABASE)
            .await
        {
            Ok(seals) => seals,
            Err(Refusal::NotFound | Refusal::Punctured | Refusal::Trimmed { .. }) => {
                return self
                    .archive_after_reclaim(log, resume.as_ref(), after, recorded)
                    .await;
            }
            Err(error) => return Err(refusal(&log_error(error))),
        };
        if !path.windows(2).all(|pair| pair[1].links_onto(&pair[0]) || pair[1].reseals(&pair[0])) {
            return Err(refusal(&log_error(Refusal::Corrupted)));
        }
        if path.is_empty() && after < recorded {
            return self.archive_after_reclaim(log, resume.as_ref(), after, recorded).await;
        }
        let mut prior = cursor;
        let mut through = after;
        path
            .iter()
            .map(|seal| {
                prior = Some(linked(log, prior, through, &segment.genesis, seal)?);
                through = seal.last;
                Ok(seal_evidence(
                    &segment.genesis,
                    Some(seal),
                    proto::SealKind::Covering,
                ))
            })
            .collect()
    }

    async fn archive_after_reclaim(
        &self,
        log: &DatabaseLog,
        cursor: Option<&(SegmentRef, VerifiedSeal)>,
        after: Lsn,
        recorded: Lsn,
    ) -> Reply<Vec<proto::SealEvidence>> {
        let archived = self.archived(log, cursor.map(|(_, seal)| *seal), after, recorded).await?;
        if !archived.is_empty() {
            return Ok(archived);
        }
        if let Some((segment, _)) = cursor {
            match log.reads.seal_holding(segment, after).await {
                Err(Refusal::NotFound | Refusal::Punctured | Refusal::Trimmed { .. }) => {
                    return Err(Reason::CutRetired(proto::refusal::CutRetired {
                        cut: Some(proto::Cut {
                            database_id: Bytes::copy_from_slice(log.database().as_bytes()),
                            position: after.0,
                            time_micros: None,
                        }),
                    }));
                }
                Err(error) => return Err(refusal(&log_error(error))),
                Ok(_) => {}
            }
        }
        Err(incomplete())
    }

    async fn archived(
        &self,
        log: &DatabaseLog,
        mut prior: Option<VerifiedSeal>,
        mut after: Lsn,
        recorded: Lsn,
    ) -> Reply<Vec<proto::SealEvidence>> {
        let mut batches = Vec::new();
        while after < recorded && batches.len() < SEALS_PER_DATABASE {
            let kept = rtdb_writer::read_kept_cut(
                self.store.as_ref(),
                &self.domain,
                log.database(),
                Lsn(after.0 + 1),
            )
            .await
            .map_err(|error| refusal(&error))?;
            let Some((
                _,
                WriterSeal {
                    genesis,
                    seal: Some(seal),
                },
            )) = kept
            else {
                break;
            };
            if seal.last > recorded {
                return Err(incomplete());
            }
            prior = Some(linked(log, prior, after, &genesis, &seal)?);
            after = seal.last;
            batches.push(seal_evidence(
                &genesis,
                Some(&seal),
                proto::SealKind::Covering,
            ));
        }
        Ok(batches)
    }
}

fn cursor(log: &DatabaseLog, last: &proto::SealEvidence) -> Reply<(SegmentRef, VerifiedSeal)> {
    let invalid = || {
        Reason::Unsupported(proto::refusal::Unsupported {
            feature: "invalid pool watch cursor".into(),
        })
    };
    let (genesis, seal) = decode(last, None).map_err(|_| invalid())?;
    let seal = seal
        .filter(|seal| {
            seal.last > seal.previous_last && genesis.well_formed() && genesis.db == log.db
        })
        .ok_or_else(invalid)?;
    let verified = verify(&genesis, &seal).map_err(|_| invalid())?;
    Ok((SegmentRef::new(genesis), verified))
}

fn linked(
    log: &DatabaseLog,
    prior: Option<VerifiedSeal>,
    after: Lsn,
    genesis: &SegmentGenesis,
    seal: &BatchSeal,
) -> Reply<VerifiedSeal> {
    let verified = verify(genesis, seal).map_err(|_| incomplete())?;
    if genesis.db != log.db || seal.last <= after || seal.previous_last != after {
        return Err(incomplete());
    }
    match prior {
        Some(prior) if prior.segment == verified.segment => {
            if !seal.links_onto(&prior.seal) {
                return Err(incomplete());
            }
        }
        Some(prior) => {
            if genesis.predecessor_end() != after || seal.previous != chain_base(verified.segment) {
                return Err(incomplete());
            }
            if !continues(genesis, &prior) {
                return Err(incomplete());
            }
        }
        None => {
            if after == genesis.predecessor_end() && seal.previous != chain_base(verified.segment) {
                return Err(incomplete());
            }
        }
    }
    Ok(verified)
}

fn continues(genesis: &SegmentGenesis, prior: &VerifiedSeal) -> bool {
    let checkpoint = match &genesis.predecessor {
        Predecessor::Segment {
            id,
            seal: Some(before),
            ..
        } if *id == prior.segment => return before.reseals(&prior.seal),
        Predecessor::Checkpoint(checkpoint) => checkpoint.as_ref(),
        Predecessor::Root {
            basis: RootBasis::Checkpoint(checkpoint),
            ..
        } => checkpoint.as_ref(),
        _ => return true,
    };
    if checkpoint.genesis().id() != prior.segment {
        return true;
    }
    match &checkpoint.evidence {
        CheckpointEvidence::Committed { batch_seal, .. } => batch_seal.reseals(&prior.seal),
        CheckpointEvidence::Sealed { .. } => {
            (checkpoint.through, checkpoint.chain) == (prior.seal.last, prior.seal.chain)
        }
    }
}

fn incomplete() -> Reason {
    Reason::IncompleteHistory(Empty {})
}

fn regressed(log: &DatabaseLog, through: Lsn) -> Reason {
    Reason::LogRegressed(proto::refusal::LogRegressed {
        head: Some(proto::Cut {
            database_id: Bytes::copy_from_slice(log.database().as_bytes()),
            position: through.0,
            time_micros: None,
        }),
    })
}

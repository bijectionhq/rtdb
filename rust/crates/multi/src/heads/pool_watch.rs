use std::collections::BTreeMap;

use logkeeper_contract::{CheckpointEvidence, Predecessor, RootBasis, chain_base};
use rtdb_adapter_server::protocol::seal_evidence::{VerifiedSeal, decode, verify};
use rtdb_keys::storage::{
    ObjectStore, seal_archive::Archive,
    crypt::lineage::{Birth, lineage},
};

use rtdb_types::writer_seal::WriterSeal;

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
    async fn deadlines(
        &self, node: &NodeHeads, principal: &Principal, cursors: Vec<proto::PoolWatchDeadlineCursor>,
    ) -> Reply<proto::PoolWatchPage> {
        use rtdb_log::head_feed::{HeadFeedEntry, HeadFeedError};
        let feed = node.logs.pool_head_feed(&self.pool).ok_or(Reason::Unavailable(Empty {}))?;
        let pool = node.logs.of(&self.pool).map_err(|error| refusal(&error))?.scope.pool;
        let mut changes = Vec::new();
        let mut next = Vec::with_capacity(cursors.len());
        let per_shard = (256 / cursors.len()).max(1);
        for cursor in cursors {
            let shard = u8::try_from(cursor.shard).map_err(|_| Reason::Unsupported(proto::refusal::Unsupported {
                feature: "pool watch deadline shard".into(),
            }))?;
            let page = feed.page(&pool, shard, cursor.after, per_shard).await.map_err(|error| match error {
                HeadFeedError::Retired => Reason::CutRetired(proto::refusal::CutRetired { cut: None }),
                HeadFeedError::Refused(error) => refusal(&log_error(error)),
            })?;
            for (sequence, db, entry) in page.entries {
                let HeadFeedEntry::Due(event) = entry else { continue };
                let db = uuid::Uuid::from_u128(db.db.0);
                if !matches!(node.resolve(principal, db.as_bytes(), None).await.map_err(|error| refusal(&error))?,
                    Ok((_, pool)) if pool == self.pool) { continue; }
                changes.push(proto::PoolWatchChange {
                    database_id: Bytes::copy_from_slice(db.as_bytes()), name: String::new(),
                    outcome: Some(Outcome::Due(proto::Due {
                        slot: event.slot, at_millis: event.at, event_id: Bytes::copy_from_slice(event.token.as_bytes()),
                        shard: cursor.shard, sequence,
                    })),
                });
            }
            next.push(proto::PoolWatchDeadlineCursor { shard: cursor.shard, after: page.next });
        }
        Ok(proto::PoolWatchPage { next_name: None, changes, deadline_shards: next })
    }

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
        if !request.deadline_shards.is_empty() {
            return self.deadlines(node, principal, request.deadline_shards).await;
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
                deadline_shards: Vec::new(),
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
        Ok(proto::PoolWatchPage { next_name, changes, deadline_shards: Vec::new() })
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
        let archive = Archive::new(self.store.as_ref(), &self.domain, log.database());
        if after.0 < archive.floor().await.map_err(|error| refusal(&error))? {
            return Err(Reason::CutRetired(proto::refusal::CutRetired {
                cut: Some(proto::Cut {
                    database_id: Bytes::copy_from_slice(log.database().as_bytes()),
                    position: after.0,
                    time_micros: None,
                }),
            }));
        }
        if after < recorded {
            let archived = archived(&archive, log, cursor, after, recorded).await?;
            if !archived.is_empty() {
                return Ok(archived);
            }
        }

        let Some(mut segment) = head.segment() else {
            return match after.cmp(&recorded) {
                std::cmp::Ordering::Equal => Ok(Vec::new()),
                std::cmp::Ordering::Less => require_archived(&archive, log, cursor, after, recorded).await,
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
                    return require_archived(&archive, log, cursor, after, recorded).await;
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
                return require_archived(&archive, log, cursor, after, recorded).await;
            }
            Err(error) => return Err(refusal(&log_error(error))),
        };
        if !path.windows(2).all(|pair| pair[1].links_onto(&pair[0]) || pair[1].reseals(&pair[0])) {
            return Err(refusal(&log_error(Refusal::Corrupted)));
        }
        if path.is_empty() && after < recorded {
            return require_archived(&archive, log, cursor, after, recorded).await;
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

}

async fn require_archived(
    archive: &Archive<'_>, log: &DatabaseLog, prior: Option<VerifiedSeal>, after: Lsn, recorded: Lsn,
) -> Reply<Vec<proto::SealEvidence>> {
    let batches = archived(archive, log, prior, after, recorded).await?;
    if batches.is_empty() { return Err(incomplete()); }
    Ok(batches)
}

async fn archived(
    archive: &Archive<'_>, log: &DatabaseLog, mut prior: Option<VerifiedSeal>, mut after: Lsn, recorded: Lsn,
) -> Reply<Vec<proto::SealEvidence>> {
    let seals = archive.seals_after(after.0, recorded.0, SEALS_PER_DATABASE).await.map_err(|error| refusal(&error))?;
    seals.into_iter().map(|WriterSeal { genesis, seal }| {
        let seal = seal.ok_or_else(incomplete)?;
        prior = Some(linked(log, prior, after, &genesis, &seal)?);
        after = seal.last;
        Ok(seal_evidence(&genesis, Some(&seal), proto::SealKind::Covering))
    }).collect()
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

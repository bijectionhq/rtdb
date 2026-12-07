//! A database's external source, ingested by its own writer (`dev/doc/source.allium`, Pass F §1.1,
//! §2, §3.3, M5, M9, M10, M16, X7, X12).
//!
//! Every source transition (`Bind`, `Unbind`, `Restart`, `Halt`, `LeaseReleased`, `Ingest`) routes
//! exclusively through `Request::Source` and the single `decide_kernel` pipeline.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_fold_core::erasure::ErasePredicate;
use rtdb_fold_persisted::{
    ledger::erase_ledger::{self, PredicateResolver},
    meta::{EraseRef, FoldMetaView, Reinstated, SourcePhase, source_rebound},
};
use rtdb_log::no_writer;
use rtdb_source_state::{
    CredentialRef, Cursor, CursorComparison, DecodeEnvironment, Frontier, HaltedReason, MapperSpec,
    Position, RefusalPolicy, SourceKindId, UpstreamId,
};
use rtdb_tx::{
    ingest::{
        IngestBatch, IngestRow, Ingested, SourceStart, SourceWrite, frontier_unfixed,
        quarantine_write, source_not_running,
    },
    request::{SourceRetry, SourceStep},
    transact::Receipt,
    transaction_api::settlement::Outcome,
};
use rtdb_value::{
    error::Result,
    id::{EntityId, Iid, TableRef},
};
use uuid::Uuid;

use super::{MultiDatabase, Role};

/// Input to bind or rebind a database's external source via `Request::Source(SourceStep::Bind)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BindSourceRequest {
    pub owner: [u8; 16],
    pub kind: SourceKindId,
    pub settings: Vec<u8>,
    pub credential: CredentialRef,
    pub decode_env: DecodeEnvironment,
    pub mapper: MapperSpec,
    pub refusal_policy: RefusalPolicy,
    pub cursor: Option<Cursor>,
    pub frontier: Option<Frontier>,
    pub upstream: Option<UpstreamId>,
    pub from_start: bool,
}

/// One erase of the lineage chain, as the ingest filter reads it.
struct LineageErase {
    at: EraseRef,
    /// Where the source stood when the erase ran, `None` when it ran with no source bound.
    cursor: Option<Cursor>,
    removed: BTreeMap<TableRef, BTreeMap<Iid, u64>>,
    /// An erase by predicate's table and predicate, while its key is not yet destroyed.
    predicate: Option<(TableRef, ErasePredicate)>,
}

impl LineageErase {
    /// Whether the erase removed the entity `id` of `table`, by key or by predicate. A predicate
    /// matches an entity that did not exist when the erase ran as well, so the filter errs toward
    /// keeping a row out.
    fn removed(&self, table: &TableRef, id: &EntityId, iid: Iid) -> bool {
        self.removed.get(table).is_some_and(|iids| iids.contains_key(&iid))
            || self
                .predicate
                .as_ref()
                .is_some_and(|(erased, predicate)| erased == table && predicate.matches(id))
    }

    /// Whether a stream-phase put read at `position` was read before the erase ran.
    /// Fail-closed: an incomparable upstream or covered lane counts as preceding the erase (D2).
    fn precedes(&self, position: &Position) -> bool {
        self.cursor
            .as_ref()
            .is_some_and(|cursor| cursor.covers_or_incomparable(position))
    }
}

pub(super) struct SourceIngest<'a> {
    database: &'a mut MultiDatabase,
}

impl MultiDatabase {
    pub(super) fn source_ingest(&mut self) -> SourceIngest<'_> {
        SourceIngest { database: self }
    }
}

impl SourceIngest<'_> {
    /// Binds or rebinds the database's external source through `Request::Source(SourceStep::Bind)`.
    pub(super) async fn bind_source(&mut self, retry_key: &[u8], request: BindSourceRequest) -> Result<Receipt> {
        self.database.refresh().await?;
        let BindSourceRequest {
            owner,
            kind,
            settings,
            credential,
            decode_env,
            mapper,
            refusal_policy,
            cursor,
            frontier,
            upstream,
            from_start,
        } = request;
        self.database
            .writes()
            .apply_source(&SourceStep::Bind {
                retry_key: retry_key.to_vec(),
                owner,
                kind,
                settings,
                credential,
                decode_env,
                mapper,
                refusal_policy,
                cursor,
                frontier,
                upstream,
                from_start,
            })
            .await
    }

    /// Stops the database's external source; the key identifies the lifecycle request.
    pub(super) async fn unbind_source(&mut self, retry_key: &[u8]) -> Result<Receipt> {
        self.database.refresh().await?;
        self.database
            .writes()
            .apply_source(&SourceStep::Unbind {
                retry_key: retry_key.to_vec(),
            })
            .await
    }

    /// Restarts the binding from upstream's start (M9: unfixed frontier, fresh lease generation).
    pub(super) async fn restart_source(&mut self, bound_at: u64) -> Result<SourceStart> {
        self.database.refresh().await?;
        let receipt = self
            .database
            .writes()
            .apply_source(&SourceStep::Restart { bound_at })
            .await?;
        if let Outcome::Refused { error } = receipt.outcome {
            return Err(error);
        }
        Ok(SourceStart {
            bound_at: receipt.basis.position(),
            cursor: None,
        })
    }

    /// Folds durable `OwnedBindingState::Halted(reason)` for `bound_at` via `Request::Source`.
    /// A stale `bound_at` is refused and folds nothing (X12).
    pub(super) async fn halt_source(&mut self, bound_at: u64, reason: HaltedReason) -> Result<()> {
        self.database.refresh().await?;
        let receipt = self
            .database
            .writes()
            .apply_source(&SourceStep::Halt { bound_at, reason })
            .await?;
        if let Outcome::Refused { error } = receipt.outcome {
            return Err(error);
        }
        Ok(())
    }

    /// Folds `LeaseReleased { generation }` via `Request::Source` when a writer serves (X7-k).
    pub(super) async fn lease_released(&mut self, generation: u64) -> Result<()> {
        self.database.refresh().await?;
        let receipt = self
            .database
            .writes()
            .apply_source(&SourceStep::LeaseReleased { generation })
            .await?;
        if let Outcome::Refused { error } = receipt.outcome {
            return Err(error);
        }
        Ok(())
    }

    /// Ingests `batch`: trims to admitted positions, refuses row-bearing batches while the frontier
    /// is unfixed (M5), filters erases fail-closed (D2), folds rows + payload-free quarantine rows
    /// (M16) + optional `FrontierFixed` + cursor advance in one record via `Request::Source`.
    pub(super) async fn ingest(&mut self, batch: IngestBatch) -> Result<Ingested> {
        self.database.refresh().await?;
        if let Some(receipt) = self
            .database
            .write_view()
            .retry_source(&SourceRetry::ingest(&batch)?)
            .await?
        {
            if let Outcome::Refused { error } = receipt.outcome {
                return Err(error);
            }
            let head = self.database.head();
            let cursor = match head.meta.running_source() {
                Some(running) if running.bound_at == batch.bound_at => head
                    .meta
                    .source_cursor()
                    .map_or_else(|| Ok(batch.end.clone()), |cursor| cursor.advanced_by(&batch.end))?,
                _ => batch.end,
            };
            return Ok(Ingested::already_ingested(cursor));
        }
        if !matches!(self.database.role(), Role::Writer(_)) {
            return Err(no_writer());
        }
        let meta = self.database.head().meta;
        let binding = meta.running_source().ok_or_else(source_not_running)?;
        if binding.bound_at != batch.bound_at {
            return Err(source_rebound());
        }
        let IngestBatch {
            rows,
            quarantine,
            end,
            frontier_fixed,
            ..
        } = &batch;

        let active_frontier = match (&binding.frontier, frontier_fixed) {
            (Some(f), None) => Some(f),
            (None, Some(ff)) => Some(&ff.frontier),
            (Some(_), Some(_)) => {
                return Err(rtdb_tx::ingest::source_refusal(
                    rtdb_value::error::AnomalyCategory::Incorrect,
                    "rtdb/source-frontier",
                    "Frontier is already fixed for this binding",
                    rtdb_source_state::ApplyStatus::NotApplied,
                ));
            }
            (None, None) => None,
        };
        if active_frontier.is_none() && (!rows.is_empty() || !quarantine.is_empty()) {
            return Err(frontier_unfixed());
        }

        let current = meta.source_cursor().cloned();
        let advanced = match &current {
            Some(cursor) => cursor.advanced_by(end)?,
            None => end.clone(),
        };
        if current.as_ref() == Some(&advanced) && frontier_fixed.is_none() {
            return Ok(Ingested::already_ingested(advanced));
        }

        let mut admitted = Vec::with_capacity(rows.len());
        for row in rows {
            let is_admitted = match &current {
                Some(cursor) => match cursor.admits(&row.position) {
                    CursorComparison::Admitted => true,
                    CursorComparison::Covered => false,
                    CursorComparison::Incomparable => {
                        return Err(rtdb_tx::ingest::source_refusal(
                            rtdb_value::error::AnomalyCategory::Incorrect,
                            "rtdb/source-upstream-mismatch",
                            "Ingest row upstream does not match cursor upstream",
                            rtdb_source_state::ApplyStatus::NotApplied,
                        ));
                    }
                },
                None => true,
            };
            if is_admitted {
                let replayed = meta
                    .source_replay_below(&row.position.upstream)
                    .is_some_and(|below| below.covers_or_incomparable(&row.position));
                let phase = match active_frontier {
                    Some(frontier) => frontier.phase(&row.position)?,
                    None => SourcePhase::Snapshot,
                };
                admitted.push((phase, row, replayed));
            }
        }

        let head = self.database.head();
        let erased = self.database.ledger_reads.current();
        let filtered = admitted.iter().any(|(phase, row, replayed)| match &row.write {
            SourceWrite::Put { table, id, doc, .. } => {
                *phase == SourcePhase::Snapshot
                    || *replayed
                    || head
                        .snapshot
                        .row_iid(table, id, Some(doc))
                        .map_or(true, |iid| erased.table(table).and_then(|iids| iids.t_e(iid)).is_some())
            }
            SourceWrite::Delete { .. } => false,
        });
        let erases = if filtered {
            self.lineage_erases().await?
        } else {
            Vec::new()
        };
        let mut reinstated: BTreeMap<(TableRef, Iid), BTreeSet<EraseRef>> = BTreeMap::new();
        let mut writes = Vec::with_capacity(admitted.len() + quarantine.len());
        for (phase, IngestRow { position, write }, replayed) in admitted {
            if let SourceWrite::Put { table, id, doc, .. } = write {
                let iid = head.snapshot.row_iid(table, id, Some(doc))?;
                let removed_by: Vec<&LineageErase> = erases
                    .iter()
                    .filter(|erase| erase.removed(table, id, iid))
                    .collect();
                let key = (table.clone(), iid);
                let skip = match phase {
                    SourcePhase::Snapshot => removed_by.iter().any(|erase| {
                        !meta
                            .source_reinstated(table, iid)
                            .is_some_and(|held| held.contains(&erase.at))
                            && !reinstated
                                .get(&key)
                                .is_some_and(|held| held.contains(&erase.at))
                    }),
                    SourcePhase::Stream => {
                        replayed && removed_by.iter().any(|erase| erase.precedes(position))
                    }
                };
                if skip {
                    continue;
                }
                if phase == SourcePhase::Stream {
                    let held = meta.source_reinstated(table, iid);
                    let fresh: BTreeSet<EraseRef> = removed_by
                        .iter()
                        .map(|erase| erase.at)
                        .filter(|at| !held.is_some_and(|held| held.contains(at)))
                        .collect();
                    if !fresh.is_empty() {
                        reinstated.entry(key).or_default().extend(fresh);
                    }
                }
            }
            writes.push(write.clone());
        }
        // M16: payload-free quarantine rows write atomically in the same record as the cursor advance.
        let now = head.cut().system_time;
        for row in quarantine {
            writes.push(quarantine_write(row, now));
        }
        let reinstated = reinstated
            .into_iter()
            .map(|((table, iid), erases)| Reinstated {
                table,
                iid,
                erases: erases.into_iter().collect(),
            })
            .collect();
        let receipt = self
            .database
            .writes()
            .apply_source(&SourceStep::ingest(&batch, writes, reinstated)?)
            .await?;
        if let Outcome::Refused { error } = &receipt.outcome {
            return Err(error.clone());
        }
        Ok(Ingested::committed(receipt, advanced))
    }

    /// Every erase of the lineage chain's ledgers, read from the ledgers themselves rather than
    /// the cached erasures, so that an erase acknowledged before this ingest filters it.
    async fn lineage_erases(&self) -> Result<Vec<LineageErase>> {
        let ancestors = self
            .database
            .head()
            .meta
            .ancestors()
            .iter()
            .map(|ancestor| Uuid::from_bytes(ancestor.database_id))
            .collect();
        let chain = self
            .database
            .options
            .domain_storage
            .chain_of(self.database.options.database, ancestors)
            .await?;
        let resolver = self.database.erasure().predicate_resolver();
        let (store, domain) = (
            self.database.store.as_ref(),
            self.database.options.domain.as_str(),
        );
        let mut erases = Vec::new();
        for issuer in chain {
            for position in erase_ledger::listed(store, domain, issuer).await? {
                let (entry, subjects) = erase_ledger::subjects(store, domain, issuer, position).await?;
                let predicate = match (entry.predicate, &resolver) {
                    (Some(request), Some(resolver)) => {
                        match erase_ledger::sealed_predicate(store, domain, issuer, request).await? {
                            Some(sealed) => match resolver.open(issuer, request, &sealed).await? {
                                Some(predicate) => {
                                    Some((erase_ledger::predicate_table(&entry)?.clone(), predicate))
                                }
                                None => None,
                            },
                            None => None,
                        }
                    }
                    _ => None,
                };
                let at = EraseRef {
                    issuer: issuer.into_bytes(),
                    position,
                };
                erases.push(LineageErase {
                    at,
                    cursor: entry.source_cursor.clone(),
                    removed: subjects.tables,
                    predicate,
                });
            }
        }
        Ok(erases)
    }
}

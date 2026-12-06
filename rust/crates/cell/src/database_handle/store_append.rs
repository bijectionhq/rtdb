use rtdb_tx::transact::{Receipt, STORE_BOUND, STORE_CLAIM, STORE_CLOSED_BY_OWN_ERASURE, STORE_OUTSIDE_EARLY, STORE_OUTSIDE_LATE};
use rtdb_tx::transaction_api::settlement::Outcome;
use {rtdb_value::error::Result, rtdb_store::append::{AppendDecision, AppendError, AppendOutcome, AppendReceipt, AppendRefusal}};

use super::transaction::OrderedReceipt;

pub fn append_decision(result: Result<OrderedReceipt>) -> AppendDecision {
    result.map(|receipt| append_receipt(receipt.into_kernel_receipt())).map_err(|error| {
        if error.code == STORE_OUTSIDE_EARLY {
            AppendError::OutsideEarly
        } else if error.code == STORE_OUTSIDE_LATE {
            AppendError::OutsideLate
        } else {
            AppendError::Other(error)
        }
    })
}

pub(super) fn append_receipt(receipt: Receipt) -> AppendReceipt {
    let outcome = match receipt.outcome {
        Outcome::Then => AppendOutcome::Then,
        Outcome::Otherwise { failed } => AppendOutcome::Otherwise { failed },
        Outcome::StoreDenied => AppendOutcome::Denied,
        Outcome::StoreWriterClosed { .. } => AppendOutcome::WriterClosed,
        Outcome::Refused { error } => {
            let kind = match error.code.as_str() {
                STORE_CLOSED_BY_OWN_ERASURE => AppendRefusal::OwnErasure,
                STORE_BOUND => AppendRefusal::Bound,
                STORE_CLAIM => AppendRefusal::Claim,
                _ => AppendRefusal::Other,
            };
            AppendOutcome::Refused { error, kind }
        }
    };
    AppendReceipt { key: receipt.key, basis: receipt.basis, reading: receipt.store_reading, outcome }
}

use std::sync::Arc;

use rtdb_fold_persisted::store::{check_bounds, check_derives, check_placeholders, closure_fence::{EPOCH_INDEX_BACKFILL, PRESENCE_FOLD_REQUEST}};
use rtdb_tx::transact::{ClosureRoute, FactClosePolicy, Guard, LogicalFactId, Op, ReadmissionEpochPart, ReadmissionEpochSeed, ReadmissionEpochSeeds, StoreAddressClose, StoreAppend, StoreClose, StoreFactClose, Transact, Window};
use {
    rtdb_budget::memory::MemoryReservation,
    rtdb_store::append::{AdmittedAppend, AppendClose, AppendRoute, AppendWriter, EpochSeeds, StoreAppendPort, StoreBound, StoreWrite},
};

pub struct PlacedStoreAppend;

impl StoreAppendPort for PlacedStoreAppend {
    type Close = StoreClose;
    type Seeds = ReadmissionEpochSeeds;
    type Transaction = Transact;

    fn check_writes(writes: &[StoreWrite], bounds: &[StoreBound], derives: &[Vec<u8>]) -> Result<()> {
        check_placeholders(writes)?;
        check_bounds(bounds)?;
        check_derives(derives, writes).map(drop)
    }

    fn has_native_index_maintenance(writes: &[StoreWrite]) -> bool {
        writes.iter().any(|write| write.key.starts_with(PRESENCE_FOLD_REQUEST) || write.key.starts_with(EPOCH_INDEX_BACKFILL))
    }

    fn admit_close(close: AppendClose) -> Result<Self::Close> {
        fn route(route: AppendRoute) -> ClosureRoute {
            ClosureRoute { partition: route.partition, world: route.world, relation: route.relation }
        }

        Ok(match close {
            AppendClose::Address { family_token, source, routes, excluded_epochs, hold_window_micros } =>
                StoreClose::Address(StoreAddressClose {
                    family_token, source: route(source), routes: routes.into_iter().map(route).collect(),
                    excluded_epochs, hold_window_micros,
                }),
            AppendClose::Fact { logical_fact_id, source, routes, policy } => StoreClose::Fact(StoreFactClose {
                logical_fact_id: LogicalFactId::try_from(logical_fact_id)?,
                source: route(source),
                routes: routes.into_iter().map(route).collect(),
                policy: FactClosePolicy::decode(&policy)?,
            }),
        })
    }

    fn check_closes(closes: &[Self::Close]) -> Result<()> {
        StoreClose::check_batch(closes)
    }

    fn is_fact_close(close: &Self::Close) -> bool {
        matches!(close, StoreClose::Fact(_))
    }

    fn admit_epoch_seeds(seeds: EpochSeeds) -> Result<Self::Seeds> {
        let seeds = ReadmissionEpochSeeds {
            database_id: seeds.database_id,
            request_sha256: seeds.request_sha256,
            archive_manifest_sha256: seeds.archive_manifest_sha256,
            parts: seeds.parts.into_iter().map(|part| ReadmissionEpochPart {
                partition: part.partition,
                manifest_sha256: part.manifest_sha256,
                source_cut: part.source_cut,
                epochs: part.epochs.into_iter().map(|seed| ReadmissionEpochSeed {
                    relation: seed.relation, family_token: seed.family_token, original_store: seed.original_store,
                    next_epoch: seed.next_epoch,
                }).collect(),
            }).collect(),
        };
        seeds.check()?;
        Ok(seeds)
    }

    fn transaction(append: AdmittedAppend<Self::Close, Self::Seeds>, memory: Arc<MemoryReservation>) -> Transact {
        let AdmittedAppend { key, since, required_basis, writer, reads, writes, bounds, derives, window, alternative, closes, epoch_seeds } = append;
        let database_id = since.database_id();
        let mut guards = reads.into_iter().map(|range| Guard::Unwritten { range, since }).collect::<Vec<_>>();
        if let Some(basis) = required_basis {
            guards.push(Guard::RetainedStoreBasis { basis });
        }
        if let Some(writer) = writer {
            guards.push(match writer {
                AppendWriter::Fence(fence) => Guard::StoreWriter { database_id, fence },
                AppendWriter::Claim(claim) => Guard::StoreWriterGeneration {
                    database_id, fence: claim.fence, generation: claim.generation, claim: claim.claim,
                },
            });
        }
        let append = StoreAppend { writes, bounds, derives, window: Window { not_before: window.not_before, before: window.before }, alternative };
        let op = if let Some(seeds) = epoch_seeds {
            Op::StoreReadmissionEpochs { append, seeds }
        } else if closes.is_empty() {
            Op::Store(append)
        } else if closes.iter().any(Self::is_fact_close) {
            Op::StoreCloses { append, closes }
        } else {
            let closes = closes.into_iter().map(|close| match close {
                StoreClose::Address(close) => close,
                StoreClose::Fact(_) => unreachable!("The fact-close batch was selected above"),
            }).collect();
            Op::StoreAddressCloses { append, closes }
        };
        Transact {
            key,
            require: Vec::new(),
            window: Window::default(),
            guards,
            ops: vec![op],
            otherwise: Vec::new(),
            requires: Vec::new(),
            custody_request_digest: None,
            request_memory: Some(memory), anchor: Default::default(),
        }
    }
}

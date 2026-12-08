use std::{collections::BTreeSet, sync::Arc};

use async_trait::async_trait;
use rtdb_fold_persisted::cow_tree::ResidencyPageReader;
use rtdb_plan::{BinaryOp, Expr};
use rtdb_query::{IndexAccess, IndexAsk, IndexSupport, Narrowing, ScanRequest};
use rtdb_query_scan::CandidateIids;
use rtdb_value::{
    error::{Anomaly, AnomalyCategory, Result},
    time::EventOp,
};

use crate::{
    key::{Atom, KeyCodec},
    plugin::{ORDERED_FORMAT, ORDERED_KIND},
    section::{DECODED_PAGE_KIND, OrderedReceipt, extract_event_atoms, scan_ordered_section},
};

const MAX_CANDIDATES: usize = 100_000;

/// Stateless ordered-index accelerator over per-owner Format 16 packed `CowTree` sections
/// read through the node's unified `BufferPool` (`Residency`).
#[derive(Clone, Copy, Debug, Default)]
pub struct OrderedIndexAccelerator;

impl OrderedIndexAccelerator {
    pub fn new() -> Self {
        Self
    }
}

#[async_trait]
impl IndexAccess for OrderedIndexAccelerator {
    fn serves(&self, ask: &IndexAsk<'_>) -> IndexSupport {
        match ask {
            IndexAsk::Ordered => IndexSupport::Snapshot,
            _ => IndexSupport::Unsupported,
        }
    }

    async fn narrow<'a>(
        &'a self,
        request: ScanRequest<'a>,
        ask: &IndexAsk<'_>,
    ) -> Result<Option<Narrowing<'a>>> {
        match ask {
            IndexAsk::Ordered => self.collect_candidates(&request).await,
            _ => Ok(None),
        }
    }
}

#[derive(Clone, Copy)]
enum PredOp {
    Eq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}

fn find_lead_predicate<'a>(
    expr: &'a Expr,
    lead_col: &str,
    columns: &[rtdb_plan::Field],
) -> Option<(PredOp, &'a Expr)> {
    let col_name = |id: rtdb_plan::ColumnId| {
        columns.iter().find(|field| field.id == id).map(|field| field.name.as_str())
    };
    match expr {
        Expr::Binary {
            op: BinaryOp::And,
            left,
            right,
        } => find_lead_predicate(left, lead_col, columns)
            .or_else(|| find_lead_predicate(right, lead_col, columns)),
        Expr::Binary { op, left, right } => match (left.as_ref(), right.as_ref()) {
            (Expr::Column { id, .. }, rhs) if col_name(*id) == Some(lead_col) => {
                let mapped = match op {
                    BinaryOp::Eq => PredOp::Eq,
                    BinaryOp::Lt => PredOp::Lt,
                    BinaryOp::LtEq => PredOp::LtEq,
                    BinaryOp::Gt => PredOp::Gt,
                    BinaryOp::GtEq => PredOp::GtEq,
                    _ => return None,
                };
                Some((mapped, rhs))
            }
            (lhs, Expr::Column { id, .. }) if col_name(*id) == Some(lead_col) => {
                let mapped = match op {
                    BinaryOp::Eq => PredOp::Eq,
                    BinaryOp::Lt => PredOp::Gt,
                    BinaryOp::LtEq => PredOp::GtEq,
                    BinaryOp::Gt => PredOp::Lt,
                    BinaryOp::GtEq => PredOp::LtEq,
                    _ => return None,
                };
                Some((mapped, lhs))
            }
            _ => None,
        },
        _ => None,
    }
}

impl OrderedIndexAccelerator {
    async fn collect_candidates<'a>(
        &self,
        request: &ScanRequest<'_>,
    ) -> Result<Option<Narrowing<'a>>> {
        let table = &request.scan.table.name.table;
        if request.iid_scope().is_some()
            || request.scan.predicates.is_empty()
            || request.snapshot.trie_catalog().fork_capped()
        {
            return Ok(None);
        }
        let Some(entry) = request.snapshot.table_catalog().entry(table) else {
            return Ok(None);
        };

        for declaration in request.snapshot.index_declarations() {
            if declaration.kind != ORDERED_KIND || &declaration.table != table {
                continue;
            }
            let Some(lead) = declaration.columns.first() else {
                continue;
            };
            let Some((op, rhs_expr)) = request
                .scan
                .predicates
                .iter()
                .find_map(|pred| find_lead_predicate(pred, lead, &request.scan.columns))
            else {
                continue;
            };
            let Some(val) = request.constants.constant_value(rhs_expr).await? else {
                continue;
            };
            let Some(bound) = Atom::of(&val).filter(|a| a.borrowed().is_bound()) else {
                continue;
            };

            let expected_digest =
                KeyCodec::spec_digest(&declaration.table, &declaration.columns, &declaration.spec);
            let tries = request.snapshot.trie_catalog().current_tries(table);
            let mut owners = Vec::with_capacity(tries.len());
            let mut covered = true;
            for trie in tries {
                let resolved_view = trie.owner_view();
                let Some(record) = trie.artefacts.iter().find(|record| {
                    record.kind() == ORDERED_KIND.as_str()
                        && record.typed_format_generation() == Some(ORDERED_FORMAT)
                        && record.definition_version() == declaration.generation as i64
                        && record.owner_view() == resolved_view
                }) else {
                    covered = false;
                    break;
                };
                let Ok(receipt) = OrderedReceipt::decode(record.stats()) else {
                    covered = false;
                    break;
                };
                if receipt.spec_digest != expected_digest {
                    covered = false;
                    break;
                }
                let object = trie.artefact_key(&entry.slug, record)?;
                owners.push((object, receipt));
            }
            if !covered {
                continue;
            }

            let encoded = KeyCodec::prefix_bound(&[bound.borrowed()]);
            let succ = KeyCodec::prefix_successor(&encoded);
            let min_key = Vec::new();
            let max_key = vec![u8::MAX; encoded.len().max(1) + 1];
            let range = match op {
                PredOp::Eq => encoded..succ,
                PredOp::Lt => min_key..encoded,
                PredOp::LtEq => min_key..succ,
                PredOp::Gt => succ..max_key,
                PredOp::GtEq => encoded..max_key,
            };

            let mut candidates = BTreeSet::new();
            let mut failed = false;
            for (object, receipt) in owners {
                if request.cancellation.is_cancelled() {
                    return Err(Anomaly::new(
                        AnomalyCategory::Interrupted,
                        "rtdb.ordered-index/cancelled",
                        "Ordered index scan cancelled",
                    ));
                }
                let Some(root) = &receipt.root else {
                    continue;
                };
                let pages = ResidencyPageReader::new(Arc::clone(request.storage), object, DECODED_PAGE_KIND);
                match scan_ordered_section(
                    &pages,
                    root,
                    declaration.columns.len(),
                    range.clone(),
                    false,
                    request.memory,
                )
                .await
                {
                    Ok(entries) => {
                        for item in entries {
                            if !item.meets_bounds(request.bounds) {
                                continue;
                            }
                            candidates.insert(item.iid);
                            if candidates.len() > MAX_CANDIDATES {
                                failed = true;
                                break;
                            }
                        }
                    }
                    Err(error)
                        if matches!(
                            error.kind,
                            rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::MissingObject) | rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::CorruptObject)
                        ) =>
                    {
                        failed = true;
                    }
                    Err(error) => return Err(error),
                }
                if failed {
                    break;
                }
            }
            if failed {
                continue;
            }

            for segment in request.snapshot.iter_segments(table) {
                for (batch, start) in segment.batches_from(0) {
                    for offset in start..batch.len() {
                        let event = batch.view().borrow_event(offset)?;
                        let header = event.header();
                        if header.op != EventOp::Put
                            || header.valid_time.lower().0 >= request.bounds.valid_time.upper().0
                            || header.valid_time.upper().0 <= request.bounds.valid_time.lower().0
                            || header.system_from.0 >= request.bounds.system_time.upper().0
                        {
                            continue;
                        }
                        let atoms = extract_event_atoms(&event, &declaration.columns)?;
                        let Some(first) = atoms.first() else {
                            continue;
                        };
                        let ok = match op {
                            PredOp::Eq => first == &bound,
                            PredOp::Lt => first < &bound,
                            PredOp::LtEq => first <= &bound,
                            PredOp::Gt => first > &bound,
                            PredOp::GtEq => first >= &bound,
                        };
                        if ok {
                            candidates.insert(header.iid);
                            if candidates.len() > MAX_CANDIDATES {
                                failed = true;
                                break;
                            }
                        }
                    }
                    if failed {
                        break;
                    }
                }
                if failed {
                    break;
                }
            }
            if failed {
                continue;
            }
            return Ok(Some(Narrowing::Candidates(CandidateIids::from_set(
                candidates,
                request.memory,
            )?)));
        }

        Ok(None)
    }
}

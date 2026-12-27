use rtdb_adapter_api::{v1::tables as wire, typed};
use rtdb_typed_model::{
    model::Defined,
    submit::{BoundContributors, BoundCrossing, Capacity, CapacityDisclosure, Mutation, Refusal, Submit},
};
use rtdb_value::{
    coord::{DatabaseId, LogCut, LogId, Version},
    timestamp::Timestamp,
};
use tonic::Status;

use super::{Adapter, Reason, rules, status_reason};
use crate::{Batch, Decision, Receipt, Result};

/// The part of an encoded batch seal that signing it again keeps: everything before its commit and signature.
const SEAL_ORIGINAL_BYTES: usize = 112;

pub(super) enum SubmitTerminal {
    RefusalStatus(Status),
    Reply(wire::SubmitReply, Option<u64>),
}

impl Adapter {
    pub(super) async fn submit_terminal(
        &mut self,
        body: wire::SubmitRequest,
    ) -> Result<SubmitTerminal> {
        let request = self.request(body);
        let receipt = match self.data.transact(request).await {
            Ok(reply) => reply.into_inner(),
            Err(status) => return Ok(SubmitTerminal::RefusalStatus(status)),
        };
        let decided = receipt.publication.map(|progress| -> Result<u64> {
            typed::speculative_generation(progress.generation.as_ref().ok_or("publication lacks its generation")?)?;
            if progress.position == 0 { return Err("invalid publication position".into()); }
            Ok(progress.position)
        }).transpose()?;
        let reply = receipt.terminal.ok_or("missing terminal decision")?;
        if reply.database_id.as_ref() != self.target.id { return Err("receipt for another database".into()); }
        Ok(SubmitTerminal::Reply(reply, decided))
    }

    pub(super) async fn submit_batch(&mut self, batch: &Batch) -> Result<Decision> {
        use wire::submit_reply::Outcome;

        let mut retry = self.scope.as_bytes().to_vec();
        retry.push(batch.retry);
        let retry = rtdb_domain::retry_identity::RetryIdentity::perpetual(retry)?;
        let database = DatabaseId(self.target.id);
        let submit = Submit {
            fence_lineage: batch.fence_lineage(),
            blinding: None,
            database_id: LogId::of(database).bytes(),
            retry_key: retry,
            guards: batch.guards.clone(),
            ops: batch.ops.clone(),
            within: batch.within,
        };
        let body = typed::submit_to_wire(&submit, database, &self.target.name, self.target.writer_epoch, None)?;
        let (reply, decided) = match self.submit_terminal(body).await? {
            SubmitTerminal::Reply(reply, decided) => (reply, decided),
            SubmitTerminal::RefusalStatus(status) => {
                return refused(status_reason(&status)?);
            }
        };
        match reply.outcome.ok_or("missing adapter submit outcome")? {
            Outcome::Applied(applied) => self.applied_receipt(applied, decided, batch),
            Outcome::AnswerErased(answer) => Ok(Decision::Refused(Refusal::RetryUnverifiable {
                position: Version(answer.cut.and_then(|cut| cut.position).ok_or("an erased answer lacks its position")?),
            })),
            Outcome::ErasedLate(_) => Err("the erase was not acknowledged by its in-flight deadline".into()),
            Outcome::Validated(_) => Ok(Decision::Validated),
            Outcome::Refusal(refusal) => refused(refusal.reason().ok_or("submit refusal lacks its reason")?),
        }
    }

    fn applied_receipt(&mut self, applied: wire::Applied, decided: Option<u64>, batch: &Batch) -> Result<Decision> {
        let cut = applied.cut.ok_or("applied receipt lacks its cut")?;
        let seal = applied.sealed.ok_or("applied receipt lacks its exact seal")?;
        if !rules::receipt(applied.frame.is_some(), cut.database_id.as_ref() == self.target.id, decided, cut.position) {
            return Err("invalid applied receipt".into());
        }
        let position = cut.told().map_err(|refused| refused.to_string())?.position;
        let time = cut.time_micros.map(Timestamp);
        // The writer signs one batch again as its commit advances. The span, chain and root never change.
        let [id, genesis, seal_bytes] = seal.batch_fields().ok_or("malformed commit proof")?;
        let sealed_batch = seal_bytes.get(..SEAL_ORIGINAL_BYTES).ok_or("truncated batch")?;
        let original = wire::SealEvidence {
            proof: Some(wire::CommitProof::batch(id, genesis, sealed_batch)), kind: seal.kind,
        };
        if let Some(previous) =
            self.receipts.insert(position, (cut.clone(), original.clone()))
        {
            assert_eq!(previous, (cut, original), "an exact receipt changed on replay");
        }
        self.record_definitions(&batch.ops);
        Ok(Decision::Applied(Receipt {
            position,
            digest: applied.batch_digest.as_ref().try_into()?,
            time,
            adds: applied.adds.into_iter().map(|add| add.effective_delta).collect(),
        }))
    }

    fn record_definitions(&mut self, ops: &[Mutation]) {
        for op in ops {
            match op {
                Mutation::Define(def) | Mutation::DefineGoverned { def, .. } | Mutation::DefineWithCoverage { def, .. } => {
                    self.definitions.insert(def.table.clone(), Defined::fresh(def.clone()));
                }
                Mutation::DropTable { table, .. } => {
                    self.definitions.remove(table);
                }
                _ => {}
            }
        }
    }
}

/// The refusal that `reason` tells, at its site.
fn refused(reason: Reason) -> Result<Decision> {
    Ok(Decision::Refused(cause(reason)?))
}

fn cause(reason: Reason) -> Result<Refusal> {
    match reason {
        Reason::CapacityExceeded(payload) => capacity(payload),
        Reason::Unsupported(other) => Err(format!("unexpected submit refusal {other:?}").into()),
        Reason::LogRegressed(reason) => {
            let head = reason.head.ok_or("regression lacks head")?;
            Ok(Refusal::HistoryRegressed {
                head: rtdb_typed_model::submit::Head {
                    cut: LogCut {
                        log: LogId::of(
                            DatabaseId::from_slice(&head.database_id)
                                .ok_or("invalid head database")?,
                        ),
                        through: Version(head.position.ok_or("regression lacks its position")?),
                    },
                    time: head.time_micros.map(Timestamp),
                },
            })
        }
        other => typed::submit_refusal_from_wire(&other)?
            .ok_or_else(|| format!("unexpected submit refusal {other:?}").into()),
    }
}

fn capacity(reason: wire::refusal::CapacityExceeded) -> Result<Refusal> {
    if !rules::capacity_payload(reason.full.is_some(), reason == wire::refusal::CapacityExceeded::default()) {
        return Err("invalid capacity disclosure".into());
    }
    let disclosure = match reason.full {
        Some(full) => Some(CapacityDisclosure {
            table: typed::table(reason.table.as_ref())?,
            index: reason.index,
            scope: reason.scope.iter().map(|value| typed::value(Some(value))).collect::<std::result::Result<_, _>>()?,
            full,
            exact_bound: reason.exact_bound.ok_or("a disclosure does not say whether its bound is exact")?,
            contributors: BoundContributors {
                mutations: reason.contributing_mutation_indices.into_iter().collect(),
            },
            first_crossing: reason.first_crossing.map(|crossing| {
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>(BoundCrossing {
                    mutation_index: crossing.mutation_index.ok_or("a crossing lacks its mutation")?,
                    headroom: crossing.headroom.ok_or("a crossing lacks its headroom")?,
                })
            }).transpose()?,
        }),
        None => None,
    };
    Ok(Refusal::CapacityExceeded(Box::new(Capacity { disclosure })))
}

#[cfg(test)]
mod tests {
    use crate::{RefusalKind, refusal_catalogue};

    use super::*;

    #[test]
    fn missing_full_bit_cannot_hide_a_partial_disclosure() {
        let partial = wire::refusal::CapacityExceeded { exact_bound: Some(false), ..Default::default() };
        assert!(cause(Reason::CapacityExceeded(partial)).is_err());
        assert_eq!(capacity(Default::default()).unwrap(),
            Refusal::CapacityExceeded(Box::new(Capacity { disclosure: None })));
    }

    #[test]
    fn server_carries_the_refusal_catalogue_and_its_structured_payloads() {
        let database = DatabaseId([1; 16]);
        for (kind, refusal) in refusal_catalogue() {
            let reason = typed::submit_refusal_to_wire(database, &refusal);
            match kind {
                RefusalKind::StoredContradiction => assert!(matches!(reason, Reason::UnrecordableDecision(_))),
                RefusalKind::InvalidKey | RefusalKind::EvidenceUnavailable
                | RefusalKind::FenceFenced | RefusalKind::FencesUnconfirmed | RefusalKind::FencesUnenrolled => {
                    assert!(matches!(reason, Reason::IncompleteHistory(_)))
                }
                _ => {
                    assert_eq!(refused(reason).unwrap(), Decision::Refused(refusal), "{kind:?}");
                }
            }
        }
    }
}

use futures::stream;
use rtdb_adapter_api::{data::v1 as wire, typed};
use rtdb_typed::{
    model::Defined,
    submit::{BoundContributors, BoundCrossing, Capacity, CapacityDisclosure, DeadlineMinimumArm, Key, Mutation, Refusal, RowDeadlineAddress, RowDeadlineEdited, Submit, SubmitSite, WindowSide},
};
use rtdb_value::{
    coord::{DatabaseId, LogCut, LogId, Version},
    timestamp::Timestamp,
};
use tonic::Status;

use super::{Adapter, Reason, status_reason};
use crate::{Batch, Decision, Receipt, Result};

/// The part of an encoded batch seal that signing it again keeps: everything before its commit and signature.
const SEAL_ORIGINAL_BYTES: usize = 112;

fn deadline_edited(edit: wire::RowDeadlineEdited) -> Result<RowDeadlineEdited> {
    use rtdb_history::row_deadline::Armed;
    use wire::row_deadline_edited::{MinimumArm, Outcome};

    let address = edit.address.ok_or("deadline edit lacks its address")?;
    let address = RowDeadlineAddress {
        key: Key { table: typed::table(address.table.as_ref())?.table_ref(), bytes: address.row_key },
        role: address.purpose,
    };
    let armed = match edit.outcome.ok_or("deadline edit lacks its outcome")? {
        Outcome::Armed(armed) if armed.event_id == armed.edit_generation => Some(Armed {
            at_micros: armed.at_micros,
            event_id: uuid::Uuid::from_slice(&armed.event_id)?,
        }),
        Outcome::Armed(_) => return Err("deadline edit generation disagrees with its event".into()),
        Outcome::Cancelled(_) => None,
    };
    let minimum_arm = match edit.minimum_arm.map(MinimumArm::try_from).transpose()? {
        Some(MinimumArm::Absolute) if armed.is_some() => Some(DeadlineMinimumArm::Absolute),
        Some(MinimumArm::CommitRelative) if armed.is_some() => Some(DeadlineMinimumArm::CommitRelative),
        Some(_) => return Err("deadline receipt carries an invalid minimum arm".into()),
        None => None,
    };
    Ok(RowDeadlineEdited { mutation_ordinal: edit.mutation_ordinal, address, armed, minimum_arm })
}

pub(super) enum SubmitTerminal {
    RefusalStatus(Status),
    Reply(wire::SubmitReply, Option<u64>),
}

impl Adapter {
    pub(super) async fn submit_terminal(
        &mut self,
        body: wire::SubmitRequest,
    ) -> Result<SubmitTerminal> {
        use wire::submit_reply::Outcome;

        let has_alternative = body.alternative.is_some();
        let request = self.request(stream::iter([body]));
        let mut replies = match self.data.submit(request).await {
            Ok(reply) => reply.into_inner(),
            Err(status) => return Ok(SubmitTerminal::RefusalStatus(status)),
        };
        let mut decided = None;
        let reply = loop {
            let reply = match replies.message().await {
                Ok(reply) => {
                    reply.ok_or("adapter submit stream ended before its terminal reply")?
                }
                Err(status) => return Ok(SubmitTerminal::RefusalStatus(status)),
            };
            if reply.database_id.as_ref() != self.target.id {
                return Err("submit replied for another database".into());
            }
            match &reply.outcome {
                Some(Outcome::Decided(progress)) => {
                    typed::speculative_generation(
                        progress
                            .generation
                            .as_ref()
                            .ok_or("Decided lacks its generation")?,
                    )?;
                    if progress.position == 0 || decided.replace(progress.position).is_some() {
                        return Err("invalid Decided progress".into());
                    }
                }
                Some(Outcome::Applied(applied)) if applied.took_alternative && !has_alternative => {
                    return Err(
                        "submit reported an alternative arm that the request did not supply".into(),
                    );
                }
                _ => break reply,
            }
        };
        if replies.message().await?.is_some() {
            return Err("extra submit reply after the terminal outcome".into());
        }
        Ok(SubmitTerminal::Reply(reply, decided))
    }

    pub(super) async fn submit_batch(&mut self, batch: &Batch) -> Result<Decision> {
        use wire::submit_reply::Outcome;

        let mut retry = self.scope.as_bytes().to_vec();
        retry.push(batch.retry);
        let retry = rtdb_value::retry_identity::RetryIdentity::perpetual(retry)?;
        let database = DatabaseId(self.target.id);
        let submit = Submit {
            fence_lineage: batch.fence_lineage(),
            blinding: None,
            database_id: LogId::of(database).bytes(),
            retry_key: retry,
            guards: batch.guards.clone(),
            ops: batch.ops.clone(),
            alternative: batch.alternative.clone(),
            within: batch.within,
        };
        let mut body = typed::submit_to_wire(&submit, database, &self.target.name, self.target.writer_epoch, None)?;
        if let Some(lease) = batch.generation_lease(database.0) {
            body.generation_lease = lease.encode().into();
        }
        let (reply, decided) = match self.submit_terminal(body).await? {
            SubmitTerminal::Reply(reply, decided) => (reply, decided),
            SubmitTerminal::RefusalStatus(status) => {
                return Ok(Decision::Refused(cause(status_reason(&status)?)?));
            }
        };
        Ok(
            match reply.outcome.ok_or("missing adapter submit outcome")? {
                Outcome::Applied(applied) if applied.batch_digest.is_empty()
                    && batch.guards.is_empty() && !batch.ops.is_empty()
                    && batch.ops.iter().all(|op| matches!(op, Mutation::Fence(_))) => {
                    if applied.cut.as_ref().is_none_or(|cut| cut.database_id.as_ref() != self.target.id)
                        || applied.sealed.is_some() || applied.frame.is_some()
                        || decided.is_some() {
                        return Err("invalid committed fence no-op receipt".into());
                    }
                    for fence in &applied.fences { typed::fences::state(fence)?; }
                    Decision::Validated
                }
                Outcome::Applied(applied) => {
                    let cut = applied.cut.ok_or("applied receipt lacks its cut")?;
                    let seal = applied
                        .sealed
                        .ok_or("applied receipt lacks its exact seal")?;
                    if applied.frame.is_none()
                        || decided.is_some_and(|position| Some(position) != cut.position)
                        || cut.database_id.as_ref() != self.target.id
                    {
                        return Err("invalid applied receipt".into());
                    }
                    for fence in &applied.fences { typed::fences::state(fence)?; }
                    let position = cut.told().map_err(|refused| refused.to_string())?.position;
                    let time = cut.time_micros.map(Timestamp);
                    // The writer signs one batch again as its commit advances. The span, chain and root never change.
                    let original = |seal: &wire::SealEvidence| wire::SealEvidence {
                        seal: seal.seal.slice(..seal.seal.len().min(SEAL_ORIGINAL_BYTES)), ..seal.clone()
                    };
                    if let Some(previous) =
                        self.receipts.insert(position, (cut.clone(), original(&seal)))
                    {
                        assert_eq!(previous, (cut, original(&seal)), "an exact receipt changed on replay");
                    }
                    let (branch, ops) = match applied.took_alternative {
                        true => (rtdb_typed::submit::Branch::Alternative, &batch.alternative.as_ref().ok_or("unexpected alternative arm")?.on_false),
                        false => (rtdb_typed::submit::Branch::Primary, &batch.ops),
                    };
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
                    Decision::Applied(Receipt {
                        position,
                        digest: applied.batch_digest.as_ref().try_into()?,
                        time,
                        deadlines: applied.row_deadlines.into_iter().map(deadline_edited).collect::<Result<_>>()?,
                        branch,
                        fit_denials: applied.fit_denials.iter().map(typed::bound_group).collect::<std::result::Result<_, _>>()?,
                        adds: applied
                            .adds
                            .into_iter()
                            .map(|add| add.effective_delta)
                            .collect(),
                    })
                }
                // The reference model names this answer by its cause: the key is decided there and its answer is gone.
                Outcome::AnswerErased(answer) => Decision::Refused(Refusal::RetryUnverifiable {
                    position: Version(answer.cut.and_then(|cut| cut.position).ok_or("an erased answer lacks its position")?),
                }),
                Outcome::ErasedLate(_) => return Err("the erase was not acknowledged by its in-flight deadline".into()),
                Outcome::Decided(_) => return Err("Decided is not a terminal reply".into()),
                Outcome::Validated(_) => Decision::Validated,
                Outcome::Refusal(refusal) => {
                    let reason = refusal.reason.ok_or("submit refusal lacks its reason")?;
                    let refusal = cause(reason)?;
                    Decision::Refused(
                        match reply
                            .refusal_site
                            .map(wire::SubmitSite::try_from)
                            .transpose()?
                        {
                            Some(wire::SubmitSite::Condition) => refusal.at(SubmitSite::Condition),
                            Some(wire::SubmitSite::Primary) => refusal.at(SubmitSite::Primary),
                            Some(wire::SubmitSite::Alternative) => {
                                refusal.at(SubmitSite::Alternative)
                            }
                            Some(wire::SubmitSite::Unspecified) => {
                                return Err("unspecified submit refusal site".into());
                            }
                            None => refusal,
                        },
                    )
                }
            },
        )
    }
}

fn cause(reason: Reason) -> Result<Refusal> {
    let ordinal = |value: Option<u32>| -> Result<usize> {
        Ok(value.ok_or("missing refusal ordinal")? as usize)
    };
    Ok(match reason {
        Reason::OutsideWindow(window) => Refusal::OutsideWindow(
            match wire::refusal::outside_window::Side::try_from(window.side)? {
                wire::refusal::outside_window::Side::Early => WindowSide::Early,
                wire::refusal::outside_window::Side::Late => WindowSide::Late,
                wire::refusal::outside_window::Side::Unspecified => {
                    return Err("missing history window side".into());
                }
            },
        ),
        Reason::NotAfterPredecessor(reason) => Refusal::NotAfterPredecessor {
            predecessor: Timestamp(
                reason
                    .predecessor_micros
                    .ok_or("missing predecessor time")?,
            ),
        },
        Reason::LeadsTooFar(_) => Refusal::LeadsTooFar,
        Reason::ClockExhausted(_) => Refusal::ClockExhausted,
        Reason::BasisRetired(reason) => Refusal::BasisRetired {
            guard: ordinal(reason.guard_index)?,
            floor: Version(reason.floor.ok_or("missing retired floor")?),
        },
        Reason::BasisAfterPredecessor(reason) => Refusal::BasisAfterPredecessor {
            guard: ordinal(reason.guard_index)?,
            predecessor: Version(reason.predecessor),
        },
        Reason::AssertFailed(reason) => Refusal::AssertFailed {
            guard: ordinal(reason.guard_index)?,
            competitor: reason.competitor_version,
        },
        Reason::CounterBound(reason) => Refusal::CounterBound {
            mutation: reason.mutation_index as usize,
        },
        Reason::CounterType(reason) => Refusal::CounterType {
            mutation: reason.mutation_index as usize,
        },
        Reason::ZeroVector(reason) => Refusal::ZeroVector {
            mutation: reason.mutation_index as usize,
        },
        Reason::Expired(reason) => Refusal::Expired {
            mutation: ordinal(reason.mutation_index)?,
        },
        Reason::RowAbsent(reason) => Refusal::RowAbsent {
            mutation: ordinal(reason.mutation_index)?,
        },
        Reason::UnknownTable(reason) => Refusal::UnknownTable {
            table: typed::table(reason.table.as_ref())?,
        },
        Reason::IndexBuilding(reason) => Refusal::IndexBuilding {
            mutation: reason.mutation_index as usize,
            coverage: typed::coverage(
                reason
                    .coverage
                    .as_ref()
                    .ok_or("index building lacks coverage")?,
            )?,
        },
        Reason::StageHeld(reason) => Refusal::StageHeld {
            mutation: reason.mutation_index as usize,
            owner: reason.owner.to_vec(),
        },
        Reason::InvalidMutation(reason) => Refusal::InvalidMutation {
            mutation: reason.mutation_index as usize,
        },
        Reason::IncompatibleDefinition(reason) => Refusal::IncompatibleDefinition {
            mutation: reason.mutation_index as usize,
            table: typed::table(reason.table.as_ref())?,
        },
        Reason::RetryUnverifiable(reason) => Refusal::RetryUnverifiable {
            position: Version(reason.position),
        },
        Reason::KeyConflict(_) => Refusal::KeyConflict,
        Reason::KeyExpired(_) => Refusal::KeyExpired,
        Reason::Fenced(reason) if reason.fence.is_some() => {
            use rtdb_typed::fence::{FenceRefusal, FenceState};
            let fence = typed::fences::id(reason.fence.as_ref())?;
            let current = match (reason.current.as_ref(), reason.raised_at) {
                (Some(value), Some(raised_at)) if raised_at > 0 => Some(FenceState {
                    fence, value: typed::fences::value(Some(value))?, raised_at: Version(raised_at),
                }),
                (None, None) => None,
                _ => return Err("incomplete fenced receipt".into()),
            };
            Refusal::Fence(FenceRefusal::Fenced { fence, current })
        }
        Reason::FencesUnconfirmed(reason) => Refusal::Fence(rtdb_typed::fence::FenceRefusal::FencesUnconfirmed {
            fence: typed::fences::id(reason.fence.as_ref())?,
        }),
        Reason::FencesUnenrolled(reason) => Refusal::Fence(rtdb_typed::fence::FenceRefusal::FencesUnenrolled {
            fence: typed::fences::id(reason.fence.as_ref())?,
        }),
        Reason::IncarnationChanged(_) => Refusal::IncarnationChanged,
        Reason::UnitIdTooShort(_) => Refusal::UnitIdTooShort,
        Reason::HoldUnfound(reason) => Refusal::HoldUnfound { mutation: ordinal(reason.mutation_index)?, places: reason.places.clone() },
        Reason::GenerationBelowFloor(reason) => Refusal::GenerationBelowFloor {
            mutation: ordinal(reason.mutation_index)?,
            protection: reason.protection.as_ref().try_into().map_err(|_| "invalid wrapping protection")?,
            generation: reason.generation.ok_or("missing refused generation")?,
            floor: reason.minimum_generation.map_or(rtdb_typed::generation_floor::GenerationFloor::Exhausted, rtdb_typed::generation_floor::GenerationFloor::AtLeast),
        },
        Reason::Erased(reason) => Refusal::Erased {
            mutation: ordinal(reason.mutation_index)?,
            unit: reason.unit.to_vec(),
        },
        Reason::BindingClosed(reason) => Refusal::BindingClosed {
            mutation: ordinal(reason.mutation_ordinal)?,
            binding_ref_index: ordinal(reason.binding_ref_index)?,
            binding_ref: typed::append::binding_ref_from_wire(
                reason.binding_ref.as_ref().ok_or("missing closed binding reference")?,
            )?,
        },
        Reason::EraseRetired(_) => Refusal::BindingProbeRetired,
        Reason::BindingProposalExpired(reason) => Refusal::BindingProposalExpired {
            mutation: ordinal(reason.mutation_ordinal)?,
            binding_ref_index: ordinal(reason.binding_ref_index)?,
        },
        Reason::BindingConflict(reason) => Refusal::BindingConflict {
            mutation: ordinal(reason.mutation_ordinal)?,
            current: rtdb_typed::erase::binding::BoundUnit::from_bytes(&reason.current_unit)
                .ok_or("invalid current binding unit")?,
            binding_ref_index: ordinal(reason.binding_ref_index)?,
            binding_ref: typed::append::binding_ref_from_wire(
                reason.binding_ref.as_ref().ok_or("missing conflicting binding reference")?,
            )?,
        },
        Reason::LogRegressed(reason) => {
            let head = reason.head.ok_or("regression lacks head")?;
            Refusal::HistoryRegressed {
                head: rtdb_typed::submit::Head {
                    cut: LogCut {
                        log: LogId::of(
                            DatabaseId::from_slice(&head.database_id)
                                .ok_or("invalid head database")?,
                        ),
                        through: Version(head.position),
                    },
                    time: head.time_micros.map(Timestamp),
                },
            }
        }
        Reason::ProtectedRowUnreadable(_) => Refusal::ProtectedRowUnreadable,
        Reason::InvalidReadWitness(reason) => Refusal::InvalidReadWitness {
            guard: ordinal(reason.guard_index)?, answer_floor: reason.answer_floor.map(Version),
        },
        Reason::ErasedAggregateField(_) => Refusal::ErasedAggregateField,
        Reason::InvalidPredicate(reason) => Refusal::InvalidPredicate { detail: reason.detail },
        Reason::Duplicate(reason) => Refusal::Duplicate {
            table: typed::table(reason.table.as_ref())?,
            index: reason.index,
            mutation: reason.mutation_index.map(|ordinal| ordinal as usize),
        },
        Reason::ScopedEvidenceMoved(_) => Refusal::ScopedEvidenceMoved,
        Reason::ConstraintAboveWriter(_) => Refusal::ConstraintAboveWriter,
        Reason::Forbidden(_) => Refusal::Unauthorized,
        Reason::CapacityExceeded(reason) => {
            let disclosure = match reason.full {
                Some(full) => Some(CapacityDisclosure {
                    table: typed::table(reason.table.as_ref())?,
                    index: reason.index,
                    scope: reason.scope.iter().map(|value| typed::value(Some(value))).collect::<std::result::Result<_, _>>()?,
                    full,
                    exact_bound: reason.exact_bound.ok_or("a disclosure does not say whether its bound is exact")?,
                    contributors: BoundContributors {
                        mutations: reason.contributing_mutation_indices.into_iter().collect(),
                        condition_adds: reason.contributing_condition_add_indices.into_iter().collect(),
                    },
                    first_crossing: reason.first_crossing.map(|crossing| {
                        let site = match wire::SubmitSite::try_from(crossing.site)? {
                            wire::SubmitSite::Condition => SubmitSite::Condition,
                            wire::SubmitSite::Primary => SubmitSite::Primary,
                            wire::SubmitSite::Alternative => SubmitSite::Alternative,
                            wire::SubmitSite::Unspecified => return Err("missing crossing site".into()),
                        };
                        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(BoundCrossing {
                            site,
                            mutation_index: crossing.mutation_index.ok_or("a crossing lacks its mutation")?,
                            headroom: crossing.headroom.ok_or("a crossing lacks its headroom")?,
                        })
                    }).transpose()?,
                }),
                None if reason == wire::refusal::CapacityExceeded::default() => None,
                None => return Err("invalid capacity disclosure".into()),
            };
            Refusal::CapacityExceeded(Box::new(Capacity { disclosure }))
        }
        other => return Err(format!("unexpected submit refusal {other:?}").into()),
    })
}

#[cfg(test)]
mod tests {
    use crate::{RefusalKind, refusal_catalogue};

    use super::*;

    #[test]
    fn binding_closed_requires_an_explicit_index_and_exact_reference() {
        use rtdb_typed::erase::binding::{BindingIntent, BindingRef, BoundUnit};

        let binding_ref = BindingRef {
            place: b"singleton".to_vec(),
            subject: [42; 32],
            intent: BindingIntent::Existing(BoundUnit::new_dated(54, 0, [1; 10]).unwrap()),
        };
        let closed = wire::refusal::BindingClosed {
            mutation_ordinal: Some(2),
            binding_ref_index: Some(0),
            binding_ref: Some(typed::append::binding_ref_to_wire(&binding_ref)),
        };
        assert_eq!(
            cause(Reason::BindingClosed(closed.clone())).unwrap(),
            Refusal::BindingClosed { mutation: 2, binding_ref_index: 0, binding_ref },
        );
        assert!(cause(Reason::BindingClosed(wire::refusal::BindingClosed {
            binding_ref_index: None, ..closed.clone()
        })).is_err());
        assert!(cause(Reason::BindingClosed(wire::refusal::BindingClosed {
            binding_ref: None, ..closed
        })).is_err());
    }

    #[test]
    fn binding_conflict_requires_an_explicit_reference_index_even_at_zero() {
        use rtdb_typed::erase::binding::{BindingIntent, BindingRef, BoundUnit};

        let binding_ref = BindingRef {
            place: b"singleton".to_vec(),
            subject: [42; 32],
            intent: BindingIntent::Existing(BoundUnit::new_dated(54, 0, [1; 10]).unwrap()),
        };
        let current = BoundUnit::new_dated(54, 0, [2; 10]).unwrap();
        let conflict = wire::refusal::BindingConflict {
            mutation_ordinal: Some(2),
            current_unit: current.bytes().into(),
            binding_ref_index: Some(0),
            binding_ref: Some(typed::append::binding_ref_to_wire(&binding_ref)),
        };
        assert_eq!(
            cause(Reason::BindingConflict(conflict.clone())).unwrap(),
            Refusal::BindingConflict { mutation: 2, current, binding_ref_index: 0, binding_ref },
        );
        assert!(cause(Reason::BindingConflict(wire::refusal::BindingConflict {
            binding_ref_index: None, ..conflict
        })).is_err());
    }

    #[test]
    fn server_carries_the_refusal_catalogue_and_its_structured_payloads() {
        let database = DatabaseId([1; 16]);
        for (kind, refusal) in refusal_catalogue() {
            let (reason, site) = typed::submit_refusal_to_wire(database, &refusal);
            match kind {
                RefusalKind::RowDeadline => assert!(matches!(reason, Reason::InvalidRequest(_))),
                RefusalKind::StoredContradiction => assert!(matches!(reason, Reason::UnrecordableDecision(_))),
                RefusalKind::InvalidKey | RefusalKind::EvidenceUnavailable => {
                    assert!(matches!(reason, Reason::IncompleteHistory(_)))
                }
                RefusalKind::At => {
                    assert_eq!(site, Some(wire::SubmitSite::Alternative));
                    assert_eq!(&cause(reason).unwrap(), refusal.site_and_cause().1);
                }
                _ => {
                    assert_eq!(site, None);
                    assert_eq!(cause(reason).unwrap(), refusal, "{kind:?}");
                }
            }
        }
    }
}

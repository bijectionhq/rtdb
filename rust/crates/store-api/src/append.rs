use rtdb_session::auth::StoreScope;
use rtdb_index::store::{StoreBound, StoreWrite, check_bounds, check_derives, check_placeholders};
use rtdb_native_api::{error, transact::check_key};
use rtdb_tx::transact::{
    ClosureRoute, FactClosePolicy, Guard, LogicalFactId, Op, Outcome, STORE_BOUND, STORE_CLAIM, STORE_CLOSED_BY_OWN_ERASURE,
    ReadmissionEpochPart, ReadmissionEpochSeed, ReadmissionEpochSeeds, STORE_OUTSIDE_EARLY, STORE_OUTSIDE_LATE,
    StoreAddressClose, StoreAppend, StoreClose, StoreDenial, StoreDenialCheck, StoreFactClose, Transact, Window,
};
use rtdb_types::{Timestamp, rtdb_v1::Basis};
use tonic::Status;

use crate::{v1 as proto, validate::{database_id, ranges, reads_within, within}, writer::{fence, ordered_claim}};

// Verus mounts this executable predicate by path.
#[path = "../../flight-sql/src/v1/store/append_decode.rs"]
mod append_decode;

pub struct StoreAppendInput {
    request: proto::AppendRequest,
    writes: Vec<StoreWrite>,
    bounds: Vec<StoreBound>,
    alternative: Option<StoreDenial>,
    window: Window,
    address_closes: Vec<StoreClose>,
    epoch_seeds: Option<ReadmissionEpochSeeds>,
}

impl StoreAppendInput {
    pub fn database_id(&self) -> &[u8] { &self.request.database_id }

    pub fn closes_facts(&self) -> bool {
        self.address_closes.iter().any(|close| matches!(close, StoreClose::Fact(_)))
    }

    pub fn closes_addresses(&self) -> bool {
        self.address_closes.iter().any(|close| matches!(close, StoreClose::Address(_)))
    }

    pub fn parse(mut request: proto::AppendRequest) -> Result<Self, Status> {
        check_key(&request.key)?;
        if request.database_id.is_empty() {
            return Err(error::incorrect("An append states its database id"));
        }
        let alt_has_bound = request.claim_alternative.as_ref().is_some_and(|alt| alt.bound.is_some() || alt.bound_group);
        let alt_claims_empty = request.claim_alternative.as_ref().is_none_or(|alt| alt.claims.is_empty());
        let has_alternative = request.claim_alternative.is_some();
        let window_preview = request.window.as_ref().map_or(Window::default(), |window| Window {
            not_before: window.not_before.map(Timestamp),
            before: window.before.map(Timestamp),
        });
        if !append_decode::admits_append_parse(
            true,
            !request.database_id.is_empty(),
            window_preview.not_before.map(|t| t.0),
            window_preview.before.map(|t| t.0),
            has_alternative,
            alt_has_bound,
            alt_claims_empty,
        ) {
            return Err(error::incorrect("Invalid store append request"));
        }
        let writes = std::mem::take(&mut request.writes).into_iter()
            .map(|write| StoreWrite { key: write.key, value: write.value, key_stamp: write.key_stamp, value_stamp: write.value_stamp })
            .collect::<Vec<_>>();
        let bounds = std::mem::take(&mut request.bounds).into_iter()
            .map(|bound| StoreBound { key: bound.key, delta: bound.delta, min: bound.min, max: bound.max })
            .collect::<Vec<_>>();
        let alternative = request.claim_alternative.take().map(|alternative| {
            let check = match (alternative.bound_group, alternative.bound, alternative.claims.is_empty()) {
                (true, None, true) => StoreDenialCheck::BoundGroup,
                (false, Some(ordinal), true) => StoreDenialCheck::Bound(ordinal as usize),
                (false, None, false) => StoreDenialCheck::Claims(alternative.claims.into_iter().collect()),
                _ => return Err(error::incorrect("A denial names fixed claim keys, one bound, or a bound group")),
            };
            let writes = alternative.writes.into_iter()
                .map(|write| StoreWrite { key: write.key, value: write.value, key_stamp: write.key_stamp, value_stamp: write.value_stamp })
                .collect();
            Ok(StoreDenial { check, writes, derives: alternative.derives })
        }).transpose()?;
        // Placeholder, bound, derive and window errors are the request's, decided before anything is ordered.
        check_placeholders(&writes).map_err(error::anomaly)?;
        check_bounds(&bounds).map_err(error::anomaly)?;
        check_derives(&request.derives, &writes).map_err(error::anomaly)?;
        let window = request.window.take().map_or(Window::default(), |window| Window {
            not_before: window.not_before.map(Timestamp),
            before: window.before.map(Timestamp),
        });
        if window.not_before.zip(window.before).is_some_and(|(start, end)| start >= end) {
            return Err(error::incorrect("The append's window is empty"));
        }
        let address_closes = std::mem::take(&mut request.address_closes).into_iter()
            .map(decode_address_close).collect::<Result<Vec<_>, _>>()?;
        if !address_closes.is_empty() {
            StoreClose::check_batch(&address_closes).map_err(error::anomaly)?;
        }
        let epoch_seeds = request.readmission_epoch_seeds.take()
            .map(|wire| decode_epoch_seeds(&request.database_id, wire)).transpose()?;
        if epoch_seeds.is_some() && (!address_closes.is_empty() || request.writer_fence.is_some()) {
            return Err(error::incorrect("Epoch seeds require a readmission append before the Store writer is claimed"));
        }
        Ok(Self { request, writes, bounds, alternative, window, address_closes, epoch_seeds })
    }

    pub fn transaction(
        self,
        database_id: [u8; 16],
        scope: Option<&StoreScope>,
        admits_retained_basis: bool,
        admits_native_write: bool,
        request_memory: std::sync::Arc<rtdb_columnar::MemoryReservation>,
    ) -> Result<(Transact, bool), Status> {
        let Self { request, writes, bounds, alternative, window, address_closes, epoch_seeds } = self;
        if epoch_seeds.as_ref().is_some_and(|seeds| {
            scope.is_some() || !admits_native_write || seeds.database_id != database_id
        }) {
            return Err(Status::permission_denied("Epoch seeds require the verified pre-writer restore route"));
        }
        if !address_closes.is_empty() && (scope.is_some() || !admits_native_write
            || request.writer_fence.as_ref().is_none_or(|fence| fence.generation == 0))
        {
            return Err(Status::permission_denied("An address close requires the current unscoped Store writer generation"));
        }
        use rtdb_index::store::{closure_fence::EPOCH_INDEX_BACKFILL, closure_fence::PRESENCE_FOLD_REQUEST};
        if writes.iter().any(|write| write.key.starts_with(PRESENCE_FOLD_REQUEST) || write.key.starts_with(EPOCH_INDEX_BACKFILL))
            && (!admits_native_write || request.writer_fence.as_ref().is_none_or(|fence| fence.generation == 0))
        {
            return Err(Status::permission_denied("Native index maintenance requires the current unscoped Store writer generation"));
        }
        let validation = append_decode::is_validation_append(
            writes.is_empty() && address_closes.is_empty() && epoch_seeds.is_none(),
            bounds.is_empty(), request.derives.is_empty(),
        );
        let read_guards = ranges(request.reads)?;
        let reads_in_scope = scope.is_none_or(|scope| read_guards.iter().all(|range| scope.admits_read(&range.start, range.end.as_deref())));
        let writes_in_scope = scope.is_none_or(|scope| {
            writes.iter().all(|write| scope.admits_write(&write.key, write.key_stamp))
                && bounds.iter().all(|bound| scope.admits_write(&bound.key, None))
        });
        reads_within(scope, &read_guards)?;
        within(scope, |scope| {
            alternative.is_none() && request.derives.is_empty()
                && writes.iter().all(|write| scope.admits_write(&write.key, write.key_stamp))
                && bounds.iter().all(|bound| scope.admits_write(&bound.key, None))
        })?;
        let (has_writer_fence, writer_generation, writer_claim_empty) = match &request.writer_fence {
            Some(binding) => (true, binding.generation, binding.claim.is_empty()),
            None => (false, 0, true),
        };
        if !append_decode::admits_append_guards(
            scope.is_some(),
            reads_in_scope,
            writes_in_scope,
            alternative.is_some(),
            request.derives.is_empty(),
            request.required_basis,
            request.since,
            admits_retained_basis,
            has_writer_fence,
            writer_generation,
            writer_claim_empty,
        ) {
            if request.required_basis.is_some() && !admits_retained_basis {
                return Err(Status::permission_denied("An ordered retained basis requires an unscoped writer"));
            }
            return Err(error::incorrect("Invalid store append guard"));
        }
        let since = Basis::new(database_id, request.since);
        let mut guards = read_guards.into_iter()
            .map(|range| Guard::Unwritten { range, since })
            .collect::<Vec<_>>();
        if let Some(required) = request.required_basis {
            if !admits_retained_basis {
                return Err(Status::permission_denied("An ordered retained basis requires an unscoped writer"));
            }
            if required > request.since {
                return Err(error::incorrect("The required basis cannot exceed the append predecessor"));
            }
            guards.push(Guard::RetainedStoreBasis { basis: Basis::new(database_id, required) });
        }
        if let Some(binding) = request.writer_fence {
            let fence = fence(binding.epoch, Some(binding.writer))?;
            guards.push(if binding.generation == 0 {
                if !binding.claim.is_empty() { return Err(error::incorrect("A writer claim requires its ordered generation")); }
                Guard::StoreWriter { database_id, fence }
            } else {
                let rtdb_fold::store_writer::StoreWriterClaim { fence, generation, claim } =
                    ordered_claim(fence, binding.generation, &binding.claim)?;
                Guard::StoreWriterGeneration { database_id, fence, generation, claim }
            });
        }
        let append = StoreAppend { writes, bounds, derives: request.derives, window, alternative };
        let op = if let Some(seeds) = epoch_seeds {
            Op::StoreReadmissionEpochs { append, seeds }
        } else if address_closes.is_empty() {
            Op::Store(append)
        } else if address_closes.iter().any(|close| matches!(close, StoreClose::Fact(_))) {
            Op::StoreCloses { append, closes: address_closes }
        } else {
            let closes = address_closes.into_iter().map(|close| match close {
                StoreClose::Address(close) => close,
                StoreClose::Fact(_) => unreachable!("The fact-close batch was selected above"),
            }).collect();
            Op::StoreAddressCloses { append, closes }
        };
        let transaction = Transact {
            key: request.key,
            require: Vec::new(),
            window: Window::default(),
            guards,
            ops: vec![op],
            otherwise: Vec::new(),
            requires: Vec::new(),
            custody_request_digest: None,
            request_memory: Some(request_memory),
        };
        Ok((transaction, validation))
    }
}

fn decode_epoch_seeds(stated: &[u8], wire: proto::ReadmissionEpochSeeds) -> Result<ReadmissionEpochSeeds, Status> {
    fn fixed<const N: usize>(value: Vec<u8>) -> Result<[u8; N], Status> {
        value.try_into().map_err(|_| error::incorrect("An epoch seed field has an invalid byte length"))
    }

    let seeds = ReadmissionEpochSeeds {
        database_id: database_id(stated)?,
        request_sha256: fixed(wire.restore_request_sha256)?,
        archive_manifest_sha256: fixed(wire.archive_manifest_sha256)?,
        parts: wire.parts.into_iter().map(|part| {
            Ok(ReadmissionEpochPart {
                partition: fixed(part.partition)?,
                manifest_sha256: fixed(part.manifest_sha256)?,
                source_cut: fixed(part.source_cut)?,
                epochs: part.epochs.into_iter().map(|seed| {
                    Ok(ReadmissionEpochSeed {
                        relation: fixed(seed.relation)?,
                        family_token: fixed(seed.family_token)?,
                        original_store: fixed(seed.original_store)?,
                        next_epoch: seed.next_epoch,
                    })
                }).collect::<Result<_, Status>>()?,
            })
        }).collect::<Result<_, Status>>()?,
    };
    seeds.check().map_err(error::anomaly)?;
    Ok(seeds)
}

fn decode_address_close(close: proto::AddressClose) -> Result<StoreClose, Status> {
    fn route(route: proto::ClosureRoute) -> Result<ClosureRoute, Status> {
        Ok(ClosureRoute {
            partition: route.partition.try_into().map_err(|_| error::incorrect("A closure partition has 16 bytes"))?,
            world: route.world.try_into().map_err(|_| error::incorrect("A closure world has 16 bytes"))?,
            relation: route.relation.try_into().map_err(|_| error::incorrect("A closure relation has 16 bytes"))?,
        })
    }

    let source = route(close.source.ok_or_else(|| error::incorrect("An address close needs its source"))?)?;
    let routes = close.routes.into_iter().map(route).collect::<Result<_, _>>()?;
    if !close.logical_fact_id.is_empty() {
        if !close.family_token.is_empty() {
            return Err(error::incorrect("A close names either an address family or a logical fact ID"));
        }
        if !close.excluded_epochs.is_empty() || close.epoch_hold_window_micros.is_some() {
            return Err(error::incorrect("Only an address family close carries epoch exclusions and a separate hold window"));
        }
        let logical_fact_id = LogicalFactId::try_from(close.logical_fact_id).map_err(error::anomaly)?;
        let policy = FactClosePolicy::decode(&close.fact_close_policy).map_err(error::anomaly)?;
        Ok(StoreClose::Fact(StoreFactClose { logical_fact_id, source, routes, policy }))
    } else {
        if !close.fact_close_policy.is_empty() {
            return Err(error::incorrect("Only a logical fact close carries a hold policy"));
        }
        let family_token = close.family_token.try_into().map_err(|_| error::incorrect("An address family token has 32 bytes"))?;
        let hold_window_micros = close.epoch_hold_window_micros.filter(|window| *window > 0)
            .ok_or_else(|| error::incorrect("An address epoch close needs its declared hold window"))?;
        Ok(StoreClose::Address(StoreAddressClose {
            family_token, source, routes, excluded_epochs: close.excluded_epochs, hold_window_micros,
        }))
    }
}

pub fn append_reply(
    database_id: [u8; 16],
    decided: rtdb_types::Result<rtdb_tx::transact::Receipt>,
    validation: bool,
) -> Result<proto::AppendReply, Status> {
    let (tag, has_store_reading, has_failed_read) = match &decided {
        Ok(receipt) => (
            match &receipt.outcome {
                Outcome::Then => append_decode::TransactOutcomeTag::Then,
                Outcome::Otherwise { .. } => append_decode::TransactOutcomeTag::Otherwise,
                Outcome::StoreWriterClosed { .. } => append_decode::TransactOutcomeTag::StoreWriterClosed,
                Outcome::StoreDenied => append_decode::TransactOutcomeTag::StoreDenied,
                Outcome::Refused { error } if error.code == STORE_CLOSED_BY_OWN_ERASURE => append_decode::TransactOutcomeTag::RefusedOwnErasure,
                Outcome::Refused { error } if error.code == STORE_BOUND => append_decode::TransactOutcomeTag::RefusedBound,
                Outcome::Refused { error } if error.code == STORE_CLAIM => append_decode::TransactOutcomeTag::RefusedClaim,
                Outcome::Refused { .. } => append_decode::TransactOutcomeTag::RefusedOther,
            },
            receipt.store_reading.is_some(),
            matches!(&receipt.outcome, Outcome::Otherwise { failed } if !failed.is_empty()),
        ),
        Err(outside) if outside.code == STORE_OUTSIDE_EARLY => (append_decode::TransactOutcomeTag::ErrOutsideEarly, false, false),
        Err(outside) if outside.code == STORE_OUTSIDE_LATE => (append_decode::TransactOutcomeTag::ErrOutsideLate, false, false),
        Err(_) => (append_decode::TransactOutcomeTag::ErrOther, false, false),
    };
    let reply_class = append_decode::classify_append_reply(validation, tag, has_store_reading, has_failed_read);
    let outcome = match (decided, reply_class) {
        (Ok(receipt), append_decode::WireReplyClass::Validated) => {
            proto::append_reply::Outcome::Validated(receipt.basis.position())
        }
        (Ok(receipt), append_decode::WireReplyClass::Committed) => {
            proto::append_reply::Outcome::Committed(proto::Stamp {
                micros: receipt.store_reading.ok_or_else(|| Status::internal("The Store receipt has no clock reading"))?.0,
                version: receipt.basis.position(),
            })
        }
        (Ok(receipt), append_decode::WireReplyClass::Conflict) => match receipt.outcome {
            Outcome::Otherwise { failed } => {
                let first = failed.first().copied().ok_or_else(|| Status::internal("A failed append names no read"))?;
                proto::append_reply::Outcome::Conflict(u32::try_from(first).map_err(|_| Status::internal("Read index overflow"))?)
            }
            _ => return Err(Status::internal("Inconsistent conflict reply classification")),
        },
        (Ok(receipt), append_decode::WireReplyClass::ClaimDenied) => {
            proto::append_reply::Outcome::ClaimDenied(proto::Stamp {
                micros: receipt.store_reading.ok_or_else(|| Status::internal("The Store receipt has no clock reading"))?.0,
                version: receipt.basis.position(),
            })
        }
        (Ok(receipt), append_decode::WireReplyClass::ClosedByOwnErasure) => {
            proto::append_reply::Outcome::ClosedByOwnErasure(receipt.key)
        }
        (Ok(receipt), append_decode::WireReplyClass::Bound) => match receipt.outcome {
            Outcome::Refused { error } => {
                let bound = error.context.get("bound").and_then(|value| value.as_u64())
                    .ok_or_else(|| Status::internal("A failed bound names no index"))?;
                proto::append_reply::Outcome::Bound(u32::try_from(bound).map_err(|_| Status::internal("Bound index overflow"))?)
            }
            _ => return Err(Status::internal("Inconsistent bound reply classification")),
        },
        (Ok(receipt), append_decode::WireReplyClass::Claimed) => match receipt.outcome {
            Outcome::Refused { error } => {
                let derive = error.context.get("derive").and_then(|value| value.as_u64())
                    .ok_or_else(|| Status::internal("A failed claim names no derive"))?;
                proto::append_reply::Outcome::Claimed(u32::try_from(derive).map_err(|_| Status::internal("Derive index overflow"))?)
            }
            _ => return Err(Status::internal("Inconsistent claim reply classification")),
        },
        (Err(_), append_decode::WireReplyClass::OutsideEarly) => proto::append_reply::Outcome::Outside(proto::Side::Early as i32),
        (Err(_), append_decode::WireReplyClass::OutsideLate) => proto::append_reply::Outcome::Outside(proto::Side::Late as i32),
        (Ok(receipt), append_decode::WireReplyClass::AnomalyError) => match receipt.outcome {
            Outcome::Refused { error } => return Err(error::anomaly(error)),
            _ => return Err(Status::internal("Inconsistent refusal reply classification")),
        },
        (Err(error), append_decode::WireReplyClass::AnomalyError) => return Err(error::anomaly(error)),
        (Ok(receipt), append_decode::WireReplyClass::InternalError) => match receipt.outcome {
            Outcome::StoreWriterClosed { .. } => return Err(Status::internal("A Store append cannot close the writer")),
            Outcome::Otherwise { .. } => return Err(Status::internal("A failed append names no read")),
            _ => return Err(Status::internal("The Store receipt has no clock reading")),
        },
        _ => return Err(Status::internal("Inconsistent Store append reply")),
    };
    Ok(proto::AppendReply { database_id: database_id.to_vec(), outcome: Some(outcome) })
}

#[cfg(test)]
mod close_decode_tests {
    use super::*;
    use prost::Message;
    use rtdb_types::{Anomaly, AnomalyCategory};

    #[test]
    fn a_malformed_epoch_seed_batch_is_never_an_ordinary_append() {
        let request = proto::AppendRequest {
            key: vec![1; 16],
            database_id: vec![2; 16],
            readmission_epoch_seeds: Some(proto::ReadmissionEpochSeeds::default()),
            ..Default::default()
        };
        let Err(refusal) = StoreAppendInput::parse(request) else { panic!("a malformed seed batch must refuse") };
        assert_eq!(refusal.code(), tonic::Code::InvalidArgument);
    }

    fn wire(family_token: Vec<u8>, logical_fact_id: &str, policy: &[u8]) -> proto::AddressClose {
        let route = proto::ClosureRoute { partition: vec![1; 16], world: vec![0; 16], relation: vec![2; 16] };
        let epoch_hold_window_micros = (!family_token.is_empty()).then_some(120_000_000);
        proto::AddressClose { family_token, source: Some(route.clone()), routes: vec![route],
            logical_fact_id: logical_fact_id.into(), fact_close_policy: policy.into(), excluded_epochs: vec![], epoch_hold_window_micros }
    }

    #[test]
    fn address_close_wire_requires_one_exact_address_kind() {
        let valid = format!("a1_{}-_", "A".repeat(62));
        let policy = br#"{"hold_window_micros":100,"canonical_label":"private","covering_member_tags":["a","b"],"audit":{"id":"exact-audit","destruction_label":null}}"#;
        assert!(matches!(decode_address_close(wire(vec![], &valid, policy)).unwrap(), StoreClose::Fact(_)));
        assert!(matches!(decode_address_close(wire(vec![3; 32], "", &[])).unwrap(), StoreClose::Address(_)));
        assert!(decode_address_close(wire(vec![3; 32], &valid, policy)).is_err());
        assert!(decode_address_close(wire(vec![], "", &[])).is_err());
        assert!(decode_address_close(wire(vec![], &valid, &[])).is_err());
        assert!(decode_address_close(wire(vec![3; 32], "", policy)).is_err());
        assert!(decode_address_close(wire(vec![], &format!("{valid}="), policy)).is_err());
        assert!(decode_address_close(wire(vec![], &format!("a1_{}+/", "A".repeat(62)), policy)).is_err());
        assert!(decode_address_close(wire(vec![], &format!("a1_{}é", "A".repeat(62)), policy)).is_err());
        assert!(decode_address_close(wire(vec![], &valid, &[b" ", policy.as_slice()].concat())).is_err());
        let unordered = br#"{"hold_window_micros":100,"canonical_label":"private","covering_member_tags":["b","a"]}"#;
        assert!(decode_address_close(wire(vec![], &valid, unordered)).is_err());
        let empty_audit_id = br#"{"hold_window_micros":100,"canonical_label":"private","covering_member_tags":[],"audit":{"id":"","destruction_label":null}}"#;
        assert!(decode_address_close(wire(vec![], &valid, empty_audit_id)).is_err());
        let unordered_audit = br#"{"hold_window_micros":100,"canonical_label":"private","covering_member_tags":[],"audit":{"destruction_label":null,"id":"exact-audit"}}"#;
        assert!(decode_address_close(wire(vec![], &valid, unordered_audit)).is_err());
    }

    #[test]
    fn address_close_wire_requires_bounded_canonical_family_exclusions() {
        let family = |token, excluded_epochs| proto::AddressClose {
            excluded_epochs, ..wire(vec![token; 32], "", &[])
        };
        let parse = |address_closes| StoreAppendInput::parse(proto::AppendRequest {
            key: vec![4; 16], database_id: vec![7; 16], address_closes, ..Default::default()
        });
        let parsed = parse(vec![family(1, vec![0, 7, u64::MAX]), family(2, vec![7])]).unwrap();
        let [StoreClose::Address(first), StoreClose::Address(second)] = parsed.address_closes.as_slice() else {
            panic!("expected two epoch closes");
        };
        assert_eq!(first.hold_window_micros, 120_000_000);
        assert_eq!(first.excluded_epochs, [0, 7, u64::MAX]);
        assert!(parse(vec![proto::AddressClose { epoch_hold_window_micros: None, ..family(1, vec![]) }]).is_err());
        assert!(parse(vec![proto::AddressClose { epoch_hold_window_micros: Some(0), ..family(1, vec![]) }]).is_err());
        assert_eq!(second.excluded_epochs, [7]);
        assert!(parse(vec![family(1, vec![7, 0])]).is_err());
        assert!(parse(vec![family(1, vec![7, 7])]).is_err());
        assert!(parse(vec![family(1, (0..262_144).collect()), family(2, vec![7])]).is_err());

        let fact = proto::AddressClose { excluded_epochs: vec![0], ..wire(vec![], &format!("a1_{}", "A".repeat(64)),
            br#"{"hold_window_micros":100,"canonical_label":"private","covering_member_tags":[]}"#) };
        assert!(parse(vec![fact]).is_err());
    }

    #[test]
    fn own_erasure_wire_refusal_carries_the_retained_request_key() {
        use rtdb_tx::transact::Receipt;

        let database_id = [7; 16];
        let key = vec![4; 16];
        let refusal = Anomaly::new(AnomalyCategory::Conflict, STORE_CLOSED_BY_OWN_ERASURE, "An excluded epoch was selected");
        let receipt = Receipt {
            key: key.clone(), basis: Basis::new(database_id, 2), system_time: Timestamp(21),
            outcome: Outcome::Refused { error: refusal.clone() }, replayed: false,
            erasure: None, decision_clock: None, store_reading: Some(Timestamp(20)), adapter: None,
        };
        for replayed in [false, true] {
            let reply = append_reply(database_id, Ok(Receipt { replayed, ..receipt.clone() }), false).unwrap();
            let decoded = proto::AppendReply::decode(reply.encode_to_vec().as_slice()).unwrap();
            assert_eq!(decoded.database_id, database_id);
            assert_eq!(decoded.outcome, Some(proto::append_reply::Outcome::ClosedByOwnErasure(key.clone())));
        }
        assert!(append_reply(database_id, Ok(receipt), true).is_err());
        assert!(append_reply(database_id, Err(refusal), false).is_err());
    }
}


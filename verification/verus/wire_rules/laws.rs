//! Laws for the pure wire rules of `rtdb-wire`: field memory estimation, schema traversal bounds,
//! admission proof-level requirements, fixed-width byte extraction, and sole pool-target header cardinality.

use crate::admission_rule::{authority_admits, is_proved_wire, proof_wire_number, ActorProof, AuthorityArm, PROOF_NAMED, PROOF_PROVED};
use crate::admission_rule::{cell_delivery, delivery_limit, row_delivery, Delivery, DeliveryLimit, LimitClass, Malformed};
use crate::admission_rule::{FootprintEvidence, permits_footprint, permits_record};
use crate::admission_rule::{PositionForm, position_form, read_position};
use crate::admission_rule::{exact_bytes, identifier_bytes, identifies};
use crate::admission_rule::{AuthorityForm, authority_form, read_authority};
use crate::fields_rule::{charge_bytes, charge_each, count_step, descend_depth, field_kind_of, memory_of, WireFieldKind};
use crate::fields_rule::{admission_input, nested_frame, FrameFault};
use crate::pool_rule::{check_sole_header, read_selector, selector_fields, Selector, SoleHeaderFault};
use vstd::prelude::*;

verus! {

/// M59. A written database or fence actor reopens as exactly that identity.
fn identifier_round_trip<const N: usize>(id: &[u8; N]) {
    let wire = identifier_bytes(id);
    let admitted = identifies(wire, id);
    assert(admitted);
    let read = exact_bytes::<N>(wire);
    assert(read is Some);
    if let Some(value) = read {
        assert(value =~= *id);
    }
}

/// M59. Admission is equivalent to decoding the bound value, including at the width boundary.
fn route_reencodes<const N: usize>(wire: &[u8], bound: &[u8; N]) {
    let admitted = identifies(wire, bound);
    match exact_bytes::<N>(wire) {
        Some(value) => {
            let again = identifier_bytes(&value);
            assert(again@ == wire@);
            if admitted { assert(value =~= *bound); }
            assert(admitted <==> value == *bound);
        },
        None => assert(!admitted && wire@.len() != N),
    }
}

/// Both inverses concern the shipped codec. Unknown numbers cannot be normalized.
fn proof_round_trip(level: ActorProof, number: i32) {
    let encoded = proof_wire_number(level);
    let restored = crate::admission_rule::read_proof(encoded);
    assert(restored == Some(level));
    match crate::admission_rule::read_proof(number) {
        Some(decoded) => {
            let canonical = proof_wire_number(decoded);
            assert(canonical == number);
        },
        None => assert(number != PROOF_PROVED && number != PROOF_NAMED),
    }
}

/// M59. The written evidence can only be opened with the same authority and identifier.
fn authority_round_trip(arm: AuthorityArm, identifier: &[u8; 32], local: bool) {
    let form = authority_form(arm, identifier);
    let restored = read_authority(form, local);
    assert(restored is Some <==> !(arm is DevelopmentRule) || local);
    if let Some((kind, bytes)) = restored {
        assert(kind == arm && bytes@ == identifier@);
    }
}

/// M59. A decoded proof cannot be normalized into a different level when reissued.
fn authority_reencodes(form: AuthorityForm<'_>, local: bool) {
    if let Some((arm, identifier)) = read_authority(form, local) {
        let encoded = authority_form(arm, &identifier);
        assert(encoded.arm == form.arm && encoded.proof == form.proof);
        assert(encoded.identifier@ == form.identifier@);
        assert(arm is DevelopmentRule ==> local);
    }
}

/// M59. Writing the stream origin still records a present zero version.
fn position_round_trip(epoch: u64, source: &[u8; 32], incarnation: &[u8; 16], version: u64) {
    let form = position_form(epoch, source, incarnation, version);
    let reopened = read_position(form);
    assert(reopened is Some);
    if let Some(fields) = reopened {
        assert(fields.epoch == epoch && fields.version == version);
        assert(fields.source@ == source@ && fields.incarnation@ == incarnation@);
    }
}

/// M59. Every structurally readable position reproduces all four fields without normalization.
fn position_reencodes(form: PositionForm<'_>) {
    match read_position(form) {
        Some(fields) => {
            let encoded = position_form(fields.epoch, &fields.source, &fields.incarnation, fields.version);
            assert(encoded.epoch == form.epoch && encoded.version == form.version);
            assert(encoded.source@ == form.source@ && encoded.incarnation@ == form.incarnation@);
        }
        None => {
            assert(form.version is None || form.source@.len() != 32 || form.incarnation@.len() != 16);
        }
    }
}

/// M59. Reopening the pair preserves both independent 32-byte identities.
/// The authority cannot borrow the stream source even when their widths coincide.
fn permit_frames_preserve_distinct_identities(auth: AuthorityForm<'_>, position: PositionForm<'_>, local: bool) {
    if let Some(fields) = read_position(position) {
        if let Some((arm, identifier)) = read_authority(auth, local) {
            let grant = authority_form(arm, &identifier);
            let stream = position_form(fields.epoch, &fields.source, &fields.incarnation, fields.version);
            assert((grant.identifier@ == stream.source@) <==> auth.identifier@ == position.source@);
            assert(grant.identifier@ + stream.source@ == auth.identifier@ + position.source@);
            assert(stream.version == position.version);
            assert(grant.proof == auth.proof && grant.arm == auth.arm);
        }
    }
}

/// Unspecified proof (0) is refused for every authority arm.
pub proof fn unspecified_proof_is_always_refused(arm: AuthorityArm, is_local: bool)
    ensures !crate::admission_rule::authority_admits_spec(arm, 0, is_local),
{
}

/// Configured and capability origins always require `PROOF_PROVED`, and development rules require `PROOF_NAMED` + local identity.
fn admission_proof_separation(is_local: bool)
{
    let proved = proof_wire_number(ActorProof::Proved);
    let named = proof_wire_number(ActorProof::Named);
    let cfg_proved = authority_admits(AuthorityArm::ConfiguredGrant, proved, is_local);
    let cfg_named = authority_admits(AuthorityArm::ConfiguredGrant, named, is_local);
    let chain_proved = authority_admits(AuthorityArm::ChainMember, proved, is_local);
    let chain_named = authority_admits(AuthorityArm::ChainMember, named, is_local);
    let dev_local = authority_admits(AuthorityArm::DevelopmentRule, named, true);
    let dev_remote = authority_admits(AuthorityArm::DevelopmentRule, named, false);
    let dev_proved = authority_admits(AuthorityArm::DevelopmentRule, proved, true);
    let p1 = is_proved_wire(PROOF_PROVED);
    let p2 = is_proved_wire(PROOF_NAMED);
    let p0 = is_proved_wire(0);
    assert(cfg_proved && !cfg_named && chain_proved && !chain_named && dev_local && !dev_remote && !dev_proved);
    assert(p1 && !p2 && !p0);
}

/// Every valid boundary reconstructs the original bytes and fixes the next field's offset.
fn nested_frame_round_trip<const N: usize>(input: &[u8], width: u64) {
    match nested_frame(input, width) {
        Ok((child, rest)) => {
            assert(child@.len() == width);
            assert(child@ + rest@ =~= input@);
            match crate::admission_rule::exact_bytes::<N>(child) {
                None => { assert(width as int != N as int); }
                Some(value) => {
                    assert(width as int == N as int);
                    assert(value@ == child@);
                    assert(value@ + rest@ =~= input@);
                }
            }
        },
        Err(FrameFault::TooLarge) => { assert(width as int > usize::MAX as int); },
        Err(FrameFault::Truncated) => { assert(input@.len() < width as int <= usize::MAX as int); },
    }
}

/// M59 for two consecutive payloads after stripping their length prefixes.
/// The second width is measured against the remainder, including at the empty boundary.
fn two_frame_round_trip(input: &[u8], first: u64, second: u64) {
    if let Ok((left, tail)) = nested_frame(input, first) {
        assert(left@ + tail@ =~= input@);
        match nested_frame(tail, second) {
            Ok((right, rest)) => {
                assert(right@ + rest@ =~= tail@);
                assert(left@.len() == first && right@.len() == second);
                assert(first as int + second + rest@.len() == input@.len());
                assert(left@ + (right@ + rest@) == input@);
                assert(rest@.len() == 0 <==> first as int + second == input@.len());
            },
            Err(_) => assert(first as int + second > input@.len()),
        }
    }
}

/// M59 at the length-delimited boundary. Reopen an encoded prefix with arbitrary following fields.
/// The selected rule receives precisely the original child, including an empty one.
fn child_admission_round_trip(input: &[u8], child: &[u8], following: &[u8], width: u64, rule: u32)
    requires input@ == child@ + following@, width == child@.len(),
{
    match nested_frame(input, width) {
        Ok((body, rest)) => {
            assert(body@ =~= child@);
            assert(rest@ =~= following@);
            let sizing = admission_input(false, Some(rule), body);
            let absent = admission_input(true, None::<u32>, body);
            assert(sizing is None && absent is None);
            match admission_input(true, Some(rule), body) {
                Some((selected, delivered)) => {
                    assert(selected == rule);
                    assert(delivered@ == child@);
                    assert(delivered@ + rest@ =~= input@);
                },
                None => assert(false),
            }
        },
        Err(_) => assert(false),
    }
}

/// A feed coordinate removes ordinary retry eligibility for every class and every byte bound.
fn coordinate_excludes_ordinary(kind: LimitClass, coordinate: u64, limit: Option<u64>) {
    let plain = delivery_limit(kind, None::<u64>, limit);
    let feed = delivery_limit(kind, Some(coordinate), limit);
    assert(plain is Ordinary <==> !(kind is Unknown));
    assert(!(feed is Ordinary));
    if let DeliveryLimit::Bytes(value, bytes) = feed {
        let reopened = delivery_limit(kind, Some(value), Some(bytes));
        assert(reopened == feed && value == coordinate && limit == Some(bytes));
    }
}

/// A positive page ceiling carries the exact row coordinate into event decoding.
/// Neither the limit nor the position can substitute for the event interest.
fn row_bound_preserves_identity(
    database: [u8; 16], position: u64, ceiling: u64, time: i64, bytes: &[u8], interest: u64,
)
    requires position > 0, ceiling > 0, bytes@.len() == 32,
{
    let bound = delivery_limit(LimitClass::PageBytes, Some(position), Some(ceiling));
    assert(bound == DeliveryLimit::Bytes(position, ceiling));
    if let DeliveryLimit::Bytes(at, _) = bound {
        match row_delivery(database, at, Some(time), Some((bytes, interest))) {
            Ok(Delivery::Row { database: db, position: version, time_micros, event_key, interest: id }) => {
                let key = identifier_bytes(&event_key);
                assert(db == database && version == position);
                assert(time_micros == time && key@ == bytes@ && id == interest);
            },
            Ok(Delivery::Cell { .. }) | Err(_) => assert(false),
        }
    }
}

/// A present event with a malformed key cannot be read as a row at any position.
fn malformed_event_key_never_crosses(
    database: [u8; 16], position: u64, time: Option<i64>, bytes: &[u8], interest: u64,
)
    requires bytes@.len() != 32,
{
    let row = row_delivery(database, position, time, Some((bytes, interest)));
    assert(row is Err);
    assert(row == Err(Malformed::InvalidCommit) <==> position == 0 || time is None);
    assert(row == Err(Malformed::InvalidEvent) <==> position > 0 && time is Some);
}

/// M59. Reopening a Cell rejection keeps all three source fields independent of the page ceiling.
fn cell_bound_round_trip(database: &[u8; 16], head: u64, source: u64, sequence: u64, ceiling: u64)
    requires ceiling > 0,
{
    let wire = identifier_bytes(database);
    let bound = delivery_limit(LimitClass::PageBytes, Some((head, source, sequence)), Some(ceiling));
    match bound {
        DeliveryLimit::Bytes((version, id, index), limit) => {
            assert(limit == ceiling);
            match cell_delivery(wire, version, id, index) {
                Ok(Delivery::Cell { database: db, head_version, source_id, source_sequence }) => {
                    assert(db =~= *database);
                    assert(head_version == head && source_id == source && source_sequence == sequence);
                },
                Ok(Delivery::Row { .. }) | Err(_) => assert(false),
            }
        },
        _ => assert(false),
    }
}

/// M59. A Cell coordinate re-encodes exactly or fails with a database width error.
fn cell_coordinate_reencodes(bytes: &[u8], head: u64, source: u64, sequence: u64) {
    match cell_delivery(bytes, head, source, sequence) {
        Ok(Delivery::Cell { database, head_version, source_id, source_sequence }) => {
            let wire = identifier_bytes(&database);
            assert(wire@ == bytes@ && bytes@.len() == 16);
            assert(head_version == head && source_id == source && source_sequence == sequence);
        },
        Ok(Delivery::Row { .. }) => assert(false),
        Err(reason) => assert(reason == Malformed::InvalidDatabase && bytes@.len() != 16),
    }
}

/// M59. Even a syntactically invalid set is routed intact to the revision parser.
fn revision_frame_round_trip(feature: &[u8], payload: &[u8], name: &[u8])
    requires name@ == feature@ + seq![61u8] + payload@,
{
    assert(name@.take(feature@.len() as int) =~= feature@);
    assert(name@[feature@.len() as int] == 61);
    let offset = crate::admission_rule::revision_offset(name, feature);
    assert(offset is Some);
    if let Some(start) = offset {
        assert(name@.skip(start as int) =~= payload@);
    }
}

/// A reusable record in any form rules out the unwitnessed mode.
fn evidence_requires_a_witness(answer: usize, recipe: usize, contributors: bool) {
    let recorded = crate::admission_rule::has_record(answer, recipe, contributors);
    let allowed = crate::admission_rule::permits_record(true, recorded);
    assert(allowed <==> answer == 0 && recipe == 0 && !contributors);
}

/// Evidence in any component and the dependency arm must agree on one request mode.
fn witness_modes_are_disjoint(dependency: Option<FootprintEvidence>, recorded: bool) {
    let without = permits_record(true, recorded) && permits_footprint(true, dependency);
    let witnessed = permits_record(false, recorded) && permits_footprint(false, dependency);
    assert(without <==> !recorded && dependency == Some(FootprintEvidence::Unwitnessed));
    assert(witnessed <==> dependency != Some(FootprintEvidence::Unwitnessed));
    assert(!(witnessed && without));
}

/// A known child keeps its descriptor index and spends exactly one level.
fn child_route_preserves_index(index: usize, depth: usize)
    requires depth > 0,
{
    let route = crate::fields_rule::field_route(true, Some(index), depth);
    assert(route == crate::fields_rule::FieldRoute::Descend { index, remaining: (depth - 1) as usize });
}

/// Depth 0 refuses further descent, and a positive depth strictly decreases.
fn depth_zero_refuses_and_positive_decreases(depth: usize)
{
    let next = descend_depth(depth);
    if depth == 0 {
        assert(next is None);
    } else {
        assert(next == Some((depth - 1) as usize));
    }
}

/// Splitting a message at a sibling boundary preserves both saturation and every refusal.
fn sibling_grouping(a: crate::fields_rule::Walked, b: crate::fields_rule::Walked, c: crate::fields_rule::Walked) {
    let ab = crate::fields_rule::merge_walks(a, b);
    let bc = crate::fields_rule::merge_walks(b, c);
    let left = crate::fields_rule::merge_walks(ab, c);
    let right = crate::fields_rule::merge_walks(a, bc);
    assert(left.memory == right.memory);
    assert(left.too_many == right.too_many);
    assert(left.too_many <==> a.too_many || b.too_many || c.too_many);
    assert(left.memory >= a.memory && left.memory >= b.memory && left.memory >= c.memory);
}

/// Saturation charges never decrease the running memory bound.
fn charges_are_monotone(memory: usize, each: usize, per_byte: usize, consumed: usize)
{
    let after_each = charge_each(memory, each);
    assert(after_each >= memory);
    let after_bytes = charge_bytes(after_each, per_byte, consumed);
    assert(after_bytes >= after_each);
}

/// Repeated-field occurrence limits flag overflow once the counter passes `most`.
fn count_step_detects_limit(prior: usize, most: usize)
    requires prior == most, prior < usize::MAX,
{
    let (next, over) = count_step(prior, most);
    assert(next == prior + 1 && over);
}

/// Two occurrences of the same field spend one shared count, including empty children.
/// Saturation at the machine ceiling never wraps a rejected tag back into budget.
fn counted_siblings(prior: usize, most: usize, each: usize, parent: crate::fields_rule::Walked) {
    let (first, left) = count_step(prior, most);
    let (second, right) = count_step(first, most);
    let partial = crate::fields_rule::merge_walks(parent, crate::fields_rule::Walked { memory: each, too_many: left });
    let total = crate::fields_rule::merge_walks(partial, crate::fields_rule::Walked { memory: each, too_many: right });
    assert(second >= first && first >= prior);
    assert(left ==> right);
    assert(total.too_many <==> parent.too_many || second > most);
    assert(!total.too_many ==> most == usize::MAX || prior as int + 2 <= most);
    assert(total.memory >= parent.memory && total.memory >= each);
}

/// A message field is classified as Map iff its descriptor type is 11 and `map` is true.
fn message_type_distinguishes_map(repeated: bool, size: usize, s: usize, b: usize)
{
    let as_map = field_kind_of(11, true);
    let as_msg = field_kind_of(11, false);
    assert(as_map is Map && as_msg is Message);
    let m = memory_of(as_msg, repeated, size, s, b);
    assert(m.each >= size && m.per_byte == 0);
}

/// M59. A stated home remains present even when it names the destination itself.
fn selector_round_trip<T>(selector: Selector<T>) {
    let (pool, home) = selector_fields(selector);
    let parsed = match home {
        None => None,
        Some(name) => Some(Ok::<T, ()>(name)),
    };
    let restored = read_selector(pool, parsed);
    assert(restored == Ok(selector));
}

/// M59. No malformed home may become direct and no accepted name moves to the other field.
fn selector_reencodes<T, E>(pool: T, authorized: Option<Result<T, E>>) {
    match read_selector(pool, authorized) {
        Ok(route) => {
            let (destination, home) = selector_fields(route);
            assert(destination == pool);
            assert(match authorized {
                None => home is None,
                Some(Ok(name)) => home == Some(name),
                Some(Err(_)) => false,
            });
        },
        Err(reason) => assert(authorized == Some(Err(reason))),
    }
}

/// Sole header check accepts iff exactly one header value is present.
fn sole_header_requires_exactly_one(first: Option<u64>, second: Option<u64>)
{
    let res = check_sole_header(first, second);
    assert(res is Ok <==> first is Some && second is None);
    assert(res matches Ok(value) ==> first == Some(value));
    assert((res matches Err(SoleHeaderFault::Missing)) <==> first is None);
    assert((res matches Err(SoleHeaderFault::Duplicate)) <==> first is Some && second is Some);
}

}

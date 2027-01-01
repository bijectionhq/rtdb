//! The dedicated turn has a single ordered, canonical encoding.
//! Every field, including a zero predecessor and an empty footprint, is present.

use rtdb_storage_encoding::proto_field::{FieldError, end, put_bytes, put_number, put_signed, take_bytes, take_fixed, take_number, take_signed};

use crate::log_record::{invalid, record_step::{Turn, positive_turn_field, turn_tag, turn_kind}, reservation::{ReservationEvent, ReservationRecord}};

fn stock(principal: &[u8; 32], lapse: i64, footprint: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    put_bytes(&mut out, 0x0a, principal);
    put_signed(&mut out, 0x18, lapse);
    put_bytes(&mut out, 0x22, footprint);
    out
}

pub(in crate::log_record) fn encode(record: &ReservationRecord) -> rtdb_value::error::Result<Vec<u8>> {
    let sequence = positive_turn_field(Some(record.sequence))
        .ok_or_else(|| invalid("A dedicated turn requires a sequence above zero"))?;
    let mut out = Vec::new();
    put_number(&mut out, 0x08, sequence);
    put_event(&mut out, &record.event)?;
    Ok(out)
}

fn put_event(out: &mut Vec<u8>, event: &ReservationEvent) -> rtdb_value::error::Result<()> {
    match event {
        ReservationEvent::Reserved { principal, lapse, footprint } => {
            put_bytes(out, turn_tag(Turn::Reserved), &stock(principal, *lapse, footprint));
        }
        ReservationEvent::Ended => put_bytes(out, turn_tag(Turn::Ended), &[]),
        ReservationEvent::Lapsed => put_bytes(out, turn_tag(Turn::Lapsed), &[]),
        ReservationEvent::Redeemed { principal, lapse, footprint, predecessor, attempt, lease_micros } => {
            let lease = positive_turn_field(Some(*lease_micros))
                .ok_or_else(|| invalid("A redemption grants a positive lease"))?;
            let mut body = Vec::new();
            put_bytes(&mut body, 0x0a, &stock(principal, *lapse, footprint));
            put_number(&mut body, 0x10, *predecessor);
            put_bytes(&mut body, 0x1a, attempt);
            put_number(&mut body, 0x20, lease);
            put_bytes(out, turn_tag(Turn::Redeemed), &body);
        }
    }
    Ok(())
}

fn read_stock(body: &[u8]) -> Result<([u8; 32], i64, Vec<u8>), FieldError> {
    let (principal, rest) = take_fixed(body, 0x0a)?;
    let (lapse, rest) = take_signed(rest, 0x18)?;
    let (footprint, rest) = take_bytes(rest, 0x22)?;
    end(rest)?;
    Ok((principal, lapse, footprint.to_vec()))
}

pub(in crate::log_record) fn decode(bytes: &[u8]) -> Result<ReservationRecord, FieldError> {
    let (sequence, rest) = take_number(bytes, 0x08)?;
    let sequence = positive_turn_field(Some(sequence)).ok_or(FieldError::Malformed(0x08))?;
    let tag = rest.first().copied().ok_or(FieldError::Trailing)?;
    let (body, rest) = take_bytes(rest, tag)?;
    end(rest)?;
    let kind = turn_kind(tag, body.is_empty()).ok_or(FieldError::Malformed(tag))?;
    let event = match kind {
        Turn::Reserved => {
            let (principal, lapse, footprint) = read_stock(body)?;
            ReservationEvent::Reserved { principal, lapse, footprint }
        }
        Turn::Ended => ReservationEvent::Ended,
        Turn::Lapsed => ReservationEvent::Lapsed,
        Turn::Redeemed => read_redemption(body)?,
    };
    Ok(ReservationRecord { sequence, event })
}

fn read_redemption(body: &[u8]) -> Result<ReservationEvent, FieldError> {
    let (turn, rest) = take_bytes(body, 0x0a)?;
    let (predecessor, rest) = take_number(rest, 0x10)?;
    let (attempt, rest) = take_fixed(rest, 0x1a)?;
    let (lease, rest) = take_number(rest, 0x20)?;
    end(rest)?;
    let lease_micros = positive_turn_field(Some(lease)).ok_or(FieldError::Malformed(0x20))?;
    let (principal, lapse, footprint) = read_stock(turn)?;
    Ok(ReservationEvent::Redeemed { principal, lapse, footprint, predecessor, attempt, lease_micros })
}

#[cfg(test)]
mod tests {
    use super::*;

    const ENDED: u8 = 0x1a;
    const LAPSED: u8 = 0x22;
    const REDEEMED: u8 = 0x2a;
    use rtdb_storage_encoding::schema::Schema;

    #[test]
    fn replay_requires_a_positive_sequence_and_lease_but_allows_predecessor_zero() {
        let encoded = |sequence: Option<u64>, lease_micros: Option<u64>, width| {
            let mut body = Vec::new();
            put_bytes(&mut body, 0x0a, &stock(&[1; 32], 0, &[]));
            put_number(&mut body, 0x10, 0);
            put_bytes(&mut body, 0x1a, &vec![2; width]);
            if let Some(lease) = lease_micros { put_number(&mut body, 0x20, lease); }
            let mut out = Vec::new();
            if let Some(n) = sequence { put_number(&mut out, 0x08, n); }
            put_bytes(&mut out, REDEEMED, &body);
            out
        };
        let read = |sequence, lease, width| ReservationRecord::try_decode(&encoded(sequence, lease, width));
        for invalid in [None, Some(0)] {
            assert!(read(invalid, Some(1), 32).is_err());
            assert!(read(Some(1), invalid, 32).is_err());
        }
        for width in [31, 33] {
            assert!(read(Some(1), Some(1), width).is_err());
        }
        for (sequence, lease) in [(Some(1), Some(u64::MAX)), (Some(u64::MAX), Some(1))] {
            let record = read(sequence, lease, 32).unwrap();
            assert_eq!(Schema::encode(&record).unwrap(), encoded(sequence, lease, 32));
        }
    }

    #[test]
    fn turn_fields_refuse_padding_unknown_fields_and_repeated_events() {
        for bytes in [
            &[8, 0x81, 0, ENDED, 0][..], &[8, 1, ENDED, 0x80, 0], &[8, 1, ENDED, 0, LAPSED, 0],
            &[8, 1, ENDED, 2, 8, 1], &[8, 1, 0x32, 0], &[8, 1, LAPSED, 0, 8, 1],
        ] {
            assert!(ReservationRecord::try_decode(bytes).is_err());
        }
    }
}

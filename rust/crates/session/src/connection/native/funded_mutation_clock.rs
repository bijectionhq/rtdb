use sha2::{Digest, Sha256};
use rtdb_format::decision_clock::{DecisionObservation, FundedClockSlot};
use rtdb_format::funded_control::FundedControl;
use {rtdb_value::{error::{Anomaly, Result}, id::EntityId, timestamp::Timestamp, position::TxId, value::Value}, rtdb_format::funded_control::FUNDED_RECEIPTS_TABLE};
use rtdb_format::PlacedAttemptScope;

use super::{NativeSession, NativeSessionBackend};

const DOMAIN: &[u8] = b"rtdb.owned/funded-mutation-clock/v1\0";
pub const MAX_FUNDED_MUTATION_CLOCK_TOKEN_BYTES: usize = 1024;

/// An authenticated offer for exactly one registered receipt coordinate.
/// The host has to retain this offer in its Original reservation before preparing work.
pub struct FundedMutationClock {
    pub slot: FundedClockSlot,
    receipt: String,
    fingerprint: [u8; 32],
    booking: [u8; 32],
}

impl FundedMutationClock {
    pub fn admits_terminal(&self, controls: &[FundedControl]) -> bool {
        let mut written = controls.iter().filter(|control| {
            control.table().table == FUNDED_RECEIPTS_TABLE && !control.is_check()
        });
        let Some(terminal) = written.next() else { return false; };
        written.next().is_none() && terminal.expected().is_none()
            && matches!(terminal.id(), EntityId::String(id) if id == &self.receipt)
            && terminal.replacement().is_some_and(|row| {
                matches!(row.get("fingerprint"), Some(Value::Binary(fingerprint))
                    if fingerprint.as_slice() == self.fingerprint.as_slice())
                    && matches!(row.get("funded_clock"), Some(Value::Binary(original))
                        if original.as_slice() == self.terminal_evidence().as_slice())
            })
    }

    fn terminal_evidence(&self) -> [u8; 40] {
        let mut bytes = [0; 40];
        bytes[..8].copy_from_slice(&self.slot.reading.0.to_be_bytes());
        bytes[8..].copy_from_slice(&self.booking);
        bytes
    }
}

impl<B: NativeSessionBackend> NativeSession<B> {
    pub fn seal_funded_mutation_clock(
        &self, slot: FundedClockSlot, receipt: &str, fingerprint: [u8; 32],
    ) -> Result<String> {
        let owner = self.state.user().filter(|owner| !owner.is_empty() && owner.len() <= 128)
            .ok_or_else(invalid)?;
        if !valid_receipt(receipt) || fingerprint == [0; 32] { return Err(invalid()); }
        self.service.with_receipt(|authority| {
            let codec = authority.codec().ok_or_else(invalid)?;
            let mut bytes = DOMAIN.to_vec();
            bytes.extend(codec.scope().encode());
            bytes.extend(slot.through.0.to_be_bytes());
            bytes.extend(slot.reading.0.to_be_bytes());
            bytes.extend(slot.issued.encode());
            bytes.extend(fingerprint);
            bytes.push(owner.len() as u8);
            bytes.extend(owner.as_bytes());
            bytes.extend(receipt.as_bytes());
            let token = codec.seal_range(&bytes)?;
            if token.len() > MAX_FUNDED_MUTATION_CLOCK_TOKEN_BYTES { return Err(invalid()); }
            Ok(token)
        })
    }

    pub fn open_funded_mutation_clock(&self, token: &str) -> Result<FundedMutationClock> {
        if token.len() > MAX_FUNDED_MUTATION_CLOCK_TOKEN_BYTES { return Err(invalid()); }
        self.service.with_receipt(|authority| {
            let codec = authority.codec().ok_or_else(invalid)?;
            let bytes = codec.open_range(token)?;
            let body = bytes.strip_prefix(DOMAIN).ok_or_else(invalid)?;
            let (scope, body) = body.split_first_chunk::<40>().ok_or_else(invalid)?;
            let (through, body) = body.split_first_chunk::<8>().ok_or_else(invalid)?;
            let (reading, body) = body.split_first_chunk::<8>().ok_or_else(invalid)?;
            let (evidence, body) = body.split_first_chunk::<40>().ok_or_else(invalid)?;
            let (fingerprint, body) = body.split_first_chunk::<32>().ok_or_else(invalid)?;
            let (&length, body) = body.split_first().ok_or_else(invalid)?;
            let (owner, receipt) = body.split_at_checked(usize::from(length)).ok_or_else(invalid)?;
            let owner = std::str::from_utf8(owner).map_err(|_| invalid())?;
            let receipt = std::str::from_utf8(receipt).map_err(|_| invalid())?;
            let original = PlacedAttemptScope::decode(scope)?;
            let current = codec.scope();
            let through = TxId(i64::from_be_bytes(*through));
            let reading = Timestamp(i64::from_be_bytes(*reading));
            let issued = DecisionObservation::decode(evidence)?;
            if !current.same_history(original) || original.writer_epoch() > current.writer_epoch()
                || self.state.user() != Some(owner) || *fingerprint == [0; 32]
                || !valid_receipt(receipt) || through.0 < 0
                || !rtdb_cell::database_handle::decision_clock::matches_funded_reading(issued, reading)
            {
                return Err(invalid());
            }
            Ok(FundedMutationClock { slot: FundedClockSlot { through, reading, issued, funded: true },
                receipt: receipt.to_owned(), fingerprint: *fingerprint, booking: Sha256::digest(token.as_bytes()).into() })
        })
    }
}

fn valid_receipt(receipt: &str) -> bool {
    !receipt.is_empty() && receipt.len() <= 256 && receipt.is_ascii() && !receipt.bytes().any(|b| b.is_ascii_control())
}

fn invalid() -> Anomaly {
    Anomaly::incorrect("rtdb.owned/funded-mutation-clock", "The funded mutation clock offer does not match its original request")
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::ordered::StructFields;

    #[test]
    fn requires_exactly_the_original_create_only_terminal() -> Result<()> {
        let issued = DecisionObservation { domain: [7; 16], epoch: 1, sequence: 1, instant: Timestamp(300_000) };
        let slot = FundedClockSlot { through: TxId(4), reading: Timestamp(1_000_000), issued, funded: true };
        let offer = FundedMutationClock { slot, receipt: "original".into(), fingerprint: [9; 32], booking: [31; 32] };
        let scope = PlacedAttemptScope::new("history", 1)?;
        let row = |id: &str, digest: [u8; 32]| StructFields::from([
            ("_id".into(), Value::Utf8(id.into())),
            ("fingerprint".into(), Value::Binary(digest.to_vec())),
            ("funded_clock".into(), Value::Binary(offer.terminal_evidence().to_vec())),
        ]);
        let original = FundedControl::new(FUNDED_RECEIPTS_TABLE, scope, None, row("original", [9; 32]), false)?;
        let substituted = FundedControl::new(FUNDED_RECEIPTS_TABLE, scope, None, row("original", [8; 32]), false)?;
        let mut foreign_booking = row("original", [9; 32]);
        foreign_booking.insert("funded_clock".into(), Value::Binary(vec![41; 40]));
        let foreign_booking = FundedControl::new(FUNDED_RECEIPTS_TABLE, scope, None, foreign_booking, false)?;
        assert!(!offer.admits_terminal(&[foreign_booking]));
        assert!(offer.admits_terminal(std::slice::from_ref(&original)));
        assert!(!offer.admits_terminal(std::slice::from_ref(&substituted)));
        assert!(!offer.admits_terminal(&[original, substituted]));
        Ok(())
    }
}

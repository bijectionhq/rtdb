//! The bytes of an encoded reply, charged to the budget of the read for as long as anything holds them.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod room_step;

use std::{io::{self, Write}, sync::Arc};

use bytes::Bytes;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::error::{Anomaly, Result};

/// Room for a stream while it is written. Each growth is charged before it is allocated.
pub(super) struct ReplyBytes {
    data: Vec<u8>,
    /// `None` for a writer without a budget, such as a client's.
    charge: Option<Arc<MemoryReservation>>,
    refused: Option<Anomaly>,
}

struct Charged { data: Vec<u8>, _charge: Arc<MemoryReservation> }

impl AsRef<[u8]> for Charged { fn as_ref(&self) -> &[u8] { &self.data } }

impl ReplyBytes {
    pub fn new(memory: Option<&Arc<MemoryBudget>>) -> Result<Self> {
        Ok(Self { data: Vec::new(), charge: memory.map(|memory| memory.reserve(0)).transpose()?, refused: None })
    }

    /// The refusal of the budget that ended the writing, if one did.
    pub fn refused(&mut self) -> Option<Anomaly> { self.refused.take() }

    /// The bytes with their charge, which goes back when the last handle of them is dropped.
    pub fn into_bytes(self) -> Bytes {
        match self.charge {
            Some(charge) => Bytes::from_owner(Charged { data: self.data, _charge: charge }),
            None => Bytes::from(self.data),
        }
    }

    fn make_room(&mut self, more: usize) -> Result<()> {
        let Some(charge) = &mut self.charge else { return Ok(()); };
        let Some((minimum, preferred)) = room_step::growth(self.data.len(), self.data.capacity(), more) else {
            return Ok(());
        };
        // The old room is held beside the new one while its bytes move.
        let memory = charge.budget();
        let reserved = memory.try_reserve(preferred.total);
        let (room, next) = match room_step::replacement(minimum, preferred, reserved) {
            room_step::Replacement::Charged(room, next) => (room, next),
            room_step::Replacement::Retry(room) => {
                let next = memory.reserve(room.total)?;
                (room, next)
            }
        };
        self.data.reserve_exact(room.additional);
        *charge = next;
        Ok(())
    }
}

impl Write for ReplyBytes {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if let Err(refused) = self.make_room(bytes.len()) {
            self.refused = Some(refused);
            return Err(io::Error::other("the reply does not fit the memory of its read"));
        }
        self.data.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> { Ok(()) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn growth_retries_the_minimum_while_the_old_charge_is_held() {
        let memory = MemoryBudget::new(17);
        let mut reply = ReplyBytes::new(Some(&memory)).unwrap();
        reply.write_all(&[1; 8]).unwrap();
        reply.write_all(&[2]).unwrap();
        assert_eq!(memory.used_bytes(), 9);
        assert!(reply.write_all(&[3]).is_err());
        assert_eq!(memory.used_bytes(), 9);
        assert_eq!(reply.into_bytes().as_ref(), &[1, 1, 1, 1, 1, 1, 1, 1, 2]);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn growth_charges_the_whole_new_buffer_and_reserves_only_the_difference() {
        assert!(room_step::growth(5, 8, 3).is_none());
        let (minimum, preferred) = room_step::growth(5, 8, 4).unwrap();
        assert_eq!((minimum.total, minimum.additional), (9, 4));
        assert_eq!((preferred.total, preferred.additional), (16, 11));
        let (minimum, preferred) = room_step::growth(usize::MAX - 1, usize::MAX - 1, 2).unwrap();
        assert_eq!((minimum.total, preferred.total), (usize::MAX, usize::MAX));
        assert_eq!((minimum.additional, preferred.additional), (1, 1));
    }

    #[test]
    fn a_reply_is_charged_until_its_last_handle_is_dropped() {
        let memory = MemoryBudget::new(1 << 10);
        let mut reply = ReplyBytes::new(Some(&memory)).unwrap();
        for _ in 0..30 { reply.write_all(&[7; 10]).unwrap(); }
        let bytes = reply.into_bytes();
        let part = bytes.slice(290..);
        assert_eq!((bytes.len(), part.as_ref()), (300, [7; 10].as_slice()));
        assert!(memory.used_bytes() >= 300);
        drop(bytes);
        assert!(memory.used_bytes() >= 300);
        drop(part);
        assert_eq!(memory.used_bytes(), 0);

        let mut reply = ReplyBytes::new(Some(&memory)).unwrap();
        assert!(reply.write_all(&[7; 1025]).is_err() && reply.refused().is_some());
        drop(reply);
        assert_eq!(memory.used_bytes(), 0);
    }
}

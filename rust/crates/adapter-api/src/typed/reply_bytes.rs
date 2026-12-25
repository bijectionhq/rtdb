//! The bytes of an encoded reply, charged to the budget of the read for as long as anything holds them.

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
        let needed = self.data.len().saturating_add(more);
        let Some(charge) = &mut self.charge else { return Ok(()); };
        if needed <= self.data.capacity() { return Ok(()); }
        // The old room is held beside the new one while its bytes move.
        let memory = charge.budget();
        let doubled = needed.max(self.data.capacity().saturating_mul(2));
        let (room, next) = match memory.try_reserve(doubled) {
            Some(next) => (doubled, next),
            None => (needed, memory.reserve(needed)?),
        };
        self.data.reserve_exact(room - self.data.len());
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

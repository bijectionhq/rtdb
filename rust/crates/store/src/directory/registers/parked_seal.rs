//! `parked-seal/<cell>/<db>`: evidence of a database's newest parked end, kept before the parker drops the segment.
//! The parker keeps the full genesis with a writer seal, or the Sealed checkpoint with its keeper certificate chains.

use serde::{Deserialize, Serialize};

use super::{Db, SEAL_REGISTER_FORMAT, cas_at, component, read_at};
use crate::directory::Cell;
use crate::directory::RegisterObjects;
use crate::{PutOutcome};

use {rtdb_value::error::Result, rtdb_types::fence_backed::FenceBacked};

/// The evidence retained at the parked head's epoch.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ParkedSeal {
    Exact { writer_epoch: u64, sealed: Vec<u8> },
    FenceBacked(FenceBacked),
}

impl ParkedSeal {
    fn writer_epoch(&self) -> u64 {
        match self {
            Self::Exact { writer_epoch, .. } => *writer_epoch,
            Self::FenceBacked(evidence) => evidence.writer_epoch,
        }
    }
}

pub struct ParkedSealRegisters<'a> {
    pub(super) store: &'a RegisterObjects,
}

impl ParkedSealRegisters<'_> {
    pub fn parked_seal_key(cell: &Cell, db: Db) -> Result<String> {
        component("cell", cell.as_str())?;
        Ok(format!("parked-seal/{cell}/{db}"))
    }

    /// The seal kept at `db`'s newest park, if any.
    pub async fn parked_seal(&self, cell: &Cell, db: Db) -> Result<Option<ParkedSeal>> {
        Ok(read_at::<ParkedSeal>(self.store, &Self::parked_seal_key(cell, db)?, SEAL_REGISTER_FORMAT).await?.map(|kept| kept.value))
    }

    /// Keeps `seal` for `db`, replacing the previous park's. A racing write refuses: the parker retries its park.
    pub async fn keep_parked_seal(&self, cell: &Cell, db: Db, seal: &ParkedSeal) -> Result<PutOutcome> {
        let key = Self::parked_seal_key(cell, db)?;
        let observed = read_at::<ParkedSeal>(self.store, &key, SEAL_REGISTER_FORMAT).await?;
        if let Some(kept) = &observed {
            if kept.value == *seal { return Ok(PutOutcome::Applied(kept.tag.clone())); }
            if kept.value.writer_epoch() >= seal.writer_epoch() { return Ok(PutOutcome::Conflict); }
        }
        cas_at(self.store, &key, observed.as_ref().map(|kept| &kept.tag), seal, SEAL_REGISTER_FORMAT).await
    }

    pub async fn forget(&self, cell: &Cell, db: Db) -> Result<()> {
        self.store.delete(&Self::parked_seal_key(cell, db)?).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::tests::{db, registers};

    #[tokio::test]
    async fn a_later_park_replaces_the_kept_seal() {
        let registers = registers();
        let cell = Cell::new("cell");
        assert_eq!(registers.parked_seals().parked_seal(&cell, db(1)).await.unwrap(), None);
        let older = ParkedSeal::Exact { writer_epoch: 1, sealed: vec![1] };
        let newer = ParkedSeal::FenceBacked(FenceBacked { writer_epoch: 2, checkpoint: vec![2] });
        for seal in [&older, &newer] {
            let put = registers.parked_seals().keep_parked_seal(&cell, db(1), seal).await.unwrap();
            assert!(matches!(put, PutOutcome::Applied(_)));
            assert_eq!(registers.parked_seals().parked_seal(&cell, db(1)).await.unwrap().as_ref(), Some(seal));
        }
        assert_eq!(registers.parked_seals().keep_parked_seal(&cell, db(1), &older).await.unwrap(), PutOutcome::Conflict);
        assert_eq!(registers.parked_seals().parked_seal(&cell, db(1)).await.unwrap(), Some(newer));
    }

    #[test]
    fn the_old_parked_seal_format_is_refused() {
        let old = br#"{"format":1,"value":{"sealed":[1]}}"#;
        assert_eq!(super::super::decode_at::<ParkedSeal>(SEAL_REGISTER_FORMAT, old).unwrap_err().code,
            "rtdb.directory/format-unsupported");
    }
}

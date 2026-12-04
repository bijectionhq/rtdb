//! `parked-seal/<cell>/<db>`: the exact seal of the batch ending at a database's newest parked end, with its segment
//! genesis, kept by the node that parked it before it drops the segment.
//!
//! A parked head's checkpoint carries the writer's seal at its end but only the segment's header; the genesis that a
//! self-contained seal inlines goes with the segment. The parker keeps both, replacing the previous park's, so a
//! terminal seal or a fork at that end carries an exact seal after the drop.

use serde::{Deserialize, Serialize};

use super::{Db, cas, component, read};
use crate::directory::Cell;
use crate::directory::store::{ConditionalStore, Put};
use rtdb_types::Result;

/// The value of `parked-seal/<cell>/<db>`: a writer seal with its segment genesis, as `rtdb_types::writer_seal::WriterSeal::bytes`
/// encodes them.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParkedSeal {
    pub sealed: Vec<u8>,
}

pub struct ParkedSealRegisters<'a> {
    pub(super) store: &'a dyn ConditionalStore,
}

impl ParkedSealRegisters<'_> {
    pub fn parked_seal_key(cell: &Cell, db: Db) -> Result<String> {
        component("cell", cell.as_str())?;
        Ok(format!("parked-seal/{cell}/{db}"))
    }

    /// The seal kept at `db`'s newest park, if any.
    pub async fn parked_seal(&self, cell: &Cell, db: Db) -> Result<Option<ParkedSeal>> {
        Ok(read::<ParkedSeal>(self.store, &Self::parked_seal_key(cell, db)?).await?.map(|kept| kept.value))
    }

    /// Keeps `seal` for `db`, replacing the previous park's. A racing write refuses: the parker retries its park.
    pub async fn keep_parked_seal(&self, cell: &Cell, db: Db, seal: &ParkedSeal) -> Result<Put> {
        let key = Self::parked_seal_key(cell, db)?;
        let observed = read::<ParkedSeal>(self.store, &key).await?;
        cas(self.store, &key, observed.as_ref().map(|kept| &kept.tag), seal).await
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
        for sealed in [vec![1], vec![2]] {
            let put = registers.parked_seals().keep_parked_seal(&cell, db(1), &ParkedSeal { sealed: sealed.clone() }).await.unwrap();
            assert!(matches!(put, Put::Applied(_)));
            assert_eq!(registers.parked_seals().parked_seal(&cell, db(1)).await.unwrap(), Some(ParkedSeal { sealed }));
        }
    }
}

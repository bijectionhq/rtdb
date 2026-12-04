use rtdb_types::{Anomaly, AnomalyCategory, Result, WRITER_QUARANTINED};
use serde::{Deserialize, Serialize};

use super::{Db, cas, component, read};
use crate::{Cell, ConditionalStore};

/// Evidence for the first reported equivocation of a database. The byte strings use Logkeeper's canonical codecs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuarantineRecord {
    pub genesis: Vec<u8>,
    pub held: Option<Vec<u8>>,
    pub sent: Vec<u8>,
}

pub fn quarantined(db: Db) -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, WRITER_QUARANTINED,
        format!("Database {db} is quarantined after a writer equivocation"))
}

pub struct QuarantineRegisters<'a> {
    pub(super) store: &'a dyn ConditionalStore,
}

impl QuarantineRegisters<'_> {
    fn key(cell: &Cell, db: Db) -> Result<String> {
        component("cell", cell.as_str())?;
        Ok(format!("quarantine/{cell}/{db}"))
    }

    pub async fn quarantine(&self, cell: &Cell, db: Db) -> Result<Option<QuarantineRecord>> {
        Ok(read::<QuarantineRecord>(self.store, &Self::key(cell, db)?).await?.map(|record| record.value))
    }

    pub async fn require_clear(&self, cell: &Cell, db: Db) -> Result<()> {
        if self.quarantine(cell, db).await?.is_some() {
            return Err(quarantined(db));
        }
        Ok(())
    }

    pub async fn record(&self, cell: &Cell, db: Db, incident: &QuarantineRecord) -> Result<()> {
        cas(self.store, &Self::key(cell, db)?, None, incident).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::tests::{db, registers};

    #[tokio::test]
    async fn quarantine_keeps_the_first_incident_and_refuses_a_later_attempt() {
        let registers = registers();
        let cell = Cell::new("cell");
        let quarantines = registers.quarantines();
        let incident = QuarantineRecord { genesis: vec![1], held: Some(vec![2]), sent: vec![3] };
        quarantines.require_clear(&cell, db(1)).await.unwrap();
        quarantines.record(&cell, db(1), &incident).await.unwrap();
        quarantines.record(&cell, db(1), &QuarantineRecord { held: None, ..incident.clone() }).await.unwrap();
        assert_eq!(quarantines.quarantine(&cell, db(1)).await.unwrap(), Some(incident));
        assert_eq!(quarantines.require_clear(&cell, db(1)).await.unwrap_err().code, WRITER_QUARANTINED);
        quarantines.require_clear(&cell, db(2)).await.unwrap();
    }

    #[test]
    fn a_quarantine_with_an_unknown_register_format_is_refused() {
        let bytes = br#"{"format":0,"value":{"genesis":[1],"held":null,"sent":[2]}}"#;
        let refused = super::super::decode::<QuarantineRecord>(bytes).unwrap_err();
        assert_eq!(refused.code, "rtdb.directory/format-unsupported");
    }
}

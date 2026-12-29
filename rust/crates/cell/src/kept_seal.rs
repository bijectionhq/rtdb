//! The receipt that a standing names by its digest. The cell keeps it in the register of the parks.

use rtdb_cell_registers::{
    records::{ControlRecords, ParkedSeal},
    standing::{EvidenceDigest, KeptSeal},
};
use rtdb_log::errors::{EVIDENCE_MISSING, HEAD_MOVED};
use rtdb_store::register::{CasOutcome, Cell, Db};
use rtdb_value::error::{Anomaly, Result};

/// Keeps `seal` and answers the name that a standing holds of it. It comes before the write of the standing that names it.
/// A write that then fails leaves a register that the disposal of the database deletes. A later writer that parked wins.
pub async fn keep(records: &ControlRecords, cell: &Cell, db: Db, seal: &ParkedSeal) -> Result<EvidenceDigest> {
    match records.keep_parked_seal(cell, db, seal).await? {
        CasOutcome::Applied(_) => Ok(seal.sealed.digest()),
        CasOutcome::Conflict => Err(Anomaly::from_code(HEAD_MOVED, format!("A later writer of {db} kept the receipt of its own park"))),
    }
}

/// The receipt that a standing names. A missing or replaced one is refused, and never reads as a cut without a receipt.
pub async fn read(records: &ControlRecords, cell: &Cell, db: Db, named: Option<EvidenceDigest>) -> Result<Option<KeptSeal>> {
    let Some(named) = named else { return Ok(None) };
    records.named_seal(cell, db, named).await?.map(Some)
        .ok_or_else(|| Anomaly::from_code(EVIDENCE_MISSING, format!("The receipt that the standing of {db} names is not kept")))
}

#[cfg(test)]
mod tests {
    use rtdb_cell_registers::standing::{ParkedCut, Standing, SuspensionId, SuspensionParty};
    use rtdb_storage_encoding::coord::Version;

    use super::*;

    fn park(writer_epoch: u64, byte: u8) -> ParkedSeal {
        ParkedSeal { writer_epoch, sealed: KeptSeal::decode(&[0, 0, 0, 0, 0, 0, 0, 7, byte]).unwrap() }
    }

    async fn stand(records: &ControlRecords, cell: &Cell, db: Db, next: &Standing) {
        let prior = records.read_standing(cell, db).await.unwrap().unwrap();
        records.replace_standing(cell, &prior, next).await.unwrap().applied().unwrap();
    }

    #[tokio::test]
    async fn a_standing_never_reads_the_receipt_of_another_park() {
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let (cell, db) = (Cell::new("c1"), Db(uuid::Uuid::from_u128(1)));
        assert_eq!(read(&records, &cell, db, None).await.unwrap(), None);
        let first = keep(&records, &cell, db, &park(1, 1)).await.unwrap();
        assert_eq!(read(&records, &cell, db, Some(first)).await.unwrap(), Some(park(1, 1).sealed));
        let second = keep(&records, &cell, db, &park(2, 2)).await.unwrap();
        assert_eq!(read(&records, &cell, db, Some(second)).await.unwrap(), Some(park(2, 2).sealed));
        assert_eq!(read(&records, &cell, db, Some(first)).await.unwrap_err().code, EVIDENCE_MISSING, "no standing names it");
        assert_eq!(keep(&records, &cell, db, &park(1, 1)).await.unwrap_err().code, HEAD_MOVED);
    }

    #[tokio::test]
    async fn the_receipt_of_a_suspension_fence_outlives_every_park_under_the_suspension() {
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let (cell, db) = (Cell::new("c1"), Db(uuid::Uuid::from_u128(1)));
        let serving = Standing::default();
        records.create_standing(&cell, db, &serving).await.unwrap().applied().unwrap();
        let fence = keep(&records, &cell, db, &park(1, 1)).await.unwrap();
        let identity = SuspensionId {
            database_id: db.0, writer_epoch: 1, retry_key: vec![7; 16], began_by: SuspensionParty::caller("owner"),
        };
        let cut = ParkedCut { head_position: 7, head_version: 1, time_micros: Some(1), frame_digest: Some([7; 32]) }.suspended_at(Version(7));
        stand(&records, &cell, db, &serving.suspend_at(identity, cut, Some(fence)).unwrap()).await;

        let erased = keep(&records, &cell, db, &park(2, 2)).await.unwrap();
        let again = keep(&records, &cell, db, &park(3, 3)).await.unwrap();
        assert_eq!(keep(&records, &cell, db, &park(3, 3)).await.unwrap(), again, "a lost reply is asked again");
        assert_eq!(read(&records, &cell, db, Some(fence)).await.unwrap(), Some(park(1, 1).sealed));
        assert_eq!(read(&records, &cell, db, Some(again)).await.unwrap(), Some(park(3, 3).sealed));
        assert_eq!(read(&records, &cell, db, Some(erased)).await.unwrap_err().code, EVIDENCE_MISSING);

        stand(&records, &cell, db, &serving).await;
        keep(&records, &cell, db, &park(4, 4)).await.unwrap();
        assert_eq!(read(&records, &cell, db, Some(fence)).await.unwrap_err().code, EVIDENCE_MISSING, "the suspension ended");
    }
}

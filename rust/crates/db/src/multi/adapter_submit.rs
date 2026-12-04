//! The adapter's submit and handoff: the entry points a route calls, over this database's ordered transaction pipeline.
//!
//! A submission is one adapter operation under its principal-scoped key, so an identical retry returns the original
//! receipt. It applies only while the writer binding's epoch is this database's writer epoch at the ordered append:
//! the check runs under the database's lock, and the append itself is fenced by the keepers under that writer epoch.

use logkeeper_contract::{BatchSeal, Lsn, Refusal, SegmentGenesis};
use rtdb_index::head::Cut;
use rtdb_tx::{adapter, transact::{Receipt, Transact}};
use rtdb_types::{ADAPTER_FENCED, Anomaly, AnomalyCategory, Result, kernel::DatabaseId};

use crate::log_entry::RecordLog;

use super::{pipeline::{Writes, WriteView}, Role, no_writer, park::fenced_end, seat::{SeatLifecycle, Seating, write_anomaly}};

/// The writer an adapter exchange binds to at admission: the log it appends to and its writer epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdapterWriter {
    pub db_log: DatabaseId,
    pub epoch: u64,
}

/// A departing writer's handoff: the epoch it departs from, the cut its last batch committed at, and what the successor's
/// seal needs.
///
/// The seal is the cell lifecycle's planned move on the successor node: its seal of the head register at `version`
/// to `Hot{successor}`, which installs head version `version + 1` as the successor's epoch, then
/// `SeatLifecycle::open_writer` on the `Won` that seal returns. A seal expecting any other version fails, so no other
/// seal lands between this handoff and that one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdapterHandoff {
    pub epoch: u64,
    pub cut: Cut,
    /// The head register's version this writer's seat stands at: the version the successor's seal expects.
    pub version: u64,
    /// The departing writer's key, the `writer` of the `Hot` head the successor's seal replaces.
    pub last_writer: [u8; 32],
}

/// The writer's own evidence of its committed tip: the genesis of the segment it writes, and its seal of the tip, or none
/// while it has appended nothing to that segment, whose genesis then names the history below it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WriterSeal {
    pub genesis: SegmentGenesis,
    pub seal: Option<BatchSeal>,
}

impl WriterSeal {
    /// `genesis length u32 ‖ SegmentGenesis::bytes ‖ BatchSeal::put`, for a seal kept beside a receipt; `None` without a seal.
    pub fn bytes(&self) -> Option<Vec<u8>> {
        let seal = self.seal.as_ref()?;
        let genesis = self.genesis.bytes();
        let mut out = Vec::with_capacity(4 + genesis.len() + logkeeper_contract::BATCH_SEAL_BYTES);
        out.extend_from_slice(&u32::try_from(genesis.len()).ok()?.to_be_bytes());
        out.extend_from_slice(&genesis);
        seal.put(&mut out);
        Some(out)
    }

    /// The seal [`Self::bytes`] encoded.
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let (length, rest) = bytes.split_first_chunk::<4>()?;
        let (genesis, seal) = rest.split_at_checked(usize::try_from(u32::from_be_bytes(*length)).ok()?)?;
        Some(Self { genesis: SegmentGenesis::decode(genesis)?, seal: Some(BatchSeal::decode(seal)?) })
    }
}

fn fenced(current: Option<u64>) -> Anomaly {
    let error = Anomaly::new(AnomalyCategory::Conflict, ADAPTER_FENCED, "The adapter writer binding was superseded");
    match current {
        Some(epoch) => error.with_context("epoch", epoch.into()),
        None => error,
    }
}

fn frame_unavailable() -> Anomaly {
    Anomaly::new(AnomalyCategory::NotFound, "rtdb.adapter/frame-unavailable", "The log no longer retains the frame at the cut")
}

impl SeatLifecycle<'_> {
    /// Hands the writer epoch off from `from_epoch`, or the current epoch when none is named: flushes and publishes
    /// the head, fences this writer's own segment as [`SeatLifecycle::fence_for_move`] does, then withdraws this
    /// database's writer so no submission bound to the departing epoch applies here again. The successor seals its
    /// epoch through the cell lifecycle, as [`AdapterHandoff`] describes; the fence lets its seal land at once rather
    /// than after the keepers find this writer silent. The database is then [`crate::SeatStatus::handed_off`].
    pub async fn adapter_handoff(&mut self, from_epoch: Option<u64>) -> Result<AdapterHandoff> {
        self.database.refresh().await?;
        let epoch = match self.database.role() {
            Role::Writer(current) => current.0,
            Role::Follower => return Err(no_writer()),
        };
        if from_epoch.is_some_and(|from| from != epoch) {
            return Err(fenced(Some(epoch)));
        }
        self.database.flush_writer().park().await?;
        let seat = self.database.db_log.seat().cloned().ok_or_else(no_writer)?;
        fenced_end(seat.log.verifier.as_ref(), &seat.segment(),
            seat.log.maintenance.fence(&seat.segment()).await.map_err(write_anomaly)?)?;
        let cut = self.database.head().cut();
        let version = super::seat::seat_version(&seat).await?.0;
        let last_writer = seat.segment().genesis.writer;
        self.database.seat_state.epoch = None;
        self.database.writes().withdraw_writer();
        self.database.seat_state.seating = Seating::HandedOff;
        Ok(AdapterHandoff { epoch, cut, version, last_writer })
    }
}

impl Writes<'_> {
    /// The writer this database appends as, for an exchange to bind; refuses `rtdb/no-writer` on a follower.
    pub async fn adapter_writer(&mut self) -> Result<AdapterWriter> {
        self.database.refresh().await?;
        match self.database.role() {
            Role::Writer(epoch) => Ok(AdapterWriter { db_log: adapter::log_database_id(self.database.database_id()), epoch: epoch.0 }),
            Role::Follower => Err(no_writer()),
        }
    }

    /// Resolves one submission by `principal` under the writer epoch its exchange bound.
    /// Refuses [`ADAPTER_FENCED`] once that epoch no longer holds this database's writer epoch.
    pub async fn adapter_submit(&mut self, epoch: u64, principal: [u8; 32], submit: adapter::Submit) -> Result<Receipt> {
        self.database.refresh().await?;
        self.database.write_view().require_adapter_epoch(epoch)?;
        self.transact(&Transact::adapter(principal, submit)).await
    }
}

impl WriteView<'_> {
    /// The digest named by the applied adapter receipt at `position`, or the stored frame for other cuts.
    /// Refuses `rtdb.adapter/frame-unavailable` once the log is trimmed below it.
    pub async fn adapter_frame_digest(&self, position: u64) -> Result<[u8; 32]> {
        let state = self.database.state();
        let lsn = state.coordinates.lsn(position)?;
        if lsn < state.log_floor || lsn > state.head {
            return Err(frame_unavailable());
        }
        let page = self.database.db_log.read(lsn).await.map_err(rtdb_log::db_log::db_log_error)?;
        let (_, bytes) = page.records.into_iter().find(|(at, _)| *at == lsn).ok_or_else(frame_unavailable)?;
        if let rtdb_format::db_log::Record::Tx { payload, .. } = self.database.db_log.decode(lsn, &bytes)?.record
            && let rtdb_tx::transact::TransactionRecord::Tx(tx) = rtdb_tx::transact::TransactionRecord::decode(&payload)?
            && let Some(adapter::Evidence::Applied { batch_digest, .. }) = tx.receipt().adapter
        {
            return Ok(batch_digest);
        }
        Ok(rtdb_fold::digest::stored_frame_digest(&bytes))
    }

    /// The writer's seal of the committed tip, signed now under its segment's key: no keeper is asked. `None` on a
    /// database whose writer this node does not hold.
    pub async fn tip_seal(&self) -> Result<Option<WriterSeal>> {
        let Some(seat) = self.database.db_log.seat() else { return Ok(None) };
        let genesis = seat.segment().genesis;
        let head = self.database.state().head;
        if head < genesis.base {
            return Ok(Some(WriterSeal { genesis, seal: None }));
        }
        let seal = seat.writer.committed_seal(head).await
            .map_err(|error| rtdb_log::db_log::db_log_error(rtdb_log::db_log::log_error(error)))?;
        Ok(Some(WriterSeal { genesis, seal: Some(seal) }))
    }

    /// The writer's seal of the batch that ends at `position`, which verifies on its own with its genesis however long
    /// after the segment is dropped. `None` where this node cannot sign it: it holds no writer, the position lies outside
    /// its segment's committed batches or inside a batch, or the writer no longer keeps that batch end.
    pub async fn exact_seal(&self, position: u64) -> Result<Option<WriterSeal>> {
        let Some(seat) = self.database.db_log.seat() else { return Ok(None) };
        let genesis = seat.segment().genesis;
        let at = Lsn(position);
        if at < genesis.base || at > self.database.state().head {
            return Ok(None);
        }
        match seat.writer.committed_seal(at).await {
            Ok(seal) => Ok(Some(WriterSeal { genesis, seal: Some(seal) })),
            Err(Refusal::NotFound | Refusal::Uncommitted { .. } | Refusal::Fenced | Refusal::NotWriter) => Ok(None),
            Err(error) => Err(rtdb_log::db_log::db_log_error(rtdb_log::db_log::log_error(error))),
        }
    }

    /// With `exact`, the seal of the batch an applied adapter receipt under `key` committed, kept beside the receipt
    /// (SEALREC-v1). The first answer signs it, since a submission applied now ends its own batch, and keeps it before
    /// replying; a resend answers the kept seal whatever happened to the segment since. `None` only for a resend whose
    /// first answer kept none and whose batch the writer no longer holds.
    pub async fn adapter_seal(&self, receipt: &Receipt, key: &[u8], exact: bool) -> Result<Option<WriterSeal>> {
        use crate::domain::receipt_seals;

        if !exact || !matches!(receipt.adapter, Some(adapter::Evidence::Applied { .. })) {
            return Ok(None);
        }
        let site = self.database.erasure().erase_site();
        let (store, domain, database) = (site.store.as_ref(), site.domain.as_str(), site.database);
        let kept = |bytes: bytes::Bytes| WriterSeal::decode(&bytes)
            .ok_or_else(|| Anomaly::fault("rtdb.adapter/kept-seal", "An adapter receipt's kept seal does not decode"));
        if let Some(bytes) = receipt_seals::seal(store, domain, database, receipt.system_time, key).await? {
            return kept(bytes).map(Some);
        }
        let Some(seal) = self.exact_seal(receipt.basis.position()).await? else {
            if !receipt.replayed {
                return Err(Anomaly::fault("rtdb.adapter/submit-unsealed", "An adapter submit did not end its own batch, so its writer cannot seal it"));
            }
            return Ok(None);
        };
        let bytes = seal.bytes().ok_or_else(|| Anomaly::fault("rtdb.adapter/kept-seal", "An exact seal carries no seal"))?;
        let publication = self.database.erasure().erase_publication();
        receipt_seals::record_seal(publication.store.as_ref(), domain, database, receipt.system_time, key, bytes::Bytes::from(bytes)).await?;
        publication.keys.publish().await?;
        let bytes = receipt_seals::seal(store, domain, database, receipt.system_time, key).await?
            .ok_or_else(|| Anomaly::fault("rtdb.adapter/kept-seal", "An adapter receipt's kept seal does not read back"))?;
        kept(bytes).map(Some)
    }

    /// Deletes the kept seals of every hour whose receipts have all expired, by the keeper-witnessed lower bound on now
    /// and the receipts' retention, as a retry of them would be refused `KeyExpired`. Returns how many it deleted.
    pub async fn sweep_kept_seals(&self) -> Result<usize> {
        let head = self.database.head();
        let Some(lo) = head.meta.witnessed_lo() else { return Ok(0) };
        let retention = rtdb_tx::transact::adapter_receipt_retention(
            self.database.options.adapter_receipt_retention, head.meta.retention().readable_window(),
        );
        let expired_before = rtdb_types::Timestamp(lo.0.saturating_sub(i64::try_from(retention.as_micros()).unwrap_or(i64::MAX)));
        let site = self.database.erasure().erase_site();
        crate::domain::receipt_seals::sweep_expired(site.store.as_ref(), &site.domain, site.database, expired_before).await
    }

    fn require_adapter_epoch(&self, epoch: u64) -> Result<()> {
        match self.database.role() {
            Role::Writer(current) if current.0 == epoch => Ok(()),
            Role::Writer(current) => Err(fenced(Some(current.0))),
            Role::Follower => Err(fenced(None)),
        }
    }
}

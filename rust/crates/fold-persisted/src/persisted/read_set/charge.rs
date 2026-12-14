use super::*;

pub(super) struct Charge<'a> {
    pub(super) admission: &'a mut Admission,
    pub(super) bytes: usize,
}

impl Charge<'_> {
    pub(super) fn event(&mut self, event: &StoredEvent) -> Result<()> {
        self.hold(event_bytes(event)?)
    }

    pub(super) fn hold(&mut self, more: usize) -> Result<()> {
        let reservation = self.admission.reservation_mut();
        let target = reservation.bytes().checked_add(more).ok_or_else(|| rtdb_catalog::WritePressure::UnpublishedBytes.into_anomaly())?;
        reservation.grow_to(target).map_err(|error| {
            if error.is(&Kind::Busy(BusyKind::ResourceExhausted)) { rtdb_catalog::WritePressure::UnpublishedBytes.into_anomaly() } else { error }
        })?;
        self.bytes = self.bytes.saturating_add(more);
        Ok(())
    }
}

pub(super) const EVENT_OVERHEAD: usize = 128;

pub(super) fn event_bytes(event: &StoredEvent) -> Result<usize> {
    let document = match &event.operation {
        StoredOperation::Put(cells) => Value::document_retained_bytes(cells)?,
        StoredOperation::Delete | StoredOperation::Erase | StoredOperation::Redacted => 0,
    };
    Ok(document.saturating_add(event.entity_key.as_ref().map_or(0, |key| key.len())).saturating_add(EVENT_OVERHEAD))
}

pub(super) type Visit<'v> = dyn FnMut(StoredEvent) -> Result<()> + Send + 'v;
pub(super) type ChargeEvent<'v, E = StoredEvent> = dyn FnMut(&E) -> Result<()> + Send + 'v;
pub(super) type OpenEvent<'v, E> = dyn Fn(&EventBatch, usize, EventHeader) -> Result<Option<E>> + Send + Sync + 'v;
pub(super) type RangeEntries = Vec<(Vec<u8>, Vec<StoredEvent>)>;

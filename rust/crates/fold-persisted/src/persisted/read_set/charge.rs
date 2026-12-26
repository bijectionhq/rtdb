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
        self.admission.hold_prefetched(more)?;
        self.bytes = prefetch_step::with_more(self.bytes, more);
        Ok(())
    }
}

pub(super) const EVENT_OVERHEAD: usize = 128;

pub(super) fn event_bytes(event: &StoredEvent) -> Result<usize> {
    let document = match &event.operation {
        StoredOperation::Put(cells) => Value::document_retained_bytes(cells)?,
        StoredOperation::Delete(units) => units.encoded().map_or(0, <[u8]>::len),
        StoredOperation::Erase | StoredOperation::Redacted => 0,
    };
    Ok(document.saturating_add(event.entity_key.as_ref().map_or(0, |key| key.len())).saturating_add(EVENT_OVERHEAD))
}

pub(super) type Visit<'v> = dyn FnMut(StoredEvent) -> Result<()> + Send + 'v;
pub(super) type ChargeEvent<'v, E = StoredEvent> = dyn FnMut(&E) -> Result<()> + Send + 'v;
pub(super) type OpenEvent<'v, E> = dyn Fn(&EventBatch, usize, EventHeader) -> Result<Option<E>> + Send + Sync + 'v;
pub(super) type RangeEntries = Vec<(Vec<u8>, Vec<StoredEvent>)>;

pub(super) fn feed_event_bytes(event: &StoredEvent) -> Result<usize> {
    Ok(event_bytes(event)?.saturating_add(event.admission.as_ref().map_or(0, |value| value.encoded().len())))
}

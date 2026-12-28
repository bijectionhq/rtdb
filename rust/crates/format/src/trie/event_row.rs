use rtdb_storage_encoding::time::EventHeader;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventRow<R> {
    pub header: EventHeader,
    pub source: R,
}

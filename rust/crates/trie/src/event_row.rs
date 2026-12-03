use rtdb_types::EventHeader;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventRow<R> {
    pub header: EventHeader,
    pub source: R,
}

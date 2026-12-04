use super::OwnedReadSession;

pub struct OwnedRowReader<'a> {
    pub(super) held: &'a OwnedReadSession,
}

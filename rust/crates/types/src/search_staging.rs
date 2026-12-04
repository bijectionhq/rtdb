#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SearchStagingOwner {
    Directory { region: uuid::Uuid, writer_epoch: u64 },
    Local { attachment: uuid::Uuid },
}

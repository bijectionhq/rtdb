use bytes::Bytes;
use prost::Message;
use rtdb_native_api::error;
use tonic::Status;

use crate::v1 as proto;

pub const STORAGE_SIZES: &str = "rtdb.store.v1.StorageSizes";
pub const FENCE_WRITER: &str = "rtdb.store.v1.FenceWriter";
pub const HANDOFF_WRITER: &str = "rtdb.store.v1.HandoffWriter";
pub const READ_WRITER_HANDOFF: &str = "rtdb.store.v1.ReadWriterHandoff";
pub const CLAIM_WRITER: &str = "rtdb.store.v1.ClaimWriter";
pub const WRITER_FENCE_HEADER: &str = "x-rtdb-store-writer-fence";
pub const CLOSE_RECEIPT_HEADER: &str = "x-rtdb-store-close-receipt";
pub const PURGE_FLOOR: &str = "rtdb.store.v1.PurgeFloor";
pub const PURGE_WRITER_HEADER: &str = "x-rtdb-store-purge-writer";
pub const READ: &str = "rtdb.store.v1.Read";
pub const APPEND: &str = "rtdb.store.v1.Append";
pub const TIMED_APPEND_CAPABILITY: &str = "x-rtdb-store-timed-append";
pub const ADDRESS_CLOSE_CAPABILITY: &str = "x-rtdb-store-address-close";
pub const GROUPED_CLOSE_CAPABILITY: &str = "x-rtdb-store-grouped-address-close";
pub const FACT_CLOSE_CAPABILITY: &str = "x-rtdb-store-fact-close";
pub const READMISSION_EPOCH_SEEDS_CAPABILITY: &str = "x-rtdb-store-readmission-epoch-seeds";
pub const STORE_EXCHANGE_HEADER: &str = "x-rtdb-store-exchange";
pub const TIMED_APPEND_VERSION: &str = "timed-append-v1";
pub const WATCH: &str = "rtdb.store.v1.Watch";
pub const CHANGED_KEYS: &str = "rtdb.store.v1.ChangedKeys";
pub const RANK: &str = "rtdb.store.v1.Rank";
pub const HOLD_VERSION: &str = "rtdb.store.v1.HoldVersion";
pub const HOLD_VERSION_HEADER: &str = "x-rtdb-store-hold-version";
pub const READ_HOLD_HEADER: &str = "x-rtdb-store-read-hold";
pub const READ_WINDOW_HEADER: &str = "x-rtdb-store-read-window";
pub const RANK_HOLD_HEADER: &str = "x-rtdb-store-rank-hold";
const ACTIONS: &[&str] = &[
    READ, APPEND, WATCH, CHANGED_KEYS, RANK, STORAGE_SIZES, PURGE_FLOOR, FENCE_WRITER, CLAIM_WRITER, HANDOFF_WRITER, READ_WRITER_HANDOFF,
];

pub fn actions(include_holds: bool) -> impl Iterator<Item = &'static str> {
    ACTIONS.iter().copied().chain(include_holds.then_some(HOLD_VERSION))
}

pub fn is_reader_action(name: &str) -> bool {
    matches!(name, READ | WATCH | CHANGED_KEYS | RANK | READ_WRITER_HANDOFF)
}

pub fn is_writer_action(name: &str) -> bool {
    matches!(name, FENCE_WRITER | CLAIM_WRITER | HANDOFF_WRITER)
}

/// An ordered Store request decoded from one Flight action.
pub enum StoreAction {
    Read(proto::ReadRequest),
    Append(proto::AppendRequest),
    Watch(proto::WatchRequest),
    ChangedKeys(proto::ChangedKeysRequest),
    Rank(proto::RankRequest),
    StorageSizes(proto::StorageSizesRequest),
    PurgeFloor(proto::PurgeFloorRequest),
    FenceWriter(proto::FenceWriterRequest),
    HandoffWriter(proto::HandoffWriterRequest),
    ReadWriterHandoff(proto::HandoffWriterRequest),
    ClaimWriter(proto::ClaimWriterRequest),
    HoldVersion(proto::HoldVersionRequest),
}

impl StoreAction {
    pub fn decode(name: &str, body: Bytes, include_holds: bool) -> Result<Self, Status> {
        fn decode<M: Message + Default>(body: Bytes) -> Result<M, Status> {
            M::decode(body).map_err(|_| error::incorrect("Invalid protobuf request"))
        }
        Ok(match name {
            READ => Self::Read(decode(body)?),
            APPEND => Self::Append(decode(body)?),
            WATCH => Self::Watch(decode(body)?),
            CHANGED_KEYS => Self::ChangedKeys(decode(body)?),
            RANK => Self::Rank(decode(body)?),
            STORAGE_SIZES => Self::StorageSizes(decode(body)?),
            PURGE_FLOOR => Self::PurgeFloor(decode(body)?),
            FENCE_WRITER => Self::FenceWriter(decode(body)?),
            HANDOFF_WRITER => Self::HandoffWriter(decode(body)?),
            READ_WRITER_HANDOFF => Self::ReadWriterHandoff(decode(body)?),
            CLAIM_WRITER => Self::ClaimWriter(decode(body)?),
            HOLD_VERSION if include_holds => Self::HoldVersion(decode(body)?),
            _ => return Err(error::unsupported("rtdb.store.v1")),
        })
    }
}

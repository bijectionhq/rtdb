use std::{path::PathBuf, sync::Arc};

use rtdb_value::error::{
    BusyKind, Code, ConflictKind, FaultKind, ForbiddenKind, IncorrectKind, Kind, UnsupportedKind, LimitKind, NotFoundKind, UnavailableKind,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod error_step;

use error_step::{LocalFault, WriteEnd};

pub const INVALID_KEY: Code = Code::new("rtdb.storage/invalid-key", Kind::Incorrect(IncorrectKind::Invalid));
pub const MISSING_OBJECT: Code = Code::new("rtdb.storage/missing-object", Kind::NotFound(NotFoundKind::MissingObject));
pub const INVALID_RANGE: Code = Code::new("rtdb.storage/invalid-range", Kind::Fault(FaultKind::CorruptObject));
pub const IMMUTABLE_OBJECT_CONFLICT: Code =
    Code::new("rtdb.storage/immutable-object-conflict", Kind::Conflict(ConflictKind::Conflict));
pub const PERMISSION_DENIED: Code =
    Code::new("rtdb.storage/permission-denied", Kind::Forbidden(ForbiddenKind::PermissionDenied));
pub const IO: Code = Code::new("rtdb.storage/io", Kind::Unavailable(UnavailableKind::Unavailable));
pub const CLOSED: Code = Code::new("rtdb.storage/closed", Kind::Unavailable(UnavailableKind::Stopping));
pub const UNSUPPORTED: Code = Code::new("rtdb.storage/unsupported", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const PROBE_REFUSED: Code = Code::new("rtdb.storage/probe-refused", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const FOREIGN_UPLOAD_TOKEN: Code =
    Code::new("rtdb.storage/foreign-upload-token", Kind::Incorrect(IncorrectKind::Invalid));
pub const MEMORY_LIMIT: Code = Code::new("rtdb.storage/memory-limit", Kind::Busy(BusyKind::ResourceExhausted));
pub const MESSAGE_TOO_LARGE: Code = Code::new(
    "rtdb.storage/message-too-large",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Configuration)),
);
pub const IO_LANE_FULL: Code = Code::new("rtdb.storage/io-lane-full", Kind::Busy(BusyKind::Busy));
pub const READ_QUEUE_FULL: Code = Code::new("rtdb.storage/read-queue-full", Kind::Busy(BusyKind::Busy));
pub const READ_TRANSFER_LIMIT: Code = Code::new("rtdb.storage/read-transfer-limit", Kind::Busy(BusyKind::Busy));
pub const TASK: Code = Code::new("rtdb.storage/task", Kind::Fault(FaultKind::Internal));
pub const REMOTE: Code = Code::new("rtdb.storage/remote", Kind::Unavailable(UnavailableKind::Unavailable));
pub const CORRUPT_UNIT: Code = Code::new("rtdb.storage/corrupt-unit", Kind::Fault(FaultKind::CorruptObject));
pub const MALFORMED_UNIT: Code = Code::new("rtdb.storage/malformed-unit", Kind::Incorrect(IncorrectKind::Invalid));
pub const UNIT_UNREADABLE: Code = Code::new("rtdb/unit-unreadable", Kind::Fault(FaultKind::KeyLost));
pub const UNIT_KEY_MISSING: Code = Code::new("rtdb/unit-key-missing", Kind::Unavailable(UnavailableKind::KeyMissing));
pub const FOREIGN_KEYRING: Code = Code::new("rtdb/foreign-keyring", Kind::Fault(FaultKind::Internal));
pub const UNSEALED_KEY_FAMILY: Code = Code::new("rtdb/unsealed-key-family", Kind::Fault(FaultKind::Internal));
pub const UNTAGGED_UPLOAD: Code = Code::new("rtdb/untagged-upload", Kind::Fault(FaultKind::Internal));
/// The code of [`Error::SuccessorMoved`].
pub const SUCCESSOR_MOVED: Code = Code::new("rtdb.storage/successor-moved", Kind::Conflict(ConflictKind::SuccessorMoved));
/// The code of [`Error::SwapGenerationClosed`]: a decided refusal, not contention. The same generation is refused
/// again, so a retry must choose a generation above the floor the error carries (`closed_through` in its context).
pub const SWAP_GENERATION_CLOSED: Code =
    Code::new("rtdb.storage/swap-generation-closed", Kind::Conflict(ConflictKind::GenerationBelowFloor));
/// The code of [`Error::KeyHomeBusy`]: the key home throttled the request, or has not yet settled it across its regions;
/// nothing this request wrote is in doubt.
pub const KEY_HOME_BUSY: Code = Code::new("rtdb.storage/key-home-busy", Kind::Busy(BusyKind::Busy));
/// The code of [`Error::KeyHomeUnsettled`]: a key-home write may or may not have landed.
pub const KEY_HOME_UNSETTLED: Code =
    Code::new("rtdb.storage/key-home-unsettled", Kind::Unavailable(UnavailableKind::OutcomeUnknown));
/// The code of [`Error::KeyHomeDamaged`]: the key home needs an operator, and the unit itself may be whole.
pub const KEY_HOME_DAMAGED: Code = Code::new("rtdb.storage/key-home-damaged", Kind::Fault(FaultKind::CorruptObject));
/// The code of [`Error::InvalidInventory`]: a listing broke off or answered a page that cannot be. It says nothing of any object.
pub const INVALID_INVENTORY: Code = Code::new("rtdb.storage/invalid-inventory", Kind::Fault(FaultKind::CorruptObject));
/// The code of [`Error::KeyHomeConflict`]: a key-home compare-and-swap lost to a concurrent write.
pub const KEY_HOME_CONFLICT: Code = Code::new("rtdb.storage/key-home-conflict", Kind::Conflict(ConflictKind::Conflict));
/// A held view reaches a key or object its database erased: the data the view names no longer exists.
pub const ERASED_UNDER_VIEW: Code = Code::new("rtdb/erased-under-view", Kind::NotFound(NotFoundKind::NotRetained));
pub const READ_LEASE_EXPIRED: Code =
    Code::new("rtdb.storage/read-lease-expired", Kind::Conflict(ConflictKind::ReadExpired));

pub type Result<T> = std::result::Result<T, Error>;

/// The cutoff a read lease passed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeaseCutoff {
    /// A deadline on the caller's monotonic clock, such as an owned read's validation deadline.
    Clocked,
    /// A provider's serving cutoff.
    Provider,
}

impl std::fmt::Display for LeaseCutoff {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Clocked => "clocked",
            Self::Provider => "provider",
        })
    }
}

/// Byte-level storage, admission and unit-opening errors.
/// No variant reports a missing optional capability at call time: capability requirements are checked at open.
#[derive(Clone, Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Anomaly(#[from] rtdb_value::error::Anomaly),
    #[error("invalid object key: {0}")]
    InvalidKey(String),
    /// XTDB's local and in-memory object stores report a missing object in these words.
    #[error("Object {0} doesn't exist.")]
    MissingObject(String),
    #[error("range [{start}, {end}) exceeds object {key} of length {length}")]
    InvalidRange { key: String, start: u64, end: u64, length: u64 },
    #[error("different bytes already occupy immutable object {0}")]
    ConflictingObject(String),
    #[error("immutable object {key} has a different length from {length}")]
    ImmutableLength { key: String, length: usize },
    #[error("I/O at {path}: {source}")]
    Io { path: PathBuf, #[source] source: Arc<std::io::Error> },
    #[error("storage is closed: {0}")]
    Closed(String),
    #[error("provider {provider} refused open probe: {reason}")]
    ProbeRefused { provider: String, reason: String },
    #[error("upload token belongs to namespace {token_namespace}, not {store_namespace}")]
    ForeignUploadToken { token_namespace: String, store_namespace: String },
    #[error("cache requires {requested} bytes; limit is {limit} with {retained} retained")]
    MemoryLimit { requested: usize, limit: usize, retained: usize },
    #[error("message has {size} bytes; maximum is {maximum}")]
    MessageTooLarge { size: usize, maximum: usize },
    #[error("the provider read queue is full")]
    ReadQueueFull,
    #[error("a provider read of {bytes} bytes exceeds the transfer limit of {limit} bytes")]
    ReadTransferLimit { bytes: usize, limit: usize },
    /// The work stopped, and nobody knows how far it came: a request of it may have left. Use [`Error::Unsent`] only where it
    /// is known that none did.
    #[error("storage task failed: {0}")]
    Task(String),
    /// Refused here, before any request that could change an object was sent.
    #[error("storage request was not sent: {0}")]
    Unsent(String),
    #[error("the storage I/O lane has too many waiting requests")]
    IoLaneFull,
    #[error("remote storage at {key}: {message}")]
    Remote { key: String, message: String },
    #[error("remote storage permission denied at {key}: {message}")]
    PermissionDenied { key: String, message: String },
    #[error("the registered recovery bucket {bucket} for {key} is not mounted")]
    RecoveryNotMounted { key: String, bucket: String },
    #[error("invalid provider inventory page under {key}")]
    InvalidInventory { key: String },
    #[error("the register changed during deletion of {key}")]
    RegisterChanged { key: String },
    #[error("the keyring lease expired for {key}")]
    KeyLeaseExpired { key: String },
    #[error("invalid key-home operation for {key}: {reason}")]
    KeyHomeInvalid { key: String, reason: String },
    /// A key-home object that does not decode, or whose copies disagree. An operator can still repair it, so it says nothing
    /// about the sealed object and nothing about whether its key was destroyed.
    #[error("the key-home object of {key} is damaged: {reason}")]
    KeyHomeDamaged { key: String, reason: String },
    #[error("key-home judge refused {key} ({code}): {detail}")]
    KeyHomeRefused { key: String, code: String, detail: String },
    #[error("the held view requires an erased storage key")]
    ErasedUnderView,
    #[error("the read lease expired at its {cutoff} cutoff")]
    ReadLeaseExpired { cutoff: LeaseCutoff },
    #[error("unit {key} does not open: {reason}")]
    CorruptUnit { key: String, reason: String },
    #[error("unit {key} is not the Arrow IPC file its writer declared: {reason}")]
    MalformedUnit { key: String, reason: String },
    #[error("unit {key} lost its key")]
    KeyPunctured { key: String },
    #[error("no keyring for unit {key}")]
    UnitKeyMissing { key: String },
    #[error("unit {key} is sealed under a keyring outside its lineage")]
    ForeignKeyring { key: String },
    #[error("object {key} belongs to no sealed or plaintext key family")]
    UnsealedKeyFamily { key: String },
    #[error("object {key} is written only through a tagged sealing handle")]
    UntaggedUpload { key: String },
    #[error("page {page} of {key} gained a successor since the erase that would replace it read it")]
    SuccessorMoved { key: String, page: u32 },
    #[error("swap generation closed through {closed_through} for {key}")]
    SwapGenerationClosed { key: String, closed_through: u64 },
    /// The key home throttled the request or has not yet settled it across its regions: definite, nothing this request
    /// wrote is in doubt; the same request may succeed later.
    #[error("the key home is busy at {key}: {message}")]
    KeyHomeBusy { key: String, message: String },
    /// A key-home send whose outcome is unresolved: the write may or may not have landed.
    #[error("the key home has not settled {key}: {message}")]
    KeyHomeUnsettled { key: String, message: String },
    /// A key-home compare-and-swap lost to a concurrent write: definite, nothing of this write landed.
    #[error("the key home changed under a write of {key}")]
    KeyHomeConflict { key: String },
    #[error("storage operation unsupported: {0}")]
    Unsupported(String),
    #[error("{upload}; multipart abort also failed: {abort}")]
    MultipartAbort { #[source] upload: Box<Error>, abort: Box<Error> },
}

impl Error {
    pub fn invalid_object_size(key: &crate::ObjectKey) -> Self {
        Self::Remote { key: key.to_string(), message: "Storage response lacks an exact nonnegative object size".into() }
    }

    pub fn io(path: impl Into<PathBuf>, source: std::io::Error) -> Self {
        Self::Io { path: path.into(), source: Arc::new(source) }
    }

    pub fn probe_refused(provider: impl rtdb_value::error::Wording, reason: impl rtdb_value::error::Wording) -> Self {
        Self::ProbeRefused { provider: provider.worded(), reason: reason.worded() }
    }

    /// Whether this error leaves a write or cancellation outcome unknown (the provider may have
    /// applied it or may still apply it), as opposed to a definite non-application refusal.
    pub fn is_unknown_write(&self) -> bool { error_step::is_unknown(self.write_end()) }

    /// What this error says of the write that ended with it.
    ///
    /// Every kind is named here, so a new one is not taken for a refusal before somebody has judged it.
    fn write_end(&self) -> WriteEnd {
        match self {
            // The system refused the call itself. A step that fails after the change goes through `after_change`.
            Self::Io { source, .. } => WriteEnd::Local { denied: is_denied(source) },
            // The copies of a key home that disagree can disagree because of this very write.
            Self::Task(_) | Self::Remote { .. } | Self::KeyHomeUnsettled { .. } | Self::KeyHomeDamaged { .. } => WriteEnd::Unanswered,
            Self::MultipartAbort { upload, abort } =>
                WriteEnd::Aborted { upload: upload.is_unknown_write(), abort: abort.is_unknown_write() },
            Self::Anomaly(anomaly) =>
                WriteEnd::Judged { may_have_applied: anomaly.effect() == rtdb_value::error::OutcomeEffect::MayHaveApplied },
            // Refused before anything was sent.
            Self::Unsent(_) | Self::InvalidKey(_) | Self::Closed(_) | Self::ProbeRefused { .. } | Self::ForeignUploadToken { .. }
            | Self::MemoryLimit { .. } | Self::MessageTooLarge { .. } | Self::ReadQueueFull | Self::ReadTransferLimit { .. }
            | Self::IoLaneFull | Self::RecoveryNotMounted { .. } | Self::KeyLeaseExpired { .. } | Self::KeyHomeInvalid { .. }
            | Self::UnsealedKeyFamily { .. } | Self::UntaggedUpload { .. } | Self::MalformedUnit { .. } | Self::Unsupported(_) => WriteEnd::Refused,
            // The other side decided against it.
            Self::PermissionDenied { .. } | Self::ConflictingObject(_) | Self::ImmutableLength { .. } | Self::RegisterChanged { .. }
            | Self::KeyHomeRefused { .. } | Self::KeyHomeBusy { .. } | Self::KeyHomeConflict { .. } | Self::SuccessorMoved { .. }
            | Self::SwapGenerationClosed { .. } => WriteEnd::Refused,
            // What a look says of an object or a key. No write ends with these.
            Self::MissingObject(_) | Self::InvalidRange { .. } | Self::InvalidInventory { .. } | Self::ErasedUnderView
            | Self::ReadLeaseExpired { .. } | Self::CorruptUnit { .. } | Self::KeyPunctured { .. } | Self::UnitKeyMissing { .. }
            | Self::ForeignKeyring { .. } => WriteEnd::Refused,
        }
    }

    /// This error of a step that ran after the change itself was made, such as the sync of a new name. The change stands or it
    /// does not, so the answer is always [unknown](Self::is_unknown_write).
    pub fn after_change(self) -> Self {
        if self.is_unknown_write() {
            return self;
        }
        match self {
            Self::Io { path, source } => Self::io(path, std::io::Error::other(source)),
            error => Self::Task(error.to_string()),
        }
    }
}

fn is_denied(source: &std::io::Error) -> bool { source.kind() == std::io::ErrorKind::PermissionDenied }

fn local_code(source: &std::io::Error) -> Code {
    match error_step::local_fault(is_denied(source)) {
        LocalFault::Denied => PERMISSION_DENIED,
        LocalFault::Unavailable => IO,
    }
}

/// The anomaly of a failed upload whose abort failed too: that of the upload, with the doubt of either and the abort beside it.
fn aborted(upload: Error, abort: Error, message: String) -> rtdb_value::error::Anomaly {
    use rtdb_value::error::Anomaly;
    let unknown = error_step::either_is_unknown(upload.is_unknown_write(), abort.is_unknown_write());
    let mut anomaly = Anomaly::from(upload);
    if unknown {
        anomaly = anomaly.with_prior_use_unknown();
    }
    anomaly.message = Some(message);
    anomaly.context.insert("multipart-abort".into(), serde_json::json!(Anomaly::from(abort)));
    anomaly
}

// Only fields that are carried in the diagnostic survive this projection.
// A new error must name its family before the corresponding renderer can handle it.
macro_rules! reports {
    ($($family:ident { $($variant:ident $pattern:tt => { $($field:ident: $ty:ty),* }),+ $(,)? })+) => {
        enum Report {
            Original(rtdb_value::error::Anomaly),
            Aborted(Box<Error>, Box<Error>),
            $($family($family)),+
        }
        $(enum $family { $($variant { $($field: $ty),* }),+ })+

        fn report(error: Error) -> Report {
            match error {
                Error::Anomaly(anomaly) => Report::Original(anomaly),
                Error::MultipartAbort { upload, abort } => Report::Aborted(upload, abort),
                $($(Error::$variant $pattern => Report::$family($family::$variant { $($field),* }),)+)+
            }
        }
    };
}

reports! {
    ObjectFault {
        InvalidKey(key) => { key: String },
        MissingObject(key) => { key: String },
        InvalidRange { key, start, end, length } => { key: String, start: u64, end: u64, length: u64 },
        ConflictingObject(key) => { key: String },
        ImmutableLength { key, length } => { key: String, length: usize },
        InvalidInventory { key } => { key: String },
        RegisterChanged { key } => { key: String },
    }
    ProviderFault {
        Io { path, source } => { path: PathBuf, source: Arc<std::io::Error> },
        Closed(_) => {},
        Unsupported(_) => {},
        ProbeRefused { provider, reason } => { provider: String, reason: String },
        ForeignUploadToken { token_namespace, store_namespace } => { token_namespace: String, store_namespace: String },
        Remote { key, .. } => { key: String },
        PermissionDenied { key, .. } => { key: String },
    }
    CapacityFault {
        MemoryLimit { requested, limit, retained } => { requested: usize, limit: usize, retained: usize },
        MessageTooLarge { size, maximum } => { size: usize, maximum: usize },
        IoLaneFull {} => {},
        ReadQueueFull {} => {},
        ReadTransferLimit { bytes, limit } => { bytes: usize, limit: usize },
        Task(_) => {},
        Unsent(_) => {},
    }
    HomeFault {
        RecoveryNotMounted { key, bucket } => { key: String, bucket: String },
        KeyHomeInvalid { key, .. } => { key: String },
        KeyHomeDamaged { key, .. } => { key: String },
        KeyHomeRefused { key, code, .. } => { key: String, code: String },
        KeyHomeBusy { key, .. } => { key: String },
        KeyHomeUnsettled { key, .. } => { key: String },
        KeyHomeConflict { key } => { key: String },
    }
    UnitFault {
        CorruptUnit { key, .. } => { key: String },
        MalformedUnit { key, .. } => { key: String },
        KeyPunctured { key } => { key: String },
        UnitKeyMissing { key } => { key: String },
        ForeignKeyring { key } => { key: String },
        UnsealedKeyFamily { key } => { key: String },
        UntaggedUpload { key } => { key: String },
    }
    ReadFault {
        KeyLeaseExpired { key } => { key: String },
        ErasedUnderView {} => {},
        ReadLeaseExpired { cutoff } => { cutoff: LeaseCutoff },
        SuccessorMoved { key, page } => { key: String, page: u32 },
        SwapGenerationClosed { key, closed_through } => { key: String, closed_through: u64 },
    }
}

type Detail = (Code, serde_json::Value);

fn object_detail(fault: ObjectFault) -> Detail {
    match fault {
        ObjectFault::InvalidKey { key } => (INVALID_KEY, serde_json::json!({"key": key})),
        ObjectFault::MissingObject { key } => (MISSING_OBJECT, serde_json::json!({"key": key})),
        ObjectFault::InvalidRange { key, start, end, length } => (INVALID_RANGE, serde_json::json!({"key": key, "start": start, "end": end, "length": length})),
        ObjectFault::ConflictingObject { key } => (IMMUTABLE_OBJECT_CONFLICT, serde_json::json!({"key": key})),
        ObjectFault::ImmutableLength { key, length } => (IMMUTABLE_OBJECT_CONFLICT, serde_json::json!({"key": key, "length": length})),
        ObjectFault::InvalidInventory { key } => (INVALID_INVENTORY, serde_json::json!({"key": key})),
        ObjectFault::RegisterChanged { key } => (Kind::Conflict(ConflictKind::Conflict).code(), serde_json::json!({"key": key})),
    }
}

fn provider_detail(fault: ProviderFault) -> Detail {
    match fault {
        ProviderFault::Io { path, source } => (local_code(&source), serde_json::json!({"path": path})),
        ProviderFault::Closed {} => (CLOSED, serde_json::json!({})),
        ProviderFault::Unsupported {} => (UNSUPPORTED, serde_json::json!({})),
        ProviderFault::ProbeRefused { provider, reason } => (PROBE_REFUSED, serde_json::json!({"provider": provider, "reason": reason})),
        ProviderFault::ForeignUploadToken { token_namespace, store_namespace } => (FOREIGN_UPLOAD_TOKEN, serde_json::json!({"token-namespace": token_namespace, "store-namespace": store_namespace})),
        ProviderFault::Remote { key } => (REMOTE, serde_json::json!({"key": key})),
        ProviderFault::PermissionDenied { key } => (PERMISSION_DENIED, serde_json::json!({"key": key})),
    }
}

fn capacity_detail(fault: CapacityFault) -> Detail {
    match fault {
        CapacityFault::MemoryLimit { requested, limit, retained } => (MEMORY_LIMIT, serde_json::json!({"requested": requested, "limit": limit, "retained": retained})),
        CapacityFault::MessageTooLarge { size, maximum } => (MESSAGE_TOO_LARGE, serde_json::json!({"size": size, "maximum": maximum})),
        CapacityFault::IoLaneFull {} => (IO_LANE_FULL, serde_json::json!({})),
        CapacityFault::ReadQueueFull {} => (READ_QUEUE_FULL, serde_json::json!({})),
        CapacityFault::ReadTransferLimit { bytes, limit } => (READ_TRANSFER_LIMIT, serde_json::json!({"bytes": bytes, "limit": limit})),
        CapacityFault::Task {} | CapacityFault::Unsent {} => (TASK, serde_json::json!({})),
    }
}

fn home_detail(fault: HomeFault) -> Detail {
    match fault {
        HomeFault::RecoveryNotMounted { key, bucket } => (Kind::Incorrect(IncorrectKind::Invalid).code(), serde_json::json!({"key": key, "bucket": bucket})),
        HomeFault::KeyHomeInvalid { key } => (Kind::Incorrect(IncorrectKind::Invalid).code(), serde_json::json!({"key": key})),
        HomeFault::KeyHomeDamaged { key } => (KEY_HOME_DAMAGED, serde_json::json!({"key": key})),
        HomeFault::KeyHomeRefused { key, code } => (Kind::Incorrect(IncorrectKind::Invalid).code(), serde_json::json!({"key": key, "judge": code})),
        HomeFault::KeyHomeBusy { key } => (KEY_HOME_BUSY, serde_json::json!({"key": key})),
        HomeFault::KeyHomeUnsettled { key } => (KEY_HOME_UNSETTLED, serde_json::json!({"key": key})),
        HomeFault::KeyHomeConflict { key } => (KEY_HOME_CONFLICT, serde_json::json!({"key": key})),
    }
}

fn unit_detail(fault: UnitFault) -> Detail {
    match fault {
        UnitFault::CorruptUnit { key } => (CORRUPT_UNIT, serde_json::json!({"key": key})),
        UnitFault::MalformedUnit { key } => (MALFORMED_UNIT, serde_json::json!({"key": key})),
        UnitFault::KeyPunctured { key } => (UNIT_UNREADABLE, serde_json::json!({"key": key})),
        UnitFault::UnitKeyMissing { key } => (UNIT_KEY_MISSING, serde_json::json!({"key": key})),
        UnitFault::ForeignKeyring { key } => (FOREIGN_KEYRING, serde_json::json!({"key": key})),
        UnitFault::UnsealedKeyFamily { key } => (UNSEALED_KEY_FAMILY, serde_json::json!({"key": key})),
        UnitFault::UntaggedUpload { key } => (UNTAGGED_UPLOAD, serde_json::json!({"key": key})),
    }
}

fn read_detail(fault: ReadFault) -> Detail {
    match fault {
        ReadFault::KeyLeaseExpired { key } => (READ_LEASE_EXPIRED, serde_json::json!({"key": key})),
        ReadFault::ErasedUnderView {} => (ERASED_UNDER_VIEW, serde_json::json!({})),
        ReadFault::ReadLeaseExpired { cutoff: LeaseCutoff::Clocked } => (READ_LEASE_EXPIRED, serde_json::json!({})),
        ReadFault::ReadLeaseExpired { cutoff: LeaseCutoff::Provider } => (CLOSED, serde_json::json!({})),
        ReadFault::SuccessorMoved { key, page } => (SUCCESSOR_MOVED, serde_json::json!({"key": key, "page": page})),
        ReadFault::SwapGenerationClosed { key, closed_through } => (SWAP_GENERATION_CLOSED, serde_json::json!({"key": key, "closed_through": closed_through})),
    }
}

impl From<Error> for rtdb_value::error::Anomaly {
    fn from(error: Error) -> Self {
        let message = error.to_string();
        let (code, context) = match report(error) {
            Report::Original(anomaly) => return anomaly,
            Report::Aborted(upload, abort) => return aborted(*upload, *abort, message),
            Report::ObjectFault(fault) => object_detail(fault),
            Report::ProviderFault(fault) => provider_detail(fault),
            Report::CapacityFault(fault) => capacity_detail(fault),
            Report::HomeFault(fault) => home_detail(fault),
            Report::UnitFault(fault) => unit_detail(fault),
            Report::ReadFault(fault) => read_detail(fault),
        };
        described(code, context, message)
    }
}

fn described(code: Code, context: serde_json::Value, message: String) -> rtdb_value::error::Anomaly {
    let mut anomaly = rtdb_value::error::Anomaly::from_code(code, message);
    if let serde_json::Value::Object(context) = context {
        anomaly.context.extend(context);
    }
    anomaly
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_permission_denials_preserve_the_path_and_typed_category() {
        let path = PathBuf::from("/isolated/meta/trie.arrow");
        let anomaly = rtdb_value::error::Anomaly::from(Error::io(
            &path,
            std::io::Error::new(std::io::ErrorKind::PermissionDenied, "injected access policy"),
        ));
        assert_eq!(anomaly.category(), rtdb_value::error::AnomalyCategory::Forbidden);
        assert_eq!(anomaly.code.name, "rtdb.storage/permission-denied");
        assert_eq!(anomaly.context["path"], serde_json::json!(path));
        let generic = rtdb_value::error::Anomaly::from(Error::io(
            "/isolated/other",
            std::io::Error::other("PermissionDenied"),
        ));
        assert_eq!(generic.category(), rtdb_value::error::AnomalyCategory::Unavailable);
        assert_eq!(generic.code.name, "rtdb.storage/io");
    }

    #[test]
    fn failed_abort_preserves_the_upload_classification_and_both_diagnostics() {
        let anomaly = rtdb_value::error::Anomaly::from(Error::MultipartAbort {
            upload: Box::new(Error::PermissionDenied {
                key: "meta/trie.arrow".into(),
                message: "upload denied".into(),
            }),
            abort: Box::new(Error::Remote {
                key: "meta/trie.arrow".into(),
                message: "abort unavailable".into(),
            }),
        });
        assert_eq!(anomaly.category(), rtdb_value::error::AnomalyCategory::Forbidden);
        assert_eq!(anomaly.code.name, "rtdb.storage/permission-denied");
        assert_eq!(anomaly.context["key"], "meta/trie.arrow");
        assert_eq!(anomaly.context["multipart-abort"]["code"], "rtdb.error/unavailable");
        assert_eq!(anomaly.context["multipart-abort"]["context"]["key"], "meta/trie.arrow");
        assert!(anomaly.message.as_deref().is_some_and(|message| message.contains("upload denied")));
        assert!(anomaly.message.as_deref().is_some_and(|message| message.contains("abort unavailable")));
    }

    #[test]
    fn a_missing_object_reports_xtdbs_text_and_its_kind() {
        let missing = rtdb_value::error::Anomaly::from(Error::MissingObject(
            "tables/public$foo/data/l00-rc-b00.arrow".into(),
        ));
        assert_eq!(
            missing.message.as_deref(),
            Some("Object tables/public$foo/data/l00-rc-b00.arrow doesn't exist.")
        );
        assert!(missing.is(&rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::MissingObject)));
        assert_eq!(missing.kind, rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::MissingObject)
        );
        let short = rtdb_value::error::Anomaly::from(Error::InvalidRange {
            key: "k".into(),
            start: 0,
            end: 9,
            length: 4,
        });
        assert!(short.is(&rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::CorruptObject)));
    }

    #[test]
    fn provider_refusals_do_not_report_an_unknown_send() {
        for (error, kind) in [
            (Error::RecoveryNotMounted { key: "k".into(), bucket: "original".into() }, Kind::Incorrect(IncorrectKind::Invalid)),
            (Error::RegisterChanged { key: "k".into() }, Kind::Conflict(ConflictKind::Conflict)),
            (Error::InvalidInventory { key: "k".into() }, Kind::Fault(FaultKind::CorruptObject)),
            (Error::KeyLeaseExpired { key: "k".into() }, Kind::Conflict(ConflictKind::ReadExpired)),
        ] {
            assert!(!error.is_unknown_write());
            let anomaly = rtdb_value::error::Anomaly::from(error);
            assert_eq!(anomaly.kind, kind);
            assert_eq!(anomaly.context["key"], "k");
        }
    }

    #[test]
    fn immutable_length_is_a_decided_conflict_and_abort_doubt_survives_conversion() {
        let length = Error::ImmutableLength { key: "k".into(), length: 5 };
        assert!(!length.is_unknown_write());
        let conflict = rtdb_value::error::Anomaly::from(length.clone());
        assert_eq!(conflict.code, IMMUTABLE_OBJECT_CONFLICT);
        assert_eq!(conflict.context["length"], 5);
        for abort_first in [false, true] {
            let lost = Error::KeyHomeUnsettled { key: "k".into(), message: "lost reply".into() };
            let (upload, abort) = if abort_first { (length.clone(), lost) } else { (lost, length.clone()) };
            let error = Error::MultipartAbort { upload: Box::new(upload), abort: Box::new(abort) };
            assert!(error.is_unknown_write());
            assert!(Error::Anomaly(error.into()).is_unknown_write());
        }
    }

    #[test]
    fn a_closed_swap_generation_is_a_decided_conflict_carrying_its_floor() {
        let closed = Error::SwapGenerationClosed { key: "k".into(), closed_through: 15 };
        assert!(!closed.is_unknown_write());
        let anomaly = rtdb_value::error::Anomaly::from(closed);
        assert_eq!(anomaly.code.name, SWAP_GENERATION_CLOSED.name);
        assert!(anomaly.is(&Kind::Conflict(ConflictKind::GenerationBelowFloor)));
        assert!(!anomaly.is(&Kind::Busy(BusyKind::Busy)));
        assert_eq!(anomaly.context["closed_through"], serde_json::json!(15));
    }

    #[test]
    fn only_a_request_that_was_never_sent_is_told_as_not_written() {
        assert!(Error::Task("the worker stopped".into()).is_unknown_write());
        assert!(!Error::Unsent("a malformed token".into()).is_unknown_write());
        assert!(Error::KeyHomeDamaged { key: "k".into(), reason: "the copies disagree".into() }.is_unknown_write());
        for error in [Error::Task("t".into()), Error::Unsent("u".into())] {
            assert_eq!(rtdb_value::error::Anomaly::from(error).code, TASK);
        }
    }

    #[test]
    fn no_error_after_a_change_says_that_nothing_was_written() {
        let denied = || Error::io("/store/object", std::io::Error::from(std::io::ErrorKind::PermissionDenied));
        assert!(!denied().is_unknown_write());
        for error in [denied(), Error::InvalidKey("k".into()), Error::Closed("c".into()), Error::IoLaneFull] {
            assert!(error.after_change().is_unknown_write());
        }
    }

    #[test]
    fn earlier_doubt_survives_a_busy_anomaly() {
        let busy = rtdb_value::error::Anomaly::from(Error::IoLaneFull);
        assert!(!Error::Anomaly(busy.clone()).is_unknown_write());
        assert!(Error::Anomaly(busy.with_prior_use_unknown()).is_unknown_write());
    }

    #[test]
    fn key_home_refusals_keep_busy_unsettled_and_conflict_apart() {
        let busy = Error::KeyHomeBusy { key: "k".into(), message: "throttled".into() };
        let unsettled = Error::KeyHomeUnsettled { key: "k".into(), message: "lost reply".into() };
        let conflict = Error::KeyHomeConflict { key: "k".into() };
        assert_eq!((busy.is_unknown_write(), unsettled.is_unknown_write(), conflict.is_unknown_write()), (false, true, false));
        assert!(rtdb_value::error::Anomaly::from(busy).is(&Kind::Busy(BusyKind::Busy)));
        assert!(rtdb_value::error::Anomaly::from(unsettled).is(&Kind::Unavailable(UnavailableKind::OutcomeUnknown)));
        assert!(rtdb_value::error::Anomaly::from(conflict).is(&Kind::Conflict(ConflictKind::Conflict)));
    }

    #[test]
    fn only_the_memory_limit_is_resource_exhaustion() {
        let exhausted = rtdb_value::error::Anomaly::from(Error::MemoryLimit {
            requested: 2,
            limit: 1,
            retained: 0,
        });
        assert!(exhausted.is(&rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted)));
        assert_eq!(exhausted.category(), rtdb_value::error::AnomalyCategory::Busy);
    }
}

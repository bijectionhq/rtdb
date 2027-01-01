use rtdb_value::error::public;
use std::{path::PathBuf, sync::Arc};

use rtdb_value::error::{
    BusyKind, Code, ConflictKind, FaultKind, ForbiddenKind, IncorrectKind, Kind, UnsupportedKind, LimitKind, NotFoundKind, UnavailableKind,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod error_step;

use error_step::{LocalFault, WriteEnd};

pub const INVALID_KEY: Code = Code::new("rtdb.storage/invalid-key", Kind::Incorrect(IncorrectKind::Invalid));
pub const MISSING_OBJECT: Code = public::MISSING_OBJECT.named("rtdb.storage/missing-object");
pub const INVALID_RANGE: Code = public::CORRUPT_OBJECT.named("rtdb.storage/invalid-range");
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
pub const CORRUPT_UNIT: Code = public::CORRUPT_OBJECT.named("rtdb.storage/corrupt-unit");
pub const MALFORMED_UNIT: Code = Code::new("rtdb.storage/malformed-unit", Kind::Incorrect(IncorrectKind::Invalid));
pub const UNIT_UNREADABLE: Code = public::KEY_LOST.named("rtdb/unit-unreadable");
pub const UNIT_KEY_MISSING: Code = Code::new("rtdb/unit-key-missing", Kind::Unavailable(UnavailableKind::KeyMissing));
pub const FOREIGN_KEYRING: Code = Code::new("rtdb/foreign-keyring", Kind::Fault(FaultKind::Internal));
pub const UNSEALED_KEY_FAMILY: Code = Code::new("rtdb/unsealed-key-family", Kind::Fault(FaultKind::Internal));
pub const UNTAGGED_UPLOAD: Code = Code::new("rtdb/untagged-upload", Kind::Fault(FaultKind::Internal));
/// The code of [`Error::SuccessorMoved`].
pub const SUCCESSOR_MOVED: Code = public::SUCCESSOR_MOVED.named("rtdb.storage/successor-moved");
/// The code of [`Error::SwapGenerationClosed`]: a decided refusal, not contention. The same generation is refused
/// again, so a retry must choose a generation above the floor the error carries (`closed_through` in its context).
pub const SWAP_GENERATION_CLOSED: Code =
    public::GENERATION_BELOW_FLOOR.named("rtdb.storage/swap-generation-closed");
/// The code of [`Error::KeyHomeBusy`]: the key home throttled the request, or has not yet settled it across its regions;
/// nothing this request wrote is in doubt.
pub const KEY_HOME_BUSY: Code = Code::new("rtdb.storage/key-home-busy", Kind::Busy(BusyKind::Busy));
/// The code of [`Error::KeyHomeUnsettled`]: a key-home write may or may not have landed.
pub const KEY_HOME_UNSETTLED: Code =
    public::OUTCOME_UNKNOWN.named("rtdb.storage/key-home-unsettled");
/// The code of [`Error::KeyHomeDamaged`]: the key home needs an operator, and the unit itself may be whole.
pub const KEY_HOME_DAMAGED: Code = public::CORRUPT_OBJECT.named("rtdb.storage/key-home-damaged");
/// The code of [`Error::InvalidInventory`]: a listing broke off or answered a page that cannot be. It says nothing of any object.
pub const INVALID_INVENTORY: Code = public::CORRUPT_OBJECT.named("rtdb.storage/invalid-inventory");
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
        error_step::conclusion(self.write_facts())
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

type Detail = (Code, serde_json::Value);

enum Report {
    Original(rtdb_value::error::Anomaly),
    Aborted(Box<Error>, Box<Error>),
    Diagnostic(Detail),
}

// Keep field extraction exhaustive. Only the typed fault, not the JSON, selects a code.
macro_rules! reports {
    ($($family:ident => $detail:ident { $($tag:ident: $variant:ident $pattern:tt => $context:tt),+ $(,)? })+) => {
        fn report(error: Error) -> Report {
            match error {
                Error::Anomaly(anomaly) => Report::Original(anomaly),
                Error::MultipartAbort { upload, abort } => Report::Aborted(upload, abort),
                Error::Io { path, source } => Report::Diagnostic((local_code(&source), serde_json::json!({"path": path}))),
                $($(Error::$variant $pattern => Report::Diagnostic($detail(
                    error_step::$family::$tag, serde_json::json!($context),
                )),)+)+
            }
        }

        impl Error {
            #[allow(unused_variables)]
            fn write_facts(&self) -> error_step::WriteFacts {
                use error_step::WriteFacts;
                match self {
                    Error::Anomaly(anomaly) => WriteFacts::Judged(anomaly.effect() == rtdb_value::error::OutcomeEffect::MayHaveApplied),
                    Error::MultipartAbort { upload, abort } => WriteFacts::Aborted(upload.is_unknown_write(), abort.is_unknown_write()),
                    Error::Io { source, .. } => WriteFacts::Local(is_denied(source)),
                    $($(Error::$variant $pattern => WriteFacts::$family(error_step::$family::$tag),)+)+
                }
            }
        }
    };
}

reports! {
    ObjectFault => object_detail {
        InvalidKey: InvalidKey(key) => {"key": key},
        MissingObject: MissingObject(key) => {"key": key},
        InvalidRange: InvalidRange { key, start, end, length } => {"key": key, "start": start, "end": end, "length": length},
        ConflictingObject: ConflictingObject(key) => {"key": key},
        ImmutableLength: ImmutableLength { key, length } => {"key": key, "length": length},
        InvalidInventory: InvalidInventory { key } => {"key": key},
        RegisterChanged: RegisterChanged { key } => {"key": key},
    }
    ProviderFault => provider_detail {
        Closed: Closed(_) => {},
        Unsupported: Unsupported(_) => {},
        ProbeRefused: ProbeRefused { provider, reason } => {"provider": provider, "reason": reason},
        ForeignUploadToken: ForeignUploadToken { token_namespace, store_namespace } => {"token-namespace": token_namespace, "store-namespace": store_namespace},
        Remote: Remote { key, .. } => {"key": key},
        PermissionDenied: PermissionDenied { key, .. } => {"key": key},
    }
    CapacityFault => capacity_detail {
        MemoryLimit: MemoryLimit { requested, limit, retained } => {"requested": requested, "limit": limit, "retained": retained},
        MessageTooLarge: MessageTooLarge { size, maximum } => {"size": size, "maximum": maximum},
        IoLaneFull: IoLaneFull {} => {},
        ReadQueueFull: ReadQueueFull {} => {},
        ReadTransferLimit: ReadTransferLimit { bytes, limit } => {"bytes": bytes, "limit": limit},
        Task: Task(_) => {},
        Unsent: Unsent(_) => {},
    }
    HomeFault => home_detail {
        RecoveryNotMounted: RecoveryNotMounted { key, bucket } => {"key": key, "bucket": bucket},
        KeyHomeInvalid: KeyHomeInvalid { key, .. } => {"key": key},
        KeyHomeDamaged: KeyHomeDamaged { key, .. } => {"key": key},
        KeyHomeBusy: KeyHomeBusy { key, .. } => {"key": key},
        KeyHomeUnsettled: KeyHomeUnsettled { key, .. } => {"key": key},
        KeyHomeConflict: KeyHomeConflict { key } => {"key": key},
    }
    UnitFault => unit_detail {
        CorruptUnit: CorruptUnit { key, .. } => {"key": key},
        MalformedUnit: MalformedUnit { key, .. } => {"key": key},
        KeyPunctured: KeyPunctured { key } => {"key": key},
        UnitKeyMissing: UnitKeyMissing { key } => {"key": key},
        ForeignKeyring: ForeignKeyring { key } => {"key": key},
        UnsealedKeyFamily: UnsealedKeyFamily { key } => {"key": key},
        UntaggedUpload: UntaggedUpload { key } => {"key": key},
    }
    ReadFault => read_detail {
        KeyLeaseExpired: KeyLeaseExpired { key } => {"key": key},
        ErasedUnderView: ErasedUnderView {} => {},
        ReadLeaseExpired: ReadLeaseExpired { cutoff: LeaseCutoff::Clocked } => {},
        ProviderCutoff: ReadLeaseExpired { cutoff: LeaseCutoff::Provider } => {},
        SuccessorMoved: SuccessorMoved { key, page } => {"key": key, "page": page},
        SwapGenerationClosed: SwapGenerationClosed { key, closed_through } => {"key": key, "closed_through": closed_through},
    }
}

fn object_detail(fault: error_step::ObjectFault, context: serde_json::Value) -> Detail {
    let code = error_step::object_code(fault, error_step::ObjectCodes {
        invalid_key: INVALID_KEY,
        missing_object: MISSING_OBJECT,
        invalid_range: INVALID_RANGE,
        immutable_object_conflict: IMMUTABLE_OBJECT_CONFLICT,
        invalid_inventory: INVALID_INVENTORY,
        conflict: Kind::Conflict(ConflictKind::Conflict).code(),
    });
    (code, context)
}

fn provider_detail(fault: error_step::ProviderFault, context: serde_json::Value) -> Detail {
    let code = error_step::provider_code(fault, error_step::ProviderCodes {
        closed: CLOSED,
        unsupported: UNSUPPORTED,
        probe_refused: PROBE_REFUSED,
        foreign_upload_token: FOREIGN_UPLOAD_TOKEN,
        remote: REMOTE,
        permission_denied: PERMISSION_DENIED,
    });
    (code, context)
}

fn capacity_detail(fault: error_step::CapacityFault, context: serde_json::Value) -> Detail {
    let code = error_step::capacity_code(fault, error_step::CapacityCodes {
        memory_limit: MEMORY_LIMIT,
        message_too_large: MESSAGE_TOO_LARGE,
        io_lane_full: IO_LANE_FULL,
        read_queue_full: READ_QUEUE_FULL,
        read_transfer_limit: READ_TRANSFER_LIMIT,
        task: TASK,
    });
    (code, context)
}

fn home_detail(fault: error_step::HomeFault, context: serde_json::Value) -> Detail {
    let code = error_step::home_code(fault, error_step::HomeCodes {
        invalid: Kind::Incorrect(IncorrectKind::Invalid).code(),
        key_home_damaged: KEY_HOME_DAMAGED,
        key_home_busy: KEY_HOME_BUSY,
        key_home_unsettled: KEY_HOME_UNSETTLED,
        key_home_conflict: KEY_HOME_CONFLICT,
    });
    (code, context)
}

fn unit_detail(fault: error_step::UnitFault, context: serde_json::Value) -> Detail {
    let code = error_step::unit_code(fault, error_step::UnitCodes {
        corrupt_unit: CORRUPT_UNIT,
        malformed_unit: MALFORMED_UNIT,
        unit_unreadable: UNIT_UNREADABLE,
        unit_key_missing: UNIT_KEY_MISSING,
        foreign_keyring: FOREIGN_KEYRING,
        unsealed_key_family: UNSEALED_KEY_FAMILY,
        untagged_upload: UNTAGGED_UPLOAD,
    });
    (code, context)
}

fn read_detail(fault: error_step::ReadFault, context: serde_json::Value) -> Detail {
    let code = error_step::read_code(fault, error_step::ReadCodes {
        read_lease_expired: READ_LEASE_EXPIRED,
        erased_under_view: ERASED_UNDER_VIEW,
        closed: CLOSED,
        successor_moved: SUCCESSOR_MOVED,
        swap_generation_closed: SWAP_GENERATION_CLOSED,
    });
    (code, context)
}

impl From<Error> for rtdb_value::error::Anomaly {
    fn from(error: Error) -> Self {
        let message = error.to_string();
        match report(error) {
            Report::Original(anomaly) => anomaly,
            Report::Aborted(upload, abort) => aborted(*upload, *abort, message),
            Report::Diagnostic((code, context)) => described(code, context, message),
        }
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
        assert!(missing.has_detail(public::MISSING_OBJECT));
        assert_eq!(missing.kind, Kind::NotFound(NotFoundKind::NotFound));
        let short = rtdb_value::error::Anomaly::from(Error::InvalidRange {
            key: "k".into(),
            start: 0,
            end: 9,
            length: 4,
        });
        assert!(short.has_detail(public::CORRUPT_OBJECT));
    }

    #[test]
    fn provider_refusals_do_not_report_an_unknown_send() {
        for (error, kind) in [
            (Error::RecoveryNotMounted { key: "k".into(), bucket: "original".into() }, Kind::Incorrect(IncorrectKind::Invalid).code()),
            (Error::RegisterChanged { key: "k".into() }, Kind::Conflict(ConflictKind::Conflict).code()),
            (Error::InvalidInventory { key: "k".into() }, public::CORRUPT_OBJECT.code()),
            (Error::KeyLeaseExpired { key: "k".into() }, Kind::Conflict(ConflictKind::ReadExpired).code()),
        ] {
            assert!(!error.is_unknown_write());
            let anomaly = rtdb_value::error::Anomaly::from(error);
            assert_eq!(anomaly.code.public_code(), kind);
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
        assert!(anomaly.has_detail(public::GENERATION_BELOW_FLOOR));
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
        assert!(rtdb_value::error::Anomaly::from(unsettled).has_detail(public::OUTCOME_UNKNOWN));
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

//! A diagnostic build label. Admission and compatibility still use negotiated capabilities.
use std::sync::LazyLock;
use rtdb_storage_encoding::hash::ValueHash;

/// Advance when storage semantics change independently of the wire schemas and dependency pins.
pub const STORAGE_CONTRACT_VERSION: &str = concat!("rtdb-storage/1/", env!("CARGO_PKG_VERSION"));

/// Opaque to the application. The same build gives hosted and embedded callers the same label.
/// This identifies the contract built into the SDK, never a remote server or a database.
pub fn storage_fingerprint() -> &'static str {
    static LABEL: LazyLock<String> = LazyLock::new(|| {
        let parts: &[&[u8]] = &[
            STORAGE_CONTRACT_VERSION.as_bytes(),
            revision_bytes(option_env!("RTDB_REVISION")),
            revision_bytes(option_env!("RTDB_LOGKEEPER_REVISION")),
            include_bytes!("../../../../Cargo.lock"),
            include_bytes!("../../../proto/rtdb.v1.proto"),
            include_bytes!("../../../proto/v1/types.proto"),
            include_bytes!("../../../proto/v1/erasure_and_retention.proto"),
            include_bytes!("../../../proto/v1/evidence.proto"),
            include_bytes!("../../../proto/v1/outcome.proto"),
            include_bytes!("../../../proto/v1/read_results.proto"),
            include_bytes!("../../../proto/v1/basis.proto"),
            include_bytes!("../../../proto/v1/transaction.proto"),
            include_bytes!("../../../proto/v1/submit.proto"),
            include_bytes!("../../../proto/v1/read.proto"),
            include_bytes!("../../../proto/v1/changes.proto"),
        ];
        let hash = parts.iter().fold(0, |seed, bytes| ValueHash::hash_bytes_64(bytes, seed));
        format!("{STORAGE_CONTRACT_VERSION}/{hash:016x}")
    });
    LABEL.as_str()
}

fn revision_bytes(revision: Option<&str>) -> &[u8] {
    match revision {
        Some(label) => label.as_bytes(),
        None => b"",
    }
}

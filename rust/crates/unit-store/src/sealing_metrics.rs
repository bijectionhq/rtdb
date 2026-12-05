/// Process-wide counts of the retried writes a sealing store refused rather than skip, by incident.
pub mod refused_retries {
    use std::sync::atomic::{AtomicU64, Ordering};

    /// The counter's name; its `incident` tag is [`UNSEALED`] or [`KEYRING_RETIRED`].
    pub const NAME: &str = "rtdb.storage.refused_retry";
    /// The existing object was stored unsealed, or does not open under the store's keys.
    pub const UNSEALED: &str = "unsealed";
    /// The existing object is sealed under keys retired or destroyed.
    pub const KEYRING_RETIRED: &str = "keyring_retired";

    static UNSEALED_TOTAL: AtomicU64 = AtomicU64::new(0);
    static KEYRING_RETIRED_TOTAL: AtomicU64 = AtomicU64::new(0);

    pub fn unsealed() -> u64 { UNSEALED_TOTAL.load(Ordering::Relaxed) }
    pub(crate) fn keyring_retired() -> u64 { KEYRING_RETIRED_TOTAL.load(Ordering::Relaxed) }
    pub(crate) fn record_unsealed() { UNSEALED_TOTAL.fetch_add(1, Ordering::Relaxed); }
    pub(crate) fn record_keyring_retired() { KEYRING_RETIRED_TOTAL.fetch_add(1, Ordering::Relaxed); }

    /// Every incident with its count, in the order the provider publishes them.
    pub fn totals() -> [(&'static str, u64); 2] { [(UNSEALED, unsealed()), (KEYRING_RETIRED, keyring_retired())] }
}

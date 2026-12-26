//! The keys of the pool's indexes that name no database, as an operator is told of them.
//!
//! A listing passes such a key and counts it. Its caller learns the count only: the key may say something of a database that
//! the caller may not see. The key itself goes to an operator as an incident.

#[path = "stray_keys_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stray_keys_step;

use std::collections::BTreeSet;

use parking_lot::Mutex;

/// How many keys are kept to tell each once. Past it all are forgotten, and a key may be told again.
const TOLD_KEYS: usize = 1024;

/// The keys that this process has told of, so that a reader who polls does not repeat an incident.
#[derive(Default)]
pub(crate) struct StrayKeys(Mutex<BTreeSet<String>>);

impl StrayKeys {
    /// Tells an operator that `key` of `index` names no database. The key is written as hex, whatever bytes it holds.
    pub(crate) fn tell(&self, index: &'static str, key: &str) {
        if self.keeps(key) {
            tracing::error!(target: "rtdb::incident", index, key = %crate::fired_dues::hex(key.as_bytes()),
                "A key of a pool's index names no database. A deadline may stand behind it, and no listing can tell which");
        }
    }

    /// Keeps a key that nobody was told of, and says whether it was one.
    fn keeps(&self, key: &str) -> bool {
        let mut told = self.0.lock();
        let telling = stray_keys_step::telling(told.contains(key), told.len(), TOLD_KEYS);
        if stray_keys_step::forgets(telling) { told.clear(); }
        stray_keys_step::tells(telling) && told.insert(key.to_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_is_kept_once_and_the_keys_stay_bounded() {
        let keys = StrayKeys::default();
        for at in 0..TOLD_KEYS { keys.tell("test", &at.to_string()); }
        keys.tell("test", "0");
        assert_eq!(keys.0.lock().len(), TOLD_KEYS);
        keys.tell("test", "another");
        assert_eq!(keys.0.lock().len(), 1);
    }
}

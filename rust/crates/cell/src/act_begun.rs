//! Whether the act that a caller asked for has begun, for the tasks that run it.

use std::cell::Cell;

tokio::task_local! {
    /// Whether the act that this task runs for a caller has begun.
    pub(crate) static BEGUN: Cell<bool>;
}

/// The act that this task runs for a caller begins: from here on it may have changed something, and it runs to its end.
///
/// The turn of a database says so itself. An act that writes without a turn, or before its first one, says so before that
/// write, as the mark of a moved name does. A terminal seal and a declared loss may first settle the
/// receipt of an earlier Resume, which is done whether or not they are.
pub(crate) fn begun() { let _ = BEGUN.try_with(|begun| begun.set(true)); }

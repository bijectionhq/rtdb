//! One stream of changes that many selections share.
use async_trait::async_trait;
use rtdb_typed_model::{changes::{ChangeGroup, LastRestore}, interest::Selection};
use rtdb_storage_encoding::coord::Version;
use rtdb_value::error::Anomaly;

use crate::{ChangeEvent, Rebuild};

/// What a cursor that goes no further says to the one who holds it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CursorEnd {
    /// The cursor lies in a span that a restore undid. Drop what came after `cap`, and go on from `at`.
    Restored(LastRestore),
    /// No page can tell of everything after the cursor.
    Expired(Rebuild),
}

/// A database that serves many selections over one stream.
pub trait InterestSource: crate::Database {
    /// Begins a stream at a cursor. It holds no interest yet, and the first [`InterestStream::next`] says whether it opened.
    fn open(self: std::sync::Arc<Self>, after: Version) -> Box<dyn InterestStream>;

    /// Hears why a stream broke, such as a move of the database, before the next one is opened.
    fn learn(&self, anomaly: &Anomaly);
}

/// The commands that a stream takes ahead of its answers. Each of [`Notice::Registered`], [`Notice::Refused`] and
/// [`Notice::Unregistered`] gives one back. A stream that is sent more breaks.
pub const COMMANDS_IN_FLIGHT: usize = 64;

/// An open stream. Its pages follow one another without a gap, and each covers every interest that was registered before it.
#[async_trait]
pub trait InterestStream: Send {
    /// Adds an interest under a number that the stream has not had. [`Notice::Registered`] or [`Notice::Refused`] answers it.
    fn register(&mut self, id: u64, selection: &Selection);

    /// Ends an interest. A page that is on its way can still name it, until [`Notice::Unregistered`].
    fn unregister(&mut self, id: u64);

    /// Waits for the next notice. A future that is dropped loses none.
    async fn next(&mut self) -> Notice;
}

#[derive(Clone, Debug, PartialEq)]
pub enum Notice {
    /// Every later page covers the interest. `after` is the cursor of the stream at the registration.
    Registered { id: u64, after: Version },
    /// The interest is not on the stream, which goes on without it.
    Refused { id: u64, anomaly: Anomaly },
    /// No later page names the interest, which was unregistered.
    Unregistered { id: u64 },
    /// The stream carried the interest up to here, and goes on without it.
    Dropped { id: u64, anomaly: Anomaly },
    Page(InterestPage),
    /// The cursor of the stream goes no further.
    Ended(CursorEnd),
    /// Another stream can go on at the same cursor.
    Broken(Anomaly),
    /// No other stream can.
    Failed(Anomaly),
}

/// Whole commits, from the end of the page before to `through`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InterestPage {
    pub through: crate::Cut,
    pub commits: Vec<ChangeGroup<InterestEvent>>,
}

/// A change to a row that several interests select is one event of each.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InterestEvent {
    pub interest: u64,
    pub event: ChangeEvent,
}

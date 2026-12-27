//! Which databases continue the history of one that ended.
//!
//! Logkeeper ends a log and names no other. The closing write of the head carries this record in its annex, so the end and
//! its successors become visible together, and an ended head takes no later write.

use rtdb_domain::placement::PoolId;
use uuid::Uuid;

/// A database that continues another one. Both lie in one storage domain.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Successor {
    pub pool: PoolId,
    pub db: Uuid,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Succession {
    /// A declared loss, and the database that continues from its durable point if there is one.
    Lost { successor: Option<Successor> },
}

impl Succession {
    pub fn successors(&self) -> impl Iterator<Item = &Successor> {
        let Self::Lost { successor } = self;
        successor.iter()
    }
}

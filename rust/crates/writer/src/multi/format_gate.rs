//! The pool's format gate (IDEAL L8): a writer emits a format above its log's floor only once every member of its pool
//! reads it.

use futures::future::BoxFuture;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};

use super::{pipeline::Writes, Record, AppendAuthority};

pub const FORMAT_GATE_CLOSED: &str = "rtdb.fold/format-gate-closed";

/// The control plane's view of the pool a database's writer runs in.
pub trait FormatGate: Send + Sync {
    /// The highest format every unexpired member of the pool reads, or `None` when it sees no member.
    fn pool_reads(&self) -> BoxFuture<'_, Result<Option<u32>>>;
}

impl Writes<'_> {
    /// A build that writes above the floor the log has raised so far raises it before its first write, once the
    /// pool's gate admits the build's format; until then the writer epoch is refused, so a node that still reads the floor
    /// holds the database. With no gate, as in a scratch database or a test, the floor is raised unconditionally.
    pub(super) async fn raise_format_floor(&mut self, writer_epoch: AppendAuthority) -> Result<()> {
        let version = rtdb_format::FORMAT_VERSION;
        if !rtdb_format::raises_format_floor(self.database.state().transactions.head().meta.format_floor()) {
            return Ok(());
        }
        self.database.seat.grant.admits_format(version)?;
        if let Some(gate) = &self.database.options.format_gate {
            let reads = gate.pool_reads().await?;
            if !admits(reads, version) {
                return Err(Anomaly::new(AnomalyCategory::Busy, FORMAT_GATE_CLOSED,
                    format!("Not every node of the pool reads format {version} yet"))
                    .with_context("format", version.into())
                    .with_context("pool-reads", reads.unwrap_or(0).into()));
            }
        }
        self.append_control(writer_epoch, Record::FormatFloor { version: version.into() }).await
    }
}

fn admits(pool_reads: Option<u32>, version: u32) -> bool { pool_reads.is_some_and(|reads| reads >= version) }

#[cfg(test)]
mod tests {
    use super::admits;

    #[test]
    fn the_gate_admits_a_format_only_once_every_member_reads_it() {
        assert!(admits(Some(3), 3));
        assert!(admits(Some(4), 3));
        assert!(!admits(Some(2), 3), "one member still reading only the floor holds it");
        assert!(!admits(None, 1), "a pool with no member in sight admits nothing");
    }
}

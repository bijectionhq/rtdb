use std::collections::BTreeMap;
use std::sync::Arc;

use rtdb_value::error::Result;

use rtdb_session::node_runtime::{Database, Node};
use rtdb_database::AttachmentHealth;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HealthResponse { pub status: u16, pub headers: BTreeMap<String, String>, pub body: String }
impl HealthResponse {
    fn text(status: u16, body: impl Into<String>) -> Self { Self { status, headers: BTreeMap::new(), body: body.into() } }
}

/// The node's probes, read from the Multi databases attached to it.
#[derive(Clone)]
pub struct HealthChecks { node: Node }
impl HealthChecks {
    pub fn new(node: Node) -> Self { Self { node } }

    fn attached(&self) -> Vec<(String, Arc<Database>)> {
        self.node.catalog().open_databases().into_iter().collect()
    }

    /// A placed node starts with nothing attached, and attaches a database only once it has recovered.
    pub fn started(&self) -> HealthResponse { HealthResponse::text(200, "Started.") }

    pub async fn alive(&self) -> Result<HealthResponse> {
        let databases = self.attached();
        let (mut unhealthy, mut writing, mut unflushed) = (0usize, 0usize, 0u64);
        let mut critical = Vec::new();
        for (name, database) in &databases {
            match database.serving().placed().health().status() {
                AttachmentHealth::Failed(error) => {
                    unhealthy += 1;
                    if name == rtdb_value::names::DEFAULT_DATABASE { critical.push(format!("{name} (ingestion error: {error})")); }
                }
                AttachmentHealth::Writing { unflushed_bytes, .. } => {
                    writing += 1;
                    unflushed = unflushed.saturating_add(unflushed_bytes);
                }
                AttachmentHealth::Following => {}
            }
        }
        let mut response = if critical.is_empty() { HealthResponse::text(200, "Alive.") }
            else { HealthResponse::text(503, format!("Unhealthy: {}", critical.join(", "))) };
        response.headers.insert("X-RTDB-Databases-Checked".into(), databases.len().to_string());
        response.headers.insert("X-RTDB-Databases-Unhealthy".into(), unhealthy.to_string());
        response.headers.insert("X-RTDB-Databases-Writing".into(), writing.to_string());
        response.headers.insert("X-RTDB-Unflushed-Bytes".into(), unflushed.to_string());
        Ok(response)
    }

    pub fn ready(&self) -> HealthResponse { HealthResponse::text(200, "Ready.") }

    pub async fn finish_block(&self, database: Option<&str>) -> HealthResponse {
        let databases = match database {
            None => self.attached(),
            Some(name) => match self.node.catalog().database(name) {
                Ok(database) => vec![(name.to_owned(), database)],
                Err(error) => return HealthResponse::text(500, format!("Exception when calling endpoint - {error}")),
            },
        };
        let mut flushed = 0usize;
        for (_, database) in &databases {
            match database.serving().placed().health().finish_block().await {
                Ok(cut) => flushed += usize::from(cut),
                Err(error) => return HealthResponse::text(500, format!("Error flushing block: {error}")),
            }
        }
        HealthResponse::text(200, format!("Block flushed in {flushed} of {} database(s).", databases.len()))
    }
}

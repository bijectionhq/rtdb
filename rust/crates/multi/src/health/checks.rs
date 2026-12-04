use std::collections::BTreeMap;
use std::sync::Arc;

use rtdb_types::Result;

use rtdb_session::node_runtime::{Database, Node};
use rtdb_cell::database_handle::AttachmentHealth;
use rtdb_session::serving::Health;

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
        self.node.catalog().open_databases().into_iter().filter(|(_, database)| health(database).is_some()).collect()
    }

    /// A placed node starts with nothing attached, and attaches a database only once it has recovered.
    pub fn started(&self) -> HealthResponse { HealthResponse::text(200, "Started.") }

    pub async fn alive(&self) -> Result<HealthResponse> {
        let databases = self.attached();
        let (mut unhealthy, mut writing, mut unflushed) = (0usize, 0usize, 0u64);
        let mut critical = Vec::new();
        for (name, database) in &databases {
            match health(database).map(|health| health.status()) {
                Some(AttachmentHealth::Failed(error)) => {
                    unhealthy += 1;
                    if name == "xtdb" { critical.push(format!("{name} (ingestion error: {error})")); }
                }
                Some(AttachmentHealth::Writing { unflushed_bytes, .. }) => {
                    writing += 1;
                    unflushed = unflushed.saturating_add(unflushed_bytes);
                }
                Some(AttachmentHealth::Following | AttachmentHealth::Busy) | None => {}
            }
        }
        let mut response = if critical.is_empty() { HealthResponse::text(200, "Alive.") }
            else { HealthResponse::text(503, format!("Unhealthy: {}", critical.join(", "))) };
        response.headers.insert("X-XTDB-Databases-Checked".into(), databases.len().to_string());
        response.headers.insert("X-XTDB-Databases-Unhealthy".into(), unhealthy.to_string());
        response.headers.insert("X-XTDB-Databases-Writing".into(), writing.to_string());
        response.headers.insert("X-XTDB-Unflushed-Bytes".into(), unflushed.to_string());
        Ok(response)
    }

    pub fn ready(&self) -> HealthResponse { HealthResponse::text(200, "Ready.") }

    pub async fn finish_block(&self, database: Option<&str>) -> HealthResponse {
        let databases = match database {
            None => self.attached(),
            Some(name) => match self.node.catalog().database(name) {
                Ok(database) if health(&database).is_some() => vec![(name.to_owned(), database)],
                Ok(_) => return HealthResponse::text(500, format!("Exception when calling endpoint - {name} has no Multi writer")),
                Err(error) => return HealthResponse::text(500, format!("Exception when calling endpoint - {error}")),
            },
        };
        let mut flushed = 0usize;
        for (_, database) in &databases {
            let Some(health) = health(database) else { continue };
            match health.finish_block().await {
                Ok(cut) => flushed += usize::from(cut),
                Err(error) => return HealthResponse::text(500, format!("Error flushing block: {error}")),
            }
        }
        HealthResponse::text(200, format!("Block flushed in {flushed} of {} database(s).", databases.len()))
    }
}

fn health(database: &Database) -> Option<&dyn Health> {
    database.serving_driver().health()
}

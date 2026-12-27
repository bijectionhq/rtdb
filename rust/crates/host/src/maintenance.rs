//! The node checks database authority independently of Control's operator check.
#[cfg(feature = "servers")]
use std::sync::Arc;
#[cfg(feature = "servers")]
use http::HeaderMap;
#[cfg(feature = "servers")]
use rtdb_auth::{Authenticator, Method as AuthMethod, Principal};
#[cfg(feature = "servers")]
use rtdb_grpc::login::{self, Credentials};
#[cfg(feature = "servers")]
use rtdb_session::admission::check_attachment;
#[cfg(feature = "servers")]
use rtdb_value::error::Anomaly;
use rtdb_value::error::Result;
#[cfg(feature = "servers")]
use tokio_util::sync::CancellationToken;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod maintenance_step;

#[cfg(feature = "servers")]
async fn authenticate(auth: &Authenticator, headers: &HeaderMap, peer: Option<&str>) -> Option<Arc<Principal>> {
    if !maintenance_step::without_chain(login::capability_chain(headers)) {
        return None;
    }
    let credentials = maintenance_step::proved(Credentials::parse(headers))?;
    let outcome = match &credentials {
        Credentials::Basic { user, secret, .. } if auth.method_for(Some(user), peer) == Some(AuthMethod::Password) => {
            maintenance_step::proved(auth.password_login(user, secret, peer).await)?
        }
        Credentials::Client { id, secret, .. } =>
            maintenance_step::proved(auth.resolve_client_credentials(id, secret, peer).await)?,
        _ => return None,
    };
    maintenance_step::proved(auth.admit_configured(outcome))
}

/// Builds and validates the node's cold-tier Parquet promotion policy from host configuration.
pub(crate) fn cold_tier_policy(
    configuration: &crate::config::NodeConfiguration,
) -> Result<Option<rtdb_maintenance::ColdTierPolicy>> {
    configuration.domain_storage.cold_tier.to_policy()
}

/// Warns if `memory` does not hold the largest merge. A smaller process starts, because only large rows fill the pages of a file.
pub(crate) fn warn_of_small_merges(memory: &rtdb_budget::memory::MemoryBudget) {
    if let Some(missing) = merge_shortage(memory.limit_bytes()) {
        ::tracing::warn!(execution_memory_bytes = memory.limit_bytes(), missing, "The execution memory of this process is below what the largest merge may hold. A table whose rows are larger than about 4 KiB can then stop being compacted, until writes to it are refused. Raise the memory limit so that the execution memory grows by the missing bytes");
    }
}

/// The bytes that are missing to `execution_memory_bytes` for the largest merge.
fn merge_shortage(execution_memory_bytes: usize) -> Option<usize> {
    maintenance_step::missing_bytes(rtdb_maintenance::FULL_MERGE_BYTES, execution_memory_bytes)
}

/// Builds the compaction `MergeConfig` carrying any enabled `ColdTierPolicy` from host configuration.
pub(crate) fn merge_config(
    configuration: &crate::config::NodeConfiguration,
) -> Result<rtdb_maintenance::MergeConfig> {
    Ok(rtdb_maintenance::MergeConfig {
        cold_tier: cold_tier_policy(configuration)?,
        ..rtdb_maintenance::MergeConfig::new(std::env::temp_dir())
    })
}

#[cfg(feature = "servers")]
pub(crate) struct Maintenance {
    pub seats: Arc<rtdb_cell::lifecycle::seats::Seats>,
    pub server: crate::runtime::ServerHandle,
    pub commands: tokio::sync::mpsc::UnboundedSender<crate::driver::Command>,
    pub cold_tier_policy: Option<rtdb_maintenance::ColdTierPolicy>,
}

#[cfg(feature = "servers")]
impl Maintenance {
    #[allow(dead_code)]
    pub(crate) fn cold_tier_policy(&self) -> Option<rtdb_maintenance::ColdTierPolicy> {
        self.cold_tier_policy
    }
}

#[cfg(feature = "servers")]
#[async_trait::async_trait]
impl rtdb_adapter_services::admin::maintenance::NodeMaintenance for Maintenance {
    fn request_drain(&self) -> Result<()> {
        self.commands.send(crate::driver::Command::Shutdown)
            .map_err(|_| Anomaly::from_code(crate::errors::NOT_SERVING, "The node has stopped"))
    }

    async fn flush(&self, name: &str, peer: Option<&str>, headers: HeaderMap) -> Result<bool> {
        let denied = || Anomaly::from_code(rtdb_cell_registers::errors::ACCESS_DENIED, "Block flush denied");
        let principal = authenticate(self.server.authenticator(), &headers, peer).await.ok_or_else(denied)?;
        let node = self.server.node();
        principal.revalidate(node.now()).await?;
        principal.authorize_control(name).map_err(|_| denied())?;
        let id = crate::handle::bound(self.seats.registers(), self.seats.pool(), name).await?.ok_or_else(denied)?;
        let catalog = rtdb_cell::databases::catalog_name(id);
        let database = node.catalog().database(&catalog).map_err(|_| denied())?;
        principal.revalidate(node.now()).await?;
        principal.authorize_control(name).map_err(|_| denied())?;
        check_attachment(&principal, &database, node, &CancellationToken::new()).map_err(|_| denied())?;
        database.serving().placed().health().finish_block().await
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::config::{NodeConfiguration, yaml::parse_yaml};

    #[test]
    fn a_process_with_less_memory_than_the_largest_merge_knows_what_is_missing() {
        assert_eq!(rtdb_maintenance::FULL_MERGE_BYTES, 676 << 20, "the monitoring guide names this figure");
        assert_eq!((merge_shortage(676 << 20), merge_shortage(usize::MAX)), (None, None));
        assert_eq!(merge_shortage((676 << 20) - 1), Some(1));
    }

    #[test]
    fn maintenance_builds_cold_tier_policy_and_merge_config_from_host_config() {
        let disabled = NodeConfiguration::from_engine(parse_yaml("{}").unwrap(), std::time::UNIX_EPOCH).unwrap();
        assert_eq!(cold_tier_policy(&disabled).unwrap(), None);
        assert_eq!(merge_config(&disabled).unwrap().cold_tier, None);

        let enabled = NodeConfiguration::from_engine(
            parse_yaml("domainStorage: {coldTier: {enabled: true, warmWindowDays: 21, indexedRowGroupRows: 16384, archiveRowGroupRows: 65536, maxPatchRatioBps: 3000}}").unwrap(),
            std::time::UNIX_EPOCH,
        ).unwrap();
        let policy = cold_tier_policy(&enabled).unwrap().expect("enabled cold tier policy");
        assert_eq!(policy.warm_window, Duration::from_secs(21 * 86_400));
        assert_eq!(policy.indexed_row_group_rows, 16_384);
        assert_eq!(policy.archive_row_group_rows, 65_536);
        assert_eq!(policy.max_patch_ratio_bps, 3_000);
        assert_eq!(merge_config(&enabled).unwrap().cold_tier, Some(policy));
    }
}

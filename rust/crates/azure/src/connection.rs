use rtdb_blob::error::{Error, Result};
use url::Url;

use crate::AzureConfig;

pub(crate) struct ResolvedEndpoint {
    pub account: String,
    pub endpoint: Url,
}

pub(crate) fn resolve_endpoint(config: &AzureConfig) -> Result<ResolvedEndpoint> {
    if config.storage_account.is_empty() || config.container.is_empty() {
        return Err(Error::probe_refused(
            "azure",
            "Azure requires a nonempty storage_account and container",
        ));
    }
    let raw = config
        .storage_account_endpoint
        .clone()
        .unwrap_or_else(|| format!("https://{}.blob.core.windows.net", config.storage_account));
    let url = Url::parse(&raw)
        .map_err(|_| Error::probe_refused("azure", "invalid Azure endpoint URL"))?;
    if url.scheme() != "https"
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(Error::probe_refused(
            "azure",
            "Azure endpoint must be an HTTPS URL without credentials, query, or fragment",
        ));
    }
    Ok(ResolvedEndpoint { account: config.storage_account.clone(), endpoint: url })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_default_and_explicit_endpoints_and_refuses_invalid() {
        let cfg = AzureConfig::new("acct", "cont");
        let resolved = resolve_endpoint(&cfg).unwrap();
        assert_eq!(resolved.account, "acct");
        assert_eq!(resolved.endpoint.as_str(), "https://acct.blob.core.windows.net/");

        let mut custom = AzureConfig::new("acct", "cont");
        custom.storage_account_endpoint = Some("https://127.0.0.1:10000/devstoreaccount1".into());
        assert_eq!(
            resolve_endpoint(&custom).unwrap().endpoint.as_str(),
            "https://127.0.0.1:10000/devstoreaccount1"
        );

        custom.storage_account_endpoint = Some("http://127.0.0.1:10000/devstoreaccount1".into());
        assert!(resolve_endpoint(&custom).is_err());

        let mut bad = AzureConfig::new("acct", "cont");
        bad.storage_account_endpoint = Some("https://user:pass@example.com".into());
        assert!(resolve_endpoint(&bad).is_err());
    }
}

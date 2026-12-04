use rtdb_storage::ObjectKey;
use rtdb_types::{Anomaly, Result, S3ObjectNamespace};

use crate::{S3Config, parse_endpoint};

impl S3Config {
    /// Resolves the declared namespace a literal-key store must open, using only explicit configuration.
    pub(crate) fn declared_classic_key_scope(
        &self,
        root: &ObjectKey,
    ) -> Result<(S3ObjectNamespace, ObjectKey)> {
        let Some(region) = self.region.as_ref().filter(|region| !region.is_empty()) else {
            return Err(invalid(
                "An explicit S3 region is required for key qualification",
            ));
        };
        if self.bucket.is_empty() || self.terminal_scope.is_some() {
            return Err(invalid("A Classic S3 bucket must be explicitly configured"));
        }
        self.require_cell_root(root)?;
        let endpoint = self.endpoint.as_deref().map(parse_endpoint).transpose()?;
        let (endpoint, _) = self.address_endpoint(endpoint)?;
        let namespace = S3ObjectNamespace {
            bucket: self.bucket.clone(),
            endpoint: endpoint.map(|endpoint| endpoint.to_string()),
            region: Some(region.clone()),
        };
        Ok((namespace, self.object_prefix(root)?))
    }
}

fn invalid(message: &'static str) -> Anomaly {
    Anomaly::incorrect("rtdb.s3/classic-key-scope", message)
}

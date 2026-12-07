use rtdb_value::coord::Version;
use serde::{de::DeserializeOwned, Serialize};

/// The fold's root image and its names, which the catalog stores on the schema page.
pub trait RootMetadata: Serialize + DeserializeOwned {
    type Names: Serialize + DeserializeOwned;

    fn schema_names(&self) -> Option<Self::Names>;
    fn with_schema_names(self, names: Self::Names) -> Self;
    fn census(&self) -> &crate::census::CensusFold;
    fn with_census(self, census: crate::census::CensusFold) -> Self;
}

/// The revocation position supplied by the fold to the catalog.
pub trait CustodyRevocations {
    fn revoked_at(&self, group: [u8; 16]) -> Option<Version>;
}

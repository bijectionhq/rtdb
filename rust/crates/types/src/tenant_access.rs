use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum TenantAccess {
    Hidden,
    Granted { principals: BTreeSet<String> },
}

impl TenantAccess {
    pub fn admits(&self, principal: Option<&str>) -> bool {
        matches!(self, Self::Granted { principals } if principal.is_some_and(|principal| principals.contains(principal)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provisioned_tenant_access_preserves_the_directory_representation() {
        let wire = r#"{"state":"granted","principals":["ada"]}"#;
        let access = serde_json::from_str::<TenantAccess>(wire).unwrap();
        assert!(access.admits(Some("ada")));
        assert!(!access.admits(Some("bea")));
        assert!(!access.admits(None));
        assert_eq!(serde_json::to_string(&access).unwrap(), wire);
        assert_eq!(serde_json::to_string(&TenantAccess::Hidden).unwrap(), r#"{"state":"hidden"}"#);
    }
}

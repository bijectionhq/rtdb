//! `rtdb grant-root`: the operator's administration of a pool's grant roots (Pass M §3.2 `TrustRootAdmin`), the roots
//! whose capability chains the pool's nodes admit. A node's `authn` names no account, so registering a root is how a
//! client issuer (an application's gateway, a managed issuer, or a key an operator holds) gains authority in a pool.
//!
//! Every action runs at the cell control listener over `rtdb.admin.v1`, under the operator's certificate of the
//! cell's control pool: the issuance function issues it to whoever holds the cell's control role at the time, so
//! authority over a pool's first root is that live tenure and no stored secret.

use rtdb_cell_api::root_admin::OperatorRootAdmin;
use rtdb_value::error::{Anomaly, Result};

use crate::arguments::{Arguments, io, usage};

/// The actions of `rtdb grant-root`.
pub(crate) const ACTIONS: [&str; 4] = ["show", "register", "widen", "remove"];

pub(crate) async fn grant_root(action: &str, arguments: &Arguments, effects: &rtdb_effects::Effects) -> Result<()> {
    let pool = arguments.required("pool")?;
    let dialer = crate::operator_dialer(arguments, effects).await?;
    let mut admin = OperatorRootAdmin::connect(&dialer, arguments.required("control")?).await?;
    match action {
        "show" => crate::print(&published(admin.read(pool).await?)?),
        "register" => {
            let edited = admin.register(
                pool,
                arguments.required_number("version")?,
                arguments.required("root")?,
                json_file(arguments, "rule")?,
                json_file(arguments, "ceiling")?,
            ).await?;
            crate::print(&Edited { pool: edited.pool, version: edited.version })
        }
        "widen" => {
            let edited = admin.widen(
                pool,
                arguments.required_number("version")?,
                arguments.required("root")?,
                json_file(arguments, "ceiling")?,
            ).await?;
            crate::print(&Edited { pool: edited.pool, version: edited.version })
        }
        "remove" => {
            let edited = admin.remove(pool, arguments.required_number("version")?, arguments.required("root")?).await?;
            crate::print(&Edited { pool: edited.pool, version: edited.version })
        }
        _ => Err(usage(format!("Unknown grant-root action {action}"))),
    }
}

/// The JSON document `--<flag>` names, sent as written; the control process validates it.
fn json_file(arguments: &Arguments, flag: &str) -> Result<Vec<u8>> {
    let bytes = std::fs::read(arguments.required(flag)?).map_err(io)?;
    serde_json::from_slice::<serde_json::Value>(&bytes).map_err(|error| usage(format!("--{flag} is not JSON: {error}")))?;
    Ok(bytes)
}

#[derive(serde::Serialize)]
struct Edited {
    pool: String,
    version: u64,
}

#[derive(Debug, PartialEq, serde::Serialize)]
struct Published {
    pool: String,
    version: u64,
    roots: Vec<PublishedRoot>,
}

#[derive(Debug, PartialEq, serde::Serialize)]
struct PublishedRoot {
    root_id: String,
    version: u64,
    rule: serde_json::Value,
    maximum_scope: serde_json::Value,
}

fn published(set: rtdb_adapter_api::admin::v1::GrantRootSet) -> Result<Published> {
    let json = |bytes: &[u8]| {
        serde_json::from_slice(bytes).map_err(|error| Anomaly::from_code(crate::errors::OPERATOR, error.to_string()))
    };
    let roots = set.roots.iter().map(|root| Ok(PublishedRoot {
        root_id: root.root_id.clone(),
        version: root.version,
        rule: json(&root.rule)?,
        maximum_scope: json(&root.maximum_scope)?,
    })).collect::<Result<_>>()?;
    Ok(Published { pool: set.pool, version: set.version, roots })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_published_set_prints_its_rules_and_ceilings_as_json() {
        let set = rtdb_adapter_api::admin::v1::GrantRootSet {
            pool: "orders".into(),
            version: 3,
            roots: vec![rtdb_adapter_api::admin::v1::GrantRoot {
                root_id: "gateway".into(),
                version: 2,
                rule: br#"{"kind":"single","key":{"algorithm":"ed25519","public_key":[1,2]}}"#.to_vec(),
                maximum_scope: br#"{"coverage":{"kind":"pool"},"rights":["read"]}"#.to_vec(),
            }],
        };
        let printed = serde_json::to_value(published(set).unwrap()).unwrap();
        assert_eq!(printed["version"], 3);
        assert_eq!(printed["roots"][0]["root_id"], "gateway");
        assert_eq!(printed["roots"][0]["rule"]["kind"], "single");
        assert_eq!(printed["roots"][0]["maximum_scope"]["coverage"]["kind"], "pool");
    }

    #[test]
    fn a_root_that_is_not_json_does_not_print() {
        let set = rtdb_adapter_api::admin::v1::GrantRootSet {
            pool: "orders".into(),
            version: 1,
            roots: vec![rtdb_adapter_api::admin::v1::GrantRoot {
                root_id: "gateway".into(),
                version: 1,
                rule: b"not json".to_vec(),
                maximum_scope: b"{}".to_vec(),
            }],
        };
        assert!(published(set).is_err());
    }
}

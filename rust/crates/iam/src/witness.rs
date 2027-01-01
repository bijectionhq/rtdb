//! A source cell's witness policies. Partner identities and the replica policy share their exact key scopes.

use rtdb_domain::names::CellName;
use rtdb_domain::witness_key::WitnessKey;
use serde_json::{Value, json};

use super::{Facts, acts::Act};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod witness_step;
use witness_step::{Partner, Table, TableScope, WriteScope, partner_write, table_scope};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WitnessFacts {
    /// Serving table, then recovery replica.
    pub tables: [String; 2],
    pub home_role: String,
    pub member_conditions: Option<Value>,
    pub member_role: Option<String>,
    pub partner_controls: Vec<String>,
    pub partner_nodes: Vec<String>,
}

/// Generate the Terraform lookup from the single bytes admitted by CellName and the witness component codec.
fn alphabet() -> Value {
    Value::Object((0u8..=127).filter_map(|byte| {
        let name = CellName::try_from(char::from(byte).to_string()).ok()?;
        Some((name.as_str().to_owned(), json!(rtdb_storage_encoding::ordered_hex::hex_bytes(name.as_str().as_bytes()))))
    }).collect())
}

pub(super) fn terraform_template() -> String {
    let alphabet = alphabet();
    let body = document(None);
    format!("${{jsonencode([for encoded in [join(\"\", [for c in split(\"\", cell) : {alphabet}[c]])] : {body}][0])}}\n")
}

#[allow(clippy::expect_used, reason = "The renderer inserts only JSON-encoded values into a fixed JSON document.")]
pub(super) fn concrete(facts: &Facts) -> Value {
    serde_json::from_str(&document(Some(facts))).expect("witness policy JSON")
}

fn table_values(facts: Option<&Facts>) -> (String, String) {
    let tables = facts.map(|facts| {
        let [serving, replica] = &facts.witness.tables;
        (json!(serving).to_string(), json!(replica).to_string())
    });
    witness_step::table_bindings(tables, "serving".into(), "replica".into())
}

fn key_values(facts: Option<&Facts>) -> (String, String) {
    match facts {
        Some(f) => (WitnessKey::cell(f.cell.as_str()).as_str().to_owned(), format!("{}*", WitnessKey::exposure_prefix(f.cell.as_str()))),
        None => (format!("{}/${{encoded}}", WitnessKey::CELL), format!("{}/${{encoded}}/*", WitnessKey::EXPOSURE)),
    }
}

/// Each variable is a Terraform expression in a template and a JSON value for a bound deployment.
fn document(facts: Option<&Facts>) -> String {
    let bind = |expression: &str, value: fn(&WitnessFacts) -> Value| {
        facts.map_or_else(|| expression.to_owned(), |f| value(&f.witness).to_string())
    };
    let (serving, replica) = table_values(facts);
    let home = bind("home_role", |w| json!(w.home_role));
    let member = bind("member_conditions", |w| json!(w.member_conditions));
    let local = bind("local_roles", |w| json!(std::iter::once(&w.home_role).chain(w.member_role.iter()).collect::<Vec<_>>()));
    let controls = bind("partner_controls", |w| json!(w.partner_controls));
    let nodes = bind("partner_nodes", |w| json!(w.partner_nodes));
    let partners = bind("concat(partner_controls, partner_nodes)", |w| json!([&w.partner_controls[..], &w.partner_nodes[..]].concat()));
    let all = bind("concat(local_roles, partner_controls, partner_nodes)", |w| {
        json!(std::iter::once(&w.home_role).chain(w.member_role.iter()).chain(&w.partner_controls).chain(&w.partner_nodes).collect::<Vec<_>>())
    });
    let (cell, exposures) = key_values(facts);
    let get = Act::GetItem.right();
    let put = Act::PutItem.right();
    let table = |TableScope { arn, roles }: TableScope<'_>| format!(r#"[
    {{"Sid":"WitnessRegistersForCellRoles","Effect":"Allow","Principal":"*","Action":["{get}","{put}"],"Resource":{arn},"Condition":{{"ArnLike":{{"aws:PrincipalArn":[{home}]}}}}}},
    {{"Sid":"DenyWitnessWritesOutsideCellRoles","Effect":"Deny","Principal":"*","Action":["{put}"],"Resource":{arn},"Condition":{{"ArnNotLike":{{"aws:PrincipalArn":{roles}}}}}}},
    {{"Sid":"DenyWitnessReadsOutsideCellRolesAndPartners","Effect":"Deny","Principal":"*","Action":["{get}"],"Resource":{arn},"Condition":{{"ArnNotLike":{{"aws:PrincipalArn":{roles}}}}}}},
    {{"Sid":"DenyWitnessOtherDataOperations","Effect":"Deny","Principal":"*","Action":["dynamodb:BatchGetItem","dynamodb:BatchWriteItem","dynamodb:DeleteItem","dynamodb:UpdateItem","dynamodb:Query","dynamodb:Scan","dynamodb:TransactGetItems","dynamodb:TransactWriteItems","dynamodb:PartiQLDelete","dynamodb:PartiQLInsert","dynamodb:PartiQLSelect","dynamodb:PartiQLUpdate","dynamodb:ImportTable","dynamodb:RestoreTableToPointInTime","dynamodb:UpdateTimeToLive"],"Resource":{arn}}}
  ]"#);
    let primary = table(table_scope(Table::Serving, &serving, &replica, &local, &all));
    let secondary = table(table_scope(Table::Replica, &serving, &replica, &local, &all));
    let control = partner_write(Partner::Control, &controls, &nodes, &cell, &exposures);
    let node = partner_write(Partner::Node, &controls, &nodes, &cell, &exposures);
    let WriteScope { roles: control_roles, key: fence, allow: allow_fence, deny: deny_fence } = control;
    let WriteScope { roles: node_roles, key: exposure, allow: allow_exposure, deny: deny_exposure } = node;
    let read = format!(r#"{{"Sid":"ReadSourceWitnessReplica","Effect":"Allow","Action":["{get}"],"Resource":{replica}}}"#);
    format!(r#"{{
  "node": [
    {{"Sid":"RecoveryWitnessRegisters","Effect":"Allow","Action":["{get}","{put}"],"Resource":[{serving},{replica}]}}
  ],
  "serving": {primary},
  "replica": {secondary},
  "members": [
    {{"Sid":"WitnessRegistersForMemberNodes","Effect":"Allow","Principal":"*","Action":["{get}","{put}"],"Resource":{serving},"Condition":{member}}},
    {{"Sid":"WitnessRegistersForMemberNodes","Effect":"Allow","Principal":"*","Action":["{get}","{put}"],"Resource":{replica},"Condition":{member}}}
  ],
  "partners": [
    {{"Sid":"WitnessReadsForRecoveryPartners","Effect":"Allow","Principal":"*","Action":["{get}"],"Resource":{replica},"Condition":{{"ArnLike":{{"aws:PrincipalArn":{partners}}}}}}},
    {{"Sid":"WitnessLossFenceForRecoveryPartnerControls","Effect":"Allow","Principal":"*","Action":["{put}"],"Resource":{replica},"Condition":{{"ArnLike":{{"aws:PrincipalArn":{control_roles}}},"{allow_fence}":{{"dynamodb:LeadingKeys":["{fence}"]}}}}}},
    {{"Sid":"DenyRecoveryPartnerControlsOtherWitnessItems","Effect":"Deny","Principal":"*","Action":["{put}"],"Resource":{replica},"Condition":{{"ArnLike":{{"aws:PrincipalArn":{control_roles}}},"{deny_fence}":{{"dynamodb:LeadingKeys":["{fence}"]}}}}}},
    {{"Sid":"WitnessExposuresForRecoveryPartnerNodes","Effect":"Allow","Principal":"*","Action":["{put}"],"Resource":{replica},"Condition":{{"ArnLike":{{"aws:PrincipalArn":{node_roles}}},"{allow_exposure}":{{"dynamodb:LeadingKeys":["{exposure}"]}}}}}},
    {{"Sid":"DenyRecoveryPartnerNodesOtherWitnessItems","Effect":"Deny","Principal":"*","Action":["{put}"],"Resource":{replica},"Condition":{{"ArnLike":{{"aws:PrincipalArn":{node_roles}}},"{deny_exposure}":{{"dynamodb:LeadingKeys":["{exposure}"]}}}}}}
  ],
  "source_control": [
    {read},
    {{"Sid":"FenceSourceWitnessRecord","Effect":"Allow","Action":["{put}"],"Resource":{replica},"Condition":{{"{allow_fence}":{{"dynamodb:LeadingKeys":["{fence}"]}}}}}}
  ],
  "source_node": [
    {read},
    {{"Sid":"RegisterSourceRestoreExposures","Effect":"Allow","Action":["{put}"],"Resource":{replica},"Condition":{{"{allow_exposure}":{{"dynamodb:LeadingKeys":["{exposure}"]}}}}}}
  ]
}}"#)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Policy, tests::{covers, facts, statement}};
    use uuid::Uuid;

    #[test]
    fn every_admitted_cell_byte_has_the_witness_spelling() {
        let map = alphabet();
        for byte in 0u8..=127 {
            let name = char::from(byte).to_string();
            let Some(hex) = map.get(name.as_str()) else {
                assert!(CellName::try_from(name).is_err());
                continue;
            };
            assert!(CellName::try_from(name.clone()).is_ok());
            let encoded = hex.as_str().unwrap();
            assert_eq!(format!("{}/{encoded}", WitnessKey::CELL), WitnessKey::cell(&name).as_str());
            assert_eq!(format!("{}/{encoded}/", WitnessKey::EXPOSURE), WitnessKey::exposure_prefix(&name));
        }
    }

    #[test]
    fn only_the_replica_exempts_partners_from_table_denials() {
        let mut deployment = facts(None);
        deployment.witness.member_role = Some("member".into());
        let policy = concrete(&deployment);
        let home = &deployment.witness.home_role;
        for (table, roles) in [
            ("serving", json!([home, "member"])),
            ("replica", json!([home, "member", "control", "node"])),
        ] {
            let statements = policy[table].as_array().unwrap();
            for sid in ["DenyWitnessWritesOutsideCellRoles", "DenyWitnessReadsOutsideCellRolesAndPartners"] {
                let denial = statement(statements, sid);
                assert_eq!(denial["Effect"], "Deny");
                assert_eq!(denial["Resource"], table);
                assert_eq!(denial["Condition"]["ArnNotLike"]["aws:PrincipalArn"], roles);
            }
        }
    }

    #[test]
    fn both_sides_grant_only_the_source_record_or_its_exposure_subtree() {
        let mut deployment = facts(None);
        deployment.cell = CellName::try_from("cell-09z".to_owned()).unwrap();
        let policy = crate::concrete(Policy::Witness, &deployment).unwrap();
        let cell = deployment.cell.as_str();
        let fence = WitnessKey::cell(cell);
        let exposure = |name: &str| WitnessKey::exposure(name, Uuid::from_u128(1), Uuid::from_u128(2));
        let partners = policy["partners"].as_array().unwrap();
        for (role, allow, deny, operator, inverse, key) in [
            ("source_control", "WitnessLossFenceForRecoveryPartnerControls", "DenyRecoveryPartnerControlsOtherWitnessItems",
                "ForAllValues:StringEquals", "ForAnyValue:StringNotEquals", fence.as_str().to_owned()),
            ("source_node", "WitnessExposuresForRecoveryPartnerNodes", "DenyRecoveryPartnerNodesOtherWitnessItems",
                "ForAllValues:StringLike", "ForAnyValue:StringNotLike", format!("{}*", WitnessKey::exposure_prefix(cell))),
        ] {
            let identity = &policy[role][1];
            let grant = statement(partners, allow);
            let denial = statement(partners, deny);
            assert_eq!(policy[role][0]["Action"], json!([Act::GetItem.right()]));
            assert_eq!(grant["Effect"], "Allow");
            assert_eq!(denial["Effect"], "Deny");
            let principals = if role == "source_control" { json!(["control"]) } else { json!(["node"]) };
            assert_eq!(grant["Condition"]["ArnLike"]["aws:PrincipalArn"], principals);
            assert_eq!(grant["Condition"]["ArnLike"], denial["Condition"]["ArnLike"]);
            for (write, test) in [(identity, operator), (&grant, operator), (&denial, inverse)] {
                assert_eq!(write["Action"], json!([Act::PutItem.right()]));
                assert_eq!(write["Resource"], "replica");
                assert_eq!(write["Condition"][test]["dynamodb:LeadingKeys"], json!([key]));
            }
            assert_eq!(covers(&key, fence.as_str()), role == "source_control");
            assert_eq!(covers(&key, exposure(cell).as_str()), role == "source_node");
            assert!(!covers(&key, exposure("cell-09zz").as_str()));
            assert!(!covers(&key, WitnessKey::cell("cell-09zz").as_str()));
        }
    }
}

//! What an authenticated caller may do, as `rtdb.session.v1` tells it to that caller.
//!
//! The Data and the native service answer the same message, so that a host can compare it with its needs before it serves.

use rtdb_auth::{AccessVerb, DatabaseSession, Coverage, Holdings, PolicyGrant, Principal, RightSet};
use {rtdb_value::error::Result, rtdb_domain::scope::ScopeFilter};
use rtdb_wire::session::v1::{self as wire, effective_capabilities::Reach};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod caller_w42_step;
use caller_w42_step::{reported_rights, told};

pub fn effective_capabilities(principal: &Principal) -> Result<wire::EffectiveCapabilities> {
    Ok(match principal.holdings()? {
        Holdings::Account { every_other, named } => wire::EffectiveCapabilities {
            databases: Some(of_account(every_other)),
            named: named.iter().map(|(database, grant)| wire::NamedGrant {
                database: database.clone(), grant: Some(of_account(grant)),
            }).collect(),
            reach: Some(Reach::EveryDatabase(())),
            orders: Vec::new(),
        },
        Holdings::Capability(capability) => wire::EffectiveCapabilities {
            databases: Some(of_capability(capability)),
            named: Vec::new(),
            reach: Some(match capability.coverage() {
                Coverage::Cell => Reach::EveryDatabase(()),
                Coverage::Database { id, .. } => Reach::DatabaseId(id.to_vec()),
                Coverage::KeyRanges { .. } => Reach::KeyRanges(()),
            }),
            orders: ORDERS.into_iter().filter(|(verb, _)| capability.orders_lifecycle(*verb)).map(|(_, order)| order.into()).collect(),
        },
    })
}

fn of_account(grant: &PolicyGrant) -> wire::DatabaseGrant {
    wire::DatabaseGrant {
        rights: rights(grant.rights), rights_at_birth: Vec::new(), all_places: grant.reads_every_place(), control: grant.controls(),
    }
}

fn of_capability(capability: &DatabaseSession) -> wire::DatabaseGrant {
    let (everywhere, at_birth) = reported_rights(capability.rights(), capability.held_rights());
    wire::DatabaseGrant {
        rights: rights(everywhere),
        rights_at_birth: rights(at_birth),
        all_places: capability.reader_scope() == ScopeFilter::Unrestricted,
        control: false,
    }
}

fn rights(held: RightSet) -> Vec<i32> { held.iter().map(told).collect() }

/// The orders of the lifecycle. The other verbs of a chain are told as rights.
const ORDERS: [(AccessVerb, wire::DatabaseOrder); 9] = [
    (AccessVerb::Create, wire::DatabaseOrder::Create),
    (AccessVerb::Fork, wire::DatabaseOrder::Fork),
    (AccessVerb::Suspend, wire::DatabaseOrder::Suspend),
    (AccessVerb::ReadSuspension, wire::DatabaseOrder::ReadSuspension),
    (AccessVerb::Resume, wire::DatabaseOrder::Resume),
    (AccessVerb::Restore, wire::DatabaseOrder::Restore),
    (AccessVerb::Drop, wire::DatabaseOrder::Drop),
    (AccessVerb::Split, wire::DatabaseOrder::Split),
    (AccessVerb::RaiseFloor, wire::DatabaseOrder::RaiseFloor),
];

#[cfg(test)]
mod tests {
    use rtdb_auth::Right;
    use rtdb_domain::scope::ScopeGrant;

    use super::*;

    #[test]
    fn a_birth_grant_lists_only_the_additional_rights_in_wire_order() {
        let reads = RightSet::only(Right::Read);
        let held = reads.with(Right::Export).with(Right::Erase);
        let (everywhere, at_birth) = reported_rights(reads, held);
        assert_eq!(rights(everywhere), vec![wire::Right::Read as i32]);
        assert_eq!(rights(at_birth), vec![wire::Right::Erase as i32, wire::Right::Export as i32]);
        assert_eq!(reported_rights(held, held), (held, RightSet::NONE));
        assert_eq!(reported_rights(RightSet::NONE, held), (RightSet::NONE, held));
    }

    #[test]
    fn grant_bits_report_their_session_rights() {
        for (right, expected) in [
            (Right::Read, wire::Right::Read),
            (Right::Write, wire::Right::Write),
            (Right::HandoffWriter, wire::Right::HandoffWriter),
            (Right::ReadFootprint, wire::Right::ReadFootprint),
            (Right::ReadProtected, wire::Right::ReadProtected),
            (Right::Span, wire::Right::Span),
            (Right::RetirePool, wire::Right::RetirePool),
            (Right::Erase, wire::Right::Erase),
            (Right::Export, wire::Right::Export),
        ] {
            assert_eq!(told(right), expected as i32);
        }
    }

    #[test]
    fn an_account_sees_every_place_only_with_all_labels_and_the_right_to_protected_rows() {
        let reads = RightSet::only(Right::Read);
        let protected = reads.with(Right::ReadProtected);
        let some = ScopeGrant { read: [b"red".to_vec()].into(), write: Default::default() };
        for (grant, all_places) in [
            (PolicyGrant::rights(protected), true),
            (PolicyGrant::rights(reads), false),
            (PolicyGrant::rights(RightSet::NONE), false),
            (PolicyGrant::scoped(protected, some), false),
        ] {
            assert_eq!(of_account(&grant).all_places, all_places, "{grant:?}");
        }
    }

    #[test]
    fn an_account_is_told_its_rights_and_its_control() {
        let grant = PolicyGrant::rights(RightSet::only(Right::Read).with(Right::Erase));
        let read_and_erase = vec![wire::Right::Read as i32, wire::Right::Erase as i32];
        assert_eq!(of_account(&grant).rights, read_and_erase);
        assert!(!of_account(&grant).control);
        assert!(of_account(&grant.with_control().unwrap()).control);
    }

    #[test]
    fn each_right_and_each_order_has_a_name_of_its_own() {
        let told: std::collections::BTreeSet<i32> = Right::ALL.into_iter().map(told).collect();
        assert_eq!(told.len(), Right::ALL.len());
        assert!(!told.contains(&0));
        let orders: std::collections::BTreeSet<i32> = ORDERS.into_iter().map(|(_, order)| order.into()).collect();
        assert_eq!(orders.len(), ORDERS.len());
    }
}

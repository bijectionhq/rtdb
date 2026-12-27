//! The wire form of the edits of declared change interests.

use std::collections::BTreeSet;

use bytes::Bytes;
use rtdb_typed_model::submit::{interest::{ChangeInterest, InterestEdit}, RowDeadlineAddress};
use rtdb_value::place::Selector;
use rtdb_wire::{status::Status, told::reach::{Reach, limit_of, reach}};

use super::{invalid, outcome::address, proto, submit::submit_step::all_distinct, table_to_wire};
use crate::status::field_refused;

pub(super) fn address_to_wire(address: &RowDeadlineAddress) -> proto::RowDeadlineAddress {
    let key = &address.key;
    proto::RowDeadlineAddress {
        table: Some(proto::Table { schema: key.table.schema.clone(), name: key.table.table.clone() }),
        row_key: key.bytes.clone(),
        purpose: address.role.clone(),
    }
}

pub(super) fn interest_to_wire(edit: &InterestEdit) -> Result<proto::ChangeInterestEdit, Status> {
    use proto::change_interest_edit::Edit;

    edit.check().map_err(|_| invalid("invalid change interest"))?;
    let edit = match edit {
        InterestEdit::Declare(interest) => Edit::Declare(proto::ChangeInterest {
            deadline: Some(address_to_wire(&interest.deadline)),
            table: Some(table_to_wire(&interest.table)),
            selector: Some(selector_to_wire(interest.places.as_ref())),
        }),
        InterestEdit::Withdraw { deadline } => Edit::Withdraw(address_to_wire(deadline)),
    };
    Ok(proto::ChangeInterestEdit { edit: Some(edit) })
}

fn selector_to_wire(places: Option<&Selector>) -> proto::change_interest::Selector {
    use proto::change_interest::{Places, Selector as Wire};

    match reach(places) {
        Reach::Everything => Wire::EveryPlace(proto::Empty {}),
        Reach::To(Selector::Places(places)) => Wire::Places(Places {
            place: places.iter().map(|place| Bytes::copy_from_slice(place)).collect(),
        }),
        Reach::To(Selector::Family(family)) => Wire::Family(Bytes::copy_from_slice(family)),
    }
}

/// The checked edit that the wire states.
pub fn interest_from_wire(wire: &proto::ChangeInterestEdit) -> Result<InterestEdit, Status> {
    use proto::change_interest_edit::Edit;

    let edit = match wire.edit.as_ref().ok_or_else(|| invalid("missing change interest edit"))? {
        Edit::Declare(interest) => InterestEdit::Declare(ChangeInterest {
            deadline: address(interest.deadline.as_ref())?,
            table: super::table(interest.table.as_ref())?,
            places: selector_from_wire(interest.selector.as_ref())?,
        }),
        Edit::Withdraw(deadline) => InterestEdit::Withdraw { deadline: address(Some(deadline))? },
    };
    edit.check().map_err(|_| invalid("invalid change interest"))?;
    Ok(edit)
}

fn selector_from_wire(wire: Option<&proto::change_interest::Selector>) -> Result<Option<Selector>, Status> {
    use proto::change_interest::Selector as Wire;

    let told = wire.map(|selector| match selector {
        Wire::EveryPlace(_) => Reach::Everything,
        selector => Reach::To(selector),
    });
    Ok(match limit_of("change_interest.selector", told).map_err(field_refused)? {
        Some(Wire::Places(places)) => {
            let unique: BTreeSet<_> = places.place.iter().map(|place| place.to_vec()).collect();
            if !all_distinct(unique.len(), places.place.len()) { return Err(invalid("the places of a change interest must be distinct")); }
            Some(Selector::Places(unique))
        }
        Some(Wire::Family(family)) => Some(Selector::Family(family.to_vec())),
        Some(Wire::EveryPlace(_)) | None => None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;
    use rtdb_typed_model::{model::TableName, submit::Key};
    use rtdb_value::{id::TableRef, place::row_key};

    fn deadline() -> RowDeadlineAddress {
        RowDeadlineAddress {
            key: Key { table: TableRef::new("app", "handlers"), bytes: row_key(b"home", b"totals").into() },
            role: "refresh".into(),
        }
    }

    fn declare(places: Option<Selector>) -> InterestEdit {
        InterestEdit::Declare(ChangeInterest { deadline: deadline(), table: TableName::new("app", "orders").unwrap(), places })
    }

    #[test]
    fn declare_and_withdraw_round_trip_on_the_wire() {
        for edit in [
            declare(None),
            declare(Some(Selector::Places([b"east".to_vec(), b"west".to_vec()].into()))),
            declare(Some(Selector::Family(b"eu/".to_vec()))),
            InterestEdit::Withdraw { deadline: deadline() },
        ] {
            let sent = interest_to_wire(&edit).unwrap().encode_to_vec();
            let received = proto::ChangeInterestEdit::decode(sent.as_slice()).unwrap();
            assert_eq!(interest_from_wire(&received).unwrap(), edit);
        }
    }

    #[test]
    fn a_declaration_states_its_deadline_and_its_places() {
        use proto::{change_interest::{Places, Selector as Wire}, change_interest_edit::Edit};

        let Some(Edit::Declare(whole)) = interest_to_wire(&declare(None)).unwrap().edit else { panic!("expected a declaration") };
        let refused = |interest| interest_from_wire(&proto::ChangeInterestEdit { edit: Some(Edit::Declare(interest)) }).is_err();
        assert!(!refused(whole.clone()));
        assert!(refused(proto::ChangeInterest { selector: None, ..whole.clone() }));
        assert!(refused(proto::ChangeInterest { deadline: None, ..whole.clone() }));
        assert!(refused(proto::ChangeInterest { table: None, ..whole.clone() }));
        let twice = Wire::Places(Places { place: vec![Bytes::from_static(b"east"); 2] });
        assert!(refused(proto::ChangeInterest { selector: Some(twice), ..whole.clone() }));
        let mut unnamed = whole;
        unnamed.deadline.as_mut().unwrap().purpose.clear();
        assert!(refused(unnamed));
        assert!(interest_from_wire(&proto::ChangeInterestEdit { edit: None }).is_err());
    }
}

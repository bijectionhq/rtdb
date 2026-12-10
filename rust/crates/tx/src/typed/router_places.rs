//! Where a router lifecycle effect lies: the logical typed place its generation's scope names (SHARD-v2 ix-routers).
//!
//! A router generation row is keyed by its [`RouterGenerationId`], whose scope names the table and the logical place the
//! router serves. That place is stable across ownership moves, so a split, a merge or a seat transfer that moves the
//! place moves the rows of its generations with it, whichever shard's iid prefix their keys would otherwise lie at. It is
//! located by the scope's table ([`super::placer`]).

use rtdb_typed::index::generation::RouterGenerationId;
use rtdb_value::id::{EntityId, TableRef};

use super::routers::{router_generations_table, router_models_table};
use crate::transact::Effect;

/// The table and logical place bytes of the generation `effect` writes or erases a row of, `None` for any other effect.
pub fn router_place(effect: &Effect) -> Option<(TableRef, Vec<u8>)> {
    let (table, id) = effect.row_key()?;
    if *table != router_generations_table() && *table != router_models_table() {
        return None;
    }
    let EntityId::String(key) = id else { return None };
    serde_json::from_str::<RouterGenerationId>(&key).ok().map(|id| (id.scope.table, id.scope.place))
}

#[cfg(test)]
mod tests {
    use rtdb_typed::index::generation::RouterScope;
    use rtdb_value::{id::TableRef, ordered::StructFields, value::Value};

    use super::*;
    use crate::typed::routers::router_row_id;

    fn generation(place: &[u8]) -> RouterGenerationId {
        RouterGenerationId {
            scope: RouterScope { table: TableRef::new("app", "items"), projection: [1; 32], table_generation: 0, place: place.to_vec() },
            staged_at: rtdb_value::coord::Version(3),
        }
    }

    #[test]
    fn a_router_row_lies_at_its_scope_s_place_and_no_other_row_does() {
        let id = generation(b"alpha");
        let EntityId::String(key) = router_row_id(&id).unwrap() else { panic!("a router row is keyed by a string") };
        let cells = StructFields::from([("_id".into(), Value::Utf8(key))]);
        for table in [router_generations_table(), router_models_table()] {
            let put = Effect::Put { table, valid: rtdb_value::time::Interval::ALL, cells: cells.clone() };
            assert_eq!(router_place(&put), Some((TableRef::new("app", "items"), b"alpha".to_vec())));
        }
        let other = Effect::Put { table: TableRef::new("app", "items"), valid: rtdb_value::time::Interval::ALL, cells };
        assert_eq!(router_place(&other), None, "a row of another table is not a router row");
    }
}

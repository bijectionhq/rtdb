//! The native drop statement carried by scoped, administrative and census orders.
use rtdb_history::disposal::{Authority, Statement};
use rtdb_wire::admission::v1::{
    HoldDecision, hold_decision::{Decision, NoneStands, ParentEnd, Released, TargetOnly},
};
use uuid::Uuid;

pub fn on_wire(statement: Statement<Uuid>) -> HoldDecision {
    HoldDecision {
        dropped_database_id: statement.dropped.as_bytes().to_vec(),
        listed_database_id: statement.listed.as_bytes().to_vec(),
        hidden_restore_id: statement.restore.map(|id| id.to_vec()),
        decision: Some(match statement.decision {
            Authority::NoneStands { database, position, fence_version } => Decision::NoneStands(NoneStands {
                database_id: database.as_bytes().to_vec(), position: Some(position), fence_version: fence_version.map(|at| at.0),
            }),
            Authority::Released { statement, fence_version } => Decision::Released(Released {
                statement_digest: statement.to_vec(), fence_version: fence_version.map(|at| at.0),
            }),
            Authority::TargetOnly => Decision::TargetOnly(TargetOnly {}),
            Authority::ParentEnd { database, position } => Decision::ParentEnd(ParentEnd {
                database_id: database.as_bytes().to_vec(), position: Some(position),
            }),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::coord::Version;
    use rtdb_wire::told::holds::{Ruling, statement_of};

    #[test]
    fn the_four_bases_keep_their_distinct_scope_across_the_wire() {
        let [listed, dropped, database] = [1, 2, 3].map(Uuid::from_u128);
        for (decision, expected) in [
            (Authority::NoneStands { database, position: 0, fence_version: Some(Version(2)) },
             Ruling::NoneStands { database: *database.as_bytes(), position: 0, fence_version: Some(2) }),
            (Authority::Released { statement: [9; 32], fence_version: None },
             Ruling::Released { statement: [9; 32], fence_version: None }),
            (Authority::TargetOnly, Ruling::TargetOnly),
            (Authority::ParentEnd { database, position: 0 }, Ruling::ParentEnd { database: *database.as_bytes(), position: 0 }),
        ] {
            let wire = on_wire(Statement { listed, dropped, restore: Some([7; 32]), decision });
            let read = statement_of(crate::carried::statement(&wire)).unwrap();
            assert_eq!(read.ruling, expected);
            assert_eq!((read.listed, read.dropped, read.restore), (*listed.as_bytes(), *dropped.as_bytes(), Some([7; 32])));
        }
    }
}

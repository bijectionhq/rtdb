//! The native drop statement carried by scoped, administrative and census orders.
use rtdb_history::disposal::{Coverage, Statement};
use rtdb_wire::disposal::v1::{DropStatement, drop_statement::{self, EndedBranch, Family, TargetOnly}};
use uuid::Uuid;

pub fn on_wire(statement: Statement<Uuid>) -> DropStatement {
    DropStatement {
        dropped_database_id: statement.dropped.as_bytes().to_vec(),
        listed_database_id: statement.listed.as_bytes().to_vec(),
        hidden_restore_id: statement.restore.map(|id| id.to_vec()),
        coverage: Some(match statement.coverage {
            Coverage::Family { statement, fence_version } => drop_statement::Coverage::Family(Family {
                statement_digest: statement.to_vec(), fence_version: fence_version.map(|at| at.0),
            }),
            Coverage::TargetOnly => drop_statement::Coverage::TargetOnly(TargetOnly {}),
            Coverage::EndedBranch { parent } => drop_statement::Coverage::EndedBranch(EndedBranch {
                parent_database_id: parent.as_bytes().to_vec(),
            }),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_storage_encoding::coord::Version;
    use rtdb_wire::told::disposal::{Coverage as Told, statement_of};

    #[test]
    fn the_three_coverages_keep_their_distinct_scope_across_the_wire() {
        let [listed, dropped, parent] = [1, 2, 3].map(Uuid::from_u128);
        for (coverage, expected) in [
            (Coverage::Family { statement: [9; 32], fence_version: Some(Version(0)) }, Told::Family { statement: [9; 32], fence_version: Some(0) }),
            (Coverage::Family { statement: [9; 32], fence_version: None }, Told::Family { statement: [9; 32], fence_version: None }),
            (Coverage::TargetOnly, Told::TargetOnly),
            (Coverage::EndedBranch { parent }, Told::EndedBranch { parent: *parent.as_bytes() }),
        ] {
            let wire = on_wire(Statement { listed, dropped, restore: Some([7; 32]), coverage });
            let read = statement_of(crate::carried::statement(&wire)).unwrap();
            assert_eq!(read.coverage, expected);
            assert_eq!((read.listed, read.dropped, read.restore), (*listed.as_bytes(), *dropped.as_bytes(), Some([7; 32])));
        }
    }
}

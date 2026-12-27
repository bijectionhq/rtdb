//! The role membership script of an operator: `GRANT role TO user` and `REVOKE role FROM user`, in order.

use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_sql_syntax::{ParseBudget, ast::Statement, parse_script};

#[path = "role_membership_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod role_membership_step;
pub use role_membership_step::RoleChange;
use role_membership_step as step;

/// One edit of the script. The names are folded as SQL identifiers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoleEdit {
    pub role: String,
    pub member: String,
    pub change: RoleChange,
}

/// Why a membership script is refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RoleScriptRefusal {
    /// The script is no SQL, or parsing it passes the memory budget.
    Syntax,
    /// A statement edits no role membership.
    NotARoleEdit,
}

/// Reads a membership script into its edits, in the order in which they apply.
pub fn parse_role_script(script: &str, memory: &Arc<MemoryBudget>) -> Result<Vec<RoleEdit>, RoleScriptRefusal> {
    let mut budget = ParseBudget::new(Arc::clone(memory));
    let statements = parse_script(script, &mut budget).map_err(|_| RoleScriptRefusal::Syntax)?;
    let mut edits = Vec::new();
    for statement in statements {
        let (roles, member, change) = match statement.statement {
            Statement::Grant(edit) => (edit.privileges, edit.grantee.normalized(), step::role_edit(true, edit.target.is_some())),
            Statement::Revoke(edit) => (edit.privileges, edit.grantee.normalized(), step::role_edit(false, edit.target.is_some())),
            _ => return Err(RoleScriptRefusal::NotARoleEdit),
        };
        let change = change.ok_or(RoleScriptRefusal::NotARoleEdit)?;
        edits.extend(roles.iter().map(|role| RoleEdit { role: role.normalized(), member: member.clone(), change }));
    }
    Ok(edits)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(script: &str) -> Result<Vec<RoleEdit>, RoleScriptRefusal> {
        let memory = MemoryBudget::new(1 << 20);
        let edits = parse_role_script(script, &memory);
        assert_eq!(memory.used_bytes(), 0);
        edits
    }

    fn edit(role: &str, member: &str, change: RoleChange) -> RoleEdit {
        RoleEdit { role: role.into(), member: member.into(), change }
    }

    #[test]
    fn edits_keep_their_order_and_fold_unquoted_names() {
        assert_eq!(read("GRANT Editor, reader TO Alice; REVOKE editor FROM \"Alice\""), Ok(vec![
            edit("editor", "alice", RoleChange::Add),
            edit("reader", "alice", RoleChange::Add),
            edit("editor", "Alice", RoleChange::Remove),
        ]));
    }

    #[test]
    fn a_script_holds_role_edits_alone() {
        for script in ["SELECT 1", "GRANT reader ON db TO alice", "GRANT reader TO alice; SELECT 1"] {
            assert_eq!(read(script), Err(RoleScriptRefusal::NotARoleEdit), "{script}");
        }
        assert_eq!(read("GRANT reader TO"), Err(RoleScriptRefusal::Syntax));
    }
}

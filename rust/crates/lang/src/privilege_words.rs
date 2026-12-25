//! Which privileges an inquiry may name for its object, and which of them the connection holds.
//!
//! The rule is that of PostgreSQL's access privilege inquiry functions. Each kind of object allows its own words and any other
//! is refused, a list is held where one of its words is, and `WITH GRANT OPTION` asks for the right to pass the privilege on.
//! RTDB gives no such right. Whoever may run SQL reads what the catalog shows, and a connection that may write an object has
//! the acts of writing that RTDB knows. The Verus area is `privilege_words`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Object { Table, AnyColumn, Schema }

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Privilege { Select, Insert, Update, Delete, Truncate, References, Trigger, Maintain, Usage, Create }

/// One entry of the list of an inquiry. `privilege` is `None` for a word that names none.
#[derive(Clone, Copy)]
pub struct Asked { pub privilege: Option<Privilege>, pub grants: bool }

#[cfg(verus_keep_ghost)]
verus! {

/// The words that PostgreSQL allows for each kind of object.
pub open spec fn allowed(object: Object, privilege: Privilege) -> bool {
    match object {
        Object::Table => !(privilege is Usage || privilege is Create),
        Object::AnyColumn => privilege is Select || privilege is Insert || privilege is Update || privilege is References,
        Object::Schema => privilege is Usage || privilege is Create,
    }
}

/// An act that changes nothing: it reads the rows of a table, or finds the objects of a schema.
pub open spec fn reads(privilege: Privilege) -> bool { privilege is Select || privilege is Usage }

/// An act of writing that a statement of RTDB can do.
pub open spec fn changes(privilege: Privilege) -> bool {
    privilege is Insert || privilege is Update || privilege is Delete || privilege is Create
}

pub open spec fn known(object: Object, asked: Asked) -> bool {
    asked.privilege is Some && allowed(object, asked.privilege->Some_0)
}

pub open spec fn held(asked: Asked, writes: bool) -> bool {
    &&& !asked.grants
    &&& asked.privilege is Some
    &&& reads(asked.privilege->Some_0) || (writes && changes(asked.privilege->Some_0))
}

/// A connection that may not write an object holds no privilege on it but to read.
pub proof fn without_a_write_only_reading_is_held(asked: Asked)
    ensures held(asked, false) ==> reads(asked.privilege->Some_0) && !changes(asked.privilege->Some_0),
{
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == allowed(object, privilege)))]
fn allows(object: Object, privilege: Privilege) -> bool {
    match object {
        Object::Table => !matches!(privilege, Privilege::Usage | Privilege::Create),
        Object::AnyColumn => matches!(privilege, Privilege::Select | Privilege::Insert | Privilege::Update | Privilege::References),
        Object::Schema => matches!(privilege, Privilege::Usage | Privilege::Create),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (reads(privilege) || (writes && changes(privilege)))))]
fn gives(privilege: Privilege, writes: bool) -> bool {
    match privilege {
        Privilege::Select | Privilege::Usage => true,
        Privilege::Insert | Privilege::Update | Privilege::Delete | Privilege::Create => writes,
        Privilege::Truncate | Privilege::References | Privilege::Trigger | Privilege::Maintain => false,
    }
}

/// Whether the connection holds one of the privileges `asked` of `object`, which it may write where `writes` says so, or the
/// place of the first word that `object` does not know.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Ok(any) => (forall|at: int| 0 <= at < asked@.len() ==> known(object, #[trigger] asked@[at]))
        && any == (exists|at: int| 0 <= at < asked@.len() && held(#[trigger] asked@[at], writes)),
    Err(place) => place < asked@.len() && !known(object, asked@[place as int])
        && forall|at: int| 0 <= at < place ==> known(object, #[trigger] asked@[at]),
}))]
pub fn any_held(object: Object, asked: &[Asked], writes: bool) -> Result<bool, usize> {
    let mut any = false;
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= asked@.len(),
            forall|before: int| 0 <= before < at ==> known(object, #[trigger] asked@[before]),
            any == (exists|before: int| 0 <= before < at && held(#[trigger] asked@[before], writes)),
        decreases asked@.len() - at,
    ))]
    while at < asked.len() {
        #[allow(clippy::indexing_slicing, reason = "The loop stays below the length.")]
        let one = asked[at];
        let Some(privilege) = one.privilege else { return Err(at) };
        if !allows(object, privilege) { return Err(at); }
        let has = !one.grants && gives(privilege, writes);
        #[cfg(verus_keep_ghost)]
        proof! { assert(has == held(asked@[at as int], writes)); }
        any = any || has;
        at += 1;
    }
    Ok(any)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    /// (Unrun.)
    #[test]
    fn a_connection_that_only_reads_holds_no_act_of_writing() {
        use Privilege::*;
        for (object, words) in [
            (Object::Table, &[Select, Insert, Update, Delete, Truncate, References, Trigger, Maintain][..]),
            (Object::AnyColumn, &[Select, Insert, Update, References]),
            (Object::Schema, &[Usage, Create]),
        ] {
            for privilege in [Select, Insert, Update, Delete, Truncate, References, Trigger, Maintain, Usage, Create] {
                let one = |grants| [Asked { privilege: Some(privilege), grants }];
                let known = words.contains(&privilege);
                assert_eq!(any_held(object, &one(false), false), if known { Ok(matches!(privilege, Select | Usage)) } else { Err(0) });
                assert_eq!(any_held(object, &one(true), true), if known { Ok(false) } else { Err(0) });
            }
        }
        let list = [Privilege::Truncate, Privilege::Insert].map(|word| Asked { privilege: Some(word), grants: false });
        assert_eq!(any_held(Object::Table, &list, true), Ok(true));
        assert_eq!(any_held(Object::Table, &[list[1], Asked { privilege: None, grants: false }], true), Err(1));
    }
}

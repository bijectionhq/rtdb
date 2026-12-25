//! What a reader knows of an image that passed the comparisons of `root_identity`.

use crate::root_evidence::Identity;
use crate::root_identity::{Held, ends_at, misfiled, owned_by, stands_as};
use vstd::prelude::*;

verus! {

/// One image never answers for two registered roots, however many lie at its position.
fn an_image_is_one_root(named: Identity, through: u64, first: Identity, second: Identity) -> (out: bool)
    ensures out ==> first == second && first.0 == through,
{
    let one = stands_as(named, through, first);
    let other = stands_as(named, through, second);
    one && other
}

/// An image that a retained root takes is the database's own and ends where the register says, by its content and by its
/// checkpoint. A copy under the name of another database fails, whatever its bytes.
fn a_retained_image_is_its_own(
    db: u128, at: Identity, named: Identity, through: u64, checkpoint_of: Option<u128>, certified: u64,
) -> (out: bool)
    ensures out ==> checkpoint_of == Some(db) && certified == at.0 && named == at,
{
    let own = owned_by(db, checkpoint_of);
    let ends = match checkpoint_of { Some(owner) => ends_at(db, at.0, owner, certified), None => false };
    own && ends && stands_as(named, through, at)
}

/// No key of a birth root gives a root that the database did not cut and certify itself.
fn an_own_root_needs_its_checkpoint(named: bool, owned: bool, birth_key: bool, at_position: bool) -> (out: bool)
    ensures out ==> owned && named && at_position,
{
    misfiled(Held::Own { named, owned }, birth_key, at_position).is_none()
}

}

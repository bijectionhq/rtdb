//! The unit bytes that name one generation of a protection: a tag that no other unit has, and the image of the generation.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use rtdb_value::codec::{Image, Pair, image_exact, image_spec};
use rtdb_value::codec::{image, read_image};
use rtdb_value::format_tag::body;
use rtdb_value::unit_digest::GenerationUnit;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
const DOMAIN: &[u8; 24] = b"rtdb.generation-unit.v1\0";

#[cfg(verus_keep_ghost)]
verus! {

/// What every unit that names a generation begins with.
pub closed spec fn tag() -> Seq<u8> { DOMAIN@ }

/// `unit` is the bytes of `generation`.
pub open spec fn names(unit: Seq<u8>, generation: GenerationUnit) -> bool {
    generation.fits() && unit == tag() + image_spec(&generation)
}

/// One unit names at most one generation.
pub proof fn one_name(unit: Seq<u8>, a: GenerationUnit, b: GenerationUnit)
    requires names(unit, a), names(unit, b),
    ensures a.protection == b.protection, a.generation == b.generation,
{
    assert(unit.skip(tag().len() as int) =~= image_spec(&a));
    assert(unit.skip(tag().len() as int) =~= image_spec(&b));
    image_exact(&a, &b);
    reveal(GenerationUnit::__codec_pack);
    reveal(Pair::__same);
    assert(a.protection =~= b.protection);
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl GenerationUnit {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures names(out@, self)))]
    pub fn to_unit(self) -> Vec<u8> {
        let mut unit = Vec::new();
        unit.extend_from_slice(DOMAIN);
        let named = image(&self);
        unit.extend_from_slice(&named);
        #[cfg(verus_keep_ghost)]
        proof! { assert(unit@ =~= tag() + image_spec(&self)); }
        unit
    }

    /// The generation that `unit` names, or `None` for a unit of any other kind.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(generation) ==> names(unit@, generation),
        out is None ==> forall|generation: GenerationUnit| !#[trigger] names(unit@, generation),
    ))]
    pub fn from_unit(unit: &[u8]) -> Option<Self> {
        let Some(named) = body(DOMAIN, unit) else {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|generation: GenerationUnit| !#[trigger] names(unit@, generation) by {
                    if names(unit@, generation) { assert(unit@.take(tag().len() as int) =~= tag()); }
                }
            }
            return None;
        };
        match read_image::<Self>(named) {
            Ok(generation) => Some(generation),
            Err(_) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|generation: GenerationUnit| !#[trigger] names(unit@, generation) by {
                        if names(unit@, generation) {
                            assert(unit@.skip(tag().len() as int) =~= image_spec(&generation));
                            assert(unit@.skip(tag().len() as int) =~= named@);
                        }
                    }
                }
                None
            }
        }
    }
}

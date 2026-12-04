pub mod used;
pub mod dead;
mod via_reexport;
pub use via_reexport::Thing;
pub mod chain_a;
mod chain_b;
mod chain_c;
pub mod used_type;
mod impls;
mod impls_dead;
pub mod testonly;
#[cfg(test)]
mod tests;
pub mod macros;
pub mod pathref;
mod ffi;
mod strings;
mod used2;
mod superref;
mod glob_src;
pub use glob_src::*;
pub mod renamed_src;
pub use renamed_src::Inner as Outer;
pub fn root_fn() { used2::helper(); }
pub mod nest {
    pub mod kid;
    mod unusedkid;
}
#[path = "elsewhere/odd_name.rs"]
pub mod pathmod;
mod dead_inline { pub fn q() {} }
#[path = "elsewhere/pathowner.rs"]
pub mod powner;
pub mod hostk;
pub mod leadcolon;
pub mod extused;
pub mod proofonly;
pub mod items;
pub use items::reexported_unused;

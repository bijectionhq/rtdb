pub fn used_fn() -> u32 { 1 }

pub fn dead_fn() { only_dead_caller(); }

fn only_dead_caller() {}

pub struct OnlyImpl;

impl OnlyImpl {
    pub fn m(&self) {}
}

pub fn test_used() {}

pub const PROOF_USED: u32 = 3;

pub fn reexported_unused() {}

#[no_mangle]
pub extern "C" fn exported_sym() {}

// in_string_only is mentioned here
pub fn in_string_only() { let _ = "in_string_only"; }

pub struct UsedType;

impl Default for UsedType {
    fn default() -> Self { UsedType }
}

macro_rules! dead_macro { () => {} }

macro_rules! used_macro { () => {} }

pub fn calls_macro() { used_macro!(); }

pub const FMT_USED: &str = "x";

pub fn fmt_user() -> String { format!("{FMT_USED}/y") }

pub fn attr_named() -> u32 { 0 }

#[derive(Default)]
pub struct WithAttr {
    #[serde(default = "attr_named")]
    pub v: u32,
}

pub const ALIASED: u32 = 5;

pub fn json_proved() {}

pub trait Speak { fn speak(&self) -> u32; }

impl Speak for UsedType { fn speak(&self) -> u32 { 1 } }

pub fn speaks() -> u32 { UsedType.speak() }

fn visible_after_ghost_parameter(seed: u32) -> u32 { seed + 1 }

#[no_mangle]
pub fn ghost_parameter_user(
    seed: u32, #[cfg(verus_keep_ghost)] evidence: Ghost<Seq<(u32, u32)>>,
) -> u32 {
    visible_after_ghost_parameter(seed)
}

// A macro whose only use is a column-0 invocation that generates items.
macro_rules! toplevel_macro { ($n:ident) => { pub fn $n() {} }; }

toplevel_macro!(generated_fn);

pub const CONTINUED_FMT: &str = "z";

#[no_mangle]
pub extern "C" fn continued_fmt_user() -> String {
    format!("a \
     {CONTINUED_FMT} b")
}

pub type ArgImplAlias = u32;

pub trait ArgTrait {}

#[no_mangle]
pub extern "C" fn arg_impl_user(
    _driver: &(impl ArgTrait + ?Sized),
) -> ArgImplAlias {
    0
}

pub const ENSURE_MSG: &str = "e";

#[no_mangle]
pub extern "C" fn ensure_user(ok: bool) -> anyhow::Result<()> {
    anyhow::ensure!(lookup("key")? == ok, "{ENSURE_MSG}");
    Ok(())
}

// Read by a Go tool through a source pattern only.
pub const SOURCE_READ: &[&str] = &["a"];

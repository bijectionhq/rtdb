mod inner;
// crate::strings::z should not count
pub fn f() { let _s = "crate::strings::z"; let _c = '"'; let _l: &'static str = r#"crate::strings::z"#; }
pub(crate) use crate::items::ALIASED as RENAMED;
pub fn uses_alias() -> u32 { RENAMED }

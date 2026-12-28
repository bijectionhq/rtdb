#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub(crate) struct BuildInfo {
    pub schema_version: u32,
    pub engine: &'static str,
    pub version: &'static str,
    pub revision: Option<&'static str>,
    pub logkeeper_revision: Option<&'static str>,
    pub tzdb_version: &'static str,
    pub tzdb_sha256: &'static str,
}

/// Identifies the compiled artifact and selected time-zone data, independently of runtime version overrides.
/// Each full revision is absent when the build did not supply `RTDB_REVISION` or `RTDB_LOGKEEPER_REVISION`.
pub(crate) fn compiled_build_info() -> BuildInfo {
    BuildInfo { schema_version: 1, engine: "rust", version: env!("CARGO_PKG_VERSION"), revision: option_env!("RTDB_REVISION"), logkeeper_revision: option_env!("RTDB_LOGKEEPER_REVISION"), tzdb_version: rtdb_storage_encoding::zone::TZDB_VERSION, tzdb_sha256: rtdb_storage_encoding::zone::TZDB_SHA256 }
}

#[cfg(test)]
mod tests {
    #[test]
    fn compiled_build_info_uses_the_package_version() {
        assert_eq!(super::compiled_build_info().version, env!("CARGO_PKG_VERSION"));
    }
}

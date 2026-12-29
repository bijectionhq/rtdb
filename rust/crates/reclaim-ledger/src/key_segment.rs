/// Lowercase hex encoding helper used for fixed-width storage key segments.
pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

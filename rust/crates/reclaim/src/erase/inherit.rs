pub fn needs_masking(newest_entry: Option<u64>, masked_through: Option<u64>) -> bool {
    newest_entry > masked_through
}

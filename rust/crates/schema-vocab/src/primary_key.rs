//! A primary key is a nonempty ordered subset of a declared schema.

pub fn valid(columns: &[String], declared: impl Fn(&str) -> bool) -> bool {
    let mut seen = std::collections::BTreeSet::new();
    !columns.is_empty() && columns.iter().all(|column| declared(column) && seen.insert(column))
}

use std::{borrow::Cow, hash::{DefaultHasher, Hasher}};

use rtdb_sql::PrepareOptions;

/// The node only retains owned keys. Looking one up borrows both inputs.
pub(crate) type SharedPlanKey = PlanLookup<'static>;

/// Equality compares all of the SQL and every planning option after the cheap rejection test.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct PlanLookup<'a> {
    tag: u64,
    pub(crate) source: Cow<'a, str>,
    pub(crate) options: Cow<'a, PrepareOptions>,
}

impl<'a> PlanLookup<'a> {
    pub(crate) fn new(source: &'a str, options: &'a PrepareOptions) -> Self {
        Self { tag: source_tag(source), source: Cow::Borrowed(source), options: Cow::Borrowed(options) }
    }

    pub(crate) fn into_owned(self) -> SharedPlanKey {
        SharedPlanKey {
            tag: self.tag,
            source: Cow::Owned(self.source.into_owned()),
            options: Cow::Owned(self.options.into_owned()),
        }
    }
}

/// Sample at most 64 bytes at each end before taking the cache lock.
/// Statements with a long common prefix often differ only near the end.
fn source_tag(source: &str) -> u64 {
    const END: usize = 64;
    let bytes = source.as_bytes();
    let mut hasher = DefaultHasher::new();
    if bytes.len() <= 2 * END {
        hasher.write(bytes);
    } else {
        hasher.write(bytes.split_at(END).0);
        hasher.write(bytes.split_at(bytes.len() - END).1);
    }
    hasher.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shared_plan_entries::find;

    #[test]
    fn matching_source_tags_still_require_the_entire_sql_and_options() {
        let options = PrepareOptions::default();
        let other_options = PrepareOptions { generate_series_end_exclusive: !options.generate_series_end_exclusive, ..options.clone() };
        let query = |value| format!("SELECT /* {} */ {value} /* {} */", "α".repeat(64), "β".repeat(64));
        let one = query(1);
        let two = query(2);
        let key = PlanLookup::new(&one, &options);
        let other = PlanLookup::new(&two, &options);
        assert_eq!(key.tag, other.tag);
        let entries = vec![(key.into_owned(), ()), (other.into_owned(), ())];
        assert_eq!(find(&entries, &PlanLookup::new(&one, &options)), Some(0));
        assert_eq!(find(&entries, &PlanLookup::new(&two, &options)), Some(1));
        assert_eq!(find(&entries, &PlanLookup::new(&query(3), &options)), None);
        assert_eq!(find(&entries, &PlanLookup::new(&two, &other_options)), None);
    }
}

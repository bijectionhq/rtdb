//! A field that a reader needs, and what it answers where the field was left out.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rule;
pub use rule::{agrees, counted, exact, present, whole, Lack, Refused};
use rule::words;

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} {}", self.field, words(self.lack))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_field_that_was_left_out_is_refused_by_its_name() {
        assert_eq!(present("position", Some(0u64)), Ok(0));
        let missing = present::<u64>("position", None).unwrap_err();
        assert_eq!(missing, Refused { field: "position", lack: Lack::Missing });
        assert_eq!(missing.to_string(), "position is missing");
        assert_eq!(exact::<2>("digest", &[1, 2]), Ok([1, 2]));
        assert_eq!(exact::<2>("digest", &[]).unwrap_err().lack, Lack::Missing);
        assert_eq!(exact::<2>("digest", &[1]).unwrap_err().to_string(), "digest has a wrong length");
        assert_eq!(Refused { field: "scope", lack: Lack::Another }.to_string(), "scope names another one than the request");
        assert_eq!(Refused { field: "epoch", lack: Lack::Zero }.to_string(), "epoch is zero");
    }

    #[test]
    fn a_list_that_got_lost_is_not_an_empty_one() {
        assert_eq!(whole("holds", Some(counted(&[7, 8])), vec![7, 8]), Ok(vec![7, 8]));
        assert_eq!(whole("holds", Some(0), Vec::<u8>::new()), Ok(Vec::new()));
        assert_eq!(whole("holds", Some(2), Vec::<u8>::new()).unwrap_err().lack, Lack::Count);
        assert_eq!(whole("holds", None, vec![7]).unwrap_err().to_string(), "holds is missing");
        assert_eq!(whole("holds", Some(2), vec![7]).unwrap_err().to_string(),
            "holds has another number of entries than its sender counted");
    }
}

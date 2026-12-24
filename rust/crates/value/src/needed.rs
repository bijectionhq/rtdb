//! A field that a reader needs, and what it answers where the field was left out.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rule;
pub use rule::{exact, present, Lack, Refused};

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let field = self.field;
        match self.lack {
            Lack::Missing => write!(f, "{field} is missing"),
            Lack::Length => write!(f, "{field} has a wrong length"),
            Lack::Another => write!(f, "{field} names another one than the request"),
            Lack::Zero => write!(f, "{field} is zero"),
        }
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
    }
}

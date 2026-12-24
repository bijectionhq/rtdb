//! What a message says, for the messages where a slip destroys something: which holds were decided, which cut an order names,
//! which generation is closed.
//!
//! The generated structs give a field that was left out as zero, as empty or as absent. Here each message has a form of our
//! own with the same fields, one writer and one reader, and [`field`] is the one place that refuses a field for what it
//! lacks. The code that holds the generated structs only carries the fields, by name. `verification/verus/told` proves that
//! what was written is what is read, and that a form without a field that matters is read as nothing.

pub mod cut;
pub mod field;
pub mod holds;
pub mod unit;

use field::{Lack, Refused};

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let field = self.field;
        match self.lack {
            Lack::Missing => write!(f, "{field} is missing"),
            Lack::Length => write!(f, "{field} has a wrong length"),
            Lack::Another => write!(f, "{field} names another one than the request"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::field::{exact, present, Lack, Refused};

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

// What an owner of stored records relies on, for every record whose codec is derived.
use crate::codec::{CanonicalCodec, Image, image, image_exact, image_spec, read_image};
use crate::samples::{Act, Phase, Versioned, Wide};
use vstd::prelude::*;

verus! {

/// What was written of a value reads back as that value, field by field.
pub fn a_written_record_reads_back<T: CanonicalCodec>(written: &T) {
    let bytes = image(written);
    let read = read_image::<T>(bytes.as_slice());
    assert(read is Ok);
    match read {
        Ok(value) => {
            proof { image_exact(written, &value); }
            assert(written.same(&value));
        },
        Err(_) => {},
    }
}

/// Bytes behind a whole record are refused.
pub fn a_longer_record_is_refused<T: CanonicalCodec>(written: &T, stored: &[u8], Ghost(more): Ghost<Seq<u8>>)
    requires written.fits(), more.len() > 0, stored@ == written.ahead(more),
{
    let read = read_image::<T>(stored);
    proof {
        if let Ok(value) = read {
            written.exact(&value, more, Seq::empty());
            assert(false);
        }
    }
    assert(read is Err);
}

/// Two values that differ in a field never share their bytes.
pub proof fn no_two_records_share_their_bytes<T: Image>(a: &T, b: &T)
    requires a.fits(), b.fits(), !a.same(b),
    ensures image_spec(a) != image_spec(b),
{
    if image_spec(a) == image_spec(b) {
        image_exact(a, b);
    }
}

/// Each form that the derive writes has these laws.
pub fn each_form_reads_back(act: &Act, phase: &Phase, versioned: &Versioned, wide: &Wide) {
    a_written_record_reads_back(act);
    a_written_record_reads_back(phase);
    a_written_record_reads_back(versioned);
    a_written_record_reads_back(wide);
}

}

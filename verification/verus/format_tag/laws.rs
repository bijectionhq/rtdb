// What every reader of a tagged object relies on: it opens what its own writer stored, and nothing stored under another
// version, another format or no tag.
use crate::format_tag::{body, terminated};
use vstd::prelude::*;

verus! {

/// A reader gets back exactly what the writer put behind the tag.
pub fn a_stored_body_is_read_back(tag: &[u8], stored: &[u8], Ghost(written): Ghost<Seq<u8>>)
    requires stored@ == tag@ + written,
{
    proof {
        assert(stored@.take(tag@.len() as int) =~= tag@);
    }
    let read = body(tag, stored);
    assert(read is Some);
    if let Some(read) = read {
        proof {
            assert(read@ =~= stored@.skip(tag@.len() as int));
            assert(stored@.skip(tag@.len() as int) =~= written);
        }
        assert(read@ == written);
    }
}

/// Two tags that differ, in the version or the name, never open the same bytes.
pub fn another_version_is_refused(tag: &[u8], other: &[u8], stored: &[u8], Ghost(written): Ghost<Seq<u8>>)
    requires
        terminated(tag@),
        terminated(other@),
        tag@ != other@,
        stored@ == other@ + written,
{
    let read = body(tag, stored);
    proof {
        if read is Some {
            let short = if tag@.len() <= other@.len() { tag@ } else { other@ };
            let long = if tag@.len() <= other@.len() { other@ } else { tag@ };
            assert forall|i: int| 0 <= i < short.len() implies short[i] == long[i] by {
                assert(stored@.take(tag@.len() as int)[i] == stored@[i]);
                assert((other@ + written)[i] == other@[i]);
            }
            if short.len() == long.len() {
                assert(short =~= long);
            } else {
                assert(short[short.len() - 1] == 0);
                assert(long[short.len() - 1] != 0);
            }
            assert(false);
        }
    }
    assert(read is None);
}

/// Bytes shorter than the tag, an empty object included, are refused.
pub fn a_short_object_is_refused(tag: &[u8], stored: &[u8])
    requires stored@.len() < tag@.len(),
{
    let read = body(tag, stored);
    assert(read is None);
}

}

use crate::succession_step::{takes_over, SourceCut};
use crate::version_line::{alignment, position, version};
use vstd::prelude::*;

verus! {

/// The log of a replacement starts at position one of the line that puts the certified version at position zero. Its first
/// version follows the certified one, and no position of its own log carries a version that the certificate covers. That the
/// birth root gives this line is shell `birth-root-coordinates`.
pub(crate) fn a_replacement_writes_above_the_certified_cut(named: SourceCut, certified: SourceCut, covered: u64)
    requires
        covered <= certified.version,
{
    if takes_over(named, certified) {
        if let Some(offset) = alignment(0, named.version) {
            let first = version(1, offset);
            assert(first is None <==> certified.version == u64::MAX);
            if let Some(first) = first {
                assert(first == certified.version + 1);
            }
            let own = position(covered, offset);
            if let Some(own) = own {
                assert(own == 0 && covered == certified.version);
            }
        }
    }
}

}

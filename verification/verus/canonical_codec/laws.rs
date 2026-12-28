// What an owner of stored records relies on, for every record whose codec is derived.
use crate::codec::{CanonicalCodec, Image, Pair, image, image_exact, image_spec, read_image};
use crate::vector_declaration::{admissible, read_checked, write_checked};
use crate::{
    birth_root::BirthRoot, conflict_header::ConflictHeader, edge_page::Page, family_birth::FamilyBirth,
    payload_custody::Custody, seal_index::Index, vector_declaration::Declaration,
};
// The records of `each_entry_reads_back`.
use crate::{answer_handle::Handle, family_header::{First, Later}, page_reference::{Allocation, Header}, stage_expiry::StageExpiry, timeline_entries::{Child, Point}};
// The records of `each_register_and_token_reads_back`.
use crate::{restore_pointer::RestorePointer, token_payloads::{Generation, Page as PageToken}, witness_fence::Fence};
use crate::cold_root::{EmptyBirth, ForkBirth, ImportedBirth, OwedErase, Position};
use crate::tree_records::{DirectoryCommitment, PageLeaf, RowLeaf, TreeRoot};
use crate::restored_arming::RestoredArming;
use crate::successor_fields::{PatchPage, SourcePage};
use crate::portable_header::SealedHeader;
use crate::samples::{Act, Phase, Versioned, Wide};
use vstd::prelude::*;

verus! {

/// Validation of dimensions and recall survives the same tagged record that the catalog stores.
fn vector_declaration_reads_back(written: &Declaration)
    requires admissible(written),
{
    let bytes = match write_checked(written) {
        Some(bytes) => bytes,
        None => { assert(false); return; },
    };
    match read_checked(bytes.as_slice()) {
        Ok(Some(value)) => {
            proof { image_exact(written, &value); }
            assert(written.same(&value));
        },
        Ok(None) => {
            proof {
                let other = choose|value: Declaration| !admissible(&value) && value.fits()
                    && bytes@ == #[trigger] image_spec(&value);
                image_exact(written, &other);
                reveal(Declaration::__codec_same);
                reveal(Declaration::__codec_pack_0);
                reveal(Pair::__same);
                assert(other.dimensions == written.dimensions && other.recall_bits == written.recall_bits);
                assert(false);
            }
        },
        Err(_) => { assert(false); },
    }
}

/// The read cut precedes the principal and the enrollment, even when both sides use the same derive.
pub fn layout_witness_preserves_the_read(written: &Witness) {
    let bytes = image(written);
    proof {
        reveal(Witness::__codec_pack);
        reveal(Pair::__ahead);
        let layout = written.generation.ahead(written.count.ahead(Seq::<u8>::empty()));
        let owner = written.principal@ + (written.id@ + layout);
        assert(bytes@ == written.incarnation.ahead(written.observed.ahead(owner)));
    }
    let read = read_image::<Witness>(bytes.as_slice());
    assert(read is Ok);
    if let Ok(value) = read {
        proof {
            image_exact(written, &value);
            reveal(Witness::__codec_pack);
            reveal(Pair::__same);
            assert(value.incarnation == written.incarnation && value.observed == written.observed);
            assert(value.principal@ == written.principal@ && value.id@ == written.id@);
            assert(value.generation == written.generation && value.count == written.count);
        }
    }
}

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
        if read is Ok {
            let value = read->Ok_0;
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

/// Each record that is stored or sealed this way has these laws.
pub fn each_record_reads_back(
    declaration: &Declaration, custody: &Custody, index: &Index, page: &Page,
    header: &ConflictHeader, root: &BirthRoot, birth: &FamilyBirth,
    posting: &crate::posting_suffix::PostingSuffix,
    decision: &crate::decision_kind::DecisionKind,
) {
    a_written_record_reads_back(declaration);
    a_written_record_reads_back(custody);
    a_written_record_reads_back(index);
    a_written_record_reads_back(page);
    a_written_record_reads_back(header);
    a_written_record_reads_back(posting);
    a_written_record_reads_back(decision);
    a_written_record_reads_back(root);
    a_written_record_reads_back(birth);
}

/// The entries that fill a list or stand in a row, and the forms of names and of a key-home header.
pub fn each_entry_reads_back(
    point: &Point, child: &Child, stage: &StageExpiry,
    first: &First, later: &Later, reference: &Header, address: &Allocation, handle: &Handle,
) {
    a_written_record_reads_back(point);
    a_written_record_reads_back(child);
    a_written_record_reads_back(stage);
    a_written_record_reads_back(first);
    a_written_record_reads_back(later);
    a_written_record_reads_back(reference);
    a_written_record_reads_back(address);
    a_written_record_reads_back(handle);
}

/// A successor keeps the source page before the patch name and the named page and scope after it.
pub fn successor_fields_read_back(source: &SourcePage, patch: &PatchPage) {
    a_written_record_reads_back(source);
    let bytes = image(patch);
    let restored = read_image::<PatchPage>(bytes.as_slice());
    assert(restored is Ok);
    if let Ok(value) = restored {
        proof { image_exact(patch, &value); }
        assert(patch.same(&value));
    }
}

/// The registers of restores and held answers, what a token key wraps and seals, and the head of a sealed session record.
pub fn each_register_and_token_reads_back(
    pointer: &RestorePointer, fence: &Fence, generation: &Generation, page: &PageToken,
    portable: &SealedHeader,
) {
    a_written_record_reads_back(pointer);
    a_written_record_reads_back(fence);
    a_written_record_reads_back(generation);
    a_written_record_reads_back(page);
    a_written_record_reads_back(portable);
}

pub fn each_root_record_reads_back(position: &Position, empty: &EmptyBirth, imported: &ImportedBirth, fork: &ForkBirth, owed: &OwedErase) {
    a_written_record_reads_back(position);
    a_written_record_reads_back(empty);
    a_written_record_reads_back(imported);
    a_written_record_reads_back(fork);
    a_written_record_reads_back(owed);
}

pub fn each_tree_record_reads_back(tree: &TreeRoot, row: &RowLeaf, page: &PageLeaf, directory: &DirectoryCommitment) {
    a_written_record_reads_back(tree);
    a_written_record_reads_back(row);
    a_written_record_reads_back(page);
    a_written_record_reads_back(directory);
}

pub fn a_restored_arming_reads_back(arming: &RestoredArming) {
    a_written_record_reads_back(arming);
}

/// What follows a header is what was written behind it.
pub fn a_header_ends_where_it_was_written<T: CanonicalCodec>(header: &T, stored: &[u8], Ghost(rest): Ghost<Seq<u8>>)
    requires header.fits(), stored@ == header.ahead(rest),
{
    let read = T::restore(stored);
    assert(read is Ok);
    match read {
        Ok(read) => {
            proof { header.exact(&read.0, rest, read.1@); }
            assert(header.same(&read.0) && rest == read.1@);
        },
        Err(_) => {},
    }
}

}

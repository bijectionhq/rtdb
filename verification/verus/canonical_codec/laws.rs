// What an owner of stored records relies on, for every record whose codec is derived.
use crate::codec::{CanonicalCodec, Image, Pair, image, image_exact, image_spec, read_image};
use crate::vector_declaration::{admissible, read_checked, write_checked};
use crate::{
    birth_root::BirthRoot, census_cursor::CursorHeader, conflict_header::ConflictHeader, edge_page::Page,
    family_birth::FamilyBirth, layout_witness::Witness, payload_custody::Custody, seal_index::Index,
    terminal_memo::Memo, vector_declaration::Declaration,
};
// The records of `each_entry_reads_back`.
use crate::{
    answer_handle::Handle, binding_unit::UnitImage, family_header::{First, Later}, generation_unit::GenerationUnit, lease_header::LeaseHeader,
    page_reference::{Allocation, Header}, stage_expiry::StageExpiry, timeline_entries::{Child, Point},
};
// The records of `each_register_and_token_reads_back`.
use crate::{
    restore_pointer::RestorePointer, token_payloads::{Generation, Page as PageToken, ScopedClaim}, witness_fence::Fence,
};
use crate::member_cursor::{Coordinate, Header as MemberHeader};
use crate::family_cursor::CursorHeader as FamilyCursor;
use crate::durable_headers::{CheckpointSequence, FamilyDeltaRun, FamilyDeltaSize, FamilyRecordHeader};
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

/// M59. A decision always has a nonempty memo, even for an all-zero successor and digest.
/// The exact field offsets also rule out a reader and writer that swap the fields together.
proof fn terminal_memo_layout(memo: &Memo)
    ensures
        image_spec(memo).len() == 49,
        image_spec(memo)[0] == 1u8,
        image_spec(memo) == seq![1u8] + (memo.successor@ + memo.capture_digest@),
{
    reveal(Memo::__codec_ahead);
    reveal(Memo::__codec_pack_0);
    reveal(Pair::__ahead);
    let fields = memo.successor@ + (memo.capture_digest@ + Seq::<u8>::empty());
    assert(image_spec(memo) == crate::codec::tagged(1u8, fields));
    crate::codec::tagged_first(1u8, fields);
    assert(seq![1u8].len() == 1);
    assert(memo.successor@.len() == 16 && memo.capture_digest@.len() == 32);
    assert(memo.capture_digest@ + Seq::<u8>::empty() =~= memo.capture_digest@);
}

/// Both identifiers of the terminal decision survive reopening.
/// A successfully parsed memo can be compared byte for byte with the register's memo.
fn terminal_memo_round_trip(memo: &Memo, stored: &[u8]) {
    let written = image(memo);
    proof { terminal_memo_layout(memo); }
    assert(written@.len() != 0);
    let read = read_image::<Memo>(written.as_slice());
    assert(read is Ok);
    if let Ok(value) = read {
        proof {
            image_exact(memo, &value);
            reveal(Memo::__codec_same);
            reveal(Memo::__codec_pack_0);
            reveal(Pair::__same);
            assert(value.successor@ == memo.successor@);
            assert(value.capture_digest@ == memo.capture_digest@);
        }
    }
    if let Ok(value) = read_image::<Memo>(stored) {
        proof { terminal_memo_layout(&value); }
        assert(stored@.len() == 49 && stored@[0] == 1u8);
        let rewritten = image(&value);
        assert(rewritten@ == stored@);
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
    declaration: &Declaration, custody: &Custody, index: &Index, page: &Page, witness: &Witness,
    header: &ConflictHeader, cursor: &CursorHeader, memo: &Memo, root: &BirthRoot, birth: &FamilyBirth,
    posting: &crate::posting_suffix::PostingSuffix,
    checkpoint: &crate::durable_headers::CheckpointHeader, frame: &crate::durable_headers::DecisionStamp,
    decision: &crate::decision_kind::DecisionKind,
) {
    a_written_record_reads_back(declaration);
    a_written_record_reads_back(custody);
    a_written_record_reads_back(index);
    a_written_record_reads_back(page);
    a_written_record_reads_back(witness);
    a_written_record_reads_back(header);
    a_written_record_reads_back(cursor);
    a_written_record_reads_back(posting);
    a_written_record_reads_back(checkpoint);
    a_written_record_reads_back(frame);
    a_written_record_reads_back(decision);
    a_written_record_reads_back(memo);
    a_written_record_reads_back(root);
    a_written_record_reads_back(birth);
}

/// The entries that fill a list or stand in a row, and the forms of names and of a key-home header.
pub fn each_entry_reads_back(
    generation: &GenerationUnit, lease: &LeaseHeader, point: &Point, child: &Child, unit: &UnitImage, stage: &StageExpiry,
    first: &First, later: &Later, reference: &Header, address: &Allocation, handle: &Handle,
) {
    a_written_record_reads_back(generation);
    a_written_record_reads_back(lease);
    a_written_record_reads_back(point);
    a_written_record_reads_back(child);
    a_written_record_reads_back(unit);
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

/// Reading the cut, signed time and selection context leaves exactly the last emitted place.
pub fn census_cursor_preserves_place(
    header: &CursorHeader, stored: &[u8], Ghost(place): Ghost<Seq<u8>>,
)
    requires stored@ == header.ahead(place),
{
    proof {
        reveal(CursorHeader::__codec_pack);
        reveal(Pair::__fits);
        reveal(Pair::__ahead);
        assert(header.fits());
        assert(stored@ == header.cut@ + header.system_time.ahead(header.context@ + place));
    }
    a_header_ends_where_it_was_written(header, stored, Ghost(place));
}

/// The issued revision precedes the intake and member epochs, leaving the entire member position behind.
pub fn family_cursor_preserves_position(
    header: &FamilyCursor, stored: &[u8], Ghost(position): Ghost<Seq<u8>>,
)
    requires stored@ == header.ahead(position),
{
    proof {
        reveal(FamilyCursor::__codec_pack);
        reveal(Pair::__fits);
        reveal(Pair::__ahead);
        assert(header.fits());
        assert(header.ahead(position) == header.context@ + (header.revision@ + (header.intake@ + (header.member@ + position))));
    }
    a_written_record_reads_back(header);
    a_header_ends_where_it_was_written(header, stored, Ghost(position));
}

/// Restoring a cursor header and its first coordinate consumes neither another member nor the position suffix.
pub fn member_prefix_preserves_tail(
    header: &MemberHeader, first: &Coordinate, stored: &[u8], Ghost(tail): Ghost<Seq<u8>>,
)
    requires header.fits(), first.fits(), stored@ == header.ahead(first.ahead(tail)),
{
    let prefix = MemberHeader::restore(stored);
    assert(prefix is Ok);
    if let Ok((decoded, entries)) = prefix {
        proof { header.exact(&decoded, first.ahead(tail), entries@); }
        assert(header.same(&decoded));
        assert(entries@ == first.ahead(tail));
        let member = Coordinate::restore(entries);
        assert(member is Ok);
        if let Ok((value, remaining)) = member {
            proof { first.exact(&value, tail, remaining@); }
            assert(first.same(&value));
            assert(remaining@ == tail);
        }
    }
}

/// A member's database and intake ceiling survive the cursor encoding together.
pub fn member_cursor_reads_back(header: &MemberHeader, coordinate: &Coordinate) {
    a_written_record_reads_back(header);
    let bytes = image(coordinate);
    let restored = read_image::<Coordinate>(bytes.as_slice());
    assert(restored is Ok);
    if let Ok(value) = restored {
        proof { image_exact(coordinate, &value); }
        assert(coordinate.same(&value));
    }
}

/// The registers of restores and held answers, what a token key wraps and seals, and the head of a sealed session record.
pub fn each_register_and_token_reads_back(
    pointer: &RestorePointer, fence: &Fence, generation: &Generation, claim: &ScopedClaim, page: &PageToken,
    portable: &SealedHeader,
) {
    a_written_record_reads_back(pointer);
    a_written_record_reads_back(fence);
    a_written_record_reads_back(generation);
    a_written_record_reads_back(claim);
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

/// A checkpoint reader consumes exactly the sequence before returning the host metadata.
pub fn checkpoint_sequence_preserves_host(
    stamp: &CheckpointSequence, stored: &[u8], Ghost(host): Ghost<Seq<u8>>,
)
    requires stored@ == stamp.ahead(host),
{
    proof {
        reveal(CheckpointSequence::__codec_pack);
        assert(stamp.fits());
        assert(stamp.ahead(host) == stamp.sequence@ + host);
    }
    a_written_record_reads_back(stamp);
    a_header_ends_where_it_was_written(stamp, stored, Ghost(host));
}

/// A manifest header leaves the entire encoded body and the next record for the caller.
pub fn family_record_preserves_body(
    header: &FamilyRecordHeader, stored: &[u8], Ghost(body): Ghost<Seq<u8>>,
)
    requires stored@ == header.ahead(body),
{
    proof {
        reveal(FamilyRecordHeader::__codec_pack);
        reveal(Pair::__fits);
        reveal(Pair::__ahead);
        assert(header.fits());
        assert(header.ahead(body) == header.index@ + (header.size@ + body));
        assert(stored@.len() == 29 + body.len());
    }
    a_written_record_reads_back(header);
    a_header_ends_where_it_was_written(header, stored, Ghost(body));
}

/// A present empty record still writes the decoded length before its empty run list.
pub fn family_delta_preserves_runs(
    size: &FamilyDeltaSize, stored: &[u8], Ghost(runs): Ghost<Seq<u8>>,
)
    requires stored@ == size.ahead(runs),
{
    proof {
        reveal(FamilyDeltaSize::__codec_pack);
        assert(size.fits());
        assert(size.ahead(runs) == size.decoded@ + runs);
        assert(stored@.len() == 4 + runs.len());
    }
    a_written_record_reads_back(size);
    a_header_ends_where_it_was_written(size, stored, Ghost(runs));
}

/// A copy leaves the next run and a literal leaves the bytes it names.
pub fn family_run_preserves_tail(
    run: &FamilyDeltaRun, stored: &[u8], Ghost(tail): Ghost<Seq<u8>>,
)
    requires stored@ == run.ahead(tail),
{
    proof {
        reveal(FamilyDeltaRun::__codec_pack);
        reveal(Pair::__fits);
        reveal(Pair::__ahead);
        assert(run.fits());
        assert(run.ahead(tail) == run.source@ + (run.count@ + tail));
        assert(stored@.len() == 8 + tail.len());
    }
    a_written_record_reads_back(run);
    a_header_ends_where_it_was_written(run, stored, Ghost(tail));
}

/// The checksum and sequence follow the WAL fields.
/// A prefix read preserves them, and a whole-record read must reject them.
pub fn wal_prefix_is_not_a_whole_frame(
    header: &crate::durable_headers::DecisionStamp, stored: &[u8], Ghost(trailer): Ghost<Seq<u8>>,
)
    requires header.fits(), trailer.len() == 12, stored@ == header.ahead(trailer),
{
    let prefix = crate::durable_headers::DecisionStamp::restore(stored);
    assert(prefix is Ok);
    if let Ok((fields, suffix)) = prefix {
        proof { header.exact(&fields, trailer, suffix@); }
        assert(header.same(&fields));
        assert(suffix@ == trailer);
    }
    a_longer_record_is_refused(header, stored, Ghost(trailer));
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

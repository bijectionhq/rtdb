use crate::{entry, record_frame, replay_order};
use vstd::prelude::*;

verus! {

pub(crate) struct JournalRecord<'a> {
    pub at: u64,
    pub bytes: &'a [u8],
    pub digest: [u8; 32],
}

pub(crate) struct HistoricalCut {
    pub stream: u128,
    pub floor: u64,
    pub head: u64,
    pub proof_stream: u128,
    pub proof_end: u64,
}

pub(crate) struct CertifiedLeaf {
    pub stream: u128,
    pub at: u64,
    pub digest: [u8; 32],
}

pub(crate) struct AcknowledgedAppend<'a> {
    pub stream: u128,
    pub database: [u8; 16],
    pub generation: u64,
    pub envelope_epoch: u64,
    pub activation_scope: [u8; 32],
    pub original: JournalRecord<'a>,
    pub acknowledgement: u64,
}

pub(crate) struct DecoderInput<'a> {
    pub database: [u8; 16],
    pub at: u64,
    pub sealed: &'a [u8],
}

/// The trusted historical cut supplies the leaf for this original immutable
/// committed position. Digests are of the actual byte slices. On these two
/// authenticated inputs equal digests identify equal payloads.
pub(crate) fn exact_original_record_for_replay<'a>(
    append: &AcknowledgedAppend<'_>, cut: &HistoricalCut, applied: u64,
    requested: u64, leaf: &CertifiedLeaf, reply: &JournalRecord<'a>,
) -> (out: Option<DecoderInput<'a>>)
    requires
        append.stream == leaf.stream && leaf.at == append.original.at ==> leaf.digest@ == append.original.digest@,
        append.original.digest@ == reply.digest@ ==> append.original.bytes@ == reply.bytes@,
    ensures
        out matches Some(input) ==> (
            input.database@ == append.database@
            && append.acknowledgement == append.original.at
            && input.at == append.original.at
            && input.at as int == applied as int + 1
            && 0 < cut.floor <= input.at <= cut.head
            && cut.proof_stream == cut.stream && cut.stream == append.stream
            && cut.proof_end == cut.head
            && input.sealed@ == append.original.bytes@
        ),
        append.acknowledgement == append.original.at && cut.proof_stream == cut.stream && cut.stream == append.stream
            && cut.proof_end == cut.head && 0 < cut.floor <= requested <= cut.head
            && requested as int == applied as int + 1
            && leaf.stream == append.stream && leaf.at == requested == append.original.at
            && reply.at == requested && reply.digest@ == leaf.digest@
            ==> out.is_some(),
{
    if append.acknowledgement != append.original.at || cut.stream != append.stream
        || cut.proof_stream != append.stream || cut.proof_end != cut.head
        || requested == 0 || requested < cut.floor || requested > cut.head
    {
        return None;
    }
    // The pinned Logkeeper's checked inclusion has this stream and position.
    // The bytes returned by its one-record read match this exact leaf's digest.
    if leaf.stream != cut.stream || leaf.at != requested
        || reply.at != requested || reply.digest.as_slice() != leaf.digest.as_slice()
    {
        return None;
    }
    let next = replay_order::following(applied)?;
    if !replay_order::admits_page_position(cut.floor, cut.head, cut.head, next, requested) {
        return None;
    }
    // The selected subject has named this original acknowledged occurrence.
    if append.original.at != requested {
        return None;
    }
    assert(reply.digest@ =~= leaf.digest@);
    assert(leaf.digest@ == append.original.digest@);
    assert(append.original.bytes@ == reply.bytes@);
    Some(DecoderInput { database: append.database, at: requested, sealed: reply.bytes })
}

pub(crate) struct AuthenticatedOpening<'a> {
    pub database: [u8; 16],
    pub at: u64,
    pub sealed: &'a [u8],
    pub generation: u64,
    pub plaintext: &'a [u8],
}

pub(crate) struct OpenedRecord<'a> {
    pub epoch: u64,
    pub generation: u64,
    pub body: &'a [u8],
}

/// After cryptographic opening of the identical sealed input at the identical
/// database, LSN and generation, use the actual commissioned envelope and
/// ordinary plain frame split. These are the bytes the native Record decoder
/// receives.
pub(crate) fn plain_original_decoder_body<'a>(
    append: &AcknowledgedAppend<'_>, input: &DecoderInput<'_>, opening: &AuthenticatedOpening<'a>,
    original_envelope: &[u8], original_body: &[u8],
) -> (out: OpenedRecord<'a>)
    requires
        input.database@ == append.database@, input.at == append.original.at,
        input.sealed@ == append.original.bytes@,
        opening.database@ == input.database@, opening.at == input.at, opening.sealed@ == input.sealed@,
        opening.generation == append.generation, opening.plaintext@ == original_envelope@,
        entry::decoded(Some(append.activation_scope), original_envelope@) == Ok((append.envelope_epoch, original_body@)),
        original_body@.len() < 6 || original_body@.take(6) != record_frame::COMPRESSED_RECORD_HEADER@,
    ensures out.epoch == append.envelope_epoch && out.generation == append.generation && out.body@ == original_body@,
{
    let (epoch, framed) = match entry::split(Some(append.activation_scope), opening.plaintext) {
        Ok(value) => value,
        Err(_) => {
            assert(false);
            unreached()
        },
    };
    match record_frame::split(framed) {
        record_frame::Frame::Plain(body) => OpenedRecord { epoch, generation: opening.generation, body },
        _ => {
            assert(false);
            unreached()
        },
    }
}

// The witness is parametric in the two ordinary encoded records. A control
// observes a different occurrence while the original committed subject stays fixed.
pub(crate) fn historical_opening_keeps_the_acknowledged_record(
    scope: [u8; 32], raw: &[u8], envelope: &[u8], body: &[u8], neighboring_body: &[u8],
)
    requires
        entry::decoded(Some(scope), envelope@) == Ok((10u64, body@)),
        body@.len() < 6 || body@.take(6) != record_frame::COMPRESSED_RECORD_HEADER@,
        body@ != neighboring_body@,
{
    let stream = 43u128;
    let database = [9u8; 16];
    let digest = [7u8; 32];
    let neighboring_at = 43u64;
    let cut = HistoricalCut { stream, floor: 38, head: 45, proof_stream: stream, proof_end: 45 };
    let original = JournalRecord { at: 42, bytes: raw, digest };
    let append = AcknowledgedAppend {
        stream, database, generation: 3, envelope_epoch: 10, activation_scope: scope, original, acknowledgement: 42,
    };
    let reply = JournalRecord { at: 42, bytes: raw, digest };
    let leaf = CertifiedLeaf { stream, at: 42, digest };
    let Some(input) = exact_original_record_for_replay(&append, &cut, 41, 42, &leaf, &reply) else {
        assert(false);
        return;
    };
    let opening = AuthenticatedOpening { database, at: 42, sealed: raw, generation: 3, plaintext: envelope };
    let decoded = plain_original_decoder_body(&append, &input, &opening, envelope, body);
    assert(decoded.epoch == 10 && decoded.generation == 3);
    let observed_at = input.at;
    let observed_body = decoded.body;
    assert(observed_at == 42 && observed_body@ == body@);
}

}

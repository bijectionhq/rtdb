//! Lift a selected adapter receipt through both validation steps, the
//! restore mask and the real publication judge. The body decoder and the
//! authoritative restore set supply the two input projections.

use super::*;
use judge_step::ReceiptStep;
use retained::Retained;

verus! {

struct Recorded<R> {
    identity_matches: bool,
    position: u64,
    time: Timestamp,
    frameless: bool,
    undone: bool,
    intent: Option<[u8; 32]>,
    answer: R,
}

enum Invalid {
    Identity,
    Origin,
}

spec fn expected<'a, R>(
    version: Option<ReceiptVersion<&'a Recorded<R>>>, intent: [u8; 32],
) -> Result<ReceiptStep<&'a R>, Invalid> {
    match version {
        None => Ok(ReceiptStep::Proceed),
        Some(ReceiptVersion::Redacted { position, .. }) =>
            Ok(ReceiptStep::RetryUnverifiable { position }),
        Some(ReceiptVersion::Body { cells, position, system_time }) =>
            if !cells.identity_matches {
                Err(Invalid::Identity)
            } else if cells.position != position || cells.time != system_time {
                Err(Invalid::Origin)
            } else if cells.undone {
                Ok(ReceiptStep::RetryUnverifiable { position })
            } else if cells.intent == Some(intent) {
                Ok(ReceiptStep::Replay(&cells.answer))
            } else {
                Ok(ReceiptStep::KeyConflict)
            },
    }
}

/// No comparison can turn an identity or origin failure into a vacancy.
/// The returned reference is the original recorded answer, including a
/// refusal. A redaction or an undo cannot supply that reference.
fn deliver<'a, R>(
    version: Option<ReceiptVersion<&'a Recorded<R>>>, intent: [u8; 32],
) -> (out: Result<ReceiptStep<&'a R>, Invalid>)
    ensures out == expected(version, intent),
{
    let decode = |row: &'a Recorded<R>| -> (out: Result<&'a Recorded<R>, Invalid>)
        ensures out == if row.identity_matches { Ok(row) } else { Err(Invalid::Identity) },
    {
        if row.identity_matches { Ok(row) } else { Err(Invalid::Identity) }
    };
    let raw = retained::from_read(version, decode)?;
    assert(version matches Some(ReceiptVersion::Body { cells, position, system_time }) ==>
        cells.identity_matches && raw == Some(Retained::Body((cells, position, system_time))));
    let checked = match raw {
        None => None,
        Some(row) => {
            let origin = |item: (&'a Recorded<R>, u64, Timestamp)| -> (out: Result<&'a Recorded<R>, Invalid>)
                ensures out == if item.0.position == item.1 && item.0.time == item.2 {
                    Ok(item.0)
                } else {
                    Err(Invalid::Origin)
                },
            {
                let (body, position, time) = item;
                if !retained::origin_matches(!body.frameless, body.frameless, (body.position, body.time), (position, time)) {
                    return Err(Invalid::Origin);
                }
                Ok(body)
            };
            let decoded = row.try_map(origin)?;
            assert(row matches Retained::Body((cells, position, system_time)) ==>
                cells.position == position && cells.time == system_time && decoded == Retained::Body(cells));
            let undo = |body: &&'a Recorded<R>| -> (mark: (bool, u64, Timestamp))
                ensures mark == (body.undone, body.position, body.time),
            {
                (body.undone, body.position, body.time)
            };
            let masked = decoded.after_restore(undo);
            assert(decoded matches Retained::Body(cells) ==> masked == if cells.undone {
                Retained::Redacted { position: cells.position, system_time: cells.time }
            } else { decoded });
            Some(masked)
        }
    };
    let borrowed = match &checked {
        None => None,
        Some(row) => Some(row.as_ref()),
    };
    let project = |body: &&'a Recorded<R>| -> (pair: (Option<[u8; 32]>, &'a R))
        ensures pair == (body.intent, &body.answer),
    {
        (body.intent, &body.answer)
    };
    proof {
        if let Some(Retained::Body(body)) = &borrowed {
            if let Some(bytes) = body.intent {
                if judge_step::agrees(body.intent, intent) {
                    assert(bytes =~= intent);
                }
            }
            assert(judge_step::agrees(body.intent, intent) == (body.intent == Some(intent)));
        }
    }
    let result = retained::publication(borrowed, intent, project);
    assert(borrowed matches Some(Retained::Body(body)) ==> result == if body.intent == Some(intent) {
        ReceiptStep::Replay(&body.answer)
    } else { ReceiptStep::KeyConflict });
    Ok(result)
}

fn retry_at<'a, R, U>(
    history: &'a [Event<Recorded<R>, U>], valid: i64, system: Option<i64>, intent: [u8; 32],
) -> (out: Result<ReceiptStep<&'a R>, Invalid>)
    ensures
        (out == Ok(ReceiptStep::Proceed)) <==> !(exists|i: int|
            #[trigger] wins(coordinates(history@), valid, system, i) && history@[i].occupied()),
        forall|i: int| #[trigger] wins(coordinates(history@), valid, system, i) ==>
            out == expected(history@[i].presentation(), intent),
{
    let (_, version) = read(history, valid, system);
    deliver(version, intent)
}

} // verus!

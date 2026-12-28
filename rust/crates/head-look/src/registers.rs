//! The operator reads one public observation with its own register credentials.
//! RTDB's log selects the visible head and checks the signed birth.

use bijection_object_store::{Objects, RegisterError};
use logkeeper_proto::locator::head_key;
use rtdb_frame_evidence::unborn::UnbornFenceReceipt;
use rtdb_log::{ended::head_end, head_annex::HeadAnnex, log_address, scoped_head::decode_public_head};
use rtdb_log::refusal::{HeadRefusal, Ruling};
use rtdb_log::sealed_frame::SealedBirth;

use super::{AskedHead, BirthLook, DurableRoot, EndPlace, HeadReader};
use super::look_step::{self, BirthDecode, BirthResolution, HeadState};

const NO_OBJECT: &str = "The store holds no such object";

impl<T: Objects + ?Sized> HeadReader for T {
    async fn root(&self, asked: &AskedHead) -> Result<DurableRoot, String> {
        match self.get(&head_key(&log_address::log_ref(asked.database()))).await {
            Ok(Some((bytes, _))) => root(asked, &bytes),
            Ok(None) => Err(NO_OBJECT.to_owned()),
            Err(error) => Err(unread(&error)),
        }
    }

    async fn birth(&self, asked: &AskedHead) -> BirthLook {
        match self.get(&head_key(&log_address::log_ref(asked.database()))).await {
            Ok(Some((bytes, _))) => read_birth(asked, &bytes),
            Ok(None) => BirthLook::Unreadable { because: NO_OBJECT.to_owned() },
            Err(error) => BirthLook::Unreadable { because: unread(&error) },
        }
    }
}

enum Presence {
    Unborn,
    Settled,
}

fn presence(asked: &AskedHead, bytes: &[u8]) -> Result<Presence, String> {
    project(asked, bytes, Presence::Unborn, |_| Ok(Presence::Settled))
}

fn root(asked: &AskedHead, bytes: &[u8]) -> Result<DurableRoot, String> {
    project(asked, bytes, DurableRoot::Unborn, |head| {
        let damaged = || "The annex of the head is damaged or has a format that this build does not know".to_owned();
        let annex = HeadAnnex::decode(&head.annex);
        if !look_step::annex_required_ok(true, annex.is_some()) { return Err(damaged()); }
        Ok(DurableRoot::Settled {
            at: EndPlace { head_version: head.version.0, position: head.value.recorded().0 },
            end: head_end(&head).map_err(|_| damaged())?,
            order: annex.and_then(|annex| annex.end_order).map(|order| rtdb_storage_encoding::ordered_hex::hex_bytes(order.bytes())),
        })
    })
}

fn project<T>(
    asked: &AskedHead, bytes: &[u8], unborn: T,
    settled: impl FnOnce(rtdb_log::physical::Versioned<rtdb_log::physical::Head>) -> Result<T, String>,
) -> Result<T, String> {
    let foreign = || "The object names another cell, storage domain or database".to_owned();
    if let Some(receipt) = UnbornFenceReceipt::decode(bytes) {
        return if receipt.child.same_database(asked.database()) { Ok(unborn) } else { Err(foreign()) };
    }
    let record = decode_public_head(bytes).ok_or("The object is damaged or has a format that this build does not know")?;
    if !log_address::names(&record.log_ref, asked.database()) { return Err(foreign()); }
    settled(record.into())
}

fn decode_birth_step(asked: &AskedHead, bytes: &[u8]) -> (Option<SealedBirth>, Option<String>, BirthDecode) {
    match rtdb_log::scoped_head::decode_written_birth(asked.database(), bytes) {
        Ok(Some(birth)) => {
            let foreign = names_another(&birth, asked);
            let (witness, decoded) = look_step::signed_birth_step(birth, foreign);
            (witness, None, decoded)
        }
        Ok(None) => (None, None, BirthDecode::Absent),
        // It is whole, and this build can't read it.
        Err(HeadRefusal::Ruled(Ruling::Unread(why))) =>
            (None, Some(format!("{}: {}", why.code.name, why.message.as_deref().unwrap_or_default())), BirthDecode::Unread),
        Err(_) => (None, None, BirthDecode::OtherError),
    }
}

fn finish_immediate_birth(decision: BirthResolution, birth: Option<SealedBirth>, refusal: Option<String>) -> BirthLook {
    match (decision, birth, refusal) {
        (BirthResolution::ReturnSigned, Some(birth), _) => BirthLook::Signed(Box::new(birth)),
        (BirthResolution::ReturnUnread, _, Some(because)) => BirthLook::Unreadable { because },
        _ => BirthLook::Unreadable { because: "The birth on the head is damaged or is that of another database".to_owned() },
    }
}

fn finish_fallback_birth(decision: BirthResolution, head_read: std::result::Result<Presence, String>) -> BirthLook {
    match decision {
        BirthResolution::ReturnNeverBorn => BirthLook::NeverBorn,
        BirthResolution::ReturnUnsigned => BirthLook::Unsigned,
        BirthResolution::ReturnDamaged =>
            BirthLook::Unreadable { because: "The birth on the head is damaged or is that of another database".to_owned() },
        BirthResolution::ReturnHeadError => match head_read {
            Err(because) => BirthLook::Unreadable { because },
            Ok(_) => BirthLook::Unreadable { because: "There is no head".to_owned() },
        },
        BirthResolution::ReturnSigned | BirthResolution::ReturnUnread =>
            BirthLook::Unreadable { because: "The birth on the head is damaged or is that of another database".to_owned() },
    }
}

fn read_birth(asked: &AskedHead, bytes: &[u8]) -> BirthLook {
    let (birth, refusal, decoded) = decode_birth_step(asked, bytes);
    if let Some(decision) = look_step::birth_decode_immediate(decoded) {
        return finish_immediate_birth(decision, birth, refusal);
    }
    let damaged = look_step::birth_decode_damaged(decoded);
    // Without a birth only the head itself names the database.
    let head_read = presence(asked, bytes);
    let state = match &head_read {
        Ok(Presence::Unborn) => HeadState::Unborn,
        Ok(Presence::Settled) => HeadState::Settled,
        Err(_) => HeadState::Unreadable,
    };
    finish_fallback_birth(look_step::birth_fallback_resolution(damaged, state), head_read)
}

/// Whether the birth that the header states is the creation of another database than the asked one.
fn names_another(birth: &SealedBirth, asked: &AskedHead) -> bool {
    look_step::birth_names_other(birth.created().map(|(created, _)| created.0 == *asked.database().db.as_bytes()))
}

fn unread(error: &RegisterError) -> String {
    match error {
        RegisterError::Denied { .. } =>
            "The store refused the read. Without the right to list it refuses a missing object in the same way".to_owned(),
        RegisterError::Busy | RegisterError::Ambiguous => "The store did not answer. Try again".to_owned(),
        // The text of the store names its own requests and hosts, and is no answer to print.
        RegisterError::Lost | RegisterError::Failed(_) | RegisterError::Unprovisioned { .. } =>
            "The store answered with an error that says nothing about the object. Check the bucket, the region and the endpoint"
                .to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Looked, HeadReport, report, told_end::NamedPlace};
    use rtdb_log::feed_key::FeedKey;
    use rtdb_storage_encoding::coord::DatabaseId;

    fn asked(n: u128) -> AskedHead { AskedHead::new("cell", "domain", DatabaseId(n.to_be_bytes())).unwrap() }

    #[test]
    fn what_cannot_be_read_or_names_another_database_is_no_end() {
        let fence = |n: u128| UnbornFenceReceipt {
            child: asked(n).0, feed_key: FeedKey::new(b"key".to_vec()).unwrap(), reservation: [1; 32], decision: [2; 32],
        }.bytes();
        let look = |bytes: &[u8]| report(root(&asked(7), bytes), NamedPlace::default());
        assert_eq!(look(&fence(7)), Looked { report: HeadReport::NeverBorn, exit_code: 11 });
        for bytes in [fence(8), Vec::new(), b"rtdb/head-current/v9".to_vec()] {
            let looked = look(&bytes);
            assert!(matches!(looked.report, HeadReport::Unreadable { .. }), "{looked:?}");
            assert_eq!(looked.exit_code, 13);
        }
        assert!(!unread(&RegisterError::Failed("host-7".into())).contains("host-7"));
        for error in [RegisterError::Busy, RegisterError::Failed("x".into())] {
            assert_eq!(report(Err(unread(&error)), NamedPlace::default()).exit_code, 13);
        }
    }

    #[test]
    fn only_a_signed_birth_of_the_asked_database_exits_with_zero() {
        let fence = |n: u128| UnbornFenceReceipt {
            child: asked(n).0, feed_key: FeedKey::new(b"key".to_vec()).unwrap(), reservation: [1; 32], decision: [2; 32],
        }.bytes();
        assert_eq!(read_birth(&asked(7), &fence(7)), BirthLook::NeverBorn);
        for bytes in [fence(8), Vec::new(), b"rtdb/head-current/v9".to_vec()] {
            let looked = read_birth(&asked(7), &bytes);
            assert!(matches!(looked, BirthLook::Unreadable { .. }), "{looked:?}");
            assert_eq!(looked.exit_code(), 13);
        }
        assert_eq!([BirthLook::Unsigned.exit_code(), BirthLook::NeverBorn.exit_code()], [10, 11]);
    }

    #[test]
    fn the_key_names_the_storage_domain_and_the_database() {
        let key = head_key(&log_address::log_ref(asked(7).database()));
        assert_eq!(key, format!("head/domain/{}/{:032x}", &key[12..14], 7));
    }
}

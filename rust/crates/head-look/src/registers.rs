//! The operator reads one public observation with its own register credentials.
//! RTDB's log selects the visible head and checks the signed birth.

use bijection_object_store::{Objects, RegisterError};
use logkeeper_proto::locator::head_key;
use rtdb_frame_evidence::unborn::UnbornFenceReceipt;
use rtdb_log::{ended::head_end, head_annex::HeadAnnex, log_address, scoped_head::decode_public_head};
use rtdb_log::refusal::{HeadRefusal, Ruling};
use rtdb_log::sealed_frame::SealedBirth;

use super::{AskedHead, BirthLook, DurableRoot, EndPlace, HeadReader};
use super::look_step::{self, BirthDecode, BirthFallback, BirthStep, HeadFault, HeadSource, ReadAdvice, RegisterFault, StoreFailure};

impl<T: Objects + ?Sized> HeadReader for T {
    async fn root(&self, asked: &AskedHead) -> Result<DurableRoot, String> {
        let bytes = read_register(self, asked).await?;
        read_root(asked, bytes.as_ref())
    }

    async fn birth(&self, asked: &AskedHead) -> BirthLook {
        match read_register(self, asked).await {
            Ok(bytes) => read_birth(asked, bytes.as_ref()),
            Err(because) => BirthLook::Unreadable { because },
        }
    }
}

async fn read_register(objects: &(impl Objects + ?Sized), asked: &AskedHead) -> Result<impl AsRef<[u8]>, String> {
    let read = objects.get(&head_key(&log_address::log_ref(asked.database()))).await;
    look_step::register_value(read).map_err(|fault| match fault {
        RegisterFault::Missing => "The store holds no such object".to_owned(),
        RegisterFault::Store(error) => unread(&error),
    })
}

fn read_root(asked: &AskedHead, bytes: &[u8]) -> Result<DurableRoot, String> {
    let Some(record) = read_head(asked, bytes)? else { return Ok(DurableRoot::Unborn) };
    let head: rtdb_log::physical::Versioned<rtdb_log::physical::Head> = record.into();
    let damaged = || "The annex of the head is damaged or has a format that this build does not know".to_owned();
    let annex = HeadAnnex::decode(&head.annex).map(|annex| annex.end_order);
    let order = look_step::annex_order(annex).map_err(|_| damaged())?;
    Ok(DurableRoot::Settled {
        at: EndPlace { head_version: head.version.0, position: head.value.recorded().0 },
        end: head_end(&head).map_err(|_| damaged())?,
        order: order.map(|order| rtdb_storage_encoding::ordered_hex::hex_bytes(order.bytes())),
    })
}

fn read_head(asked: &AskedHead, bytes: &[u8]) -> Result<Option<logkeeper_proto::HeadRecord>, String> {
    let source = match UnbornFenceReceipt::decode(bytes) {
        Some(receipt) => HeadSource::Fence { same_database: receipt.child.same_database(asked.database()) },
        None => match decode_public_head(bytes) {
            Some(head) => HeadSource::Record { same_database: log_address::names(&head.log_ref, asked.database()), head },
            None => HeadSource::Damaged,
        },
    };
    look_step::scoped_head(source).map_err(|fault| match fault {
        HeadFault::Foreign => "The object names another cell, storage domain or database".to_owned(),
        HeadFault::Damaged => "The object is damaged or has a format that this build does not know".to_owned(),
    })
}

fn decode_birth_step(asked: &AskedHead, bytes: &[u8]) -> BirthDecode<SealedBirth, String> {
    match rtdb_log::scoped_head::decode_written_birth(asked.database(), bytes) {
        Ok(Some(birth)) => {
            let created = birth.created().map(|(id, _)| id.uuid().as_u128());
            look_step::signed_birth_step(birth, created, asked.database().db.as_u128())
        }
        Ok(None) => BirthDecode::Absent,
        Err(HeadRefusal::Ruled(Ruling::Unread(why))) =>
            BirthDecode::Unread(format!("{}: {}", why.code.name, why.message.as_deref().unwrap_or_default())),
        Err(_) => BirthDecode::OtherError,
    }
}

fn read_birth(asked: &AskedHead, bytes: &[u8]) -> BirthLook {
    match look_step::birth_decode_immediate(decode_birth_step(asked, bytes)) {
        BirthStep::Signed(birth) => BirthLook::Signed(Box::new(birth)),
        BirthStep::Unread(because) => BirthLook::Unreadable { because },
        BirthStep::InspectHead { damaged } => match look_step::birth_fallback_resolution(damaged, read_head(asked, bytes)) {
            BirthFallback::NeverBorn => BirthLook::NeverBorn,
            BirthFallback::Unsigned => BirthLook::Unsigned,
            BirthFallback::Damaged => BirthLook::Unreadable {
                because: "The birth on the head is damaged or is that of another database".to_owned(),
            },
            BirthFallback::HeadError(because) => BirthLook::Unreadable { because },
        },
    }
}

fn unread(error: &RegisterError) -> String {
    let failure = match error {
        RegisterError::Denied { .. } => StoreFailure::Denied,
        RegisterError::Busy => StoreFailure::Busy,
        RegisterError::Ambiguous => StoreFailure::Ambiguous,
        RegisterError::Lost => StoreFailure::Lost,
        RegisterError::Failed(_) => StoreFailure::Failed,
        RegisterError::Unprovisioned { .. } => StoreFailure::Unprovisioned,
    };
    match look_step::read_advice(failure) {
        ReadAdvice::Refused =>
            "The store refused the read. Without the right to list it refuses a missing object in the same way".to_owned(),
        ReadAdvice::Retry => "The store did not answer. Try again".to_owned(),
        // The text of the store names its own requests and hosts, and is no answer to print.
        ReadAdvice::CheckStore =>
            "The store answered with an error that says nothing about the object. Check the bucket, the region and the endpoint"
                .to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Looked, HeadReport, report, told_end::NamedPlace};
    use rtdb_domain::birth::FeedKey;
    use rtdb_storage_encoding::coord::DatabaseId;

    fn asked(n: u128) -> AskedHead { AskedHead::new("cell", "domain", DatabaseId(n.to_be_bytes())).unwrap() }

    #[test]
    fn a_missing_register_is_distinct_from_a_store_failure_and_an_unborn_fence() {
        let value = look_step::register_value::<u8, u8, RegisterError>;
        assert!(matches!(value(Ok(Some((7, 9)))), Ok(7)));
        assert!(matches!(value(Ok(None)), Err(RegisterFault::Missing)));
        assert!(matches!(value(Err(RegisterError::Busy)), Err(RegisterFault::Store(RegisterError::Busy))));
        assert_eq!(look_step::scoped_head::<u8>(HeadSource::Fence { same_database: true }), Ok(None));
        assert_eq!(look_step::scoped_head::<u8>(HeadSource::Fence { same_database: false }), Err(HeadFault::Foreign));
    }

    #[test]
    fn read_advice_distinguishes_denial_from_retry_without_disclosing_store_details() {
        let denied = RegisterError::Denied { operation: bijection_object_store::ObjectOperation::Get, object: "private-key".into() };
        assert!(unread(&denied).starts_with("The store refused the read."));
        assert!(!unread(&denied).contains("private-key"));
        for error in [RegisterError::Busy, RegisterError::Ambiguous] {
            assert_eq!(unread(&error), "The store did not answer. Try again");
        }
        let check = unread(&RegisterError::Lost);
        assert!(check.contains("Check the bucket"));
        assert_eq!(unread(&RegisterError::Failed("host-7".into())), check);
        assert_eq!(unread(&RegisterError::Unprovisioned { object: "private-key".into() }), check);
    }

    #[test]
    fn only_a_readable_annex_can_say_there_is_no_order() {
        let order = look_step::annex_order::<u64>;
        assert!(matches!(order(None), Err(look_step::DamagedAnnex)));
        assert!(matches!(order(Some(None)), Ok(None)));
        assert!(matches!(order(Some(Some(42))), Ok(Some(42))));
    }

    #[test]
    fn only_a_scoped_head_without_a_birth_is_unsigned() {
        let record = |same_database| look_step::scoped_head(HeadSource::Record { same_database, head: 7 });
        let resolve = look_step::birth_fallback_resolution;
        assert_eq!(record(true), Ok(Some(7)));
        assert!(matches!(resolve(false, record(true)), BirthFallback::Unsigned));
        assert!(matches!(resolve(true, record(true)), BirthFallback::Damaged));
        assert!(matches!(resolve(false, record(false)), BirthFallback::HeadError(HeadFault::Foreign)));
        assert!(matches!(resolve(true, look_step::scoped_head(HeadSource::Damaged)), BirthFallback::HeadError(HeadFault::Damaged)));
    }

    #[test]
    fn only_the_requested_witness_or_an_intact_refusal_finishes_immediately() {
        let decide = look_step::birth_decode_immediate::<u8, &str>;
        let signed = |created| decide(look_step::signed_birth_step(7, created, 7));
        assert!(matches!(signed(Some(7)), BirthStep::Signed(7)));
        assert!(matches!(signed(None), BirthStep::Signed(7)));
        assert!(matches!(signed(Some(8)), BirthStep::InspectHead { damaged: true }));
        assert!(matches!(decide(BirthDecode::Unread("format")), BirthStep::Unread("format")));
        assert!(matches!(decide(BirthDecode::Absent), BirthStep::InspectHead { damaged: false }));
        assert!(matches!(decide(BirthDecode::OtherError), BirthStep::InspectHead { damaged: true }));
    }

    #[test]
    fn what_cannot_be_read_or_names_another_database_is_no_end() {
        let fence = |n: u128| UnbornFenceReceipt {
            child: asked(n).0, feed_key: FeedKey::new(b"key".to_vec()).unwrap(), reservation: [1; 32], decision: [2; 32],
        }.bytes();
        let look = |bytes: &[u8]| report(read_root(&asked(7), bytes), NamedPlace::default());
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

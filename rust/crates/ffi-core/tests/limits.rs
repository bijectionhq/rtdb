//! The limits of the ephemeral library, in one test: it fills what every other call needs.

mod common;

fn abi() -> &'static rtdb_ffi_core::RtdbAbi { unsafe { &*rtdb_ffi_core::ephemeral_abi() } }

use common::*;

#[test]
fn errors_run_out_into_handle_1_and_objects_at_262144_handles() {
    let (mut out, mut error) = (0, 0);
    let mut kept = Vec::new();
    loop {
        assert_eq!(unsafe { (abi().database_status)(0, &mut out, &mut error) }, REFUSED);
        if error == 1 { break; }
        kept.push(error);
        assert!(kept.len() < 1 << 18, "16 MiB hold fewer errors than that");
    }
    let mut slice = NOTHING;
    assert_eq!(unsafe { (abi().error_bytes)(1, &mut slice, std::ptr::null_mut()) }, DONE);
    let emergency = <wire::Error as prost::Message>::decode(unsafe { lent(slice) }).unwrap();
    assert_eq!(emergency.code, "rtdb.ffi/diagnostic-budget");
    release(1);
    assert_eq!(unsafe { (abi().error_bytes)(1, &mut slice, std::ptr::null_mut()) }, DONE, "handle 1 is never released");
    for error in kept { release(error); }
    let status = unsafe { (abi().database_status)(0, &mut out, &mut error) };
    refused(status, error, "invalid_handle");

    let parent = tempfile::tempdir().unwrap();
    let (status, database, error) = try_open(&config(&parent.path().join("notes")), &Default::default(), 1 << 30);
    done(status, error);
    let mut handles = vec![database];
    let mut error = 0;
    while handles.len() < 1 << 18 {
        let mut alias = 0;
        done(unsafe { (abi().retain)(database, &mut alias, &mut error) }, error);
        handles.push(alias);
    }
    let status = unsafe { (abi().retain)(database, &mut out, &mut error) };
    refused(status, error, "handle_limit");
    let unborn = parent.path().join("unborn");
    let (status, none, error) = try_open(&config(&unborn), &Default::default(), MEMORY);
    assert_eq!(none, 0);
    refused(status, error, "handle_limit");
    assert!(!unborn.exists(), "an open that has no room for its handle leaves nothing behind");
    release(handles.pop().unwrap());
    let mut error = 0;
    done(unsafe { (abi().retain)(database, &mut out, &mut error) }, error);
    release(out);
    for handle in handles { release(handle); }
}

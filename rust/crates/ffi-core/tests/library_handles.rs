//! All ABIs enabled in this build, in the same process and with the same first slot.
mod common;

use common::{DONE, NOTHING, REFUSED, lent, wire};
use prost::Message as _;

fn abi() -> &'static rtdb_ffi_core::RtdbEmbeddedAbi { unsafe { &*rtdb_ffi_core::embedded_abi() } }

#[test]
fn each_library_rejects_the_others_handles_without_releasing_them() {
    let tables = [
        (0xDC, abi().close, abi().release, abi().error_bytes),
        #[cfg(feature = "sql")]
        {
            let sql = rtdb_ffi_core::sql_abi().directory;
            (0xDD, sql.close, sql.release, sql.error_bytes)
        },
        #[cfg(feature = "ephemeral")]
        {
            let ephemeral = unsafe { &*rtdb_ffi_core::ephemeral_abi() };
            (0xDB, ephemeral.close, ephemeral.release, ephemeral.error_bytes)
        },
    ];
    let ids = tables.map(|(tag, close, _, _)| {
        let mut id = 0;
        assert_eq!(unsafe { close(0, &mut id) }, REFUSED);
        assert_eq!(id, (tag << 56) | (1 << 32));
        id
    });
    for (tag, _, release, error_bytes) in tables {
        for id in ids {
            if id >> 56 == tag { continue; }
            let mut error = 0;
            assert_eq!(unsafe { release(id, &mut error) }, REFUSED);
            assert_eq!(error >> 56, tag);
            let mut slice = NOTHING;
            assert_eq!(unsafe { error_bytes(error, &mut slice, std::ptr::null_mut()) }, DONE);
            assert_eq!(wire::Error::decode(unsafe { lent(slice) }).unwrap().code, "foreign_handle");
            assert_eq!(unsafe { release(error, std::ptr::null_mut()) }, DONE);
        }
    }
    for ((_, _, release, _), id) in tables.into_iter().zip(ids) {
        assert_eq!(unsafe { release(id, std::ptr::null_mut()) }, DONE);
    }
}

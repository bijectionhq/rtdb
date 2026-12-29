use rtdb_columnar::frame_digest::{FRAME_DIGEST_LEN as DIGEST_LEN, frame_digest};
use rtdb_value::error::{Anomaly, Result};

use crate::{frame_step::frame_is, page_directory_step};

/// Refuses the bytes of `page` unless `published` records their digest there.
pub(crate) fn verify_frame(published: &[[u8; DIGEST_LEN]], page: usize, bytes: &[u8]) -> Result<()> {
    if !page_directory_step::published_page(page, published.len()) { return Err(Anomaly::from_code(crate::errors::PAGE_DIRECTORY, "Page is outside the published directory")); }
    if !frame_is(published, page, &frame_digest([bytes])) {
        return Err(crate::errors::FRAME_DIGEST.because("Arrow frame differs from its published digest"));
    }
    Ok(())
}

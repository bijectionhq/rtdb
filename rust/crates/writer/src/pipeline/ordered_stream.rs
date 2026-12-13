//! The aligned Exact evidence obtained at the writer order point.

use rtdb_tx::transact::Receipt;
use rtdb_value::error::Result;

use super::WriterCore;

impl WriterCore {

    pub(super) async fn ordered_exact(&mut self, receipt: Receipt) -> Result<(Receipt, Option<rtdb_log::sealed_frame::SealedFrame>)> {
        let frame = self.write_view().adapter_exact_seal(&receipt).await?;
        Ok((receipt, frame))
    }
}

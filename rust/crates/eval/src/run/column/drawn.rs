use crate::draws::Draws;
use crate::program::DrawSlot;

use super::*;

/// What a volatile expression gave for the rows of the page that the run evaluates.
pub(in crate::run) struct Kept {
    draws: Draws<Piece>,
    /// The memory of the places, one for each row of the page.
    places: Option<Arc<MemoryReservation>>,
}

struct Piece { values: BatchValue, _rows: Arc<MemoryReservation> }

impl Kept {
    pub(in crate::run) fn new() -> Self { Self { draws: Draws::new(), places: None } }
}

impl ProgramRun<'_> {
    /// Forgets the draws of the page or the row before. Each entry that takes a page or a row calls it.
    pub(in crate::run) fn open(&mut self) {
        for kept in &mut self.kept { *kept = Kept::new(); }
    }

    /// The values of a volatile expression for the rows of `mask`. A row that was asked before gets the value that it had, so a
    /// repeat after a failure never draws again.
    pub(in crate::run) fn drawn_values(
        &mut self, slot: DrawSlot, inner: &ProgramNode, input: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Vec<Value>> {
        let drawn = self.drawn(slot, inner, input, mask, ctx)?;
        (0..mask.len()).map(|row| drawn.read(row)).collect()
    }

    /// [`Self::drawn_values`] as one column.
    pub(super) fn drawn(
        &mut self, slot: DrawSlot, inner: &ProgramNode, input: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        let _scratch = ctx.budget.reserve(rtdb_budget::allocation::checked_mul(mask.len(), 2 * size_of::<(usize, usize)>())?)?;
        let rows = mask.iter().collect::<Vec<_>>();
        let page = match input { EvalInput::Batch(batch) => batch.len, EvalInput::Row(_) => 1 };
        let mut kept = std::mem::replace(self.kept.get_mut(slot.0).ok_or_else(no_draws)?, Kept::new());
        let places = (|| {
            if kept.places.is_none() {
                kept.places = Some(ctx.budget.reserve(rtdb_budget::allocation::checked_mul(page, size_of::<Option<(usize, usize)>>())?)?);
            }
            kept.draws.ask(&rows, |fresh| {
                let bytes = rtdb_budget::allocation::checked_mul(fresh.len(), size_of::<usize>())?;
                let _rows = ctx.budget.reserve(rtdb_budget::allocation::checked_add(bytes, size_of::<Piece>())?)?;
                let values = match input {
                    EvalInput::Batch(batch) => self.eval_vector(inner, batch, &RowMask::Indices(fresh.to_vec()), ctx)?,
                    EvalInput::Row(_) => BatchValue::Scalar(
                        self.eval_node_masked(inner, input, &RowMask::All(1), ctx)?.pop().ok_or_else(row_missing)?),
                };
                // One value stands without an array around it, since a page may be asked row by row.
                let values = if fresh.len() == 1 { BatchValue::Scalar(values.read(0)?) } else { values };
                Ok(Piece { values, _rows })
            })
        })();
        let drawn = places.and_then(|places| pieced(&kept.draws, &places, inner.data_type(), ctx));
        *self.kept.get_mut(slot.0).ok_or_else(no_draws)? = kept;
        drawn
    }
}

/// The values at `places`: a part of one piece, or a new column where they lie in several.
fn pieced(draws: &Draws<Piece>, places: &[(usize, usize)], ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<BatchValue> {
    let values = |piece: usize| draws.piece(piece).map(|piece| &piece.values).ok_or_else(no_draws);
    if let Some((only, _)) = places.first() && places.iter().all(|(piece, _)| piece == only) {
        let positions = places.iter().map(|(_, position)| *position).collect::<Vec<_>>();
        return values(*only)?.pick(&positions, ctx);
    }
    evaluate_rows(ty, places.len(), ctx, |row| {
        let (piece, position) = places.get(row).copied().ok_or_else(row_missing)?;
        values(piece)?.read(position)
    })
}

fn no_draws() -> Anomaly {
    Anomaly::from_code(crate::errors::COLUMN_INDEX, "A volatile expression has no place for its draws")
}

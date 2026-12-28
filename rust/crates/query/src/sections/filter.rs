mod cells;
mod kernels;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod mask;

pub(crate) use {cells::Page, mask::masked};

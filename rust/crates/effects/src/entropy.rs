use std::sync::Arc;

use rtdb_value::error::Result;

/// Passive port drawing random bits.
pub trait Entropy: Send + Sync {
    fn fill_bytes(&self, dest: &mut [u8]) -> Result<()>;

    fn draw_u64(&self) -> Result<u64> {
        let mut bytes = [0u8; 8];
        self.fill_bytes(&mut bytes)?;
        Ok(u64::from_le_bytes(bytes))
    }
}

impl<E: Entropy + ?Sized> Entropy for &E {
    fn fill_bytes(&self, dest: &mut [u8]) -> Result<()> {
        (**self).fill_bytes(dest)
    }

    fn draw_u64(&self) -> Result<u64> {
        (**self).draw_u64()
    }
}

impl<E: Entropy + ?Sized> Entropy for Arc<E> {
    fn fill_bytes(&self, dest: &mut [u8]) -> Result<()> {
        (**self).fill_bytes(dest)
    }

    fn draw_u64(&self) -> Result<u64> {
        (**self).draw_u64()
    }
}

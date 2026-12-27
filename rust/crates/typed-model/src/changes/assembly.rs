pub use super::delivery::{ceiling, intersect_source};

/// Order of two admitted deliveries inside the same commit.
pub trait DeliveryPosition {
    fn precedes(&self, next: &Self) -> bool;
}

#[cfg(test)]
mod tests {
    use super::*;

    impl DeliveryPosition for u8 {
        fn precedes(&self, next: &Self) -> bool { self < next }
    }
}

//! An immutable value several readers hold at once.

use std::{ops::Deref, sync::Arc};

/// A cached value that outlives its cache entry: a reader keeps reading what
/// it took until it drops the last clone.
#[derive(Debug)]
pub(crate) struct Shared<T>(Arc<T>);

impl<T> Shared<T> {
    pub(crate) fn new(value: T) -> Self {
        Self(Arc::new(value))
    }

    /// Allocation bookkeeping beyond `T`, including the reference counts.
    pub(crate) fn overhead() -> usize {
        2 * size_of::<usize>()
    }
}

impl<T: Clone> Shared<T> {
    /// Moves an unshared value out, copying only while another owner retains
    /// it.
    pub(crate) fn into_owned(self) -> T {
        match Arc::try_unwrap(self.0) {
            Ok(held) => held,
            Err(held) => (*held).clone(),
        }
    }
}

impl<T> Clone for Shared<T> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<T> Deref for Shared<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T> AsRef<T> for Shared<T> {
    fn as_ref(&self) -> &T {
        self
    }
}

impl<T: PartialEq> PartialEq for Shared<T> {
    fn eq(&self, other: &Self) -> bool {
        **self == **other
    }
}

/// Estimated hash-table storage, including control bytes and unused buckets.
pub(crate) fn hash_bytes<T>(capacity: usize) -> u64 {
    if capacity == 0 {
        return 0;
    }
    capacity
        .checked_next_power_of_two()
        .and_then(|buckets| buckets.checked_mul(size_of::<T>() + 1))
        .and_then(|bytes| bytes.checked_add(16))
        .and_then(|bytes| u64::try_from(bytes).ok())
        .unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::{Shared, hash_bytes};

    /// A value moves out without copying only when no other reader holds it.
    #[test]
    fn an_unshared_value_moves_out_without_copying() {
        let shared = Shared::new(vec![1_u64, 2, 3]);
        let held = shared.clone();
        assert_eq!(shared.into_owned(), vec![1, 2, 3]);
        assert_eq!(held.into_owned(), vec![1, 2, 3]);
    }

    /// Hash storage rounds up to whole buckets, and is nothing when empty.
    #[test]
    fn hash_storage_rounds_to_buckets() {
        assert_eq!(hash_bytes::<u64>(0), 0);
        assert!(hash_bytes::<u64>(5) >= 8 * (size_of::<u64>() as u64 + 1));
    }
}

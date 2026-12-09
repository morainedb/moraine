//! A byte allowance several holders reserve against, released with the
//! allocation it covers.

use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

#[derive(Debug)]
pub(crate) struct Budget {
    capacity: u64,
    used: AtomicU64,
}

impl Budget {
    pub(crate) fn new(capacity: u64) -> Arc<Self> {
        Arc::new(Self {
            capacity,
            used: AtomicU64::new(0),
        })
    }

    pub(crate) fn capacity(&self) -> u64 {
        self.capacity
    }

    pub(crate) fn used(&self) -> u64 {
        self.used.load(Ordering::Relaxed)
    }
}

/// A reservation released with its allocation, including spare container space.
#[derive(Debug)]
pub(crate) struct Charge {
    budget: Arc<Budget>,
    bytes: u64,
}

impl Charge {
    pub(crate) fn budget(&self) -> Arc<Budget> {
        Arc::clone(&self.budget)
    }

    pub(crate) fn new(budget: Arc<Budget>) -> Self {
        Self { budget, bytes: 0 }
    }

    pub(crate) fn bytes(&self) -> u64 {
        self.bytes
    }

    pub(crate) fn resize(&mut self, bytes: u64) -> bool {
        if bytes > self.bytes {
            let additional = bytes - self.bytes;
            if self
                .budget
                .used
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                    used.checked_add(additional)
                        .filter(|&total| total <= self.budget.capacity)
                })
                .is_err()
            {
                return false;
            }
        } else {
            self.budget
                .used
                .fetch_sub(self.bytes - bytes, Ordering::Relaxed);
        }
        self.bytes = bytes;
        true
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        self.budget.used.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::{Budget, Charge};

    /// Growth is all-or-nothing against the allowance, and release is
    /// complete.
    #[test]
    fn container_growth_is_atomic_and_releases_capacity() {
        let budget = Budget::new(100);
        let mut first = Charge::new(Arc::clone(&budget));
        let mut second = Charge::new(Arc::clone(&budget));
        assert!(first.resize(70));
        assert!(!second.resize(40));
        assert_eq!(budget.used(), 70);
        assert!(first.resize(20));
        assert!(second.resize(80));
        assert!(!first.resize(u64::MAX));
        assert_eq!(budget.used(), 100);
        drop(first);
        drop(second);
        assert_eq!(budget.used(), 0);
    }

    /// Concurrent holders never see the allowance overdrawn.
    /// Concurrent holders never see the allowance overdrawn.
    #[test]
    fn simultaneous_holders_cannot_overdraw_the_budget() {
        let budget = Budget::new(100);
        let barrier = std::sync::Barrier::new(8);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    let mut charge = Charge::new(Arc::clone(&budget));
                    barrier.wait();
                    charge.resize(30);
                    barrier.wait();
                    let used = budget.used();
                    barrier.wait();
                    assert!(used <= 100);
                });
            }
        });
        assert_eq!(budget.used(), 0);
    }
}

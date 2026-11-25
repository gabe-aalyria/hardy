//! Semaphore abstraction for runtime-agnostic permit budgets.
//!
//! This module provides [`Semaphore`], which wraps runtime-specific counting
//! semaphores to enable future support for alternative runtimes (Embassy,
//! smol, etc.). Several tasks can share one budget: each holds an
//! [`OwnedSemaphorePermit`] for as long as it occupies a slot, and dropping
//! the permit hands the slot back.
//!
//! # Example
//!
//! ```no_run
//! use std::sync::Arc;
//!
//! use hardy_async::Semaphore;
//!
//! # tokio::runtime::Runtime::new().unwrap().block_on(async {
//! let budget = Arc::new(Semaphore::new(core::num::NonZeroUsize::new(2).unwrap()));
//!
//! let permit = budget.clone().acquire_owned().await;
//! tokio::spawn(async move {
//!     // ... work occupying one slot ...
//!     drop(permit);
//! });
//! # });
//! ```

use alloc::sync::Arc;
use core::num::NonZeroUsize;

/// A counting semaphore: a budget of permits shared between tasks.
///
/// This is a wrapper that abstracts over runtime-specific semaphores.
/// Currently uses `tokio::sync::Semaphore`, but will be feature-gated for
/// alternative runtime support in the future. The semaphore is never
/// closed, so acquiring a permit cannot fail.
#[cfg(feature = "tokio")]
pub struct Semaphore(Arc<tokio::sync::Semaphore>);

/// A permit from a [`Semaphore`], released when dropped.
#[cfg(feature = "tokio")]
pub struct OwnedSemaphorePermit(#[allow(dead_code)] tokio::sync::OwnedSemaphorePermit);

#[cfg(feature = "tokio")]
impl Semaphore {
    /// Creates a semaphore with `permits` permits, clamped to the runtime's
    /// maximum.
    pub fn new(permits: NonZeroUsize) -> Self {
        Self(Arc::new(tokio::sync::Semaphore::new(
            permits.get().min(tokio::sync::Semaphore::MAX_PERMITS),
        )))
    }

    /// Waits for a permit and returns it; the permit is held until dropped.
    /// Waiters are served in the order they began waiting.
    pub async fn acquire_owned(self: Arc<Self>) -> OwnedSemaphorePermit {
        OwnedSemaphorePermit(
            self.0
                .clone()
                .acquire_owned()
                .await
                .expect("the semaphore is never closed"),
        )
    }

    /// Takes a permit if one is available now, without waiting; returns
    /// `None` when every permit is held.
    pub fn try_acquire_owned(self: Arc<Self>) -> Option<OwnedSemaphorePermit> {
        self.0
            .clone()
            .try_acquire_owned()
            .ok()
            .map(OwnedSemaphorePermit)
    }

    /// The number of permits currently available.
    pub fn available_permits(&self) -> usize {
        self.0.available_permits()
    }
}

#[cfg(all(test, feature = "tokio"))]
mod tests {
    use futures::{pin_mut, poll};

    use super::*;

    // Permits are a shared budget: once all are held, an acquire waits until
    // one is dropped, and a dropped permit is handed back.
    #[tokio::test]
    async fn permits_are_held_until_dropped() {
        let budget = Arc::new(Semaphore::new(NonZeroUsize::new(2).unwrap()));

        let first = budget.clone().acquire_owned().await;
        let _second = budget.clone().acquire_owned().await;
        assert_eq!(budget.available_permits(), 0);

        let third = budget.clone().acquire_owned();
        pin_mut!(third);
        assert!(poll!(third.as_mut()).is_pending());

        drop(first);
        assert!(poll!(third.as_mut()).is_ready());
    }

    // A try-acquire takes a free permit at once, returns None rather than
    // waiting when the budget is spent, and succeeds again once a permit is
    // dropped.
    #[tokio::test]
    async fn try_acquire_takes_only_a_free_permit() {
        let budget = Arc::new(Semaphore::new(NonZeroUsize::new(1).unwrap()));

        let first = budget.clone().try_acquire_owned();
        assert!(first.is_some());
        assert_eq!(budget.available_permits(), 0);
        assert!(budget.clone().try_acquire_owned().is_none());

        drop(first);
        assert_eq!(budget.available_permits(), 1);
        assert!(budget.clone().try_acquire_owned().is_some());
    }
}

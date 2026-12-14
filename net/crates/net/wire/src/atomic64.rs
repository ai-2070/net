//! `AtomicU64`, on every target this crate builds for.
//!
//! The ESP32 family (Xtensa LX6/LX7 and the ESP RISC-V cores) has
//! 32-bit atomics only, so `core::sync::atomic::AtomicU64` does not
//! exist there. On those targets the type is `locked::AtomicU64`: the
//! `core` API over a `std::sync::Mutex<u64>`. Everywhere else it is the
//! `core` type, so native and wasm32 builds are unchanged.
//!
//! **Why a blocking mutex and not a spinlock.** The obvious substitute,
//! `portable-atomic`'s `fallback` feature, guards every 64-bit atomic
//! with a spinning seqlock taken from a global table indexed by the
//! atomic's address. Under FreeRTOS that can deadlock: a higher-priority
//! task that preempts a lock holder and then touches any atomic hashing
//! to the same lock spins forever, because the holder never runs again
//! to release it. On a single-core chip (ESP32-C3/C6) that is a
//! watchdog reset. `portable-atomic`'s `critical-section` feature does
//! not change this — it only replaces CAS on targets with no CAS at
//! all, and these chips have 32-bit CAS, so 64-bit atomics stay on the
//! spinning fallback — and `unsafe-assume-single-core` is likewise for
//! CAS-less targets, and unsound on the dual-core ESP32 and ESP32-S3.
//!
//! `std::sync::Mutex` on ESP-IDF is a pthread mutex, which ESP-IDF
//! implements as a FreeRTOS mutex: a contender **blocks**, and the
//! holder inherits its priority until it unlocks. Nothing spins, so no
//! interleaving of tasks can deadlock on these counters, and the
//! application has nothing to provide (no `critical-section`
//! implementation, no feature to select). The cost is one FreeRTOS
//! mutex per atomic, allocated on first use (on the leaf's path: the
//! per-session TX nonce counter and two statics), and a lock per
//! operation instead of an instruction. These atomics are never touched
//! from an ISR, where a FreeRTOS mutex could not be taken.
//!
//! The `net_wire_atomic64_locked` cfg selects the locked type on a
//! target that has `core`'s, so the whole suite can be run against it
//! on a development host:
//! `RUSTFLAGS="--cfg net_wire_atomic64_locked" cargo test -p net-mesh-wire`.

#[cfg(all(target_has_atomic = "64", not(net_wire_atomic64_locked)))]
pub use core::sync::atomic::AtomicU64;

#[cfg(any(not(target_has_atomic = "64"), net_wire_atomic64_locked))]
pub use locked::AtomicU64;

/// The lock-backed `AtomicU64`. Compiled on every target under `test`,
/// so its semantics are checked against `core`'s on the host.
#[cfg(any(test, not(target_has_atomic = "64"), net_wire_atomic64_locked))]
#[cfg_attr(
    all(test, target_has_atomic = "64", not(net_wire_atomic64_locked)),
    allow(dead_code)
)]
mod locked {
    use core::fmt;
    use core::sync::atomic::{fence, Ordering};
    use std::sync::{Mutex, MutexGuard, PoisonError};

    /// `core::sync::atomic::AtomicU64`'s API over a blocking
    /// `Mutex<u64>`. See the module docs for why it is not a spinlock.
    ///
    /// Every operation is linearizable on its own location: the value
    /// is only ever read or written under the lock. An operation given
    /// `Ordering::SeqCst` is additionally bracketed by `SeqCst` fences,
    /// so `SeqCst` operations on *different* atomics keep one total
    /// order, as they would with `core`'s type. Orderings `core` would
    /// reject (a `Release` load, an `Acquire` store) are accepted and
    /// treated as at least as strong as asked.
    #[derive(Default)]
    pub struct AtomicU64(Mutex<u64>);

    impl AtomicU64 {
        /// See `core::sync::atomic::AtomicU64::new`.
        pub const fn new(v: u64) -> Self {
            Self(Mutex::new(v))
        }

        /// The lock. A panic while it was held cannot leave a `u64`
        /// half-written, so a poisoned lock is still a valid value.
        ///
        /// `std`'s mutex, not the `parking_lot` one `clippy.toml` asks
        /// for: on ESP-IDF `std`'s is a FreeRTOS mutex with priority
        /// inheritance, which is the point of this type, whereas
        /// `parking_lot` spins and yields before it parks and has no
        /// priority inheritance. Poisoning is handled right here.
        #[allow(clippy::disallowed_methods)]
        fn lock(&self) -> MutexGuard<'_, u64> {
            self.0.lock().unwrap_or_else(PoisonError::into_inner)
        }

        /// Run `f` on the value under the lock, honouring `SeqCst`.
        fn with<R>(&self, order: Ordering, f: impl FnOnce(&mut u64) -> R) -> R {
            if order == Ordering::SeqCst {
                fence(Ordering::SeqCst);
            }
            let r = f(&mut self.lock());
            if order == Ordering::SeqCst {
                fence(Ordering::SeqCst);
            }
            r
        }

        /// See `core::sync::atomic::AtomicU64::load`.
        pub fn load(&self, order: Ordering) -> u64 {
            self.with(order, |v| *v)
        }

        /// See `core::sync::atomic::AtomicU64::store`.
        pub fn store(&self, val: u64, order: Ordering) {
            self.with(order, |v| *v = val);
        }

        /// See `core::sync::atomic::AtomicU64::swap`.
        pub fn swap(&self, val: u64, order: Ordering) -> u64 {
            self.with(order, |v| core::mem::replace(v, val))
        }

        /// See `core::sync::atomic::AtomicU64::fetch_add` (wrapping).
        pub fn fetch_add(&self, val: u64, order: Ordering) -> u64 {
            self.with(order, |v| core::mem::replace(v, v.wrapping_add(val)))
        }

        /// See `core::sync::atomic::AtomicU64::fetch_sub` (wrapping).
        pub fn fetch_sub(&self, val: u64, order: Ordering) -> u64 {
            self.with(order, |v| core::mem::replace(v, v.wrapping_sub(val)))
        }

        /// See `core::sync::atomic::AtomicU64::fetch_max`.
        pub fn fetch_max(&self, val: u64, order: Ordering) -> u64 {
            self.with(order, |v| core::mem::replace(v, (*v).max(val)))
        }

        /// See `core::sync::atomic::AtomicU64::fetch_min`.
        pub fn fetch_min(&self, val: u64, order: Ordering) -> u64 {
            self.with(order, |v| core::mem::replace(v, (*v).min(val)))
        }

        /// See `core::sync::atomic::AtomicU64::compare_exchange`.
        pub fn compare_exchange(
            &self,
            current: u64,
            new: u64,
            success: Ordering,
            failure: Ordering,
        ) -> Result<u64, u64> {
            let order = if failure == Ordering::SeqCst {
                Ordering::SeqCst
            } else {
                success
            };
            self.with(order, |v| {
                if *v == current {
                    *v = new;
                    Ok(current)
                } else {
                    Err(*v)
                }
            })
        }

        /// See `core::sync::atomic::AtomicU64::compare_exchange_weak`.
        /// Never fails spuriously, which the weak contract allows.
        pub fn compare_exchange_weak(
            &self,
            current: u64,
            new: u64,
            success: Ordering,
            failure: Ordering,
        ) -> Result<u64, u64> {
            self.compare_exchange(current, new, success, failure)
        }

        /// See `core::sync::atomic::AtomicU64::try_update`. As in
        /// `core`, `f` runs outside any lock and may run more than once
        /// under contention, so it may touch this atomic itself.
        pub fn try_update(
            &self,
            set_order: Ordering,
            fetch_order: Ordering,
            mut f: impl FnMut(u64) -> Option<u64>,
        ) -> Result<u64, u64> {
            let mut prev = self.load(fetch_order);
            while let Some(next) = f(prev) {
                match self.compare_exchange_weak(prev, next, set_order, fetch_order) {
                    Ok(v) => return Ok(v),
                    Err(v) => prev = v,
                }
            }
            Err(prev)
        }

        /// See `core::sync::atomic::AtomicU64::update`: apply `f`
        /// until the store succeeds and return the previous value.
        pub fn update(
            &self,
            set_order: Ordering,
            fetch_order: Ordering,
            mut f: impl FnMut(u64) -> u64,
        ) -> u64 {
            match self.try_update(set_order, fetch_order, |v| Some(f(v))) {
                Ok(prev) | Err(prev) => prev,
            }
        }

        /// See `core::sync::atomic::AtomicU64::get_mut`.
        pub fn get_mut(&mut self) -> &mut u64 {
            self.0.get_mut().unwrap_or_else(PoisonError::into_inner)
        }

        /// See `core::sync::atomic::AtomicU64::into_inner`.
        pub fn into_inner(self) -> u64 {
            self.0.into_inner().unwrap_or_else(PoisonError::into_inner)
        }
    }

    impl From<u64> for AtomicU64 {
        fn from(v: u64) -> Self {
            Self::new(v)
        }
    }

    /// Prints the value, as `core`'s does.
    impl fmt::Debug for AtomicU64 {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            fmt::Debug::fmt(&self.load(Ordering::Relaxed), f)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::locked;
    use core::sync::atomic::{AtomicU64 as CoreU64, Ordering::*};
    use std::sync::Arc;

    /// Every single-threaded operation returns, and leaves, what
    /// `core`'s `AtomicU64` returns and leaves — including wrap-around.
    #[test]
    fn locked_matches_core_single_threaded() {
        let starts = [0u64, 1, 41, u64::MAX - 1, u64::MAX];
        let args = [0u64, 1, 7, u64::MAX];
        for &s in &starts {
            for &a in &args {
                let (l, c) = (locked::AtomicU64::new(s), CoreU64::new(s));
                assert_eq!(l.fetch_add(a, SeqCst), c.fetch_add(a, SeqCst));
                assert_eq!(l.fetch_sub(a, AcqRel), c.fetch_sub(a, AcqRel));
                assert_eq!(l.fetch_max(a, Relaxed), c.fetch_max(a, Relaxed));
                assert_eq!(l.fetch_min(a ^ s, Release), c.fetch_min(a ^ s, Release));
                assert_eq!(l.swap(a, SeqCst), c.swap(a, SeqCst));
                assert_eq!(
                    l.compare_exchange(a, s, AcqRel, Acquire),
                    c.compare_exchange(a, s, AcqRel, Acquire)
                );
                assert_eq!(
                    l.compare_exchange(a.wrapping_add(1), 3, SeqCst, SeqCst),
                    c.compare_exchange(a.wrapping_add(1), 3, SeqCst, SeqCst)
                );
                assert_eq!(
                    l.try_update(SeqCst, SeqCst, |v| v.checked_add(a)),
                    c.try_update(SeqCst, SeqCst, |v| v.checked_add(a))
                );
                assert_eq!(
                    l.update(SeqCst, SeqCst, |v| v.wrapping_mul(3)),
                    c.update(SeqCst, SeqCst, |v| v.wrapping_mul(3))
                );
                l.store(a ^ 0x55, Release);
                c.store(a ^ 0x55, Release);
                assert_eq!(l.load(Acquire), c.load(Acquire));
                assert_eq!(format!("{l:?}"), format!("{c:?}"));
                let (mut l, mut c) = (l, c);
                *l.get_mut() += 1;
                *c.get_mut() += 1;
                assert_eq!(l.into_inner(), c.into_inner());
            }
        }
        assert_eq!(locked::AtomicU64::default().load(SeqCst), 0);
        assert_eq!(locked::AtomicU64::from(9).load(SeqCst), 9);
    }

    const THREADS: u64 = 8;
    const ROUNDS: u64 = 20_000;

    /// Read-modify-writes from several threads lose nothing: the
    /// total is exact for `fetch_add`/`fetch_sub`, for a `try_update`
    /// / `update` CAS loop, and for a hand-written
    /// `compare_exchange_weak` loop, and every `fetch_add` hands out a
    /// distinct value, which is what the TX nonce counter relies on.
    #[test]
    fn locked_rmw_is_atomic_under_contention() {
        let a = Arc::new(locked::AtomicU64::new(0));
        let b = Arc::new(locked::AtomicU64::new(THREADS * ROUNDS * 4));
        let handles: Vec<_> = (0..THREADS)
            .map(|_| {
                let (a, b) = (Arc::clone(&a), Arc::clone(&b));
                std::thread::spawn(move || {
                    let mut handed_out = Vec::with_capacity(ROUNDS as usize);
                    for _ in 0..ROUNDS {
                        handed_out.push(a.fetch_add(1, Relaxed));
                        a.update(AcqRel, Acquire, |v| v + 1);
                        a.try_update(SeqCst, SeqCst, |v| Some(v + 1)).unwrap();
                        let mut cur = a.load(Relaxed);
                        while let Err(seen) = a.compare_exchange_weak(cur, cur + 1, AcqRel, Relaxed)
                        {
                            cur = seen;
                        }
                        b.fetch_sub(4, SeqCst);
                    }
                    handed_out
                })
            })
            .collect();
        let mut all: Vec<u64> = handles
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect();
        assert_eq!(a.load(SeqCst), THREADS * ROUNDS * 4);
        assert_eq!(b.load(SeqCst), 0);
        let n = all.len();
        all.sort_unstable();
        all.dedup();
        assert_eq!(all.len(), n, "fetch_add handed out a value twice");
    }

    /// `fetch_max` from several threads converges on the maximum, and
    /// `swap` never loses or duplicates a value.
    #[test]
    fn locked_max_and_swap_under_contention() {
        let max = Arc::new(locked::AtomicU64::new(0));
        let slot = Arc::new(locked::AtomicU64::new(u64::MAX));
        let handles: Vec<_> = (0..THREADS)
            .map(|t| {
                let (max, slot) = (Arc::clone(&max), Arc::clone(&slot));
                std::thread::spawn(move || {
                    let mut got = Vec::new();
                    for i in 0..ROUNDS {
                        max.fetch_max(t * ROUNDS + i, AcqRel);
                        got.push(slot.swap(t * ROUNDS + i, AcqRel));
                    }
                    got
                })
            })
            .collect();
        let mut seen: Vec<u64> = handles
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect();
        seen.push(slot.load(SeqCst));
        assert_eq!(max.load(SeqCst), THREADS * ROUNDS - 1);
        // Every value stored was read back exactly once, plus the
        // initial `u64::MAX`.
        seen.sort_unstable();
        let mut want: Vec<u64> = (0..THREADS * ROUNDS).collect();
        want.push(u64::MAX);
        assert_eq!(seen, want);
    }

    /// `update`'s closure runs outside the lock, as `core`'s does, so a
    /// closure that reads the same atomic does not deadlock.
    #[test]
    fn locked_update_closure_may_touch_the_same_atomic() {
        let a = locked::AtomicU64::new(5);
        let prev = a.update(SeqCst, SeqCst, |v| v + a.load(Relaxed));
        assert_eq!(prev, 5);
        assert_eq!(a.load(SeqCst), 10);
    }
}

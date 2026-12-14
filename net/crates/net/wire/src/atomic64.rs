//! `AtomicU64`, on every target this crate builds for.
//!
//! The ESP32 family (Xtensa LX6/LX7 and the ESP RISC-V cores) has
//! 32-bit atomics only, so `core::sync::atomic::AtomicU64` does not
//! exist there. On those targets the type is a thin wrapper over
//! `portable-atomic`'s lock-based fallback that adds the one `core`
//! method it lacks (`update`); everywhere else it is the `core` type,
//! so native and wasm32 builds are unchanged.

#[cfg(target_has_atomic = "64")]
pub use core::sync::atomic::AtomicU64;

#[cfg(not(target_has_atomic = "64"))]
pub use fallback::AtomicU64;

#[cfg(not(target_has_atomic = "64"))]
mod fallback {
    use core::sync::atomic::Ordering;

    /// `core::sync::atomic::AtomicU64`'s API over `portable-atomic`.
    #[derive(Debug, Default)]
    pub struct AtomicU64(portable_atomic::AtomicU64);

    impl AtomicU64 {
        /// See `core::sync::atomic::AtomicU64::new`.
        pub const fn new(v: u64) -> Self {
            Self(portable_atomic::AtomicU64::new(v))
        }

        /// See `core::sync::atomic::AtomicU64::update`: apply `f`
        /// until the store succeeds and return the previous value.
        pub fn update(
            &self,
            set_order: Ordering,
            fetch_order: Ordering,
            mut f: impl FnMut(u64) -> u64,
        ) -> u64 {
            match self.0.fetch_update(set_order, fetch_order, |v| Some(f(v))) {
                Ok(prev) | Err(prev) => prev,
            }
        }
    }

    impl core::ops::Deref for AtomicU64 {
        type Target = portable_atomic::AtomicU64;

        fn deref(&self) -> &Self::Target {
            &self.0
        }
    }
}

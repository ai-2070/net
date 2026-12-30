//! What a tool that is open to strangers takes from them (`wrap --public`).
//!
//! Anybody can make another identity, so the limits for one caller only share
//! the tool out among honest ones. The totals are what protects the machine.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use net_sdk::mesh_rpc::RpcContext;

/// The window the call limits count in.
const WINDOW: Duration = Duration::from_secs(60);

/// The limits of one public publication. All its tools share them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PublicLimits {
    /// Calls a minute from one caller.
    pub per_caller: u32,
    /// Calls a minute from everybody.
    pub total: u32,
    /// Calls of one caller that run at the same time.
    pub per_caller_running: u32,
    /// Calls that run at the same time.
    pub running: u32,
    /// How long a call may run.
    pub call_timeout: Duration,
}

impl Default for PublicLimits {
    fn default() -> Self {
        Self {
            per_caller: 30,
            total: 300,
            per_caller_running: 2,
            running: 16,
            call_timeout: Duration::from_secs(60),
        }
    }
}

/// Whom a call is counted against. The node id of a caller that has proven
/// nothing is only its word, so it never counts against the one who has.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum Caller {
    Proven([u8; 32]),
    Claimed(u64),
}

impl Caller {
    pub(super) fn of(ctx: &RpcContext) -> Self {
        match &ctx.proven_caller {
            Some(entity) => Self::Proven(*entity.as_bytes()),
            None => Self::Claimed(ctx.session_peer),
        }
    }
}

#[derive(Debug)]
struct Counts {
    window: Instant,
    total: u32,
    /// Holds admitted callers of this window only, so at most `total`.
    calls: HashMap<Caller, u32>,
    running: u32,
    running_by: HashMap<Caller, u32>,
}

/// Counts the calls of one publication.
#[derive(Debug)]
pub(super) struct CallLimiter {
    limits: PublicLimits,
    counts: parking_lot::Mutex<Counts>,
}

/// A call that was let in. It stops counting as running on drop.
#[derive(Debug)]
pub(super) struct Running {
    limiter: Arc<CallLimiter>,
    caller: Caller,
}

impl CallLimiter {
    pub(super) fn new(limits: PublicLimits) -> Self {
        Self {
            limits,
            counts: parking_lot::Mutex::new(Counts {
                window: Instant::now(),
                total: 0,
                calls: HashMap::new(),
                running: 0,
                running_by: HashMap::new(),
            }),
        }
    }

    pub(super) fn limits(&self) -> PublicLimits {
        self.limits
    }

    /// Let a call in, or say why not. A refused call uses nothing up.
    pub(super) fn enter(self: &Arc<Self>, caller: Caller, now: Instant) -> Result<Running, String> {
        let limits = &self.limits;
        let mut counts = self.counts.lock();
        if now.saturating_duration_since(counts.window) >= WINDOW {
            counts.window = now;
            counts.total = 0;
            counts.calls = HashMap::new();
        }
        let left = WINDOW
            .saturating_sub(now.saturating_duration_since(counts.window))
            .as_secs()
            + 1;
        let of = |map: &HashMap<Caller, u32>| map.get(&caller).copied().unwrap_or(0);
        if counts.running >= limits.running {
            return Err("this public tool is busy; try again shortly".into());
        }
        if of(&counts.running_by) >= limits.per_caller_running {
            return Err(format!(
                "this public tool runs {} calls of one caller at a time; wait for yours to end",
                limits.per_caller_running
            ));
        }
        if of(&counts.calls) >= limits.per_caller {
            return Err(format!(
                "this public tool takes {} calls a minute from one caller; try again in {left} s",
                limits.per_caller
            ));
        }
        if counts.total >= limits.total {
            return Err(format!(
                "this public tool takes {} calls a minute; try again in {left} s",
                limits.total
            ));
        }
        counts.total += 1;
        counts.running += 1;
        *counts.calls.entry(caller).or_default() += 1;
        *counts.running_by.entry(caller).or_default() += 1;
        Ok(Running {
            limiter: Arc::clone(self),
            caller,
        })
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let mut counts = self.limiter.counts.lock();
        counts.running = counts.running.saturating_sub(1);
        if let Some(n) = counts.running_by.get_mut(&self.caller) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                counts.running_by.remove(&self.caller);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: Caller = Caller::Claimed(1);
    const B: Caller = Caller::Claimed(2);

    fn limiter(
        per_caller: u32,
        total: u32,
        per_caller_running: u32,
        running: u32,
    ) -> Arc<CallLimiter> {
        Arc::new(CallLimiter::new(PublicLimits {
            per_caller,
            total,
            per_caller_running,
            running,
            call_timeout: Duration::from_secs(1),
        }))
    }

    #[test]
    fn one_caller_is_held_back_and_the_next_is_not() {
        let l = limiter(2, 10, 9, 9);
        let now = Instant::now();
        assert!(l.enter(A, now).is_ok());
        assert!(l.enter(A, now).is_ok());
        let refused = l.enter(A, now).unwrap_err();
        assert!(
            refused.contains("2 calls a minute from one caller"),
            "{refused}"
        );
        assert!(l.enter(B, now).is_ok());
        assert!(l.enter(A, now + WINDOW).is_ok(), "a minute later");
    }

    #[test]
    fn new_identities_do_not_get_past_the_total() {
        let l = limiter(5, 3, 9, 9);
        let now = Instant::now();
        let let_in = (0..100)
            .filter(|i| l.enter(Caller::Claimed(*i), now).is_ok())
            .count();
        assert_eq!(let_in, 3);
        assert_eq!(l.counts.lock().calls.len(), 3, "the refused take no memory");
    }

    #[test]
    fn calls_that_run_count_until_they_end() {
        let l = limiter(99, 99, 1, 2);
        let now = Instant::now();
        let a = l.enter(A, now).unwrap();
        assert!(l.enter(A, now).unwrap_err().contains("at a time"));
        let _b = l.enter(B, now).unwrap();
        assert!(l
            .enter(Caller::Claimed(3), now)
            .unwrap_err()
            .contains("busy"));
        drop(a);
        // Still running a minute later: the new window does not forget them.
        assert!(l.enter(B, now + WINDOW).is_err());
        assert!(l.enter(A, now + WINDOW).is_ok());
    }

    #[test]
    fn a_claimed_id_is_not_counted_against_who_proved_it() {
        let l = limiter(1, 9, 9, 9);
        let now = Instant::now();
        assert!(l.enter(A, now).is_ok());
        assert!(l.enter(Caller::Proven([1; 32]), now).is_ok());
    }
}

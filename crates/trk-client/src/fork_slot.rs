//! Lock-free, fork-safe pointer slot for [`crate::RunHandle`].
//!
//! Encapsulates all raw-pointer and PID-fenced reinitialization `unsafe` in one small,
//! Miri-verified primitive so that a forked child process never touches parent mutexes or
//! threads while normal same-PID reads remain a single `Acquire` load.

use std::sync::atomic::{AtomicPtr, AtomicU32, Ordering};

/// Holds a heap-allocated `T` owned by `owner_pid`.
///
/// On a PID change (Unix `fork()`), callers atomically serialize on `init_pid` (stealing any
/// stale lock held by a pre-fork parent PID), construct a fresh child-owned `T`, and publish
/// it via `Release` stores without ever freeing or touching the parent's `T`.
pub(crate) struct ForkSlot<T> {
    ptr: AtomicPtr<T>,
    owner_pid: AtomicU32,
    init_pid: AtomicU32,
}

// SAFETY: `T: Send + Sync` ensures shared references `&T` across threads are sound; `ptr` is only
// mutated under exclusive `init_pid` serialization (when the PID changes) or `&mut self` in `Drop`.
unsafe impl<T: Send + Sync> Send for ForkSlot<T> {}
// SAFETY: same invariant as `Send`: readers only observe an initialized `&T` whose lifetime lasts
// until `&mut self` in `Drop`.
unsafe impl<T: Send + Sync> Sync for ForkSlot<T> {}

impl<T> ForkSlot<T> {
    pub(crate) fn new(value: T, owner_pid: u32) -> Self {
        let ptr = Box::into_raw(Box::new(value));
        Self { ptr: AtomicPtr::new(ptr), owner_pid: AtomicU32::new(owner_pid), init_pid: AtomicU32::new(0) }
    }

    #[cfg(test)]
    pub(crate) fn owner_pid(&self) -> u32 {
        self.owner_pid.load(Ordering::Acquire)
    }

    /// Returns `Some(&T)` iff the slot is already initialized for `now_pid`, without
    /// reinitializing or allocating on a PID mismatch (side-effect-free inspection).
    pub(crate) fn get_if_owned(&self, now_pid: u32) -> Option<&T> {
        if self.owner_pid.load(Ordering::Acquire) == now_pid {
            // SAFETY: `owner_pid == now_pid` was stored with `Release` after `ptr` was initialized
            // for `now_pid`, and `ptr` is never freed until `Drop(&mut self)`.
            return Some(unsafe { &*self.ptr.load(Ordering::Acquire) });
        }
        None
    }

    /// Returns the current process's `&T`, or initializes a fresh child-owned `T` if `now_pid`
    /// differs from `owner_pid`.
    pub(crate) fn get_or_reinit<E>(&self, now_pid: u32, reinit: impl FnOnce() -> Result<T, E>) -> Result<&T, E> {
        if self.owner_pid.load(Ordering::Acquire) == now_pid {
            // SAFETY: `owner_pid == now_pid` was stored with `Release` after `ptr` was initialized
            // for `now_pid`, and `ptr` is never freed until `Drop(&mut self)`.
            return Ok(unsafe { &*self.ptr.load(Ordering::Acquire) });
        }
        self.reinit_slow(now_pid, reinit)
    }

    fn reinit_slow<E>(&self, now_pid: u32, reinit: impl FnOnce() -> Result<T, E>) -> Result<&T, E> {
        loop {
            let cur = self.init_pid.load(Ordering::Acquire);
            if cur == now_pid {
                std::hint::spin_loop();
                continue;
            }
            if self.init_pid.compare_exchange_weak(cur, now_pid, Ordering::AcqRel, Ordering::Acquire).is_ok() {
                break;
            }
        }

        struct InitGuard<'a>(&'a AtomicU32);
        impl Drop for InitGuard<'_> {
            fn drop(&mut self) {
                self.0.store(0, Ordering::Release);
            }
        }
        let _guard = InitGuard(&self.init_pid);

        if self.owner_pid.load(Ordering::Acquire) == now_pid {
            // SAFETY: a sibling thread in `now_pid` finished reinitializing `ptr` before releasing
            // `init_pid`; `ptr` remains valid until `Drop(&mut self)`.
            return Ok(unsafe { &*self.ptr.load(Ordering::Acquire) });
        }

        let new_ptr = Box::into_raw(Box::new(reinit()?));
        // Deliberately do not free the parent's `ptr` in a forked child: its mutexes/threads
        // belong to the pre-fork address space and cannot be safely dropped here.
        self.ptr.store(new_ptr, Ordering::Release);
        self.owner_pid.store(now_pid, Ordering::Release);

        // SAFETY: `new_ptr` was just allocated and published; it remains valid until `Drop(&mut self)`.
        Ok(unsafe { &*new_ptr })
    }

    /// Drops the inner `T` iff it belongs to `now_pid` (returning `true` if dropped, `false` if
    /// this process is a forked child that never reinitialized the slot).
    pub(crate) fn drop_if_owned(&mut self, now_pid: u32) -> bool {
        if self.owner_pid.load(Ordering::Acquire) != now_pid {
            return false;
        }
        let ptr = self.ptr.swap(std::ptr::null_mut(), Ordering::AcqRel);
        if !ptr.is_null() {
            // SAFETY: `ptr` was created via `Box::into_raw` for `now_pid` and `&mut self`
            // guarantees exclusive access with no outstanding shared references.
            drop(unsafe { Box::from_raw(ptr) });
        }
        true
    }

    /// Test helper: simulates a PID change without calling `fork()`, returning the pre-fork raw
    /// pointer so Miri tests can reclaim it after verifying child isolation.
    #[cfg(test)]
    pub(crate) fn set_owner_pid_for_test(&self, fake_pid: u32) -> *mut T {
        let old = self.ptr.load(Ordering::Acquire);
        self.owner_pid.store(fake_pid, Ordering::Release);
        old
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        Arc, Barrier,
        atomic::{AtomicUsize, Ordering as AOrd},
    };

    struct Tracked {
        id: u32,
        drops: Arc<AtomicUsize>,
    }

    impl Drop for Tracked {
        fn drop(&mut self) {
            self.drops.fetch_add(1, AOrd::SeqCst);
        }
    }

    #[test]
    fn concurrent_reads_and_clean_drop() {
        let drops = Arc::new(AtomicUsize::new(0));
        let slot = Arc::new(ForkSlot::new(Tracked { id: 42, drops: Arc::clone(&drops) }, 100));
        let barrier = Arc::new(Barrier::new(4));
        let mut threads = Vec::new();
        for _ in 0..4 {
            let s = Arc::clone(&slot);
            let b = Arc::clone(&barrier);
            threads.push(std::thread::spawn(move || {
                b.wait();
                for _ in 0..16 {
                    let v = s.get_or_reinit::<()>(100, || panic!("must not reinit on same pid")).unwrap();
                    assert_eq!(v.id, 42);
                }
            }));
        }
        for t in threads {
            t.join().unwrap();
        }
        let mut slot = Arc::try_unwrap(slot).ok().unwrap();
        assert!(slot.drop_if_owned(100));
        assert_eq!(drops.load(AOrd::SeqCst), 1);
    }

    #[test]
    fn concurrent_fork_reinit_initializes_once_and_drops_child_only() {
        let drops = Arc::new(AtomicUsize::new(0));
        let reinits = Arc::new(AtomicUsize::new(0));
        let slot = Arc::new(ForkSlot::new(Tracked { id: 1, drops: Arc::clone(&drops) }, 100));
        // Pretend parent was PID 99 (and even left a stale init lock from PID 99).
        slot.init_pid.store(99, Ordering::Release);
        let old_parent_ptr = slot.set_owner_pid_for_test(99);

        let barrier = Arc::new(Barrier::new(4));
        let mut threads = Vec::new();
        for _ in 0..4 {
            let s = Arc::clone(&slot);
            let b = Arc::clone(&barrier);
            let d = Arc::clone(&drops);
            let r = Arc::clone(&reinits);
            threads.push(std::thread::spawn(move || {
                b.wait();
                let v = s
                    .get_or_reinit::<()>(200, || {
                        r.fetch_add(1, AOrd::SeqCst);
                        Ok(Tracked { id: 2, drops: d })
                    })
                    .unwrap();
                assert_eq!(v.id, 2);
            }));
        }
        for t in threads {
            t.join().unwrap();
        }

        assert_eq!(reinits.load(AOrd::SeqCst), 1, "exactly one thread must run child reinit");
        assert_eq!(slot.owner_pid(), 200);
        assert_eq!(drops.load(AOrd::SeqCst), 0, "parent allocation must never be dropped during child reinit");

        let mut slot = Arc::try_unwrap(slot).ok().unwrap();
        assert!(slot.drop_if_owned(200));
        assert_eq!(drops.load(AOrd::SeqCst), 1, "only child allocation is dropped by child");

        // Reclaim the synthetic parent allocation so Miri passes with strict leak detection.
        // SAFETY: `old_parent_ptr` was allocated in this test process and is no longer referenced.
        drop(unsafe { Box::from_raw(old_parent_ptr) });
        assert_eq!(drops.load(AOrd::SeqCst), 2);
    }

    #[test]
    fn reinit_error_releases_lock_and_allows_retry() {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut slot = ForkSlot::new(Tracked { id: 1, drops: Arc::clone(&drops) }, 100);
        let old_parent_ptr = slot.set_owner_pid_for_test(99);

        assert!(slot.get_or_reinit(200, || Err("transient")).is_err());
        assert_eq!(slot.owner_pid(), 99);

        let v = slot.get_or_reinit::<()>(200, || Ok(Tracked { id: 3, drops: Arc::clone(&drops) })).unwrap();
        assert_eq!(v.id, 3);
        assert!(slot.drop_if_owned(200));

        // SAFETY: `old_parent_ptr` was allocated in this test process and is no longer referenced.
        drop(unsafe { Box::from_raw(old_parent_ptr) });
        assert_eq!(drops.load(AOrd::SeqCst), 2);
    }

    #[test]
    fn drop_in_uninitialized_child_skips_parent_drop() {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut slot = ForkSlot::new(Tracked { id: 1, drops: Arc::clone(&drops) }, 100);
        let old_parent_ptr = slot.set_owner_pid_for_test(99);

        assert!(!slot.drop_if_owned(200));
        assert_eq!(drops.load(AOrd::SeqCst), 0);

        // SAFETY: `old_parent_ptr` was allocated in this test process and is no longer referenced.
        drop(unsafe { Box::from_raw(old_parent_ptr) });
        assert_eq!(drops.load(AOrd::SeqCst), 1);
    }

    #[test]
    fn get_if_owned_returns_none_after_pid_change_without_reinit() {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut slot = ForkSlot::new(Tracked { id: 7, drops: Arc::clone(&drops) }, 100);
        assert_eq!(slot.get_if_owned(100).map(|t| t.id), Some(7));

        let old_parent_ptr = slot.set_owner_pid_for_test(99);
        assert!(slot.get_if_owned(200).is_none());
        assert_eq!(slot.owner_pid(), 99);
        assert!(!slot.drop_if_owned(200));

        // SAFETY: `old_parent_ptr` was allocated in this test process and is no longer referenced.
        drop(unsafe { Box::from_raw(old_parent_ptr) });
        assert_eq!(drops.load(AOrd::SeqCst), 1);
    }
}

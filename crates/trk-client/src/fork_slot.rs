//! Lock-free, fork-safe slot for [`crate::RunHandle`] written in 100% safe Rust.
//!
//! On the same-PID hot path, reads take zero locks (a single atomic `Acquire` PID check on the
//! tail node). On a PID change (Unix `fork()`), callers never touch parent mutexes or drop parent
//! state: instead they serialize on a PID-keyed `AtomicU32` (`init_pid`) that automatically steals
//! any stale lock left by a pre-fork parent PID, and append a child-owned tail node to the chain.

use std::sync::{
    OnceLock,
    atomic::{AtomicU32, Ordering},
};

struct SlotNode<T> {
    pid: AtomicU32,
    value: Option<T>,
    next: OnceLock<Box<SlotNode<T>>>,
    init_pid: AtomicU32,
}

impl<T> SlotNode<T> {
    fn new(value: T, owner_pid: u32) -> Self {
        Self { pid: AtomicU32::new(owner_pid), value: Some(value), next: OnceLock::new(), init_pid: AtomicU32::new(0) }
    }
}

/// Holds a process-scoped `T` owned by the current tail node's `owner_pid`, isolating forked child
/// processes without touching parent mutexes or running parent `Drop` handlers in the child.
pub(crate) struct ForkSlot<T> {
    head: SlotNode<T>,
}

impl<T> ForkSlot<T> {
    pub(crate) fn new(value: T, owner_pid: u32) -> Self {
        Self { head: SlotNode::new(value, owner_pid) }
    }

    fn tail(&self) -> &SlotNode<T> {
        let mut cur = &self.head;
        while let Some(next) = cur.next.get() {
            cur = next;
        }
        cur
    }

    #[cfg(test)]
    pub(crate) fn owner_pid(&self) -> u32 {
        self.tail().pid.load(Ordering::Acquire)
    }

    /// Returns `Some(&T)` iff the active tail entry belongs to `now_pid`, without triggering
    /// post-fork reinitialization. Checking only the tail prevents PID wraparound/reuse from
    /// reviving a dead ancestor's state.
    pub(crate) fn get_if_owned(&self, now_pid: u32) -> Option<&T> {
        let tail = self.tail();
        if tail.pid.load(Ordering::Acquire) == now_pid { tail.value.as_ref() } else { None }
    }

    /// Returns the current process's `&T`, or initializes a fresh child-owned `T` if the active
    /// tail node does not belong to `now_pid`. The `reinit` closure receives a reference to the
    /// previous tail's `T` so callers can safely release non-mutex resources (such as closing a
    /// child's duplicate lock descriptor).
    pub(crate) fn get_or_reinit<E>(&self, now_pid: u32, reinit: impl FnOnce(&T) -> Result<T, E>) -> Result<&T, E> {
        let tail = self.tail();
        if tail.pid.load(Ordering::Acquire) == now_pid
            && let Some(val) = tail.value.as_ref()
        {
            return Ok(val);
        }
        self.reinit_slow(tail, now_pid, reinit)
    }

    fn reinit_slow<'a, E>(
        &'a self,
        mut cur: &'a SlotNode<T>,
        now_pid: u32,
        reinit: impl FnOnce(&T) -> Result<T, E>,
    ) -> Result<&'a T, E> {
        let mut reinit = Some(reinit);
        loop {
            // Serialize sibling threads within `now_pid` using a PID-keyed atomic spin-lock that
            // automatically steals any stale lock left behind by a pre-fork parent PID.
            loop {
                let holder = cur.init_pid.load(Ordering::Acquire);
                if holder == now_pid {
                    std::hint::spin_loop();
                    continue;
                }
                if cur.init_pid.compare_exchange_weak(holder, now_pid, Ordering::AcqRel, Ordering::Acquire).is_ok() {
                    break;
                }
            }
            struct InitGuard<'b>(&'b AtomicU32);
            impl Drop for InitGuard<'_> {
                fn drop(&mut self) {
                    self.0.store(0, Ordering::Release);
                }
            }
            let _guard = InitGuard(&cur.init_pid);

            if let Some(next) = cur.next.get() {
                drop(_guard);
                cur = next;
                while let Some(n) = cur.next.get() {
                    cur = n;
                }
                if cur.pid.load(Ordering::Acquire) == now_pid
                    && let Some(val) = cur.value.as_ref()
                {
                    return Ok(val);
                }
                continue;
            }

            let prev = cur.value.as_ref().expect("tail node always has a value");
            let init_fn = reinit.take().expect("reinit closure invoked at most once");
            let value = init_fn(prev)?;
            let _ = cur.next.set(Box::new(SlotNode::new(value, now_pid)));
            let inserted = cur.next.get().expect("node was just stored");
            return Ok(inserted.value.as_ref().expect("fresh node always has a value"));
        }
    }

    /// Drops the active tail entry iff it belongs to `now_pid` and returns
    /// `(dropped_owned, unowned_entries)` so production code can forget/clean up ancestor entries
    /// safely while tests can inspect and reclaim them under Miri.
    fn partition_on_drop(&mut self, now_pid: u32) -> (bool, Vec<T>) {
        let mut dropped = false;
        let mut unowned = Vec::new();
        let mut cur = Some(&mut self.head);
        while let Some(node) = cur {
            let is_tail = node.next.get_mut().is_none();
            if let Some(val) = node.value.take() {
                if is_tail && node.pid.load(Ordering::Acquire) == now_pid {
                    drop(val);
                    dropped = true;
                } else {
                    unowned.push(val);
                }
            }
            cur = node.next.get_mut().map(Box::as_mut);
        }
        (dropped, unowned)
    }

    /// Drops the active tail `T` iff it belongs to `now_pid`, invoking `on_unowned` for every
    /// pre-fork ancestor entry (and for the tail itself if this child never reinitialized).
    pub(crate) fn drop_if_owned_with(&mut self, now_pid: u32, mut on_unowned: impl FnMut(T)) -> bool {
        let (dropped, unowned) = self.partition_on_drop(now_pid);
        for val in unowned {
            on_unowned(val);
        }
        dropped
    }

    /// Test helper: simulates a PID change on the active tail without calling `fork()`.
    #[cfg(test)]
    pub(crate) fn set_owner_pid_for_test(&self, fake_pid: u32) {
        self.tail().pid.store(fake_pid, Ordering::Release);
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
                    let v = s.get_or_reinit::<()>(100, |_| panic!("must not reinit on same pid")).unwrap();
                    assert_eq!(v.id, 42);
                }
            }));
        }
        for t in threads {
            t.join().unwrap();
        }
        let mut slot = Arc::try_unwrap(slot).ok().unwrap();
        assert!(slot.drop_if_owned_with(100, std::mem::forget));
        assert_eq!(drops.load(AOrd::SeqCst), 1);
    }

    #[test]
    fn concurrent_fork_reinit_steals_stale_lock_initializes_once_and_drops_child_only() {
        let drops = Arc::new(AtomicUsize::new(0));
        let reinits = Arc::new(AtomicUsize::new(0));
        let slot = Arc::new(ForkSlot::new(Tracked { id: 1, drops: Arc::clone(&drops) }, 100));
        // Pretend parent was PID 99 and even left a stale init_pid lock mid-reinit before fork().
        slot.head.init_pid.store(99, Ordering::Release);
        slot.set_owner_pid_for_test(99);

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
                    .get_or_reinit::<()>(200, |prev| {
                        assert_eq!(prev.id, 1);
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
        assert!(slot.get_if_owned(200).is_some_and(|v| v.id == 2));
        assert_eq!(drops.load(AOrd::SeqCst), 0, "parent allocation must never be dropped during child reinit");

        let mut slot = Arc::try_unwrap(slot).ok().unwrap();
        let (dropped, unowned) = slot.partition_on_drop(200);
        assert!(dropped);
        assert_eq!(drops.load(AOrd::SeqCst), 1, "only child allocation is dropped by child");
        assert_eq!(unowned.len(), 1);

        // Reclaim synthetic parent entry cleanly so Miri passes with strict leak detection.
        drop(unowned);
        assert_eq!(drops.load(AOrd::SeqCst), 2);
    }

    #[test]
    fn nested_grandchild_and_pid_reuse_of_grandparent_stay_isolated() {
        let drops = Arc::new(AtomicUsize::new(0));
        let slot = Arc::new(ForkSlot::new(Tracked { id: 1, drops: Arc::clone(&drops) }, 100));

        // Child (PID 200) appends a node.
        let v_child = slot.get_or_reinit::<()>(200, |_| Ok(Tracked { id: 2, drops: Arc::clone(&drops) })).unwrap();
        assert_eq!(v_child.id, 2);

        // Grandchild reuses grandparent PID 100 (PID wraparound / container namespace reuse):
        // must NOT match dead grandparent node 1!
        assert!(slot.get_if_owned(100).is_none());
        let barrier = Arc::new(Barrier::new(4));
        let mut threads = Vec::new();
        for _ in 0..4 {
            let s = Arc::clone(&slot);
            let b = Arc::clone(&barrier);
            let d = Arc::clone(&drops);
            threads.push(std::thread::spawn(move || {
                b.wait();
                let v = s.get_or_reinit::<()>(100, |_| Ok(Tracked { id: 3, drops: d })).unwrap();
                assert_eq!(v.id, 3);
            }));
        }
        for t in threads {
            t.join().unwrap();
        }
        assert_eq!(slot.owner_pid(), 100);
        assert_eq!(slot.get_if_owned(100).unwrap().id, 3);

        let mut slot = Arc::try_unwrap(slot).ok().unwrap();
        let (dropped, unowned) = slot.partition_on_drop(100);
        assert!(dropped);
        assert_eq!(drops.load(AOrd::SeqCst), 1, "must drop ONLY the active tail, never dead grandparent");
        assert_eq!(unowned.len(), 2);
        drop(unowned);
        assert_eq!(drops.load(AOrd::SeqCst), 3);
    }

    #[test]
    fn reinit_error_releases_lock_and_allows_retry() {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut slot = ForkSlot::new(Tracked { id: 1, drops: Arc::clone(&drops) }, 100);
        slot.set_owner_pid_for_test(99);

        assert!(slot.get_or_reinit(200, |_| Err("transient")).is_err());
        assert_eq!(slot.owner_pid(), 99);

        let v = slot.get_or_reinit::<()>(200, |_| Ok(Tracked { id: 3, drops: Arc::clone(&drops) })).unwrap();
        assert_eq!(v.id, 3);
        let (dropped, unowned) = slot.partition_on_drop(200);
        assert!(dropped);
        assert_eq!(drops.load(AOrd::SeqCst), 1);
        drop(unowned);
        assert_eq!(drops.load(AOrd::SeqCst), 2);
    }

    #[test]
    fn drop_in_uninitialized_child_skips_parent_drop() {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut slot = ForkSlot::new(Tracked { id: 1, drops: Arc::clone(&drops) }, 100);
        slot.set_owner_pid_for_test(99);

        let (dropped, unowned) = slot.partition_on_drop(200);
        assert!(!dropped);
        assert_eq!(drops.load(AOrd::SeqCst), 0);
        assert_eq!(unowned.len(), 1);
        drop(unowned);
        assert_eq!(drops.load(AOrd::SeqCst), 1);
    }

    #[test]
    fn get_if_owned_returns_none_after_pid_change_without_reinit() {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut slot = ForkSlot::new(Tracked { id: 7, drops: Arc::clone(&drops) }, 100);
        assert_eq!(slot.get_if_owned(100).map(|t| t.id), Some(7));

        slot.set_owner_pid_for_test(99);
        assert!(slot.get_if_owned(200).is_none());
        assert_eq!(slot.owner_pid(), 99);
        let (dropped, unowned) = slot.partition_on_drop(200);
        assert!(!dropped);
        assert_eq!(drops.load(AOrd::SeqCst), 0);

        drop(unowned);
        assert_eq!(drops.load(AOrd::SeqCst), 1);
    }
}

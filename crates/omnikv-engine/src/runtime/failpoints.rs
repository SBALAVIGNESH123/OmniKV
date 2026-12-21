use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock};

type HookCallback = Arc<dyn Fn() + Send + Sync>;

fn global_active() -> Arc<Mutex<HashSet<String>>> {
    static ACTIVE: OnceLock<Arc<Mutex<HashSet<String>>>> = OnceLock::new();
    ACTIVE
        .get_or_init(|| Arc::new(Mutex::new(HashSet::new())))
        .clone()
}

fn global_hooks() -> Arc<Mutex<HashMap<String, HookCallback>>> {
    static HOOKS: OnceLock<Arc<Mutex<HashMap<String, HookCallback>>>> = OnceLock::new();
    HOOKS
        .get_or_init(|| Arc::new(Mutex::new(HashMap::new())))
        .clone()
}

/// Process-global failure-injection registry.
///
/// The registry is always available so tests and tooling can share the same
/// control surface. Production call sites use [`maybe_fail`], whose body is
/// compiled to a no-op unless the `failpoints` Cargo feature is enabled.
#[derive(Clone)]
pub struct FailRegistry {
    active: Arc<Mutex<HashSet<String>>>,
    hooks: Arc<Mutex<HashMap<String, HookCallback>>>,
}

impl Default for FailRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl FailRegistry {
    pub fn new() -> Self {
        Self {
            active: global_active(),
            hooks: global_hooks(),
        }
    }

    /// Arm a named failure point.
    pub fn arm(&self, name: &str) {
        self.active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(name.to_string());
    }

    /// Disarm a named failure point.
    pub fn disarm(&self, name: &str) {
        self.active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(name);
    }

    /// Returns true if the named failure point is currently armed.
    pub fn is_armed(&self, name: &str) -> bool {
        self.active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(name)
    }

    /// Register a callback invoked when execution reaches `name` (only active
    /// when built with the `failpoints` feature). Useful for deterministic
    /// synchronization in external process-kill tests.
    pub fn set_hook<F>(&self, name: &str, hook: F)
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.hooks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(name.to_string(), Arc::new(hook));
    }

    /// Remove a previously registered callback for `name`.
    pub fn clear_hook(&self, name: &str) {
        self.hooks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(name);
    }

    /// Disarm all failure points and clear all registered hooks.
    pub fn reset(&self) {
        self.active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        self.hooks.lock().unwrap_or_else(|e| e.into_inner()).clear();
    }

    #[cfg(feature = "failpoints")]
    fn get_hook(&self, name: &str) -> Option<HookCallback> {
        self.hooks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(name)
            .cloned()
    }
}

#[cfg(all(test, feature = "failpoints"))]
thread_local! {
    static FAIL_SEQUENCE: std::cell::Cell<&'static [&'static str]> = const { std::cell::Cell::new(&[]) };
}

/// Fail matching calls in order on this thread, restoring the outer scope on exit.
#[cfg(all(test, feature = "failpoints"))]
pub(crate) fn with_failures<T>(points: &'static [&'static str], run: impl FnOnce() -> T) -> T {
    struct Restore(&'static [&'static str]);
    impl Drop for Restore {
        fn drop(&mut self) {
            FAIL_SEQUENCE.set(self.0);
        }
    }

    let _restore = Restore(FAIL_SEQUENCE.replace(points));
    run()
}

/// Trigger a named failure point when the `failpoints` feature is enabled.
///
/// In a normal build this is an inlined no-op. With the feature enabled, an
/// armed point returns an I/O error so callers can exercise the same error
/// path as a real filesystem failure without panicking the process.
#[inline]
pub fn maybe_fail(name: &str) -> std::io::Result<()> {
    #[cfg(feature = "failpoints")]
    {
        #[cfg(test)]
        if let Some((&next, rest)) = FAIL_SEQUENCE.get().split_first()
            && next == name
        {
            FAIL_SEQUENCE.set(rest);
            return Err(std::io::Error::other(format!(
                "failure point armed: {name}"
            )));
        }
        let registry = FailRegistry::new();
        if let Some(hook) = registry.get_hook(name) {
            hook();
        }
        if registry.is_armed(name) {
            return Err(std::io::Error::other(format!(
                "failure point armed: {name}"
            )));
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    static TEST_LOCK: Mutex<()> = Mutex::new(());

    #[cfg(feature = "failpoints")]
    #[test]
    fn scoped_failures_are_ordered_and_restore_unconsumed_faults() {
        with_failures(&["outer"], || {
            with_failures(&["first", "second", "unused"], || {
                maybe_fail("second").unwrap();
                maybe_fail("first").unwrap_err();
                maybe_fail("first").unwrap();
                maybe_fail("second").unwrap_err();
            });
            maybe_fail("unused").unwrap();
            maybe_fail("outer").unwrap_err();
        });
        maybe_fail("outer").unwrap();
    }

    #[test]
    fn arm_and_disarm() {
        let _g = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let reg = FailRegistry::new();
        reg.reset();
        assert!(!reg.is_armed("wal_sync"));
        reg.arm("wal_sync");
        assert!(reg.is_armed("wal_sync"));
        reg.disarm("wal_sync");
        assert!(!reg.is_armed("wal_sync"));
    }

    #[test]
    fn reset_clears_all() {
        let _g = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let reg = FailRegistry::new();
        reg.reset();
        reg.arm("a");
        reg.arm("b");
        reg.reset();
        assert!(!reg.is_armed("a"));
        assert!(!reg.is_armed("b"));
    }

    #[test]
    fn clone_shares_state() {
        let _g = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let reg = FailRegistry::new();
        reg.reset();
        let reg2 = reg.clone();
        reg.arm("x");
        assert!(reg2.is_armed("x"));
        reg.reset();
    }

    #[test]
    fn disarmed_failure_point_is_a_noop() {
        let _g = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let reg = FailRegistry::new();
        reg.reset();
        assert!(maybe_fail("not-armed").is_ok());
    }
}

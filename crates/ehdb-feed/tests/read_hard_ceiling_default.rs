//! noetl/ai-meta#297: the hard read ceiling is armed by default.
//!
//! Kept in its own test binary on purpose. It mutates the process-wide
//! `EHDB_READ_HARD_CEILING_MS`, and tests in one binary run on parallel threads,
//! so sharing a binary with `read_hard_ceiling.rs`'s timing test let this one's
//! restore step overwrite the value that test depends on (CI run 46286026409).

/// Restores `EHDB_READ_HARD_CEILING_MS` when dropped, including on panic.
struct RestoreCeilingEnv {
    prev: Option<String>,
}

impl RestoreCeilingEnv {
    fn capture() -> Self {
        Self {
            prev: std::env::var("EHDB_READ_HARD_CEILING_MS").ok(),
        }
    }
}

impl Drop for RestoreCeilingEnv {
    fn drop(&mut self) {
        // SAFETY: pairing the set/remove this test performed after capture.
        match self.prev.take() {
            Some(v) => unsafe { std::env::set_var("EHDB_READ_HARD_CEILING_MS", v) },
            None => unsafe { std::env::remove_var("EHDB_READ_HARD_CEILING_MS") },
        }
    }
}

/// The ceiling must be armed by default. If this reads None the fix is inert.
#[test]
fn the_ceiling_is_armed_by_default() {
    let _guard = RestoreCeilingEnv::capture();
    // SAFETY: restored by Drop, including on panic.
    unsafe { std::env::remove_var("EHDB_READ_HARD_CEILING_MS") };
    assert!(
        ehdb_feed::hard_read_ceiling().is_some(),
        "the hard read ceiling must be on by default; an unbounded park is the bug"
    );
    unsafe { std::env::set_var("EHDB_READ_HARD_CEILING_MS", "not-a-number") };
    assert_eq!(
        ehdb_feed::hard_read_ceiling(),
        Some(ehdb_feed::DEFAULT_READ_HARD_CEILING),
        "a typo must land on the armed default, never on unbounded"
    );
    unsafe { std::env::set_var("EHDB_READ_HARD_CEILING_MS", "0") };
    assert_eq!(
        ehdb_feed::hard_read_ceiling(),
        None,
        "0 is the deliberate operator opt-out"
    );
}

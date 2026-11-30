//! noetl/ai-meta#297 — a peer that is alive but stuck must not park a reader forever.
//!
//! The failure this reproduces: a coordinator that accepts the connection and
//! then sends **nothing** — no data, no heartbeat. Before the fix the first
//! deadline miss set `read_deadline = None`, and every read after that awaited
//! with no timeout. TCP keepalive is answered by a live-but-stuck kernel, so
//! nothing ever fired. The claim loop went silent, the pod stayed Running 1/1
//! with green probes, and dispatch stopped.

use std::time::Duration;

use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;

/// Restores `EHDB_READ_HARD_CEILING_MS` when dropped, including on panic.
struct RestoreCeilingEnv {
    prev: Option<String>,
}

impl RestoreCeilingEnv {
    fn set(value: &str) -> Self {
        let prev = std::env::var("EHDB_READ_HARD_CEILING_MS").ok();
        // SAFETY: restored by Drop, including on panic.
        unsafe { std::env::set_var("EHDB_READ_HARD_CEILING_MS", value) };
        Self { prev }
    }
}

impl Drop for RestoreCeilingEnv {
    fn drop(&mut self) {
        // SAFETY: pairing the set this test performed in `set`.
        match self.prev.take() {
            Some(v) => unsafe { std::env::set_var("EHDB_READ_HARD_CEILING_MS", v) },
            None => unsafe { std::env::remove_var("EHDB_READ_HARD_CEILING_MS") },
        }
    }
}

/// A peer that accepts, reads the request, and then goes silent forever —
/// alive at the TCP layer, stuck at the application layer.
async fn silent_peer() -> (String, tokio::task::JoinHandle<()>) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap().to_string();
    let h = tokio::spawn(async move {
        if let Ok((mut sock, _)) = l.accept().await {
            // Consume whatever it sends, then never reply. Hold the socket open
            // so this is a stuck peer, not a closed one.
            let mut buf = [0u8; 1024];
            let _ = sock.read(&mut buf).await;
            std::future::pending::<()>().await;
        }
    });
    (addr, h)
}

/// The claim loop must return an error within a bounded time instead of parking.
#[tokio::test(flavor = "multi_thread")]
async fn a_silent_coordinator_surfaces_as_an_error_instead_of_parking() {
    let _guard = RestoreCeilingEnv::set("600");
    assert_eq!(
        ehdb_feed::hard_read_ceiling(),
        Some(Duration::from_millis(600)),
        "the test must actually arm a 600 ms ceiling; otherwise the 20 s bound is meaningless"
    );

    let (addr, _h) = silent_peer().await;
    let mut c = ehdb_feed::claim::ClaimClient::connect_with_heartbeat(
        &addr,
        0,
        "commands.>".to_string(),
        Some(Duration::from_millis(200)),
    )
    .await
    .expect("connect");

    // Generous outer bound well above the 600 ms ceiling: the point is that it
    // returns AT ALL. Pre-fix this future never resolves and the test hangs
    // until the harness kills it. Assert on the error, not on elapsed time.
    let got = tokio::time::timeout(
        Duration::from_secs(20),
        c.claim_next::<ehdb_l0::EventRecord>(),
    )
    .await;

    let inner = got.expect(
        "claim_next parked past the outer bound — the hard ceiling did not fire (ai-meta#297)",
    );
    let err = inner.expect_err("a silent coordinator must not look like a successful claim");
    let msg = err.to_string();
    assert!(
        msg.contains("297") || msg.to_lowercase().contains("dead") || msg.contains("silent"),
        "the error must name the stall so an operator can find it, got: {msg}"
    );
}

// `the_ceiling_is_armed_by_default` lives in `read_hard_ceiling_default.rs`.
// It mutates EHDB_READ_HARD_CEILING_MS, and the test harness runs tests in one
// binary on parallel threads: when it overlapped the test above, its restore
// step clobbered the "600" set there, the demote read the 300 s default (or
// "0" = disarmed), and the 20 s outer bound elapsed (CI run 46286026409).
// A separate test file is a separate process, so the env is not shared.

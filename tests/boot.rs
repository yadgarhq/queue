//! Boot and the `queue-db` dial (stage QU5, criteria 8 and 9; ADR-0569,
//! ADR-0532).
//!
//! Criterion 8 runs the REAL binary: each of the three `queue-db` variables,
//! absent, refuses the boot with a line that names it. Criterion 9 has two
//! halves. The binary reaches its "listening" line with `QUEUE_DB_HOST`
//! pointing where nothing listens (the dial is lazy). And the real `Queue`,
//! over the channel `upstream::connect` dials to such a port, answers every
//! RPC `UNAVAILABLE` as each RPC's admitted caller, so the answer is the
//! store's absence and not the caller gate.

mod support;

use std::time::{Duration, Instant};

use support::rig::{claim, db_channel, deliver, dial, enqueue, serve_tls, settle, Pki};
use support::{cleartext_env, run_to_exit, Booted};
use tonic::Code;
use yadgar_queue::pb::yadgar::queue::v1::WriteTarget;

/// Criterion 8: with any one of the three unset, the boot refuses naming it.
#[test]
fn each_queue_db_variable_unset_refuses_the_boot_naming_it() {
    for key in [
        "QUEUE_DB_HOST",
        "QUEUE_DB_PORT",
        "QUEUE_DB_REQUEST_TIMEOUT_SECONDS",
    ] {
        let mut vars = cleartext_env();
        vars.retain(|(k, _)| *k != key);
        let (status, output) = run_to_exit(&vars);
        assert!(!status.success(), "{key} unset: the boot must refuse");
        let line = output
            .lines()
            .rfind(|l| l.starts_with("Error: "))
            .unwrap_or_else(|| panic!("{key} unset: no `Error: ` line in {output}"));
        assert!(
            line.contains(key),
            "{key} unset: the refusal names it: {line}"
        );
    }
}

/// Criterion 9, the boot half: nothing listens on `QUEUE_DB_HOST:QUEUE_DB_PORT`
/// (a loopback port bound and closed again), and the binary still listens.
#[test]
fn the_binary_listens_with_nothing_at_queue_db() {
    let closed = closed_port().to_string();
    let mut vars = cleartext_env();
    vars.retain(|(k, _)| *k != "QUEUE_DB_PORT");
    vars.push(("QUEUE_DB_PORT", &closed));
    let mut booted = Booted::start(&vars);
    booted.wait_until_listening();
}

/// A loopback port where nothing listens: bound, then closed.
fn closed_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// Criterion 9, the RPC half: each RPC, from its admitted caller, answers
/// `UNAVAILABLE`, and promptly: not after the 14 s ceiling.
#[tokio::test]
async fn every_rpc_answers_unavailable_with_nothing_at_queue_db() {
    let pki = Pki::new();
    let served = serve_tls(&pki, "required", db_channel(closed_port()).await).await;
    let started = Instant::now();
    let mut memory = dial(&served, &pki, Some("memory-caller")).await;
    let mut write = dial(&served, &pki, Some("write-caller")).await;
    let mut gateway = dial(&served, &pki, Some("gateway-caller")).await;
    let answers = [
        (
            "EnqueueWrite",
            memory
                .enqueue_write(enqueue(WriteTarget::MemoryCreate))
                .await
                .map(drop),
        ),
        ("ClaimWrites", write.claim_writes(claim()).await.map(drop)),
        (
            "SettleWrites",
            write.settle_writes(settle()).await.map(drop),
        ),
        (
            "DeliverNotices",
            gateway.deliver_notices(deliver()).await.map(drop),
        ),
    ];
    for (rpc, answer) in answers {
        let status = answer.expect_err("nothing listens");
        assert_eq!(status.code(), Code::Unavailable, "{rpc}: {status:?}");
    }
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "four refused dials took {:?}",
        started.elapsed()
    );
}

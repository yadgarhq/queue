//! Who may call which RPC of `queue` (stage QU5, criteria 1-4; plan
//! "Behaviour (`queue`, the logic tier)" and "Who can write a job, and who
//! can apply one").
//!
//! Each RPC reads the caller's common name off the client leaf the listener
//! verified and admits only its named callers. `EnqueueWrite` also checks the
//! target against the caller, from a closed map. Every refusal is
//! `PERMISSION_DENIED`, and `DbStub` proves it reached no `queue-db` call.

mod support;

use support::rig::{
    as_caller, claim, db_stub, deliver, dial, enqueue, enqueued, serve_cleartext, serve_tls,
    settle, Pki, Script,
};
use tonic::transport::Channel;
use tonic::{Code, Status};
use yadgar_queue::pb::yadgar::queue::v1::WriteTarget;
use yadgar_queue::pb::yadgar::queueapi::v1::queue_service_client::QueueServiceClient;

const ALL: [WriteTarget; 4] = [
    WriteTarget::MemoryCreate,
    WriteTarget::WikiCreate,
    WriteTarget::GraphIndex,
    WriteTarget::GraphForget,
];

/// Every RPC, once each, with a full request: (RPC, answer).
async fn every_rpc(
    client: &mut QueueServiceClient<Channel>,
    target: WriteTarget,
) -> Vec<(&'static str, Result<(), Status>)> {
    vec![
        (
            "EnqueueWrite",
            client.enqueue_write(enqueue(target)).await.map(drop),
        ),
        ("ClaimWrites", client.claim_writes(claim()).await.map(drop)),
        (
            "SettleWrites",
            client.settle_writes(settle()).await.map(drop),
        ),
        (
            "DeliverNotices",
            client.deliver_notices(deliver()).await.map(drop),
        ),
    ]
}

fn assert_denied(who: &str, rpc: &str, answer: &Result<(), Status>) {
    match answer {
        Err(status) => assert_eq!(
            status.code(),
            Code::PermissionDenied,
            "{who} on {rpc}: {status:?}"
        ),
        Ok(()) => panic!("{who} on {rpc}: admitted, but must be PERMISSION_DENIED"),
    }
}

/// Criterion 1 (the admitted half): each producer may enqueue its own target,
/// and the call reaches `queue-db`.
#[tokio::test]
async fn each_producer_may_enqueue_its_own_target() {
    for (name, target) in [
        ("memory-caller", WriteTarget::MemoryCreate),
        ("wiki-caller", WriteTarget::WikiCreate),
    ] {
        let script = Script {
            enqueue: Some(Ok(enqueued())),
            ..Default::default()
        };
        let (mut client, seen, _served) = as_caller(name, script).await;
        let answer = client.enqueue_write(enqueue(target)).await;
        assert!(answer.is_ok(), "{name} with {target:?}: {answer:?}");
        assert_eq!(seen.lock().unwrap().order, vec!["EnqueueWrite"], "{name}");
    }
}

/// Criterion 2: every other pair of producer and target, and every target
/// from any other leaf, is refused before `queue-db`. The graph targets wait
/// for QU14; `UNSPECIFIED` and a value the enum does not know are outside the
/// closed map too.
#[tokio::test]
async fn every_other_enqueue_pair_is_refused_before_the_store() {
    let mut cases: Vec<(&str, i32)> = vec![
        ("memory-caller", WriteTarget::WikiCreate as i32),
        ("memory-caller", WriteTarget::GraphIndex as i32),
        ("memory-caller", WriteTarget::GraphForget as i32),
        ("memory-caller", WriteTarget::Unspecified as i32),
        ("memory-caller", 99),
        ("wiki-caller", WriteTarget::MemoryCreate as i32),
        ("wiki-caller", WriteTarget::GraphIndex as i32),
        ("wiki-caller", WriteTarget::GraphForget as i32),
        ("wiki-caller", WriteTarget::Unspecified as i32),
        ("wiki-caller", 99),
    ];
    for name in [
        "gateway-caller",
        "write-caller",
        "queue-caller",
        "task-caller",
        "memory",
        "Memory-caller",
    ] {
        for target in ALL {
            cases.push((name, target as i32));
        }
    }
    for (name, target) in cases {
        let (mut client, seen, _served) = as_caller(name, Script::default()).await;
        let mut request = enqueue(WriteTarget::MemoryCreate);
        request.target = target;
        let answer = client.enqueue_write(request).await.map(drop);
        assert_denied(name, &format!("EnqueueWrite target {target}"), &answer);
        let message = answer.unwrap_err().message().to_string();
        assert!(
            message.contains(&format!("{name:?}")),
            "{name}: the refusal names the leaf it got: {message}"
        );
        assert_eq!(seen.lock().unwrap().calls(), 0, "{name} target {target}");
    }
}

/// Criterion 3: `ClaimWrites` and `SettleWrites` admit `write` alone, and
/// `DeliverNotices` the gateway alone. Every other leaf is refused before
/// `queue-db`.
#[tokio::test]
async fn claim_and_settle_admit_write_and_deliver_admits_the_gateway() {
    for name in [
        "gateway-caller",
        "memory-caller",
        "wiki-caller",
        "write-caller",
        "queue-caller",
        "Write-caller",
        "gateway",
    ] {
        let (mut client, seen, _served) = as_caller(name, Script::default()).await;
        let answers = every_rpc(&mut client, WriteTarget::MemoryCreate).await;
        let mut reached = Vec::new();
        for (rpc, answer) in &answers {
            let admitted = matches!(
                (*rpc, name),
                ("ClaimWrites" | "SettleWrites", "write-caller")
                    | ("DeliverNotices", "gateway-caller")
                    | ("EnqueueWrite", "memory-caller")
            );
            if admitted {
                assert!(answer.is_ok(), "{name} on {rpc}: {answer:?}");
                reached.push(*rpc);
            } else {
                assert_denied(name, rpc, answer);
            }
        }
        assert_eq!(seen.lock().unwrap().order, reached, "{name}");
    }
}

/// The refusal says what the RPC admits, so an operator can tell a missing
/// leaf from a wrong one.
#[tokio::test]
async fn a_refusal_names_the_leaf_the_rpc_admits() {
    let (mut client, _seen, _served) = as_caller("task-caller", Script::default()).await;
    for (rpc, answer, admitted) in [
        (
            "EnqueueWrite",
            client
                .enqueue_write(enqueue(WriteTarget::MemoryCreate))
                .await
                .map(drop),
            "memory-caller",
        ),
        (
            "ClaimWrites",
            client.claim_writes(claim()).await.map(drop),
            "write-caller",
        ),
        (
            "SettleWrites",
            client.settle_writes(settle()).await.map(drop),
            "write-caller",
        ),
        (
            "DeliverNotices",
            client.deliver_notices(deliver()).await.map(drop),
            "gateway-caller",
        ),
    ] {
        let message = answer.unwrap_err().message().to_string();
        assert!(message.contains(rpc), "{rpc}: {message}");
        assert!(message.contains(admitted), "{rpc}: {message}");
    }
}

/// Criterion 4: a cleartext connection (`clientAuth` off) carries no name, so
/// every RPC is refused before `queue-db`, the admitted targets included.
#[tokio::test]
async fn a_cleartext_connection_is_refused_on_every_rpc() {
    for target in [WriteTarget::MemoryCreate, WriteTarget::WikiCreate] {
        let (db, seen) = db_stub(Script::default()).await;
        let mut client = serve_cleartext(db).await;
        for (rpc, answer) in every_rpc(&mut client, target).await {
            assert_denied("cleartext", rpc, &answer);
            let message = answer.unwrap_err().message().to_string();
            assert!(
                message.contains("no client-certificate name"),
                "cleartext on {rpc}: {message}"
            );
        }
        assert_eq!(seen.lock().unwrap().calls(), 0);
    }
}

/// Criterion 4, the TLS shape: `clientAuth: optional` with no leaf presented
/// carries no name either.
#[tokio::test]
async fn a_tls_connection_with_no_client_leaf_is_refused_on_every_rpc() {
    let (db, seen) = db_stub(Script::default()).await;
    let pki = Pki::new();
    let served = serve_tls(&pki, "optional", db).await;
    let mut client = dial(&served, &pki, None).await;
    for (rpc, answer) in every_rpc(&mut client, WriteTarget::MemoryCreate).await {
        assert_denied("no leaf", rpc, &answer);
    }
    assert_eq!(seen.lock().unwrap().calls(), 0);
}

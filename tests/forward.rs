//! What an admitted call sends to `queue-db`, and what comes back (stage QU5,
//! criteria 1 and 5-7; ADR-1019 for the deadline).
//!
//! Every request carries every field set to a non-default value, so a field
//! the handler drops, or changes, fails the equality with what `DbStub`
//! received. Every answer likewise.

mod support;

use std::time::Duration;

use prost::Message;
use support::rig::{
    as_caller, claim, claimed, deliver, delivered, enqueue, enqueued, every_rpc_answers, settle,
    settled, Script, Seen,
};
use tonic::transport::Channel;
use tonic::{Code, Request, Status};
use yadgar_queue::pb::yadgar::queue::v1 as db;
use yadgar_queue::pb::yadgar::queue::v1::WriteTarget;
use yadgar_queue::pb::yadgar::queueapi::v1::queue_service_client::QueueServiceClient;

/// Re-read `bytes` as the other twin: the twins carry the same fields at the
/// same numbers, so equal bytes mean equal fields.
fn as_twin<T: Message + Default>(m: &impl Message) -> T {
    T::decode(m.encode_to_vec().as_slice()).expect("the twins share every field number")
}

/// Criterion 1: an admitted `EnqueueWrite` reaches `queue-db` with every
/// field unchanged, the seal included, and the answer comes back unchanged.
#[tokio::test]
async fn an_admitted_enqueue_is_forwarded_whole_and_its_answer_passed_back() {
    for (name, target) in [
        ("memory-caller", WriteTarget::MemoryCreate),
        ("wiki-caller", WriteTarget::WikiCreate),
    ] {
        let script = Script {
            enqueue: Some(Ok(enqueued())),
            ..Default::default()
        };
        let (mut client, seen, _served) = as_caller(name, script).await;
        let request = enqueue(target);
        let answer = client
            .enqueue_write(request.clone())
            .await
            .expect("admitted")
            .into_inner();
        let sent: db::EnqueueWriteRequest = as_twin(&request);
        assert_eq!(seen.lock().unwrap().enqueue, vec![sent], "{name}");
        assert_eq!(seen.lock().unwrap().enqueue[0].seal, request.seal, "{name}");
        assert_eq!(as_twin::<db::EnqueueWriteResponse>(&answer), enqueued());
    }
}

#[tokio::test]
async fn an_admitted_claim_is_forwarded_whole_and_its_jobs_passed_back() {
    let script = Script {
        claim: Some(Ok(claimed())),
        ..Default::default()
    };
    let (mut client, seen, _served) = as_caller("write-caller", script).await;
    let answer = client
        .claim_writes(claim())
        .await
        .expect("admitted")
        .into_inner();
    assert_eq!(seen.lock().unwrap().claim, vec![as_twin(&claim())]);
    assert_eq!(as_twin::<db::ClaimWritesResponse>(&answer), claimed());
}

#[tokio::test]
async fn an_admitted_settle_is_forwarded_whole_and_its_counts_passed_back() {
    let script = Script {
        settle: Some(Ok(settled())),
        ..Default::default()
    };
    let (mut client, seen, _served) = as_caller("write-caller", script).await;
    let answer = client
        .settle_writes(settle())
        .await
        .expect("admitted")
        .into_inner();
    assert_eq!(seen.lock().unwrap().settle, vec![as_twin(&settle())]);
    assert_eq!(as_twin::<db::SettleWritesResponse>(&answer), settled());
}

#[tokio::test]
async fn an_admitted_delivery_is_forwarded_whole_and_its_notices_passed_back() {
    let script = Script {
        deliver: Some(Ok(delivered())),
        ..Default::default()
    };
    let (mut client, seen, _served) = as_caller("gateway-caller", script).await;
    let answer = client
        .deliver_notices(deliver())
        .await
        .expect("admitted")
        .into_inner();
    assert_eq!(seen.lock().unwrap().deliver, vec![as_twin(&deliver())]);
    assert_eq!(as_twin::<db::DeliverNoticesResponse>(&answer), delivered());
}

/// Each RPC once, as its admitted caller, with `timeout` as the caller's
/// `grpc-timeout` (none when `None`). Returns every answer and the record.
async fn each_rpc_as_its_caller(
    script: Script,
    timeout: Option<Duration>,
) -> Vec<(&'static str, Result<(), Status>, Seen)> {
    fn with<T>(message: T, timeout: Option<Duration>) -> Request<T> {
        let mut request = Request::new(message);
        if let Some(t) = timeout {
            request.set_timeout(t);
        }
        request
    }
    async fn take(seen: std::sync::Arc<std::sync::Mutex<Seen>>) -> Seen {
        std::mem::take(&mut *seen.lock().unwrap())
    }
    let mut out = Vec::new();
    let (mut c, s, _a) = as_caller("memory-caller", script.clone()).await;
    let r = c
        .enqueue_write(with(enqueue(WriteTarget::MemoryCreate), timeout))
        .await;
    out.push(("EnqueueWrite", r.map(drop), take(s).await));
    let (mut c, s, _b) = as_caller("write-caller", script.clone()).await;
    let r = c.claim_writes(with(claim(), timeout)).await;
    out.push(("ClaimWrites", r.map(drop), take(s).await));
    let (mut c, s, _c) = as_caller("write-caller", script.clone()).await;
    let r = c.settle_writes(with(settle(), timeout)).await;
    out.push(("SettleWrites", r.map(drop), take(s).await));
    let (mut c, s, _d): (QueueServiceClient<Channel>, _, _) =
        as_caller("gateway-caller", script).await;
    let r = c.deliver_notices(with(deliver(), timeout)).await;
    out.push(("DeliverNotices", r.map(drop), take(s).await));
    out
}

/// A `grpc-timeout` header value as a duration (`PROTOCOL-HTTP2.md`).
fn header(value: &str) -> Duration {
    let (digits, unit) = value.split_at(value.len() - 1);
    let n: u64 = digits.parse().expect("digits");
    match unit {
        "H" => Duration::from_secs(n * 3600),
        "M" => Duration::from_secs(n * 60),
        "S" => Duration::from_secs(n),
        "m" => Duration::from_millis(n),
        "u" => Duration::from_micros(n),
        "n" => Duration::from_nanos(n),
        other => panic!("unit {other:?} in {value:?}"),
    }
}

/// Criterion 5: a caller `grpc-timeout` of 2 s bounds the `queue-db` call at
/// 2 s or less (ADR-1019). The stub records the header it received, so the
/// test reads the deadline `queue` sent rather than racing a hold against
/// tonic's own server timeout (#1245).
#[tokio::test]
async fn a_two_second_caller_deadline_bounds_the_store_call() {
    for (rpc, answer, seen) in
        each_rpc_as_its_caller(Script::default(), Some(Duration::from_secs(2))).await
    {
        assert!(answer.is_ok(), "{rpc}: {answer:?}");
        assert_eq!(seen.order, vec![rpc]);
        let sent = header(seen.timeouts[0].as_deref().expect("a grpc-timeout header"));
        assert!(
            sent > Duration::ZERO && sent <= Duration::from_secs(2),
            "{rpc}: queue-db was given {sent:?}"
        );
        assert!(
            sent > Duration::from_secs(1),
            "{rpc}: the bound is the caller's 2 s less a margin, not something smaller: {sent:?}"
        );
    }
}

/// Criterion 5, the other half: with no caller deadline the `queue-db` call
/// carries at most `QUEUE_DB_REQUEST_TIMEOUT_SECONDS` (14 s here).
#[tokio::test]
async fn with_no_caller_deadline_the_store_call_carries_the_ceiling() {
    for (rpc, answer, seen) in each_rpc_as_its_caller(Script::default(), None).await {
        assert!(answer.is_ok(), "{rpc}: {answer:?}");
        let sent = header(seen.timeouts[0].as_deref().expect("a grpc-timeout header"));
        assert!(
            sent > Duration::from_secs(13) && sent <= Duration::from_secs(14),
            "{rpc}: queue-db was given {sent:?}"
        );
    }
}

/// Criterion 5, the third half (ADR-1019): a caller `grpc-timeout` LONGER than
/// the 14 s ceiling does not lengthen the `queue-db` call. The bound is
/// min(ceiling, remaining - margin), so 30 s from the caller still sends at
/// most 14 s on.
#[tokio::test]
async fn a_caller_deadline_longer_than_the_ceiling_is_capped_at_the_ceiling() {
    for (rpc, answer, seen) in
        each_rpc_as_its_caller(Script::default(), Some(Duration::from_secs(30))).await
    {
        assert!(answer.is_ok(), "{rpc}: {answer:?}");
        assert_eq!(seen.order, vec![rpc]);
        let sent = header(seen.timeouts[0].as_deref().expect("a grpc-timeout header"));
        assert!(
            sent > Duration::from_secs(13) && sent <= Duration::from_secs(14),
            "{rpc}: a 30 s caller deadline must be cut to the 14 s ceiling: {sent:?}"
        );
    }
}

/// Criteria 6 and 7: `UNAVAILABLE`, `INVALID_ARGUMENT` and
/// `RESOURCE_EXHAUSTED` from `queue-db` reach the caller with the same code
/// and the same message. The words a producer relays to a person survive
/// (the agent-prompt#2 defect mapped such a refusal to `INTERNAL`).
#[tokio::test]
async fn a_store_refusal_passes_through_with_its_code_and_message() {
    for (code, message) in [
        (
            Code::Unavailable,
            "queue-db could not commit in time — retry",
        ),
        (
            Code::InvalidArgument,
            "summary must be 1-512 bytes and is 0",
        ),
        (
            Code::ResourceExhausted,
            "intake.perProjectMaxJobs (1000): project p1 holds 1000 pending jobs",
        ),
    ] {
        for (rpc, answer, seen) in
            each_rpc_as_its_caller(every_rpc_answers(code, message), None).await
        {
            let status = answer.expect_err("the store refused");
            assert_eq!(status.code(), code, "{rpc}: {status:?}");
            assert_eq!(status.message(), message, "{rpc}");
            assert_eq!(seen.order, vec![rpc]);
        }
    }
}

/// #1255: a `ClaimWrites` answer above tonic's 4 MiB default relays end to end.
/// One job at the plan's payload bound (4,194,304 bytes) is already above it.
/// The caller's own client is raised here, as `write`'s is (QU6); the two hops
/// under test are `queue`'s client of `queue-db` and `queue`'s own server.
#[tokio::test]
async fn a_claim_answer_above_four_mib_relays_end_to_end() {
    const BOUND: usize = 4_194_304;
    let mut big = support::rig::job(1);
    big.payload = vec![7; BOUND];
    let answer = db::ClaimWritesResponse {
        jobs: vec![big, support::rig::job(2)],
        ..claimed()
    };
    assert!(answer.encoded_len() > BOUND, "the premise: above 4 MiB");
    let script = Script {
        claim: Some(Ok(answer.clone())),
        ..Default::default()
    };
    let (client, _seen, _served) = as_caller("write-caller", script).await;
    let got = client
        .max_decoding_message_size(yadgar_queue::service::CLAIM_ANSWER_LIMIT)
        .claim_writes(claim())
        .await
        .expect("an answer above 4 MiB passes both hops")
        .into_inner();
    assert_eq!(as_twin::<db::ClaimWritesResponse>(&got), answer);
}

/// The limit follows the plan: batch 100 x (4 MiB + 64 KiB) + 64 KiB, the same
/// rule as `write`'s `claim_decode_limit`.
#[test]
fn the_claim_limit_is_the_plans_batch_times_the_payload_bound_plus_slack() {
    assert_eq!(
        yadgar_queue::service::CLAIM_ANSWER_LIMIT,
        100 * (4_194_304 + 65_536) + 65_536
    );
}

/// #1262: an `EnqueueWrite` at the plan's payload bound, with every other field
/// set, is above tonic's 4 MiB decode default. It reaches `queue-db` whole.
#[tokio::test]
async fn an_enqueue_at_the_payload_bound_is_forwarded_whole() {
    const BOUND: usize = 4_194_304;
    let script = Script {
        enqueue: Some(Ok(enqueued())),
        ..Default::default()
    };
    let (mut client, seen, _served) = as_caller("memory-caller", script).await;
    let mut request = enqueue(WriteTarget::MemoryCreate);
    request.payload = vec![7; BOUND];
    assert!(request.encoded_len() > BOUND, "the premise: above 4 MiB");
    let answer = client
        .enqueue_write(request.clone())
        .await
        .expect("a request at the payload bound is decoded and forwarded")
        .into_inner();
    let sent: db::EnqueueWriteRequest = as_twin(&request);
    assert_eq!(seen.lock().unwrap().enqueue, vec![sent]);
    assert_eq!(as_twin::<db::EnqueueWriteResponse>(&answer), enqueued());
}

/// A request above the limit is refused as too large, before any handler runs.
#[tokio::test]
async fn an_enqueue_above_the_limit_is_refused_as_too_large() {
    let (mut client, seen, _served) = as_caller("memory-caller", Script::default()).await;
    let mut request = enqueue(WriteTarget::MemoryCreate);
    request.payload = vec![7; yadgar_queue::service::ENQUEUE_REQUEST_LIMIT];
    let status = client
        .enqueue_write(request)
        .await
        .expect_err("above the limit");
    assert_eq!(status.code(), Code::OutOfRange, "{}", status.message());
    assert!(seen.lock().unwrap().enqueue.is_empty());
}

/// The limit follows the plan: the payload bound plus 64 KiB for the envelope.
#[test]
fn the_enqueue_limit_is_the_payload_bound_plus_the_envelope() {
    assert_eq!(
        yadgar_queue::service::ENQUEUE_REQUEST_LIMIT,
        4_194_304 + 65_536
    );
}

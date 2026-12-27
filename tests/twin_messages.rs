//! Each `queueapi/v1` message and its `queue/v1` twin carry the same fields
//! at the same numbers (stage QU5, the last criterion).
//!
//! Every field is set to a non-default value, the message is encoded,
//! decoded as its twin and encoded again, and the bytes must be equal. prost
//! drops unknown fields, so a field one twin lacks, or carries at another
//! number or type, fails this. It is what makes the handlers' field-for-field
//! copy (`service::twin`) a copy and not a translation.

mod support;

use prost::Message;
use support::rig::{
    claim, claimed, deliver, delivered, enqueue, enqueued, job, notice, outcome, scope, settle,
    settled,
};
use yadgar_queue::pb::yadgar::common::v1 as common;
use yadgar_queue::pb::yadgar::queue::v1 as db;
use yadgar_queue::pb::yadgar::queue::v1::WriteTarget;
use yadgar_queue::pb::yadgar::queueapi::v1 as api;

/// Encode `m`, decode it as `T`, encode again: the bytes must not change.
fn round_trip<T: Message + Default>(what: &str, m: &impl Message) {
    let first = m.encode_to_vec();
    assert!(
        !first.is_empty(),
        "{what}: every field is set, so not empty"
    );
    let twin = T::decode(first.as_slice()).unwrap_or_else(|e| panic!("{what}: {e}"));
    assert_eq!(twin.encode_to_vec(), first, "{what}");
}

#[test]
fn every_queueapi_message_survives_its_queue_twin() {
    round_trip::<db::EnqueueWriteRequest>("EnqueueWriteRequest", &enqueue(WriteTarget::WikiCreate));
    round_trip::<db::EnqueueWriteResponse>(
        "EnqueueWriteResponse",
        &api::EnqueueWriteResponse {
            job_id: "yadgar:write-job:0192-1".into(),
        },
    );
    round_trip::<db::ClaimWritesRequest>("ClaimWritesRequest", &claim());
    round_trip::<db::ClaimWritesResponse>(
        "ClaimWritesResponse",
        &api::ClaimWritesResponse {
            claim_id: "c1".into(),
            jobs: vec![job(1), job(2)],
            ready: 41,
            oldest_ready_age_seconds: 17,
        },
    );
    round_trip::<db::SettleWritesRequest>("SettleWritesRequest", &settle());
    round_trip::<db::SettleWritesResponse>(
        "SettleWritesResponse",
        &api::SettleWritesResponse {
            settled: 4,
            stale: 2,
            notices: 1,
        },
    );
    round_trip::<db::DeliverNoticesRequest>("DeliverNoticesRequest", &deliver());
    round_trip::<db::DeliverNoticesResponse>(
        "DeliverNoticesResponse",
        &api::DeliverNoticesResponse {
            notices: vec![notice()],
        },
    );
}

#[test]
fn every_queue_message_survives_its_queueapi_twin() {
    round_trip::<api::EnqueueWriteRequest>(
        "EnqueueWriteRequest",
        &db::EnqueueWriteRequest {
            idempotency: Some(common::Idempotency { key: "k1".into() }),
            scope: Some(scope()),
            target: WriteTarget::MemoryCreate as i32,
            payload: vec![1, 2, 3],
            request_fingerprint: vec![7; 32],
            summary: "s".into(),
            seal: vec![5; 64],
        },
    );
    round_trip::<api::EnqueueWriteResponse>("EnqueueWriteResponse", &enqueued());
    round_trip::<api::ClaimWritesRequest>(
        "ClaimWritesRequest",
        &db::ClaimWritesRequest {
            limit: 100,
            lease_seconds: 300,
            max_attempts: 50,
        },
    );
    round_trip::<api::ClaimWritesResponse>("ClaimWritesResponse", &claimed());
    round_trip::<api::SettleWritesRequest>(
        "SettleWritesRequest",
        &db::SettleWritesRequest {
            claim_id: "c1".into(),
            outcomes: vec![outcome(), outcome()],
            max_attempts: 50,
        },
    );
    round_trip::<api::SettleWritesResponse>("SettleWritesResponse", &settled());
    round_trip::<api::DeliverNoticesRequest>(
        "DeliverNoticesRequest",
        &db::DeliverNoticesRequest {
            scope: Some(scope()),
            max: 1,
        },
    );
    round_trip::<api::DeliverNoticesResponse>("DeliverNoticesResponse", &delivered());
}

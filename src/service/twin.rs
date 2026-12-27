//! Each `queueapi/v1` message carries the fields of its `queue/v1` twin at
//! the same numbers (the proto's own comment). These functions move every
//! field from one twin to the other.
//!
//! **EVERY FUNCTION DESTRUCTURES ITS INPUT WITH NO `..`.** A field added to
//! one twin is then a compile error here until it is moved, so a field can
//! never be dropped on the way through. Nothing is read or changed: the seal,
//! the payload and the scope pass as they came (QU5 criterion 1).
//! `tests/twin_messages.rs` proves the two twins agree on every field number.

use crate::pb::yadgar::queue::v1 as db;
use crate::pb::yadgar::queueapi::v1 as api;

pub fn enqueue_request(m: api::EnqueueWriteRequest) -> db::EnqueueWriteRequest {
    let api::EnqueueWriteRequest {
        idempotency,
        scope,
        target,
        payload,
        request_fingerprint,
        summary,
        seal,
    } = m;
    db::EnqueueWriteRequest {
        idempotency,
        scope,
        target,
        payload,
        request_fingerprint,
        summary,
        seal,
    }
}

pub fn enqueue_response(m: db::EnqueueWriteResponse) -> api::EnqueueWriteResponse {
    let db::EnqueueWriteResponse { job_id } = m;
    api::EnqueueWriteResponse { job_id }
}

pub fn claim_request(m: api::ClaimWritesRequest) -> db::ClaimWritesRequest {
    let api::ClaimWritesRequest {
        limit,
        lease_seconds,
        max_attempts,
    } = m;
    db::ClaimWritesRequest {
        limit,
        lease_seconds,
        max_attempts,
    }
}

pub fn claim_response(m: db::ClaimWritesResponse) -> api::ClaimWritesResponse {
    let db::ClaimWritesResponse {
        claim_id,
        jobs,
        ready,
        oldest_ready_age_seconds,
    } = m;
    api::ClaimWritesResponse {
        claim_id,
        jobs,
        ready,
        oldest_ready_age_seconds,
    }
}

pub fn settle_request(m: api::SettleWritesRequest) -> db::SettleWritesRequest {
    let api::SettleWritesRequest {
        claim_id,
        outcomes,
        max_attempts,
    } = m;
    db::SettleWritesRequest {
        claim_id,
        outcomes,
        max_attempts,
    }
}

pub fn settle_response(m: db::SettleWritesResponse) -> api::SettleWritesResponse {
    let db::SettleWritesResponse {
        settled,
        stale,
        notices,
    } = m;
    api::SettleWritesResponse {
        settled,
        stale,
        notices,
    }
}

pub fn deliver_request(m: api::DeliverNoticesRequest) -> db::DeliverNoticesRequest {
    let api::DeliverNoticesRequest { scope, max } = m;
    db::DeliverNoticesRequest { scope, max }
}

pub fn deliver_response(m: db::DeliverNoticesResponse) -> api::DeliverNoticesResponse {
    let db::DeliverNoticesResponse { notices } = m;
    api::DeliverNoticesResponse { notices }
}

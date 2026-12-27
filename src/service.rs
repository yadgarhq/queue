//! `QueueService`: the caller gate in front of `queue-db` (D4: no store here).
//!
//! STAGE QU5 OF `plans/the-queue-module.md`. Each RPC admits one named caller,
//! and `EnqueueWrite` also checks the target against the caller (the target
//! map, [`caller`]). An admitted call goes to `QueueDbService` unchanged, under
//! the caller's deadline (ADR-1019), and the answer comes back unchanged. The
//! service holds nothing.
//!
//! The files split as queue-db's and block's do: the four trait methods are
//! in `handlers`; the caller gate and the target map are in `caller`; the
//! field-for-field copy between each `queueapi/v1` message and its `queue/v1`
//! twin is in `twin`.

use std::time::Duration;

use tonic::transport::Channel;
use tonic::Status;

use crate::pb::yadgar::common::v1::Scope;
use crate::pb::yadgar::queue::v1::queue_db_service_client::QueueDbServiceClient;
use crate::pb::yadgar::queueapi::v1::queue_service_server::QueueServiceServer;

pub mod caller;
mod handlers;
pub mod twin;

/// This service's name, on every telemetry record. ONE spelling, because a
/// dashboard selects on it.
pub const SERVICE: &str = "queue";

/// The plan's payload bound: a job's `payload` is at most 4,194,304 bytes
/// (plan "Schema"; the gRPC message limit memory meets).
pub const PAYLOAD_BOUND: usize = 4_194_304;

/// Room for one job's other fields (scope, idempotency, seal, id, ...) beside
/// its payload, and for the answer's own fields.
const ENVELOPE: usize = 65_536;

/// The largest request this server decodes: one `EnqueueWrite` at the payload
/// bound plus its envelope (idempotency, scope, target, fingerprint, summary,
/// seal). Tonic's decode default is 4 MiB, which a payload at the bound
/// already passes, so a valid write at the bound was refused as `OUT_OF_RANGE`
/// before any handler ran (#1262). `ClaimWrites`, `SettleWrites` and
/// `DeliverNotices` requests are far below it, so one value serves every RPC.
pub const ENQUEUE_REQUEST_LIMIT: usize = PAYLOAD_BOUND + ENVELOPE;

/// The most jobs one `ClaimWrites` may ask for (`limit` 1..100, plan "Schema").
pub const CLAIM_BATCH_MAX: usize = 100;

/// The largest `ClaimWrites` answer, in bytes: the plan's batch maximum times
/// one payload at its bound plus its envelope, plus the answer's own fields.
/// The same rule as `write`'s `claim_decode_limit` (QU6), taken at the batch
/// maximum. Tonic's own decode default is 4 MiB, which one job at the payload
/// bound already passes. A bounded value, never `usize::MAX` (#1255).
pub const CLAIM_ANSWER_LIMIT: usize = CLAIM_BATCH_MAX * (PAYLOAD_BOUND + ENVELOPE) + ENVELOPE;

#[derive(Clone)]
pub struct Queue {
    db: QueueDbServiceClient<Channel>,
    /// The `-db` request timeout the channel was dialled with (ADR-1019): the
    /// CEILING on every `-db` call. The effective bound is the smaller of this
    /// and what the caller's own deadline has left.
    ceiling: Duration,
}

impl Queue {
    pub fn new(channel: Channel, ceiling: Duration) -> Self {
        Self {
            // THE queue-db HOP: tonic decodes at 4 MiB unless told otherwise.
            db: QueueDbServiceClient::new(channel).max_decoding_message_size(CLAIM_ANSWER_LIMIT),
            ceiling,
        }
    }

    /// The gRPC service for this handler: the ONE place the message limits
    /// are set, so `main` and the tests serve the same thing.
    pub fn into_server(self) -> QueueServiceServer<Self> {
        // THE ANSWER TO `write`: tonic's encode default is unbounded, set
        // here so the bound is stated and a tonic change cannot move it.
        // THE REQUEST FROM A PRODUCER: tonic decodes at 4 MiB unless told
        // otherwise, which an `EnqueueWrite` at the payload bound passes (#1262).
        QueueServiceServer::new(self)
            .max_decoding_message_size(ENQUEUE_REQUEST_LIMIT)
            .max_encoding_message_size(CLAIM_ANSWER_LIMIT)
    }
}

/// Copy the scope fields a record needs, before the request is consumed. An
/// absent scope yields empty strings: telemetry must never be the thing that
/// fails a request (D67).
fn tel_scope(scope: Option<&Scope>) -> yadgar_telemetry::observe::Scope {
    yadgar_telemetry::observe::Scope {
        request_id: scope.map(|s| s.request_id.clone()).unwrap_or_default(),
        instance_id: scope.map(|s| s.instance_id.clone()).unwrap_or_default(),
        user_id: scope.map(|s| s.user_id.clone()).unwrap_or_default(),
        project_id: scope.map(|s| s.project_id.clone()).unwrap_or_default(),
    }
}

/// A `queue-db` refusal, passed to the caller with its code AND its message
/// unchanged.
///
/// **NOT block's or task's `passthrough`, which rewrite the store's words.**
/// QU5 says `INVALID_ARGUMENT` and `RESOURCE_EXHAUSTED` pass through with the
/// same code and message, and `UNAVAILABLE` with the same code. A
/// `RESOURCE_EXHAUSTED` carries a reason token the producer and the gateway
/// read (the intake caps), so a rewrite would lose it. The proto says "the
/// logic tier adds caller checks only", so every other code passes the same
/// way: queue-db already words its refusals for a caller and never sends an
/// engine error verbatim. The message is also logged, under `db_message`.
fn passthrough(status: Status, rpc: &'static str) -> Status {
    tracing::warn!(
        rpc,
        code = ?status.code(),
        db_message = status.message(),
        "queue-db returned an error"
    );
    Status::new(status.code(), status.message().to_string())
}

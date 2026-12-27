//! The four `QueueService` handlers. Each runs under one telemetry `Call`
//! (D67), so every call, success or failure, emits exactly one record.
//!
//! The same four steps in each: read the caller's name and deadline before
//! the request is consumed; run the gate ([`admit`]) before anything else;
//! send the twin request to `queue-db` under the deadline (ADR-1019); return
//! the twin answer, or the store's refusal unchanged ([`passthrough`]).

use tonic::{Request, Response, Status};
use yadgar_dial::Deadline;
use yadgar_lifecycle::serve_tls::caller_common_name;
use yadgar_telemetry::estimator::Class;
use yadgar_telemetry::grpc::status_name;
use yadgar_telemetry::observe::{Call, Outcome};
use yadgar_telemetry::pb::yadgar::telemetry::v1::Kind;

use super::caller::{admit, Rpc};
use super::{passthrough, tel_scope, twin, Queue, SERVICE};
use crate::pb::yadgar::queueapi::v1 as api;
use crate::pb::yadgar::queueapi::v1::queue_service_server::QueueService;

/// The outcome of a call that answers one small message.
fn one<T: prost::Message + std::fmt::Debug>(r: &T, rows: u32) -> Outcome {
    Outcome {
        status: "OK",
        payload: format!("{r:?}"),
        encoded_bytes: Some(r.encoded_len() as u64),
        class: Class::Envelope,
        rows,
        ..Default::default()
    }
}

/// The outcome of a claim: a SUMMARY, never the jobs' Debug text.
///
/// A job's payload is up to 4,194,304 bytes, and Debug renders each byte as
/// about five characters. Telemetry uses the string for a word count only,
/// and `encoded_bytes` carries the real size (#1241, found in queue-db's
/// QU3 review). So the record names the claim and its counts, not the bytes.
fn claimed(r: &api::ClaimWritesResponse) -> Outcome {
    Outcome {
        status: "OK",
        payload: format!(
            "claim_id={} jobs={} ready={} oldest_ready_age_seconds={}",
            r.claim_id,
            r.jobs.len(),
            r.ready,
            r.oldest_ready_age_seconds
        ),
        encoded_bytes: Some(prost::Message::encoded_len(r) as u64),
        class: Class::Envelope,
        rows: r.jobs.len() as u32,
        ..Default::default()
    }
}

#[tonic::async_trait]
impl QueueService for Queue {
    async fn enqueue_write(
        &self,
        request: Request<api::EnqueueWriteRequest>,
    ) -> Result<Response<api::EnqueueWriteResponse>, Status> {
        let caller = caller_common_name(&request);
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(
            SERVICE,
            "EnqueueWrite",
            Kind::Write,
            tel_scope(req.scope.as_ref()),
        );
        call.run(
            async move {
                admit(Rpc::EnqueueWrite { target: req.target }, caller.as_deref())?;
                let request = Request::new(twin::enqueue_request(req));
                let answer = deadline
                    .call(self.ceiling, request, |r| {
                        let mut db = self.db.clone();
                        async move { db.enqueue_write(r).await }
                    })
                    .await
                    .map_err(|e| passthrough(e, "EnqueueWrite"))?;
                Ok(twin::enqueue_response(answer.into_inner()))
            },
            |r| one(r, 1),
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn claim_writes(
        &self,
        request: Request<api::ClaimWritesRequest>,
    ) -> Result<Response<api::ClaimWritesResponse>, Status> {
        let caller = caller_common_name(&request);
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(SERVICE, "ClaimWrites", Kind::Write, tel_scope(None));
        call.run(
            async move {
                admit(Rpc::ClaimWrites, caller.as_deref())?;
                let request = Request::new(twin::claim_request(req));
                let answer = deadline
                    .call(self.ceiling, request, |r| {
                        let mut db = self.db.clone();
                        async move { db.claim_writes(r).await }
                    })
                    .await
                    .map_err(|e| passthrough(e, "ClaimWrites"))?;
                Ok(twin::claim_response(answer.into_inner()))
            },
            claimed,
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn settle_writes(
        &self,
        request: Request<api::SettleWritesRequest>,
    ) -> Result<Response<api::SettleWritesResponse>, Status> {
        let caller = caller_common_name(&request);
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(SERVICE, "SettleWrites", Kind::Write, tel_scope(None));
        call.run(
            async move {
                admit(Rpc::SettleWrites, caller.as_deref())?;
                let request = Request::new(twin::settle_request(req));
                let answer = deadline
                    .call(self.ceiling, request, |r| {
                        let mut db = self.db.clone();
                        async move { db.settle_writes(r).await }
                    })
                    .await
                    .map_err(|e| passthrough(e, "SettleWrites"))?;
                Ok(twin::settle_response(answer.into_inner()))
            },
            |r| one(r, r.settled),
            status_name,
        )
        .await
        .map(Response::new)
    }

    /// Delivery is the acknowledgement (ADR-1701 QQ4): `queue-db` deletes
    /// what it returns, so this is a write.
    async fn deliver_notices(
        &self,
        request: Request<api::DeliverNoticesRequest>,
    ) -> Result<Response<api::DeliverNoticesResponse>, Status> {
        let caller = caller_common_name(&request);
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(
            SERVICE,
            "DeliverNotices",
            Kind::Write,
            tel_scope(req.scope.as_ref()),
        );
        call.run(
            async move {
                admit(Rpc::DeliverNotices, caller.as_deref())?;
                let request = Request::new(twin::deliver_request(req));
                let answer = deadline
                    .call(self.ceiling, request, |r| {
                        let mut db = self.db.clone();
                        async move { db.deliver_notices(r).await }
                    })
                    .await
                    .map_err(|e| passthrough(e, "DeliverNotices"))?;
                Ok(twin::deliver_response(answer.into_inner()))
            },
            |r| one(r, r.notices.len() as u32),
            status_name,
        )
        .await
        .map(Response::new)
    }
}

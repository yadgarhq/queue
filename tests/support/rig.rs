//! The rig for QU5's handler tests: the REAL `QueueService` served through
//! `serve::builder` (the one function `main` builds its server with), in
//! front of a `DbStub`, an in-process `QueueDbService` on loopback that
//! records every call.
//!
//! `queue-db`'s own suite tests the store. What `queue` is held to is who it
//! admits, what it SENDS, and what it does with the ANSWER. So the stub
//! records every request and the `grpc-timeout` header it arrived with, and
//! answers as scripted: the scripted outcome of each RPC, or its default
//! response when the script holds none.
//!
//! The leaves are shaped as `platform` issues them (a common name
//! `<module>-caller`, a dNSName SAN equal to it, `clientAuth`), from ONE
//! authority. Every leaf verifies; only the name differs. That is the point:
//! mTLS says "one of ours", and the gate reads WHICH one (ADR-0936).
//! `wiki-caller` and `write-caller` are not issued by `platform` yet (#855);
//! the gate is built and tested against the plan's names.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rcgen::{
    BasicConstraints, CertificateParams, CertifiedIssuer, DnType, ExtendedKeyUsagePurpose, IsCa,
    KeyPair, KeyUsagePurpose,
};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity, Server};
use tonic::{Code, Request, Response, Status};
use yadgar_queue::pb::yadgar::common::v1 as common;
use yadgar_queue::pb::yadgar::queue::v1 as db;
use yadgar_queue::pb::yadgar::queue::v1::queue_db_service_server::{
    QueueDbService, QueueDbServiceServer,
};
use yadgar_queue::pb::yadgar::queueapi::v1 as api;
use yadgar_queue::pb::yadgar::queueapi::v1::queue_service_client::QueueServiceClient;
use yadgar_queue::serve;
use yadgar_queue::service::Queue;

/// The chart's `queueDb.requestTimeoutSeconds` (14): the ceiling on every
/// `queue-db` call when the caller states no deadline.
pub const CEILING: Duration = Duration::from_secs(14);

const SERVED_NAME: &str = "localhost";

/// A scripted outcome: an answer, or a status with its code and message.
pub type Canned<T> = Result<T, (Code, String)>;

/// Every request the stub received, per RPC, in arrival order.
#[derive(Default)]
pub struct Seen {
    pub enqueue: Vec<db::EnqueueWriteRequest>,
    pub claim: Vec<db::ClaimWritesRequest>,
    pub settle: Vec<db::SettleWritesRequest>,
    pub deliver: Vec<db::DeliverNoticesRequest>,
    /// The `grpc-timeout` header of every call, in arrival order: the hook
    /// that records the deadline `queue` sent (#1245 prefers it to a hold).
    pub timeouts: Vec<Option<String>>,
    /// The RPC name of every call, in arrival order.
    pub order: Vec<&'static str>,
}

impl Seen {
    /// How many calls reached the stub, over every RPC.
    pub fn calls(&self) -> usize {
        self.order.len()
    }
}

#[derive(Default, Clone)]
pub struct Script {
    pub enqueue: Option<Canned<db::EnqueueWriteResponse>>,
    pub claim: Option<Canned<db::ClaimWritesResponse>>,
    pub settle: Option<Canned<db::SettleWritesResponse>>,
    pub deliver: Option<Canned<db::DeliverNoticesResponse>>,
}

/// The same answer on all four RPCs.
pub fn every_rpc_answers(code: Code, message: &str) -> Script {
    let e = (code, message.to_string());
    Script {
        enqueue: Some(Err(e.clone())),
        claim: Some(Err(e.clone())),
        settle: Some(Err(e.clone())),
        deliver: Some(Err(e)),
    }
}

pub struct DbStub {
    script: Script,
    seen: Arc<Mutex<Seen>>,
}

impl DbStub {
    fn arrive<T>(&self, rpc: &'static str, request: &Request<T>) {
        let timeout = request
            .metadata()
            .get("grpc-timeout")
            .map(|v| v.to_str().unwrap_or("<not ascii>").to_string());
        let mut seen = self.seen.lock().unwrap();
        seen.order.push(rpc);
        seen.timeouts.push(timeout);
    }
}

fn answer<T: Clone + Default>(canned: &Option<Canned<T>>) -> Result<Response<T>, Status> {
    match canned {
        Some(Ok(value)) => Ok(Response::new(value.clone())),
        Some(Err((code, message))) => Err(Status::new(*code, message.clone())),
        None => Ok(Response::new(T::default())),
    }
}

#[tonic::async_trait]
impl QueueDbService for DbStub {
    async fn claim_notices(
        &self,
        request: Request<db::ClaimNoticesRequest>,
    ) -> Result<Response<db::ClaimNoticesResponse>, Status> {
        self.arrive("ClaimNotices", &request);
        Err(Status::unimplemented("queue never calls ClaimNotices"))
    }

    async fn ack_notices(
        &self,
        request: Request<db::AckNoticesRequest>,
    ) -> Result<Response<db::AckNoticesResponse>, Status> {
        self.arrive("AckNotices", &request);
        Err(Status::unimplemented("queue never calls AckNotices"))
    }

    async fn publish_notice(
        &self,
        request: Request<db::PublishNoticeRequest>,
    ) -> Result<Response<db::PublishNoticeResponse>, Status> {
        self.arrive("PublishNotice", &request);
        Err(Status::unimplemented("queue never calls PublishNotice"))
    }

    async fn enqueue_write(
        &self,
        request: Request<db::EnqueueWriteRequest>,
    ) -> Result<Response<db::EnqueueWriteResponse>, Status> {
        self.arrive("EnqueueWrite", &request);
        self.seen.lock().unwrap().enqueue.push(request.into_inner());
        answer(&self.script.enqueue)
    }

    async fn claim_writes(
        &self,
        request: Request<db::ClaimWritesRequest>,
    ) -> Result<Response<db::ClaimWritesResponse>, Status> {
        self.arrive("ClaimWrites", &request);
        self.seen.lock().unwrap().claim.push(request.into_inner());
        answer(&self.script.claim)
    }

    async fn settle_writes(
        &self,
        request: Request<db::SettleWritesRequest>,
    ) -> Result<Response<db::SettleWritesResponse>, Status> {
        self.arrive("SettleWrites", &request);
        self.seen.lock().unwrap().settle.push(request.into_inner());
        answer(&self.script.settle)
    }

    async fn deliver_notices(
        &self,
        request: Request<db::DeliverNoticesRequest>,
    ) -> Result<Response<db::DeliverNoticesResponse>, Status> {
        self.arrive("DeliverNotices", &request);
        self.seen.lock().unwrap().deliver.push(request.into_inner());
        answer(&self.script.deliver)
    }
}

/// Bind a loopback port FIRST, then serve the bound listener: picking a port
/// and reopening it leaves a window in which something else takes it.
async fn bind() -> (u16, TcpListenerStream) {
    let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .unwrap();
    let port = listener.local_addr().unwrap().port();
    (port, TcpListenerStream::new(listener))
}

/// Serve a `DbStub` on loopback. Returns the channel `queue` dials it with
/// (through `upstream::connect`, as `main` dials `queue-db`) and its record.
pub async fn db_stub(script: Script) -> (Channel, Arc<Mutex<Seen>>) {
    let seen = Arc::new(Mutex::new(Seen::default()));
    let stub = DbStub {
        script,
        seen: seen.clone(),
    };
    let (port, incoming) = bind().await;
    tokio::spawn(async move {
        let _ = Server::builder()
            // The stand-in for `queue-db`, which decodes an `EnqueueWrite` at
            // the payload bound (its own `REQUEST_DECODE_LIMIT`, #1262).
            .add_service(
                QueueDbServiceServer::new(stub)
                    .max_decoding_message_size(yadgar_queue::service::ENQUEUE_REQUEST_LIMIT),
            )
            .serve_with_incoming(incoming)
            .await;
    });
    (db_channel(port).await, seen)
}

/// The channel `queue` would dial for a `queue-db` on loopback at `port`.
pub async fn db_channel(port: u16) -> Channel {
    yadgar_queue::upstream::connect("127.0.0.1", port, None, CEILING)
        .await
        .expect("a lazy dial to loopback cannot fail")
}

/// The chart's shipped `server.limits` (ADR-1006).
pub fn limits() -> serve::ServerLimits {
    serve::limits_from_lookup(|key| {
        match key {
            "LISTEN_MAX_CONCURRENT_STREAMS" => Some("256"),
            "LISTEN_KEEPALIVE_INTERVAL_SECS" => Some("30"),
            "LISTEN_KEEPALIVE_TIMEOUT_SECS" => Some("10"),
            "LISTEN_MAX_HEADER_LIST_BYTES" => Some("16384"),
            "LISTEN_MAX_CONNECTION_AGE_SECS" => Some("1800"),
            _ => None,
        }
        .map(str::to_string)
    })
    .expect("the chart's shipped limits are in range")
}

/// One authority, its serving leaf, and a way to mint named client leaves.
pub struct Pki {
    issuer: CertifiedIssuer<'static, KeyPair>,
    cert_pem: String,
    key_pem: String,
}

impl Pki {
    pub fn new() -> Self {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        params
            .distinguished_name
            .push(DnType::CommonName, "queue caller-gate test authority");
        let issuer = CertifiedIssuer::self_signed(params, key).unwrap();

        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(vec![SERVED_NAME.to_string()]).unwrap();
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
        let cert = params.signed_by(&key, &issuer).unwrap();
        Self {
            issuer,
            cert_pem: cert.pem(),
            key_pem: key.serialize_pem(),
        }
    }

    /// A client leaf as `platform` issues one: `commonName: <module>-caller`.
    pub fn client(&self, common_name: &str) -> Identity {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(vec![common_name.to_string()]).unwrap();
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
        params
            .distinguished_name
            .push(DnType::CommonName, common_name);
        let cert = params.signed_by(&key, &self.issuer).unwrap();
        Identity::from_pem(cert.pem(), key.serialize_pem())
    }
}

impl Default for Pki {
    fn default() -> Self {
        Self::new()
    }
}

/// A PEM file removed on drop, named per call so parallel cases never share.
pub struct TempPem(PathBuf);

impl TempPem {
    fn new(what: &str, body: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "queue-caller-gate-{}-{}-{what}.pem",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::write(&path, body).unwrap();
        Self(path)
    }
}

impl Drop for TempPem {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// A served `queue`: its port, and the files its listener reads (kept alive).
pub struct Served {
    pub port: u16,
    _files: Vec<TempPem>,
}

/// Serve the REAL `QueueService` over TLS with client-auth mode `client_auth`
/// (`required` or `optional`), in front of `db`.
pub async fn serve_tls(pki: &Pki, client_auth: &str, db: Channel) -> Served {
    let cert = TempPem::new("cert", &pki.cert_pem);
    let key = TempPem::new("key", &pki.key_pem);
    let ca = TempPem::new("ca", &pki.issuer.pem());
    let (c, k, a) = (
        cert.0.display().to_string(),
        key.0.display().to_string(),
        ca.0.display().to_string(),
    );
    let mode = client_auth.to_string();
    let tls = serve::from_lookup(|name| match name {
        "LISTEN_TLS_ENABLED" => Some("1".to_string()),
        "LISTEN_TLS_CERT_FILE" => Some(c.clone()),
        "LISTEN_TLS_KEY_FILE" => Some(k.clone()),
        "LISTEN_TLS_CLIENT_AUTH" => Some(mode.clone()),
        "LISTEN_TLS_CLIENT_CA_FILE" => Some(a.clone()),
        _ => None,
    })
    .unwrap()
    .unwrap();
    let (port, incoming) = bind().await;
    let router = serve::builder(Some(&tls), &limits())
        .unwrap()
        .add_service(Queue::new(db, CEILING).into_server());
    tokio::spawn(async move {
        let _ = router.serve_with_incoming(incoming).await;
    });
    Served {
        port,
        _files: vec![cert, key, ca],
    }
}

/// Serve the REAL `QueueService` in CLEARTEXT (`LISTEN_TLS_ENABLED=0`,
/// `LISTEN_TLS_CLIENT_AUTH=off`), in front of `db`. Returns a client.
pub async fn serve_cleartext(db: Channel) -> QueueServiceClient<Channel> {
    let tls = serve::from_lookup(|name| match name {
        "LISTEN_TLS_ENABLED" => Some("0".to_string()),
        "LISTEN_TLS_CLIENT_AUTH" => Some("off".to_string()),
        _ => None,
    })
    .unwrap();
    assert!(tls.is_none(), "an explicit 0 with `off` is cleartext");
    let (port, incoming) = bind().await;
    let router = serve::builder(None, &limits())
        .unwrap()
        .add_service(Queue::new(db, CEILING).into_server());
    tokio::spawn(async move {
        let _ = router.serve_with_incoming(incoming).await;
    });
    let channel = Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
        .unwrap()
        .connect()
        .await
        .expect("connect");
    QueueServiceClient::new(channel)
}

/// A client of the served `queue` over TLS, presenting the leaf `name` (none
/// when `None`).
pub async fn dial(served: &Served, pki: &Pki, name: Option<&str>) -> QueueServiceClient<Channel> {
    let mut tls = ClientTlsConfig::new()
        .ca_certificate(Certificate::from_pem(pki.issuer.pem()))
        .domain_name(SERVED_NAME);
    if let Some(name) = name {
        tls = tls.identity(pki.client(name));
    }
    let channel = Endpoint::from_shared(format!("https://127.0.0.1:{}", served.port))
        .unwrap()
        .connect_timeout(Duration::from_secs(10))
        .tls_config(tls)
        .unwrap()
        .connect()
        .await
        .expect("the handshake completes");
    QueueServiceClient::new(channel)
}

/// `queue` over TLS (`required`) in front of a `DbStub` scripted by `script`,
/// and a client presenting `name`. The common case of every handler test.
pub async fn as_caller(
    name: &str,
    script: Script,
) -> (QueueServiceClient<Channel>, Arc<Mutex<Seen>>, Served) {
    let (db, seen) = db_stub(script).await;
    let pki = Pki::new();
    let served = serve_tls(&pki, "required", db).await;
    let client = dial(&served, &pki, Some(name)).await;
    (client, seen, served)
}

/// A scope with every field the twins carry set.
pub fn scope() -> common::Scope {
    common::Scope {
        user_id: "u1".into(),
        project_id: "p1".into(),
        team_ids: vec!["t1".into(), "t2".into()],
        instance_id: "i1".into(),
        request_id: "r1".into(),
        project_ids: vec!["p1".into(), "p2".into()],
        ..Default::default()
    }
}

fn timestamp(seconds: i64) -> prost_types::Timestamp {
    prost_types::Timestamp { seconds, nanos: 7 }
}

/// An `EnqueueWrite` with every field set to a non-default value.
pub fn enqueue(target: db::WriteTarget) -> api::EnqueueWriteRequest {
    api::EnqueueWriteRequest {
        idempotency: Some(common::Idempotency { key: "k1".into() }),
        scope: Some(scope()),
        target: target as i32,
        payload: vec![1, 2, 3, 0, 255],
        request_fingerprint: vec![9; 32],
        summary: "create memory \"hello\"".into(),
        seal: vec![0xAB; 32],
    }
}

/// A `queue-db` `EnqueueWriteResponse` with its one field set.
pub fn enqueued() -> db::EnqueueWriteResponse {
    db::EnqueueWriteResponse {
        job_id: "yadgar:write-job:0192-1".into(),
    }
}

pub fn claim() -> api::ClaimWritesRequest {
    api::ClaimWritesRequest {
        limit: 10,
        lease_seconds: 120,
        max_attempts: 20,
    }
}

/// A job with every field set to a non-default value.
pub fn job(n: u8) -> db::WriteJob {
    db::WriteJob {
        id: format!("yadgar:write-job:0192-{n}"),
        target: db::WriteTarget::WikiCreate as i32,
        scope: Some(scope()),
        idempotency: Some(common::Idempotency {
            key: format!("k{n}"),
        }),
        payload: vec![n, 0, 255],
        attempts: 3,
        enqueued_at: Some(timestamp(1_700_000_000)),
        seal: vec![n; 16],
    }
}

pub fn claimed() -> db::ClaimWritesResponse {
    db::ClaimWritesResponse {
        claim_id: "c1".into(),
        jobs: vec![job(1), job(2)],
        ready: 41,
        oldest_ready_age_seconds: 17,
    }
}

/// An outcome with every field set to a non-default value.
pub fn outcome() -> db::WriteOutcome {
    db::WriteOutcome {
        job_id: "yadgar:write-job:0192-1".into(),
        kind: db::SettleKind::Refused as i32,
        reason: "FAILED_PRECONDITION".into(),
        detail: "the record exists".into(),
        target_urn: Some("yadgar:memory:0192-9".into()),
        retry_after_seconds: 30,
    }
}

pub fn settle() -> api::SettleWritesRequest {
    api::SettleWritesRequest {
        claim_id: "c1".into(),
        outcomes: vec![outcome()],
        max_attempts: 20,
    }
}

pub fn settled() -> db::SettleWritesResponse {
    db::SettleWritesResponse {
        settled: 4,
        stale: 2,
        notices: 1,
    }
}

pub fn deliver() -> api::DeliverNoticesRequest {
    api::DeliverNoticesRequest {
        scope: Some(scope()),
        max: 20,
    }
}

/// A notice with every field set to a non-default value.
pub fn notice() -> db::Notice {
    db::Notice {
        id: "yadgar:notice:0192-1".into(),
        kind: db::NoticeKind::WriteFailed as i32,
        stage: db::NoticeStage::Project as i32,
        user_id: "u1".into(),
        project_id: "p1".into(),
        origin_instance_id: "i1".into(),
        summary: "create memory \"hello\"".into(),
        target_urn: "yadgar:memory:0192-9".into(),
        created_at: Some(timestamp(1_700_000_001)),
        collapsed_count: 3,
        reason: "FAILED_PRECONDITION".into(),
        detail: "the record exists".into(),
        idempotency_key: "k1".into(),
        target: db::WriteTarget::MemoryCreate as i32,
    }
}

pub fn delivered() -> db::DeliverNoticesResponse {
    db::DeliverNoticesResponse {
        notices: vec![notice(), notice()],
    }
}

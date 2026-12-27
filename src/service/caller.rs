//! The caller gate and the target map (plan, "Behaviour (`queue`, the logic
//! tier)" and "Who can write a job, and who can apply one").
//!
//! mTLS says "one of ours", not "which one": every module's leaf verifies
//! against the same authority. So each handler reads the common name off the
//! verified client leaf (`yadgar_lifecycle::serve_tls::caller_common_name`)
//! and admits only the named callers of that RPC. A call with no name
//! (cleartext, `clientAuth` off, or a TLS client with no leaf) is refused,
//! fail closed, as ADR-0972 does for iam. The gate runs before any `queue-db`
//! call, so a refused call reaches no store.
//!
//! QU14 adds `GRAPH_INDEX` and `GRAPH_FORGET` for `memory` to [`may_enqueue`]
//! and changes nothing else in this file.

use tonic::Status;

use crate::pb::yadgar::queue::v1::WriteTarget;

/// The client leaves `platform` issues (`commonName: <module>-caller`).
/// Lower-case and exact: a leaf spelled otherwise is not that leaf.
pub const GATEWAY: &str = "gateway-caller";
pub const MEMORY: &str = "memory-caller";
pub const WIKI: &str = "wiki-caller";
pub const WRITE: &str = "write-caller";

/// The four RPCs, as the gate sees them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rpc {
    /// The raw `target` of the request: a value the enum does not know is
    /// refused like any other pair outside the map.
    EnqueueWrite {
        target: i32,
    },
    ClaimWrites,
    SettleWrites,
    DeliverNotices,
}

impl Rpc {
    fn name(self) -> &'static str {
        match self {
            Rpc::EnqueueWrite { .. } => "EnqueueWrite",
            Rpc::ClaimWrites => "ClaimWrites",
            Rpc::SettleWrites => "SettleWrites",
            Rpc::DeliverNotices => "DeliverNotices",
        }
    }

    /// The leaves this RPC admits, for the refusal's words.
    fn admits(self) -> &'static str {
        match self {
            Rpc::EnqueueWrite { .. } => {
                "`memory-caller` with MEMORY_CREATE and `wiki-caller` with WIKI_CREATE"
            }
            Rpc::ClaimWrites | Rpc::SettleWrites => "`write-caller` only",
            Rpc::DeliverNotices => "`gateway-caller` only",
        }
    }
}

/// The target map: which producer may enqueue which target. CLOSED: a pair
/// that is not here is refused, and that includes `UNSPECIFIED`, the graph
/// targets (QU14 opens them for `memory` only, ADR-1724) and any value the
/// enum does not know.
fn may_enqueue(caller: &str, target: i32) -> bool {
    matches!(
        (caller, WriteTarget::try_from(target)),
        (MEMORY, Ok(WriteTarget::MemoryCreate)) | (WIKI, Ok(WriteTarget::WikiCreate))
    )
}

/// Admit `caller` on `rpc`, or refuse with `PERMISSION_DENIED`.
///
/// `None` is a call with no client-certificate name, and it is refused on
/// every RPC.
pub fn admit(rpc: Rpc, caller: Option<&str>) -> Result<(), Status> {
    let admitted = caller.is_some_and(|name| match rpc {
        Rpc::EnqueueWrite { target } => may_enqueue(name, target),
        Rpc::ClaimWrites | Rpc::SettleWrites => name == WRITE,
        Rpc::DeliverNotices => name == GATEWAY,
    });
    if admitted {
        return Ok(());
    }
    let carried = caller.map_or_else(
        || "no client-certificate name".to_string(),
        |name| format!("the leaf {name:?}"),
    );
    let target = match rpc {
        Rpc::EnqueueWrite { target } => format!(
            " with target {}",
            WriteTarget::try_from(target)
                .map_or_else(|_| target.to_string(), |t| t.as_str_name().to_string())
        ),
        _ => String::new(),
    };
    Err(Status::permission_denied(format!(
        "queue admits {} on {}, and this call carries {carried}{target}. Every module's \
         leaf verifies against the same authority, so verification alone admits nobody here",
        rpc.admits(),
        rpc.name(),
    )))
}

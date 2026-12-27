//! `queue` — the queue module's logic service.
//!
//! **It holds no store, and that absence is the design (D4).** There is no sqlx
//! and no `yadgar-store` in this crate's dependency tree: a logic service reaches
//! its data only over the `-db` API, which is what makes the twin a connection
//! concentrator rather than merely a boundary. N replicas of this service with
//! embedded pools would multiply connections against an engine with hard limits.

#![forbid(unsafe_code)]

pub mod rotate;
pub mod serve;
pub mod service;
pub mod upstream;

/// Generated from the vendored contract (D16, D70). The module tree mirrors the
/// protobuf package path: generated cross-package references are emitted as
/// `super::super::common::v1::Scope`, so a flattened tree fails to compile.
pub mod pb {
    pub mod yadgar {
        pub mod common {
            /// The lint is allowed for the generated file only, as task and
            /// block allow it: prost re-emits the contract's wrapped list
            /// items with one leading space, which
            /// `clippy::doc_lazy_continuation` reads as an unindented
            /// continuation.
            #[allow(clippy::doc_lazy_continuation)]
            pub mod v1 {
                tonic::include_proto!("yadgar.common.v1");
            }
        }
        pub mod queue {
            /// The same allow, for the same reason, as `common::v1` above.
            #[allow(clippy::doc_lazy_continuation)]
            pub mod v1 {
                tonic::include_proto!("yadgar.queue.v1");
            }
        }
        pub mod queueapi {
            /// The same allow, for the same reason, as `common::v1` above.
            #[allow(clippy::doc_lazy_continuation)]
            pub mod v1 {
                tonic::include_proto!("yadgar.queueapi.v1");
            }
        }
    }
}

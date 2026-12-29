//! Message types of conveyor, shared by the server and the Rust client: the bodies of the
//! producer's HTTP routes, the frames of the worker WebSocket in [`ws`], and the input
//! [`limits`]. No IO and no behaviour.

mod http;
pub mod limits;
mod state;
pub mod ws;

pub use http::{
    BatchItem, BatchReply, BatchRequest, EnqueueRequest, ErrorDetail, ErrorReply, JobPage, JobView,
};
pub use state::{JobState, UnknownState};

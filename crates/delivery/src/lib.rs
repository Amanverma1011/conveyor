//! Runs jobs by sending them to an HTTPS endpoint, for code that cannot hold a worker
//! connection open, such as a function at the edge.
//!
//! Endpoints are configured where the worker runs, one per job kind. A job never carries a
//! URL, so whoever can enqueue cannot make conveyor call a host of their choice. On top
//! of that, private addresses and redirects are refused; see [`address`].

mod address;
mod deliver;
mod endpoint;
mod signature;

pub use deliver::{Deliveries, DeliveryError};
pub use endpoint::{EndpointError, Endpoints, Reach};
pub use signature::{SIGNATURE_HEADER, TIMESTAMP_HEADER, sign};

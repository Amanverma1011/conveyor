//! Input bounds. They live in one place so the API, the clients, the docs and the tests
//! agree.

pub const MAX_QUEUE_LEN: usize = 64;
pub const MAX_KIND_LEN: usize = 128;
pub const MAX_IDEMPOTENCY_KEY_LEN: usize = 255;
pub const MAX_GROUP_KEY_LEN: usize = 128;
pub const MAX_PAYLOAD_BYTES: usize = 256 * 1024;
pub const PRIORITY_RANGE: std::ops::RangeInclusive<i16> = -100..=100;
pub const MAX_ATTEMPTS_RANGE: std::ops::RangeInclusive<i32> = 1..=100;
pub const TIMEOUT_SECS_RANGE: std::ops::RangeInclusive<i32> = 1..=86_400;
pub const DEFAULT_MAX_ATTEMPTS: i32 = 5;
pub const DEFAULT_TIMEOUT_SECS: i32 = 300;
/// Most jobs in one batch enqueue.
pub const MAX_BATCH: usize = 500;
/// Range of a kind's `rate_per_sec`.
pub const RATE_RANGE: std::ops::RangeInclusive<f64> = 0.001..=100_000.0;
/// Largest `burst` and `max_running` of a kind.
pub const MAX_LIMIT: i32 = 1_000_000;
pub const MAX_LIST_LIMIT: u32 = 500;
/// Most queues an overview shows.
pub const MAX_QUEUES_LISTED: i64 = 200;
/// Most connected workers an overview shows.
pub const MAX_WORKERS_LISTED: i64 = 500;
/// Longest random delay of a schedule's tick.
pub const JITTER_SECS_RANGE: std::ops::RangeInclusive<i16> = 0..=10;
pub const MAX_KEY_NAME_LEN: usize = 64;
/// Most queues one API key can be limited to.
pub const MAX_KEY_QUEUES: usize = 100;
/// Range of an API key's requests per second.
pub const KEY_RATE_RANGE: std::ops::RangeInclusive<i32> = 1..=100_000;
/// Longest relative start delay, the range of the API's `delay_secs`.
pub const MAX_DELAY_SECS: u64 = u32::MAX as u64;

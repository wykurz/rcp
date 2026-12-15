//! Resource throttling and rate limiting for file operations
//!
//! This crate provides throttling mechanisms to control resource usage during file operations.
//! It helps prevent system overload and allows for controlled resource consumption when working with large filesets or in resource-constrained environments.
//!
//! # Overview
//!
//! The throttle system provides descriptor admission and three types of rate limiting:
//!
//! 1. **Descriptor Admission** - Bounds concurrent fd-bearing leaf and metadata operations with
//!    held/released semaphores
//! 2. **Operations Throttle** - Limits the number of operations per second with replenished tokens
//! 3. **I/O Operations Throttle** - Limits I/O operations per second based on chunk size with
//!    replenished tokens
//! 4. **Bandwidth Limiter** - Caps aggregate byte throughput across concurrent remote data streams
//!    using a session-scoped GCRA virtual schedule ([`BandwidthLimiter`])
//!
//! # Usage Patterns
//!
//! ## Descriptor Admission
//!
//! Applies descriptor backpressure through two independent semaphores. The configured `OpenFile`
//! capacity gates fd-bearing leaf work, and the configured `PendingMeta` capacity gates spawned
//! metadata work. This is not a hard process-wide descriptor ceiling or a combined total: one
//! operation may own multiple fds, and recursive directory handles are deliberately outside these
//! pools so traversal cannot hold-and-wait deadlock.
//!
//! ```rust,no_run
//! use throttle::{open_file_permit, set_admission_limits};
//!
//! # async fn example() {
//! // configure descriptor-admission pools to 8000 operations each
//! let capacity = std::num::NonZeroUsize::new(8000);
//! set_admission_limits(capacity);
//!
//! // acquire from the OpenFile pool before opening a leaf
//! let _guard = open_file_permit().await;
//! // Open file here - permit is automatically released when guard is dropped
//! # }
//! ```
//!
//! ## Operations Throttling
//!
//! Limits general operations per second to reduce system load:
//!
//! ```rust,no_run
//! use throttle::{init_ops_tokens, run_ops_replenish_thread, get_ops_token};
//! use std::time::Duration;
//!
//! # async fn example() {
//! // Initialize with 100 operations per second
//! let ops_per_interval = 10;
//! let interval = Duration::from_millis(100); // 10 tokens / 100ms = 100/sec
//!
//! init_ops_tokens(ops_per_interval);
//!
//! // Start replenishment in background
//! tokio::spawn(run_ops_replenish_thread(ops_per_interval, interval));
//!
//! // Acquire token before each operation
//! get_ops_token().await;
//! // Perform operation here
//! # }
//! ```
//!
//! ## I/O Operations Throttling
//!
//! Limits I/O operations based on file size and chunk size, useful for bandwidth control:
//!
//! ```rust,no_run
//! use throttle::{init_iops_tokens, run_iops_replenish_thread, get_file_iops_tokens};
//! use std::time::Duration;
//!
//! # async fn example() {
//! // Initialize with desired IOPS limit
//! let iops_per_interval = 100;
//! let interval = Duration::from_millis(100);
//! let chunk_size = 64 * 1024; // 64 KB chunks
//!
//! init_iops_tokens(iops_per_interval);
//! tokio::spawn(run_iops_replenish_thread(iops_per_interval, interval));
//!
//! // For a 1 MB file with 64 KB chunks: requires 16 tokens
//! let file_size = 1024 * 1024;
//! get_file_iops_tokens(chunk_size, file_size).await;
//! // Copy file here
//! # }
//! ```
//!
//! # Token Calculation
//!
//! For I/O throttling, the number of tokens required for a file is calculated as:
//!
//! ```text
//! tokens = ⌈file_size / chunk_size⌉
//! ```
//!
//! This allows throttling to be proportional to the amount of data transferred.
//!
//! # Replenishment Strategy
//!
//! Tokens are replenished using a background task that periodically adds tokens to the semaphore.
//! The replenishment rate can be tuned by adjusting:
//!
//! - **`tokens_per_interval`**: Number of tokens added each interval
//! - **interval**: Time between replenishments
//!
//! For example, to achieve 1000 ops/sec:
//! - Option 1: 100 tokens every 100ms
//! - Option 2: 10 tokens every 10ms
//!
//! The implementation automatically scales down to prevent excessive granularity while maintaining the target rate.
//!
//! # Thread Safety
//!
//! All throttling mechanisms are thread-safe and can be used across multiple async tasks and
//! threads. Descriptor admission uses Tokio semaphores whose replaceable epochs are selected under
//! a standard read/write lock.
//!
//! # Performance Considerations
//!
//! - **Descriptor Admission**: No replenishment needed, permits released automatically
//! - **Ops/IOPS Throttle**: Background task overhead is minimal (~1 task per throttle type)
//! - **Token Acquisition**: Async operation that parks task when no tokens available
//!
//! # Examples
//!
//! ## Complete Throttled Copy Operation
//!
//! ```rust,no_run
//! use throttle::*;
//! use std::time::Duration;
//!
//! async fn setup_throttling() {
//!     // limit each descriptor-admission pool to 8000 operations
//!     let capacity = std::num::NonZeroUsize::new(8000);
//!     set_admission_limits(capacity);
//!
//!     // 500 operations per second
//!     init_ops_tokens(50);
//!     tokio::spawn(run_ops_replenish_thread(50, Duration::from_millis(100)));
//!
//!     // 1000 IOPS (with 64KB chunks ≈ 64 MB/s)
//!     init_iops_tokens(100);
//!     tokio::spawn(run_iops_replenish_thread(100, Duration::from_millis(100)));
//! }
//!
//! async fn copy_file_throttled(size: u64) {
//!     let chunk_size = 64 * 1024;
//!
//!     // Acquire all required permits
//!     get_ops_token().await;
//!     get_file_iops_tokens(chunk_size, size).await;
//!     let _file_guard = open_file_permit().await;
//!
//!     // Perform copy operation
//!     // ...
//! }
//! ```

mod bandwidth;
mod semaphore;

pub use bandwidth::BandwidthLimiter;

/// Which filesystem side a metadata syscall touches.
///
/// Mirrors the congestion crate's `Side`; this enum is intentionally
/// independent so `throttle` has no dependency on `congestion`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Side {
    /// Operations reading from or traversing the source filesystem.
    Source = 0,
    /// Operations writing to or mutating the destination filesystem.
    Destination = 1,
}

/// Which metadata syscall a permit / cap belongs to.
///
/// Mirrors `congestion::MetadataOp` variant-for-variant. Each crate
/// indexes its own flat array using its own enum, so the per-crate
/// discriminants drive routing inside that crate; the cross-crate
/// translation goes through name-based bridge functions in
/// `common::walk`. Adding a variant here without a matching one in
/// `congestion` (or vice versa) is caught at compile time by the
/// exhaustive matches in those bridges.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum MetadataOp {
    /// Metadata lookup (`stat`, `lstat`, `canonicalize`, read-only `open`).
    Stat = 0,
    /// Reading a symbolic link target (`readlink`).
    ReadLink = 1,
    /// Creating a directory (`mkdir`).
    MkDir = 2,
    /// Removing an empty directory (`rmdir`).
    RmDir = 3,
    /// Unlinking a file or symlink (`unlink`).
    Unlink = 4,
    /// Creating a hard link (`link`).
    HardLink = 5,
    /// Creating a symbolic link (`symlink`).
    Symlink = 6,
    /// Updating permissions, ownership, or timestamps (`chmod`, `chown`, `utimensat`).
    Chmod = 7,
    /// Creating a regular file (`open(O_CREAT)`).
    OpenCreate = 8,
}

/// Number of [`MetadataOp`] variants. Keep in sync when adding variants.
pub const N_META_OPS: usize = 9;
/// Number of [`Side`] variants.
pub const N_SIDES: usize = 2;
/// Total number of distinct `(Side, MetadataOp)` controllers.
pub const N_META_RESOURCES: usize = N_META_OPS * N_SIDES;

impl MetadataOp {
    /// All op variants, in discriminant order.
    pub const ALL: [Self; N_META_OPS] = [
        Self::Stat,
        Self::ReadLink,
        Self::MkDir,
        Self::RmDir,
        Self::Unlink,
        Self::HardLink,
        Self::Symlink,
        Self::Chmod,
        Self::OpenCreate,
    ];
}

impl Side {
    /// All side variants, in discriminant order.
    pub const ALL: [Self; N_SIDES] = [Self::Source, Self::Destination];
}

/// Which throttled metadata resource a permit / cap belongs to.
///
/// Each `(Side, MetadataOp)` pair gets its own independent concurrency
/// cap so the controller for one syscall on one filesystem can adjust
/// without dragging others along — for example, `(Source, Stat)` and
/// `(Destination, Unlink)` are completely independent enforcement gates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Resource {
    /// Filesystem side targeted by the operation.
    pub side: Side,
    /// Metadata syscall category throttled by this resource.
    pub op: MetadataOp,
}

impl Resource {
    /// Construct a metadata resource for the given side + op.
    #[must_use]
    pub const fn meta(side: Side, op: MetadataOp) -> Self {
        Self { side, op }
    }
    /// Map the resource to its slot in the per-resource semaphore array.
    /// Side is the major axis, op the minor — matches the corresponding
    /// fan-out layout in `congestion::RoutingSink`.
    fn index(self) -> usize {
        (self.side as usize) * N_META_OPS + (self.op as usize)
    }
}

struct AdmissionPools {
    open_file: semaphore::Semaphore,
    // spawn-time backpressure for metadata traversal tasks (rm, chmod, cmp). Hardened rm/chmod
    // entries carry a short-lived O_PATH handle, but this stays separate from OpenFile admission
    // so an inner rm triggered by copy/link overwrite leaf work cannot deadlock against itself
    // when the outer pool is saturated.
    pending_meta: semaphore::Semaphore,
}

/// An admission-pool capacity that Tokio's semaphore cannot represent.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AdmissionCapacityError {
    capacity: usize,
}

impl std::fmt::Display for AdmissionCapacityError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "file admission capacity {} exceeds the Tokio semaphore maximum {}",
            self.capacity,
            tokio::sync::Semaphore::MAX_PERMITS,
        )
    }
}

impl std::error::Error for AdmissionCapacityError {}

impl AdmissionPools {
    fn new() -> Self {
        Self {
            open_file: semaphore::Semaphore::new(),
            pending_meta: semaphore::Semaphore::new(),
        }
    }

    fn setup(&self, capacity: Option<std::num::NonZeroUsize>) {
        let capacity = capacity.map_or(0, std::num::NonZeroUsize::get);
        self.open_file.setup(capacity);
        self.pending_meta.setup(capacity);
    }

    fn try_setup(
        &self,
        capacity: Option<std::num::NonZeroUsize>,
    ) -> Result<(), AdmissionCapacityError> {
        if let Some(capacity) = capacity
            && capacity.get() > tokio::sync::Semaphore::MAX_PERMITS
        {
            return Err(AdmissionCapacityError {
                capacity: capacity.get(),
            });
        }
        self.setup(capacity);
        Ok(())
    }

    async fn open_file_permit(&self) -> OpenFileGuard {
        OpenFileGuard {
            permit: self.open_file.acquire().await.map(std::sync::Arc::new),
        }
    }

    async fn pending_meta_permit(&self) -> PendingMetaGuard {
        PendingMetaGuard {
            permit: self.pending_meta.acquire().await.map(std::sync::Arc::new),
        }
    }
}

static ADMISSION_POOLS: std::sync::LazyLock<AdmissionPools> =
    std::sync::LazyLock::new(AdmissionPools::new);
static OPS_THROTTLE: std::sync::LazyLock<semaphore::Semaphore> =
    std::sync::LazyLock::new(semaphore::Semaphore::new);
static IOPS_THROTTLE: std::sync::LazyLock<semaphore::Semaphore> =
    std::sync::LazyLock::new(semaphore::Semaphore::new);
// Per-(Side, MetadataOp) concurrency caps driven by the congestion
// controller. One semaphore per [`Resource`] so each syscall on each
// side is throttled independently. Distinct from OPS_THROTTLE (rate)
// and OPEN_FILES_LIMIT (FDs).
//
// `[const { ... }; N]` initializes each slot independently — without
// the inline-const block the array repeat syntax would require `Copy`,
// which `LazyLock` is not.
static OPS_IN_FLIGHT_LIMITS: [std::sync::LazyLock<semaphore::Semaphore>; N_META_RESOURCES] =
    [const { std::sync::LazyLock::new(semaphore::Semaphore::new) }; N_META_RESOURCES];

fn ops_in_flight_limit(resource: Resource) -> &'static semaphore::Semaphore {
    &OPS_IN_FLIGHT_LIMITS[resource.index()]
}

/// Configure the spawn-time concurrency cap for both independent admission pools.
///
/// This sizes two independent semaphores:
///
/// * [`open_file_permit`] — leaf-operation backpressure for paths that hold
///   open fds (copy/link). One operation can hold multiple descriptors.
/// * [`pending_meta_permit`] — task-spawn backpressure for recursive metadata walks
///   (rm/chmod/cmp). Hardened entry classification can carry an `O_PATH` fd; the pool remains
///   separate so copy/link overwrite leaf work can retain `OpenFile` admission while recursively
///   invoking rm, which draws only from `PendingMeta`.
///
/// Pass `None` for unlimited admission. Every call replaces and closes both semaphore epochs, so
/// this is intended for startup, process reset, and test reset rather than live refresh.
pub fn set_admission_limits(capacity: Option<std::num::NonZeroUsize>) {
    ADMISSION_POOLS.setup(capacity);
}

/// Configure both admission pools after checking Tokio's semaphore capacity limit.
///
/// The capacity is validated before either pool is changed, so an error leaves the current
/// admission configuration intact. Pass `None` for unlimited admission.
///
/// # Errors
///
/// Returns [`AdmissionCapacityError`] if `capacity` exceeds `tokio::sync::Semaphore::MAX_PERMITS`.
pub fn try_set_admission_limits(
    capacity: Option<std::num::NonZeroUsize>,
) -> Result<(), AdmissionCapacityError> {
    ADMISSION_POOLS.try_setup(capacity)
}

/// A cloneable, non-owning reference to one already-acquired fd-admission permit.
///
/// The operation guards themselves deliberately remain non-`Clone`: ordinary async ownership has
/// one obvious release point. This weak reference can be threaded through async code without
/// extending that lifetime across recursive directory descent, but it is passive: a repository
/// runner must explicitly call [`Self::blocking_lease`] immediately before non-cancellable work.
/// Blocking jobs started privately by unrelated async APIs neither inherit nor upgrade it.
#[derive(Clone, Debug)]
pub struct FdAdmission {
    permit: Option<std::sync::Weak<semaphore::Permit>>,
}

impl FdAdmission {
    /// Keep the underlying permit live for one non-cancellable blocking operation, if its guard
    /// still exists.
    #[must_use]
    pub fn blocking_lease(&self) -> BlockingFdAdmissionLease {
        BlockingFdAdmissionLease {
            _permit: self.permit.as_ref().and_then(std::sync::Weak::upgrade),
        }
    }
}

/// Strong admission ownership held by one non-cancellable blocking operation.
#[derive(Debug)]
pub struct BlockingFdAdmissionLease {
    _permit: Option<std::sync::Arc<semaphore::Permit>>,
}

/// Backpressure guard for an in-flight fd-bearing leaf operation (copy or link).
///
/// Dropping the guard returns its permit to the `OpenFile` admission pool.
#[derive(Debug)]
pub struct OpenFileGuard {
    permit: Option<std::sync::Arc<semaphore::Permit>>,
}

impl OpenFileGuard {
    /// Obtain a non-owning admission reference for blocking work launched by this operation.
    #[must_use]
    pub fn admission(&self) -> FdAdmission {
        FdAdmission {
            permit: self.permit.as_ref().map(std::sync::Arc::downgrade),
        }
    }
}

/// Acquire a permit from the `OpenFile` admission pool.
///
/// Returns immediately with an empty guard when admission limits are disabled.
pub async fn open_file_permit() -> OpenFileGuard {
    ADMISSION_POOLS.open_file_permit().await
}

/// Backpressure guard for in-flight metadata traversal operations (rm, chmod, cmp).
///
/// Held across a spawned task to bound the live task count under
/// recursive walk operations. Hardened rm/chmod workers can retain an `O_PATH`
/// classification handle while this guard is live.
/// Kept distinct from [`OpenFileGuard`] so copy/link overwrite leaf work can retain `OpenFile`
/// admission while recursively invoking rm without deadlocking against a saturated `OpenFile` pool.
#[derive(Debug)]
pub struct PendingMetaGuard {
    permit: Option<std::sync::Arc<semaphore::Permit>>,
}

impl PendingMetaGuard {
    /// Obtain a non-owning admission reference for blocking work launched by this operation.
    #[must_use]
    pub fn admission(&self) -> FdAdmission {
        FdAdmission {
            permit: self.permit.as_ref().map(std::sync::Arc::downgrade),
        }
    }
}

/// Acquire a permit from the `PendingMeta` admission pool.
///
/// Returns immediately with an empty guard when admission limits are disabled.
pub async fn pending_meta_permit() -> PendingMetaGuard {
    ADMISSION_POOLS.pending_meta_permit().await
}

/// Dynamically set the maximum number of concurrent operations in flight
/// for the given [`Resource`].
///
/// Increasing the cap is immediate; decreasing it stops replacement admission across the shrink
/// transition but can leave already-held operations temporarily above the new value. Their permits
/// pay the shrink debt as they return. This is the enforcement knob the adaptive controller drives.
///
/// Setting to 0 disables the cap and wakes already-blocked acquirers, which return without a
/// permit.
pub fn set_max_ops_in_flight(resource: Resource, max_in_flight: usize) {
    ops_in_flight_limit(resource).set_max(max_in_flight);
}

/// RAII guard holding one slot in a per-resource in-flight operations cap.
///
/// Dropping the guard returns the permit (or retires it against outstanding shrink debt).
#[derive(Debug)]
pub struct OpsInFlightGuard {
    _permit: Option<semaphore::Permit>,
}

/// Acquire a permit from the ops-in-flight cap for the given [`Resource`].
/// No-op (returns immediately) when that resource's cap is not configured.
pub async fn ops_in_flight_permit(resource: Resource) -> OpsInFlightGuard {
    OpsInFlightGuard {
        _permit: ops_in_flight_limit(resource).acquire().await,
    }
}

/// Initialize the operations-per-second token bucket with `ops_tokens` initial permits.
///
/// Passing `0` disables ops throttling.
pub fn init_ops_tokens(ops_tokens: usize) {
    OPS_THROTTLE.setup(ops_tokens);
}

/// Initialize the I/O operations-per-second token bucket with `ops_tokens` initial permits.
///
/// Passing `0` disables IOPS throttling.
pub fn init_iops_tokens(ops_tokens: usize) {
    IOPS_THROTTLE.setup(ops_tokens);
}

/// Consume one token from the operations throttle, waiting if the bucket is empty.
///
/// Returns immediately when ops throttling is disabled.
pub async fn get_ops_token() {
    OPS_THROTTLE.consume().await;
}

async fn get_iops_tokens(tokens: u32) {
    IOPS_THROTTLE.consume_many(tokens).await;
}

/// Number of IOPS tokens a `file_size`-byte file costs at `chunk_size` granularity: one token per
/// chunk, ceiling-divided (an empty file still costs one). Returns `None` when `chunk_size == 0` —
/// IOPS throttling is off for this call, so nothing is charged. The count is a `u64`; callers must
/// still bound it to `u32` before consuming (see [`get_file_iops_tokens`]).
fn file_iops_token_count(chunk_size: u64, file_size: u64) -> Option<u64> {
    (std::cmp::max(1, file_size) - 1)
        .checked_div(chunk_size)
        .map(|div| 1 + div)
}

/// Consume IOPS tokens proportional to `file_size` divided into `chunk_size`-byte chunks.
///
/// Charges at least one token for non-zero `chunk_size` (even for empty files). Returns
/// immediately when `chunk_size == 0` or IOPS throttling is disabled, and logs an error
/// without consuming tokens if the required token count overflows `u32`.
pub async fn get_file_iops_tokens(chunk_size: u64, file_size: u64) {
    let Some(tokens) = file_iops_token_count(chunk_size, file_size) else {
        // chunk_size == 0: iops throttling is off for this call
        return;
    };
    if let Ok(tokens_u32) = u32::try_from(tokens) {
        get_iops_tokens(tokens_u32).await;
    } else {
        tracing::error!(
            "chunk size: {} is too small to limit throughput for files this big, size: {}",
            chunk_size,
            file_size,
        );
    }
}

/// Continuously replenish the operations token bucket by `replenish` tokens every `interval`.
///
/// The per-interval count can be updated dynamically via [`set_ops_replenish`].
pub async fn run_ops_replenish_thread(replenish: usize, interval: std::time::Duration) -> ! {
    OPS_THROTTLE.run_replenish_thread(replenish, interval).await
}

/// Continuously replenish the IOPS token bucket by `replenish` tokens every `interval`.
///
/// The per-interval count can be updated dynamically via [`set_iops_replenish`].
pub async fn run_iops_replenish_thread(replenish: usize, interval: std::time::Duration) -> ! {
    IOPS_THROTTLE
        .run_replenish_thread(replenish, interval)
        .await
}

/// Dynamically update the ops-throttle replenish count.
///
/// Takes effect on the next iteration of the replenish loop started by
/// [`run_ops_replenish_thread`] — no loop restart, no permits forcibly
/// drained. Setting `value = 0` pauses replenishment (tokens already in
/// the bucket will be consumed but no new ones will be added).
///
/// Intended for congestion-control layers that translate a Controller's
/// decisions into dynamic rate targets. For the update to visibly gate
/// ops, two things must be true:
///
/// 1. A replenish task must be running (spawned via
///    [`run_ops_replenish_thread`]); otherwise the new value is stored
///    but no token refills happen.
/// 2. The ops-throttle must be enabled (via [`init_ops_tokens`] with a
///    non-zero value, or [`enable_ops_throttle`] after a prior
///    [`disable_ops_throttle`]); otherwise a new [`get_ops_token`] call is
///    a no-op regardless of the replenish count.
pub fn set_ops_replenish(value: usize) {
    OPS_THROTTLE.set_replenish(value);
}

/// Dynamically update the iops-throttle replenish count. See
/// [`set_ops_replenish`] for the semantics.
pub fn set_iops_replenish(value: usize) {
    IOPS_THROTTLE.set_replenish(value);
}

/// Disable the ops-throttle, making future [`get_ops_token`] calls a no-op.
///
/// Mirrors the "unlimited on this dimension" semantics of `Decision` so an
/// adaptive controller can transition a previously-set rate back to "no
/// limit" by sending `rate_per_sec: None`.
///
/// The replenish loop keeps running. A caller already parked in the current
/// semaphore epoch can still be woken by a replenished token; otherwise the
/// token remains available if the flag is flipped back on via
/// [`enable_ops_throttle`].
pub fn disable_ops_throttle() {
    OPS_THROTTLE.disable();
}

/// Re-enable the ops-throttle after [`disable_ops_throttle`].
///
/// This is the counterpart that allows a controller to toggle rate capping on and
/// off via `Decision::rate_per_sec`. Returns `true` if enablement took effect, or
/// `false` if the current configured limit is zero so there is nothing to enable.
/// Auto-meta startup can initialize this semaphore even when `--ops-throttle` was
/// omitted.
pub fn enable_ops_throttle() -> bool {
    OPS_THROTTLE.enable()
}

/// Current in-flight concurrency cap for the given [`Resource`], for
/// metrics and integration tests. Returns `0` when the cap has been set
/// to zero (disabled) or has never been configured.
#[must_use]
pub fn current_ops_in_flight_limit(resource: Resource) -> usize {
    ops_in_flight_limit(resource).current_limit()
}

#[cfg(test)]
mod tests {
    use super::*;

    mod max_files_in_flight_tests {
        use super::*;

        #[tokio::test]
        async fn typed_setup_uses_none_for_unlimited_admission() {
            let pools = AdmissionPools::new();
            pools.try_setup(None).unwrap();
            let first_open_file = pools.open_file_permit().await;
            let second_open_file = pools.open_file_permit().await;
            let first_pending_meta = pools.pending_meta_permit().await;
            let second_pending_meta = pools.pending_meta_permit().await;
            drop((
                first_open_file,
                second_open_file,
                first_pending_meta,
                second_pending_meta,
            ));
        }

        #[test]
        fn checked_setup_rejects_oversized_capacity_without_mutating_either_pool() {
            let pools = AdmissionPools::new();
            pools.setup(std::num::NonZeroUsize::new(2));

            assert!(
                pools
                    .try_setup(std::num::NonZeroUsize::new(
                        tokio::sync::Semaphore::MAX_PERMITS + 1,
                    ))
                    .is_err()
            );
            assert_eq!(pools.open_file.current_limit(), 2);
            assert_eq!(pools.pending_meta.current_limit(), 2);
        }

        #[tokio::test]
        async fn one_capacity_configures_both_independent_pools() {
            let pools = AdmissionPools::new();
            pools.setup(std::num::NonZeroUsize::new(1));
            let first_open_file = pools.open_file_permit().await;
            assert!(
                tokio::time::timeout(
                    std::time::Duration::from_millis(50),
                    pools.open_file_permit()
                )
                .await
                .is_err(),
                "the second OpenFile acquisition must wait at its capacity of one"
            );
            let first_pending_meta = pools.pending_meta_permit().await;
            assert!(
                tokio::time::timeout(
                    std::time::Duration::from_millis(50),
                    pools.pending_meta_permit(),
                )
                .await
                .is_err(),
                "the second PendingMeta acquisition must wait at the shared capacity of one"
            );
            drop((first_open_file, first_pending_meta));
        }
    }

    #[test]
    fn file_iops_token_count_is_ceiling_division() {
        // one token per chunk, rounded up; an empty file still costs one token
        assert_eq!(file_iops_token_count(10, 0), Some(1));
        assert_eq!(file_iops_token_count(10, 1), Some(1));
        assert_eq!(file_iops_token_count(10, 10), Some(1));
        assert_eq!(file_iops_token_count(10, 11), Some(2));
        assert_eq!(file_iops_token_count(10, 20), Some(2));
        assert_eq!(file_iops_token_count(10, 21), Some(3));
        assert_eq!(file_iops_token_count(10, 100), Some(10));
    }
    #[test]
    fn file_iops_token_count_zero_chunk_charges_nothing() {
        // chunk_size == 0 means iops throttling is off for this call — no tokens, no divide-by-zero
        assert_eq!(file_iops_token_count(0, 0), None);
        assert_eq!(file_iops_token_count(0, 1_000_000), None);
    }
    #[test]
    fn file_iops_token_count_overflows_u32_for_a_tiny_chunk() {
        // a 1-byte chunk over a >4 GiB file exceeds u32; get_file_iops_tokens logs and skips rather
        // than consuming a truncated/wrong token count
        let tokens = file_iops_token_count(1, u64::from(u32::MAX) + 10).unwrap();
        assert!(tokens > u64::from(u32::MAX));
        assert!(u32::try_from(tokens).is_err());
    }
}

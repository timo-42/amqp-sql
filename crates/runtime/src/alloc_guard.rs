//! Global allocator wrapper enforcing ADR 0002.
//!
//! Before [`mark_startup_complete`] every allocation is allowed. Afterwards:
//! - debug builds and tests abort the process with a backtrace,
//! - release builds count the allocation (see [`post_startup_allocations`]).
//!
//! The binary installs it with `#[global_allocator]`.

use core::alloc::{GlobalAlloc, Layout};
use core::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::alloc::System;
use std::io::Write as _;

static STARTUP_COMPLETE: AtomicBool = AtomicBool::new(false);
static REPORTING: AtomicBool = AtomicBool::new(false);
static POST_STARTUP_ALLOCATIONS: AtomicU64 = AtomicU64::new(0);

/// Whether a post-startup allocation aborts (`true`) or is only counted.
pub const ABORT_ON_VIOLATION: bool = cfg!(debug_assertions);

/// Allocator that forwards to [`System`] and checks the startup flag.
#[derive(Debug)]
pub struct GuardedAllocator;

/// Ends the startup phase. Every later allocation is a violation.
pub fn mark_startup_complete() {
    STARTUP_COMPLETE.store(true, Ordering::Release);
}

/// Whether startup has completed.
#[must_use]
pub fn startup_complete() -> bool {
    STARTUP_COMPLETE.load(Ordering::Acquire)
}

/// Number of allocations after startup (release builds keep running).
#[must_use]
pub fn post_startup_allocations() -> u64 {
    POST_STARTUP_ALLOCATIONS.load(Ordering::Relaxed)
}

#[cold]
fn violation(layout: Layout) {
    POST_STARTUP_ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
    if !ABORT_ON_VIOLATION {
        return;
    }
    // Reporting allocates (backtrace); let exactly one thread do it and let
    // its own allocations through.
    if REPORTING.swap(true, Ordering::AcqRel) {
        return;
    }
    let mut err = std::io::stderr().lock();
    let _ = writeln!(
        err,
        "ADR 0002 violation: heap allocation of {} bytes after startup",
        layout.size()
    );
    let _ = writeln!(err, "{}", std::backtrace::Backtrace::force_capture());
    std::process::abort();
}

#[inline]
fn check(layout: Layout) {
    if STARTUP_COMPLETE.load(Ordering::Relaxed) && !REPORTING.load(Ordering::Relaxed) {
        violation(layout);
    }
}

// SAFETY: every method forwards to `System` with the caller's arguments
// unchanged, so `System`'s guarantees carry over; `check` never touches the
// memory being (de)allocated.
unsafe impl GlobalAlloc for GuardedAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        check(layout);
        // SAFETY: forwarded unchanged; the caller upholds `alloc`'s contract.
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        check(layout);
        // SAFETY: forwarded unchanged; the caller upholds `alloc_zeroed`'s contract.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        check(layout);
        // SAFETY: forwarded unchanged; the caller upholds `realloc`'s contract.
        unsafe { System.realloc(ptr, layout, new_size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // Freeing is allowed: it cannot exhaust memory, and startup-only
        // structures may be dropped at shutdown.
        // SAFETY: forwarded unchanged; the caller upholds `dealloc`'s contract.
        unsafe { System.dealloc(ptr, layout) }
    }
}

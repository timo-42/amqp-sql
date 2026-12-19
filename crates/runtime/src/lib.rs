//! Thin I/O runtime (ADR 0005): the only library crate that uses `std`.
//!
//! It allocates every pool at startup, flips the allocation guard
//! ([`alloc_guard`]) and then serves connections without allocating.
//!
//! Status: skeleton. The listener only detects the protocol header and
//! closes the connection; no protocol is implemented yet.
#![allow(unsafe_code)] // only in `alloc_guard`, each block has a SAFETY comment

pub mod alloc_guard;
mod listener;

pub use listener::{ServeError, serve};

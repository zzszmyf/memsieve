//! C ABI boundary for memsieve-core.
//!
//! Rules for everything exported here:
//! - no panics cross the boundary (catch_unwind or panic = "abort" in release);
//! - every returned heap string is owned by the caller and freed with
//!   `ms_string_free`;
//! - errors are integer codes, with a thread-local last-error message.

use std::ffi::CString;
use std::os::raw::c_char;

/// Returns the engine version as a static NUL-terminated string.
#[no_mangle]
pub extern "C" fn ms_version() -> *const c_char {
    concat!(env!("CARGO_PKG_VERSION"), "\0").as_ptr() as *const c_char
}

/// Frees a string previously returned by this library. Null is a no-op.
///
/// # Safety
/// `ptr` must be a pointer returned by an `ms_*` function that allocates a
/// string, or null, and must not be freed twice.
#[no_mangle]
pub unsafe extern "C" fn ms_string_free(ptr: *mut c_char) {
    if ptr.is_null() {
        return;
    }
    // SAFETY: caller contract guarantees ptr came from CString::into_raw.
    unsafe {
        drop(CString::from_raw(ptr));
    }
}

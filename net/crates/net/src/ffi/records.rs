//! Events as bytes, for the C functions whose names end in `_bytes`.
//!
//! The JSON forms carry a payload as hex or base64: 100 % or 33 % larger,
//! and encoded, scanned as JSON and decoded again on the way. These hand
//! over one buffer of records laid end to end. Every integer is
//! little-endian and nothing is padded, so a field may be unaligned.

use std::ffi::c_int;

use super::NetError;

/// Write `records` one after another into a single buffer the caller frees
/// with `net_free_bytes(ptr, len)`. Each record is the concatenation of its
/// parts. No records is a null pointer and length 0.
///
/// # Safety
/// `out_ptr` and `out_len` must be valid for writes.
pub(super) unsafe fn write_records<const N: usize>(
    records: &[[&[u8]; N]],
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
) -> c_int {
    let parts = || records.iter().flatten();
    let total = parts().try_fold(0usize, |sum, part| sum.checked_add(part.len()));
    let Some(total) = total else {
        return NetError::IntOverflow.into();
    };
    if total == 0 {
        // SAFETY: valid for writes, per this function's contract.
        unsafe {
            *out_ptr = std::ptr::null_mut();
            *out_len = 0;
        }
        return 0;
    }
    // The layout `net_free_bytes` releases with.
    let Ok(layout) = std::alloc::Layout::array::<u8>(total) else {
        return NetError::IntOverflow.into();
    };
    // SAFETY: `layout` is not zero-sized.
    let buffer = unsafe { std::alloc::alloc(layout) };
    if buffer.is_null() {
        std::alloc::handle_alloc_error(layout);
    }
    let mut at = 0;
    for part in parts() {
        // SAFETY: the parts' lengths add up to `total`, so `at + part.len()`
        // stays within the fresh allocation, which `part` cannot overlap.
        unsafe { std::ptr::copy_nonoverlapping(part.as_ptr(), buffer.add(at), part.len()) };
        at += part.len();
    }
    // SAFETY: valid for writes, per this function's contract.
    unsafe {
        *out_ptr = buffer;
        *out_len = total;
    }
    0
}

// =============================================================================
// FILE: rust_ingest/src/unsafe_ffi.rs
// PROJECT: HERMES — Phase 3 FFI boundary
//
// The ONLY module with #[allow(unsafe_code)]. All unsafe here has documented
// safety proofs as required by CLAUDE.md §2.2.
//
// EXPORTS (for Python ctypes / C++ dlopen):
//   hermes_gt_score_compute(returns_ptr, len, z) → f64
//   hermes_feature_pipeline_version()            → *const c_char
// =============================================================================

#[allow(unsafe_code)]
pub mod ffi {
    use std::ffi::CStr;
    use std::os::raw::{c_char, c_double};
    use crate::gt_score::GtScore;

    static VERSION: &[u8] = b"hermes_ingest 0.3.0\0";

    /// Safety: `returns_ptr` must point to a valid slice of `len` f64 values.
    ///         Called from Python ctypes or C++ dlopen — caller guarantees validity.
    #[no_mangle]
    pub unsafe extern "C" fn hermes_gt_score_compute(
        returns_ptr: *const c_double,
        len:         usize,
        z:           usize,
    ) -> c_double {
        // Safety: caller guarantees ptr + len validity (documented API contract)
        if returns_ptr.is_null() || len == 0 { return f64::NAN; }
        let returns = unsafe { std::slice::from_raw_parts(returns_ptr, len) };
        match GtScore::compute(returns, z) {
            Ok(r) => r.score,
            Err(_) => f64::NAN,
        }
    }

    #[no_mangle]
    pub extern "C" fn hermes_feature_pipeline_version() -> *const c_char {
        // Safety: VERSION is a valid null-terminated static string
        VERSION.as_ptr() as *const c_char
    }
}

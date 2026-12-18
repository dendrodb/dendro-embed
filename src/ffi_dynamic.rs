//! Minimal dynamic library loader for optional native drivers whose linker
//! development symlink may be absent on the host (libmysqlclient, libduckdb).
//!
//! Drivers fail closed with a clear diagnostic when the shared library cannot
//! be located; no build-time dependency on a specific package path is baked in.

use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int, c_void};

extern "C" {
    fn dlopen(filename: *const c_char, flag: c_int) -> *mut c_void;
    fn dlsym(handle: *mut c_void, symbol: *const c_char) -> *mut c_void;
    fn dlclose(handle: *mut c_void) -> c_int;
    fn dlerror() -> *const c_char;
}

const RTLD_NOW: c_int = 2;
const RTLD_LOCAL: c_int = 0;

pub(crate) struct DynamicLibrary {
    handle: *mut c_void,
}

unsafe impl Send for DynamicLibrary {}
unsafe impl Sync for DynamicLibrary {}

impl DynamicLibrary {
    pub(crate) fn open(candidates: &[String]) -> Result<Self, String> {
        if candidates.is_empty() {
            return Err("no dynamic library candidates provided".to_string());
        }
        for candidate in candidates {
            if candidate.trim().is_empty() {
                continue;
            }
            let Ok(c_name) = CString::new(candidate.as_str()) else {
                return Err(format!("library path `{candidate}` contains NUL bytes"));
            };
            unsafe { dlerror() };
            let handle = unsafe { dlopen(c_name.as_ptr(), RTLD_NOW | RTLD_LOCAL) };
            if !handle.is_null() {
                return Ok(Self { handle });
            }
        }
        let detail = unsafe { dlerror() };
        let detail = if detail.is_null() {
            "unknown loader error".to_string()
        } else {
            unsafe { CStr::from_ptr(detail) }
                .to_string_lossy()
                .into_owned()
        };
        Err(format!(
            "unable to load dynamic library (tried {}): {detail}",
            candidates.join(", ")
        ))
    }

    /// Load a symbol into a function pointer.  Callers must use the exact C
    /// signature of the symbol.
    pub(crate) unsafe fn symbol<T: Copy>(&self, name: &str) -> Result<T, String> {
        let c_name = CString::new(name).map_err(|_| format!("symbol `{name}` contains NUL"))?;
        unsafe { dlerror() };
        let raw = unsafe { dlsym(self.handle, c_name.as_ptr()) };
        if raw.is_null() {
            let detail = unsafe { dlerror() };
            let detail = if detail.is_null() {
                "symbol not found".to_string()
            } else {
                unsafe { CStr::from_ptr(detail) }
                    .to_string_lossy()
                    .into_owned()
            };
            return Err(format!("dynamic symbol `{name}` unavailable: {detail}"));
        }
        Ok(unsafe { std::mem::transmute_copy(&raw) })
    }
}

impl Drop for DynamicLibrary {
    fn drop(&mut self) {
        if !self.handle.is_null() {
            unsafe { dlclose(self.handle) };
            self.handle = std::ptr::null_mut();
        }
    }
}

/// Build candidate list prefixing an explicit environment override when set.
pub(crate) fn library_candidates(env_var: &str, defaults: &[&str]) -> Vec<String> {
    let mut out = Vec::new();
    if let Ok(value) = std::env::var(env_var) {
        let trimmed = value.trim();
        if !trimmed.is_empty() {
            out.push(trimmed.to_string());
        }
    }
    out.extend(defaults.iter().map(|name| (*name).to_string()));
    out
}
//! Minimal Node-API surface used by the ownership bootstrap.
//!
//! The entry points are resolved from the loading executable at init time, so
//! the addon has no version-specific import library and no Node headers are
//! compiled in. The ABI floor is Node-API 8, the first version with the
//! asynchronous environment cleanup hook this addon requires.

#![allow(non_camel_case_types)]

use std::ffi::c_void;
use std::mem::transmute;
use std::sync::OnceLock;

#[cfg(windows)]
use std::ptr;
#[cfg(windows)]
use windows_sys::Win32::Foundation::HMODULE;
#[cfg(windows)]
use windows_sys::Win32::System::LibraryLoader::{GetModuleHandleW, GetProcAddress};

pub type NapiEnv = *mut c_void;
pub type NapiValue = *mut c_void;
pub type NapiStatus = i32;
pub type NapiCallbackInfo = *mut c_void;
pub type NapiDeferred = *mut c_void;
pub type NapiTsfn = *mut c_void;
pub type NapiValueType = i32;
pub type NapiHandleScope = *mut c_void;
pub type NapiAsyncCleanupHookHandle = *mut c_void;

pub const NAPI_OK: NapiStatus = 0;
pub const NAPI_CLOSING: NapiStatus = 16;

pub const NAPI_UNDEFINED: NapiValueType = 0;
pub const NAPI_NUMBER: NapiValueType = 3;
pub const NAPI_STRING: NapiValueType = 4;
pub const NAPI_OBJECT: NapiValueType = 6;
pub const NAPI_FUNCTION: NapiValueType = 7;

pub const NAPI_TSFN_NONBLOCKING: i32 = 1;
pub const NAPI_TSFN_ABORT: i32 = 2;

/// Node-API version that introduced asynchronous environment cleanup hooks.
pub const NAPI_ABI_FLOOR: u32 = 8;

pub type NapiCallback = unsafe extern "C" fn(NapiEnv, NapiCallbackInfo) -> NapiValue;
pub type NapiAsyncCleanupHook = unsafe extern "C" fn(NapiAsyncCleanupHookHandle, *mut c_void);
pub type NapiCallJs = unsafe extern "C" fn(NapiEnv, NapiValue, *mut c_void, *mut c_void);
pub type NapiFinalize = unsafe extern "C" fn(NapiEnv, *mut c_void, *mut c_void);

pub struct Napi {
    pub get_version: unsafe extern "C" fn(NapiEnv, *mut u32) -> NapiStatus,
    pub create_function: unsafe extern "C" fn(
        NapiEnv,
        *const u8,
        usize,
        NapiCallback,
        *mut c_void,
        *mut NapiValue,
    ) -> NapiStatus,
    pub set_named_property:
        unsafe extern "C" fn(NapiEnv, NapiValue, *const u8, NapiValue) -> NapiStatus,
    pub get_named_property:
        unsafe extern "C" fn(NapiEnv, NapiValue, *const u8, *mut NapiValue) -> NapiStatus,
    pub create_string_utf8:
        unsafe extern "C" fn(NapiEnv, *const u8, usize, *mut NapiValue) -> NapiStatus,
    pub get_value_string_utf8:
        unsafe extern "C" fn(NapiEnv, NapiValue, *mut u8, usize, *mut usize) -> NapiStatus,
    pub create_object: unsafe extern "C" fn(NapiEnv, *mut NapiValue) -> NapiStatus,
    pub get_array_length: unsafe extern "C" fn(NapiEnv, NapiValue, *mut u32) -> NapiStatus,
    pub get_element: unsafe extern "C" fn(NapiEnv, NapiValue, u32, *mut NapiValue) -> NapiStatus,
    pub create_uint32: unsafe extern "C" fn(NapiEnv, u32, *mut NapiValue) -> NapiStatus,
    pub create_int64: unsafe extern "C" fn(NapiEnv, i64, *mut NapiValue) -> NapiStatus,
    pub get_boolean: unsafe extern "C" fn(NapiEnv, u8, *mut NapiValue) -> NapiStatus,
    pub get_null: unsafe extern "C" fn(NapiEnv, *mut NapiValue) -> NapiStatus,
    pub get_undefined: unsafe extern "C" fn(NapiEnv, *mut NapiValue) -> NapiStatus,
    pub type_of: unsafe extern "C" fn(NapiEnv, NapiValue, *mut NapiValueType) -> NapiStatus,
    pub get_value_double: unsafe extern "C" fn(NapiEnv, NapiValue, *mut f64) -> NapiStatus,
    pub get_cb_info: unsafe extern "C" fn(
        NapiEnv,
        NapiCallbackInfo,
        *mut usize,
        *mut NapiValue,
        *mut NapiValue,
        *mut *mut c_void,
    ) -> NapiStatus,
    pub create_promise:
        unsafe extern "C" fn(NapiEnv, *mut NapiDeferred, *mut NapiValue) -> NapiStatus,
    pub resolve_deferred: unsafe extern "C" fn(NapiEnv, NapiDeferred, NapiValue) -> NapiStatus,
    pub throw_error: unsafe extern "C" fn(NapiEnv, *const u8, *const u8) -> NapiStatus,
    pub call_function: unsafe extern "C" fn(
        NapiEnv,
        NapiValue,
        NapiValue,
        usize,
        *const NapiValue,
        *mut NapiValue,
    ) -> NapiStatus,
    pub open_handle_scope: unsafe extern "C" fn(NapiEnv, *mut NapiHandleScope) -> NapiStatus,
    pub close_handle_scope: unsafe extern "C" fn(NapiEnv, NapiHandleScope) -> NapiStatus,
    pub get_property_names: unsafe extern "C" fn(NapiEnv, NapiValue, *mut NapiValue) -> NapiStatus,
    pub get_uv_event_loop: unsafe extern "C" fn(NapiEnv, *mut *mut c_void) -> NapiStatus,
    pub add_async_cleanup_hook: unsafe extern "C" fn(
        NapiEnv,
        NapiAsyncCleanupHook,
        *mut c_void,
        *mut NapiAsyncCleanupHookHandle,
    ) -> NapiStatus,
    pub remove_async_cleanup_hook: unsafe extern "C" fn(NapiAsyncCleanupHookHandle) -> NapiStatus,
    pub create_threadsafe_function: unsafe extern "C" fn(
        NapiEnv,
        NapiValue,
        NapiValue,
        NapiValue,
        usize,
        usize,
        *mut c_void,
        NapiFinalize,
        *mut c_void,
        NapiCallJs,
        *mut NapiTsfn,
    ) -> NapiStatus,
    pub call_threadsafe_function: unsafe extern "C" fn(NapiTsfn, *mut c_void, i32) -> NapiStatus,
    pub release_threadsafe_function: unsafe extern "C" fn(NapiTsfn, i32) -> NapiStatus,
    pub unref_threadsafe_function: unsafe extern "C" fn(NapiEnv, NapiTsfn) -> NapiStatus,
}

macro_rules! resolve {
    ($name:literal) => {{
        let address = symbol(concat!($name, "\0").as_bytes())
            .ok_or(concat!("missing Node-API symbol ", $name))?;
        unsafe { transmute(address) }
    }};
}

impl Napi {
    pub fn load() -> Result<&'static Napi, &'static str> {
        static TABLE: OnceLock<Result<Napi, &'static str>> = OnceLock::new();
        TABLE
            .get_or_init(|| unsafe { Self::resolve_all() })
            .as_ref()
            .map_err(|error| *error)
    }

    // Every transmute target is the declared field type, so the annotation is the
    // struct field itself rather than a repeated turbofish.
    #[allow(clippy::missing_transmute_annotations)]
    unsafe fn resolve_all() -> Result<Napi, &'static str> {
        Ok(Napi {
            get_version: resolve!("napi_get_version"),
            create_function: resolve!("napi_create_function"),
            set_named_property: resolve!("napi_set_named_property"),
            get_named_property: resolve!("napi_get_named_property"),
            create_string_utf8: resolve!("napi_create_string_utf8"),
            get_value_string_utf8: resolve!("napi_get_value_string_utf8"),
            create_object: resolve!("napi_create_object"),
            get_array_length: resolve!("napi_get_array_length"),
            get_element: resolve!("napi_get_element"),
            create_uint32: resolve!("napi_create_uint32"),
            create_int64: resolve!("napi_create_int64"),
            get_boolean: resolve!("napi_get_boolean"),
            get_null: resolve!("napi_get_null"),
            get_undefined: resolve!("napi_get_undefined"),
            type_of: resolve!("napi_typeof"),
            get_value_double: resolve!("napi_get_value_double"),
            get_cb_info: resolve!("napi_get_cb_info"),
            create_promise: resolve!("napi_create_promise"),
            resolve_deferred: resolve!("napi_resolve_deferred"),
            throw_error: resolve!("napi_throw_error"),
            call_function: resolve!("napi_call_function"),
            open_handle_scope: resolve!("napi_open_handle_scope"),
            close_handle_scope: resolve!("napi_close_handle_scope"),
            add_async_cleanup_hook: resolve!("napi_add_async_cleanup_hook"),
            remove_async_cleanup_hook: resolve!("napi_remove_async_cleanup_hook"),
            get_property_names: resolve!("napi_get_property_names"),
            get_uv_event_loop: resolve!("napi_get_uv_event_loop"),
            create_threadsafe_function: resolve!("napi_create_threadsafe_function"),
            call_threadsafe_function: resolve!("napi_call_threadsafe_function"),
            release_threadsafe_function: resolve!("napi_release_threadsafe_function"),
            unref_threadsafe_function: resolve!("napi_unref_threadsafe_function"),
        })
    }

    pub fn abi_version(&self, env: NapiEnv) -> Option<u32> {
        let mut version: u32 = 0;
        let status = unsafe { (self.get_version)(env, &mut version) };
        if status == NAPI_OK {
            Some(version)
        } else {
            None
        }
    }
}

#[cfg(windows)]
fn symbol(name: &'static [u8]) -> Option<*mut c_void> {
    let module = main_module();
    if module.is_null() {
        return None;
    }
    let address = unsafe { GetProcAddress(module, name.as_ptr()) };
    address.map(|function| function as *mut c_void)
}

#[cfg(windows)]
fn main_module() -> HMODULE {
    static MODULE: OnceLock<usize> = OnceLock::new();
    let value = *MODULE.get_or_init(|| unsafe { GetModuleHandleW(ptr::null()) as usize });
    value as HMODULE
}

/// The loading executable exports Node-API and libuv as dynamic symbols on the
/// selected Unix targets, so the default namespace is the whole search.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn symbol(name: &'static [u8]) -> Option<*mut c_void> {
    // SAFETY: `name` is NUL terminated by the `resolve!` macro, and dlsym only
    // reads it.
    let address = unsafe { libc::dlsym(libc::RTLD_DEFAULT, name.as_ptr() as *const libc::c_char) };
    if address.is_null() {
        None
    } else {
        Some(address)
    }
}

macro_rules! resolve_uv {
    ($name:literal) => {{
        let address = symbol(concat!($name, "\0").as_bytes())?;
        unsafe { transmute(address) }
    }};
}

/// libuv entry points used only for the native teardown wake. Node exports these
/// from the executable on Windows, so they are resolved the same way as Node-API.
pub struct Uv {
    pub async_init:
        unsafe extern "C" fn(*mut c_void, *mut c_void, unsafe extern "C" fn(*mut c_void)) -> i32,
    pub async_send: unsafe extern "C" fn(*mut c_void) -> i32,
    pub unref: unsafe extern "C" fn(*mut c_void),
    pub ref_: unsafe extern "C" fn(*mut c_void),
    pub handle_size: unsafe extern "C" fn(i32) -> usize,
    pub close: unsafe extern "C" fn(*mut c_void, Option<unsafe extern "C" fn(*mut c_void)>),
}

impl Uv {
    pub fn load() -> Option<&'static Uv> {
        static TABLE: OnceLock<Option<Uv>> = OnceLock::new();
        TABLE.get_or_init(|| unsafe { Self::resolve() }).as_ref()
    }

    // Every transmute target is the declared field type, so the field itself is
    // the annotation.
    #[allow(clippy::missing_transmute_annotations)]
    unsafe fn resolve() -> Option<Uv> {
        Some(Uv {
            async_init: resolve_uv!("uv_async_init"),
            async_send: resolve_uv!("uv_async_send"),
            unref: resolve_uv!("uv_unref"),
            ref_: resolve_uv!("uv_ref"),
            handle_size: resolve_uv!("uv_handle_size"),
            close: resolve_uv!("uv_close"),
        })
    }
}

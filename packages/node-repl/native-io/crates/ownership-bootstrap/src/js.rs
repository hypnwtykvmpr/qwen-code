//! Small Node-API value helpers and the bounded snapshot object builder.
//!
//! Every call here runs on the JavaScript thread. Failures collapse to `None`
//! rather than propagating a panic across the Node-API boundary.

use std::ffi::c_void;
use std::ptr;

use ownership_core::{
    Certainty, CleanupReport, Finalization, JobEmptiness, PendingIo, Termination,
};

use crate::ffi::{
    Napi, NapiCallback, NapiEnv, NapiStatus, NapiValue, NapiValueType, NAPI_FUNCTION, NAPI_NUMBER,
    NAPI_OBJECT, NAPI_OK, NAPI_STRING, NAPI_UNDEFINED,
};
use crate::state::SnapshotData;

pub struct Js<'a> {
    pub napi: &'a Napi,
    pub env: NapiEnv,
}

impl<'a> Js<'a> {
    pub fn ok(&self, status: NapiStatus) -> Option<()> {
        if status == NAPI_OK {
            Some(())
        } else {
            None
        }
    }

    pub fn string(&self, value: &str) -> Option<NapiValue> {
        let mut result: NapiValue = ptr::null_mut();
        self.ok(unsafe {
            (self.napi.create_string_utf8)(self.env, value.as_ptr(), value.len(), &mut result)
        })?;
        Some(result)
    }

    pub fn u32_value(&self, value: u32) -> Option<NapiValue> {
        let mut result: NapiValue = ptr::null_mut();
        self.ok(unsafe { (self.napi.create_uint32)(self.env, value, &mut result) })?;
        Some(result)
    }

    pub fn i64_value(&self, value: i64) -> Option<NapiValue> {
        let mut result: NapiValue = ptr::null_mut();
        self.ok(unsafe { (self.napi.create_int64)(self.env, value, &mut result) })?;
        Some(result)
    }

    pub fn bool_value(&self, value: bool) -> Option<NapiValue> {
        let mut result: NapiValue = ptr::null_mut();
        self.ok(unsafe { (self.napi.get_boolean)(self.env, u8::from(value), &mut result) })?;
        Some(result)
    }

    pub fn null(&self) -> Option<NapiValue> {
        let mut result: NapiValue = ptr::null_mut();
        self.ok(unsafe { (self.napi.get_null)(self.env, &mut result) })?;
        Some(result)
    }

    pub fn undefined(&self) -> Option<NapiValue> {
        let mut result: NapiValue = ptr::null_mut();
        self.ok(unsafe { (self.napi.get_undefined)(self.env, &mut result) })?;
        Some(result)
    }

    pub fn object(&self) -> Option<NapiValue> {
        let mut result: NapiValue = ptr::null_mut();
        self.ok(unsafe { (self.napi.create_object)(self.env, &mut result) })?;
        Some(result)
    }

    pub fn set(&self, object: NapiValue, name: &str, value: NapiValue) -> Option<()> {
        let key = null_terminated(name);
        self.ok(unsafe { (self.napi.set_named_property)(self.env, object, key.as_ptr(), value) })
    }

    pub fn set_string(&self, object: NapiValue, name: &str, value: &str) -> Option<()> {
        self.set(object, name, self.string(value)?)
    }

    pub fn get(&self, object: NapiValue, name: &str) -> Option<NapiValue> {
        let key = null_terminated(name);
        let mut value: NapiValue = ptr::null_mut();
        self.ok(unsafe {
            (self.napi.get_named_property)(self.env, object, key.as_ptr(), &mut value)
        })?;
        if value.is_null() || self.value_type(value) == Some(NAPI_UNDEFINED) {
            None
        } else {
            Some(value)
        }
    }

    pub fn value_type(&self, value: NapiValue) -> Option<NapiValueType> {
        let mut kind: NapiValueType = NAPI_UNDEFINED;
        self.ok(unsafe { (self.napi.type_of)(self.env, value, &mut kind) })?;
        Some(kind)
    }

    pub fn is_type(&self, value: NapiValue, expected: NapiValueType) -> bool {
        self.value_type(value) == Some(expected)
    }

    pub fn string_value(&self, value: NapiValue, max_bytes: usize) -> Option<String> {
        if !self.is_type(value, NAPI_STRING) {
            return None;
        }
        let mut length: usize = 0;
        self.ok(unsafe {
            (self.napi.get_value_string_utf8)(self.env, value, ptr::null_mut(), 0, &mut length)
        })?;
        if length > max_bytes {
            return None;
        }
        let mut buffer = vec![0u8; length + 1];
        let mut written: usize = 0;
        self.ok(unsafe {
            (self.napi.get_value_string_utf8)(
                self.env,
                value,
                buffer.as_mut_ptr(),
                buffer.len(),
                &mut written,
            )
        })?;
        buffer.truncate(written);
        String::from_utf8(buffer).ok()
    }

    /// Reads an exact non-negative safe integer from a JavaScript number.
    ///
    /// Fractions, negatives, non-finite values and anything beyond 2^53-1 are
    /// refused rather than rounded, so identity values cannot drift silently.
    pub fn safe_u64(&self, value: NapiValue) -> Option<u64> {
        if !self.is_type(value, NAPI_NUMBER) {
            return None;
        }
        let mut raw: f64 = 0.0;
        self.ok(unsafe { (self.napi.get_value_double)(self.env, value, &mut raw) })?;
        const MAX_SAFE: f64 = 9_007_199_254_740_991.0;
        if !raw.is_finite() || raw < 0.0 || raw.fract() != 0.0 || raw > MAX_SAFE {
            return None;
        }
        Some(raw as u64)
    }

    pub fn array_length(&self, value: NapiValue) -> Option<u32> {
        if !self.is_type(value, NAPI_OBJECT) {
            return None;
        }
        let mut length: u32 = 0;
        self.ok(unsafe { (self.napi.get_array_length)(self.env, value, &mut length) })?;
        Some(length)
    }

    /// Own enumerable property names of an object, as a JavaScript array.
    pub fn property_names(&self, value: NapiValue) -> Option<NapiValue> {
        if !self.is_type(value, NAPI_OBJECT) {
            return None;
        }
        let mut result: NapiValue = ptr::null_mut();
        self.ok(unsafe { (self.napi.get_property_names)(self.env, value, &mut result) })?;
        if result.is_null() {
            None
        } else {
            Some(result)
        }
    }

    pub fn element(&self, array: NapiValue, index: u32) -> Option<NapiValue> {
        // napi_get_element is resolved lazily through the same table.
        let mut value: NapiValue = ptr::null_mut();
        let status = unsafe { (self.napi.get_element)(self.env, array, index, &mut value) };
        self.ok(status)?;
        if value.is_null() {
            None
        } else {
            Some(value)
        }
    }

    pub fn function(
        &self,
        name: &str,
        callback: NapiCallback,
        data: *mut c_void,
    ) -> Option<NapiValue> {
        let mut result: NapiValue = ptr::null_mut();
        self.ok(unsafe {
            (self.napi.create_function)(
                self.env,
                name.as_ptr(),
                name.len(),
                callback,
                data,
                &mut result,
            )
        })?;
        Some(result)
    }

    pub fn throw(&self, code: &str, message: &str) -> NapiValue {
        let code = null_terminated(code);
        let message = null_terminated(message);
        unsafe {
            (self.napi.throw_error)(self.env, code.as_ptr(), message.as_ptr());
        }
        let mut undefined: NapiValue = ptr::null_mut();
        let _ = unsafe { (self.napi.get_undefined)(self.env, &mut undefined) };
        undefined
    }

    pub fn error_object(&self, code: &str, message: &str) -> Option<NapiValue> {
        let object = self.object()?;
        self.set_string(object, "code", code)?;
        self.set_string(object, "message", message)?;
        Some(object)
    }
}

pub fn null_terminated(value: &str) -> Vec<u8> {
    let mut bytes = value.as_bytes().to_vec();
    bytes.push(0);
    bytes
}

pub fn phase_state(data: &SnapshotData) -> &'static str {
    if data.phase.is_terminal() {
        return data.phase.as_str();
    }
    if data.closing {
        return "closing";
    }
    if data.revoked {
        return "revoking";
    }
    data.phase.as_str()
}

pub fn snapshot_object(
    js: &Js<'_>,
    data: &SnapshotData,
    outer_job_active_processes: Option<u32>,
) -> Option<NapiValue> {
    let object = js.object()?;

    js.set_string(object, "token", &data.token)?;
    js.set(object, "version", js.i64_value(data.version as i64)?)?;
    js.set_string(object, "state", phase_state(data))?;
    js.set(object, "revoked", js.bool_value(data.revoked)?)?;
    js.set(object, "closing", js.bool_value(data.closing)?)?;
    js.set_string(object, "transition", data.transition)?;

    let owner = js.object()?;
    js.set_string(owner, "hostId", &data.owner.host_id)?;
    js.set_string(owner, "brokerInstance", &data.owner.broker_instance)?;
    js.set_string(owner, "sessionId", &data.owner.session_id)?;
    js.set(
        owner,
        "generation",
        js.i64_value(data.owner.generation as i64)?,
    )?;
    js.set(object, "owner", owner)?;

    js.set_string(object, "workerIncarnation", &data.incarnation)?;
    js.set(object, "incarnationEpoch", js.i64_value(data.epoch as i64)?)?;

    match data.worker_pid {
        Some(pid) => js.set(object, "workerPid", js.u32_value(pid)?)?,
        None => js.set(object, "workerPid", js.null()?)?,
    }
    match outer_job_active_processes {
        Some(count) => js.set(object, "outerJobActiveProcesses", js.u32_value(count)?)?,
        None => js.set(object, "outerJobActiveProcesses", js.null()?)?,
    }
    match data.operation_child_pid {
        Some(pid) => js.set(object, "operationChildPid", js.u32_value(pid)?)?,
        None => js.set(object, "operationChildPid", js.null()?)?,
    }

    match data.hello.as_ref() {
        Some(hello) => {
            js.set(object, "contained", js.bool_value(hello.contained)?)?;
            let handshake = js.object()?;
            js.set_string(handshake, "protocolVersion", &hello.protocol_version)?;
            js.set_string(handshake, "sessionId", &hello.session_id)?;
            js.set_string(handshake, "workerIncarnation", &hello.worker_incarnation)?;
            js.set(
                handshake,
                "incarnationEpoch",
                js.i64_value(hello.incarnation_epoch as i64)?,
            )?;
            js.set_string(handshake, "cleanupScope", &hello.cleanup_scope)?;
            js.set_string(handshake, "cleanupCertainty", &hello.cleanup_certainty)?;
            js.set_string(handshake, "buildVersion", &hello.build_version)?;
            js.set_string(handshake, "targetTriple", &hello.target_triple)?;
            js.set(object, "handshake", handshake)?;
        }
        None => {
            js.set(object, "contained", js.null()?)?;
            js.set(object, "handshake", js.null()?)?;
        }
    }

    match data.error.as_ref() {
        Some(error) => {
            let value = js.error_object(error.code(), error.message())?;
            match error.win32_code() {
                Some(code) => js.set(value, "win32Code", js.u32_value(code)?)?,
                None => js.set(value, "win32Code", js.null()?)?,
            }
            js.set(object, "error", value)?;
        }
        None => js.set(object, "error", js.null()?)?,
    }

    match data.cleanup.as_ref() {
        Some(cleanup) => {
            let value = js.object()?;
            js.set_string(value, "termination", termination_label(cleanup))?;
            js.set_string(value, "jobEmptiness", emptiness_label(cleanup))?;
            js.set_string(value, "pendingIo", pending_io_label(cleanup))?;
            js.set_string(value, "finalization", finalization_label(cleanup))?;
            js.set_string(value, "certainty", certainty_label(cleanup.certainty()))?;
            js.set(object, "cleanup", value)?;
        }
        None => js.set(object, "cleanup", js.null()?)?,
    }

    Some(object)
}

fn termination_label(cleanup: &CleanupReport) -> &'static str {
    match cleanup.termination {
        Termination::NotRequested => "not-requested",
        Termination::Requested => "requested",
        Termination::Observed => "observed",
    }
}

fn emptiness_label(cleanup: &CleanupReport) -> &'static str {
    match cleanup.job_emptiness {
        JobEmptiness::Unknown => "unknown",
        JobEmptiness::Active => "active",
        JobEmptiness::Empty => "empty",
    }
}

fn pending_io_label(cleanup: &CleanupReport) -> &'static str {
    match cleanup.pending_io {
        PendingIo::None => "none",
        PendingIo::Pending => "pending",
    }
}

fn finalization_label(cleanup: &CleanupReport) -> &'static str {
    match cleanup.finalization {
        Finalization::Pending => "pending",
        Finalization::Complete => "complete",
    }
}

fn certainty_label(certainty: Certainty) -> &'static str {
    match certainty {
        Certainty::Pending => "pending",
        Certainty::Uncertain => "uncertain",
        Certainty::Proved => "proved",
    }
}

pub fn is_function(js: &Js<'_>, value: NapiValue) -> bool {
    js.is_type(value, NAPI_FUNCTION)
}

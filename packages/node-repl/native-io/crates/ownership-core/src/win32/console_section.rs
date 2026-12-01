//! Process-wide console attachment.
//!
//! A process is attached to at most one console, and that attachment is shared
//! by every thread. Any code that must leave its own console (to prepare a
//! child's console, or later to attach to a child's console for a control
//! event) does so inside one `ConsoleSection`, which holds a process-wide lock
//! for its whole lifetime.
//!
//! Entering records the caller's console state (input and output code pages,
//! standard handles) and detaches. Finishing detaches from whatever console the
//! section used and restores the caller: a windowless console with the saved
//! code pages when it had one, and the saved non-console standard handles in
//! every case. Dropping an unfinished section restores best-effort.
//!
//! Every console the section allocates is windowless, so no window is ever
//! shown.
//!
//! While a section switches consoles, a child created elsewhere in the process
//! that inherits the process console can fail to initialize
//! (STATUS_DLL_INIT_FAILED, measured with concurrent standard-library spawns).
//! Such a launch must hold `console_lock()` across creation. The core makes
//! none: byte launches use CREATE_NO_WINDOW (a console of their own) or this
//! section, and terminal launches attach to their pseudoconsole.

use std::sync::{Mutex, MutexGuard, PoisonError};

use windows_sys::Win32::Foundation::{GetLastError, HANDLE};
use windows_sys::Win32::System::Console::{
    FreeConsole, GetConsoleCP, GetConsoleMode, GetConsoleOutputCP, GetStdHandle, SetConsoleCP,
    SetConsoleOutputCP, SetStdHandle, STD_ERROR_HANDLE, STD_HANDLE, STD_INPUT_HANDLE,
    STD_OUTPUT_HANDLE,
};
use windows_sys::Win32::System::LibraryLoader::{GetModuleHandleW, GetProcAddress};

use super::handle::last_win32_error;
use crate::error::{CoreError, Result, CONSOLE_FAILED};

static CONSOLE_LOCK: Mutex<()> = Mutex::new(());

/// Excludes every `ConsoleSection` for as long as the guard lives.
pub(crate) fn console_lock() -> MutexGuard<'static, ()> {
    CONSOLE_LOCK.lock().unwrap_or_else(PoisonError::into_inner)
}

const STD_IDS: [STD_HANDLE; 3] = [STD_INPUT_HANDLE, STD_OUTPUT_HANDLE, STD_ERROR_HANDLE];

/// `ALLOC_CONSOLE_OPTIONS` (consoleapi.h, Windows 11 24H2).
#[repr(C)]
struct AllocConsoleOptions {
    mode: i32,
    use_show_window: i32,
    show_window: u16,
}

const ALLOC_CONSOLE_MODE_NO_WINDOW: i32 = 2;
const ALLOC_CONSOLE_RESULT_NEW_CONSOLE: i32 = 1;

type AllocConsoleWithOptionsFn =
    unsafe extern "system" fn(*const AllocConsoleOptions, *mut i32) -> i32;

struct SavedConsole {
    input_code_page: u32,
    output_code_page: u32,
}

pub(crate) struct ConsoleSection {
    _lock: MutexGuard<'static, ()>,
    saved: Option<SavedConsole>,
    /// The caller's standard handles that were not console handles. A console
    /// allocation may replace them; they are put back on exit.
    redirected: [Option<HANDLE>; 3],
    attached: bool,
    finished: bool,
}

impl ConsoleSection {
    /// Takes the process-wide lock, records the caller's console state and
    /// detaches from its console, if any.
    pub(crate) fn enter() -> Result<Self> {
        let lock = console_lock();
        let output_code_page = unsafe { GetConsoleOutputCP() };
        let saved = (output_code_page != 0).then(|| SavedConsole {
            input_code_page: unsafe { GetConsoleCP() },
            output_code_page,
        });
        let redirected = STD_IDS.map(|id| {
            let handle = unsafe { GetStdHandle(id) };
            let mut mode = 0u32;
            let is_console = unsafe { GetConsoleMode(handle, &mut mode) } != 0;
            (!is_console).then_some(handle)
        });
        let section = Self {
            _lock: lock,
            saved,
            redirected,
            attached: false,
            finished: false,
        };
        if section.saved.is_some() && unsafe { FreeConsole() } == 0 {
            return Err(last_win32_error(CONSOLE_FAILED, "FreeConsole"));
        }
        Ok(section)
    }

    /// Attaches the caller to a new windowless console. A child created
    /// without its own console flags inherits it.
    pub(crate) fn allocate_windowless(&mut self) -> Result<()> {
        allocate_windowless_console()?;
        self.attached = true;
        Ok(())
    }

    /// Sets the attached console's input and output code pages.
    pub(crate) fn set_code_page(&self, code_page: u32) -> Result<()> {
        set_code_pages(code_page, code_page)
    }

    /// Detaches and restores the caller's console state, reporting the first
    /// failure.
    pub(crate) fn finish(mut self) -> Result<()> {
        self.finished = true;
        self.restore()
    }

    fn restore(&mut self) -> Result<()> {
        if self.attached {
            self.attached = false;
            if unsafe { FreeConsole() } == 0 {
                return Err(last_win32_error(CONSOLE_FAILED, "FreeConsole"));
            }
        }
        if let Some(saved) = self.saved.as_ref() {
            allocate_windowless_console()?;
            set_code_pages(saved.input_code_page, saved.output_code_page)?;
        }
        for (id, handle) in STD_IDS.iter().zip(self.redirected) {
            if let Some(handle) = handle {
                if unsafe { SetStdHandle(*id, handle) } == 0 {
                    return Err(last_win32_error(CONSOLE_FAILED, "SetStdHandle"));
                }
            }
        }
        Ok(())
    }
}

impl Drop for ConsoleSection {
    fn drop(&mut self) {
        if !self.finished {
            let _ = self.restore();
        }
    }
}

fn set_code_pages(input: u32, output: u32) -> Result<()> {
    if unsafe { SetConsoleCP(input) } == 0 {
        return Err(last_win32_error(CONSOLE_FAILED, "SetConsoleCP"));
    }
    if unsafe { SetConsoleOutputCP(output) } == 0 {
        return Err(last_win32_error(CONSOLE_FAILED, "SetConsoleOutputCP"));
    }
    Ok(())
}

/// `AllocConsoleWithOptions` exists from Windows 11 24H2, the declared floor.
/// It is resolved at run time so an older host fails this call with a
/// structured error instead of failing to load the whole binary.
fn allocate_windowless_console() -> Result<()> {
    let module: Vec<u16> = "kernel32.dll\0".encode_utf16().collect();
    let kernel32 = unsafe { GetModuleHandleW(module.as_ptr()) };
    if kernel32.is_null() {
        return Err(last_win32_error(
            CONSOLE_FAILED,
            "GetModuleHandleW(kernel32)",
        ));
    }
    let Some(address) =
        (unsafe { GetProcAddress(kernel32, c"AllocConsoleWithOptions".as_ptr().cast()) })
    else {
        return Err(last_win32_error(
            CONSOLE_FAILED,
            "GetProcAddress(AllocConsoleWithOptions)",
        ));
    };
    let allocate: AllocConsoleWithOptionsFn =
        unsafe { std::mem::transmute::<unsafe extern "system" fn() -> isize, _>(address) };
    let options = AllocConsoleOptions {
        mode: ALLOC_CONSOLE_MODE_NO_WINDOW,
        use_show_window: 0,
        show_window: 0,
    };
    let mut result = 0i32;
    let hresult = unsafe { allocate(&options, &mut result) };
    if hresult < 0 {
        return Err(hresult_error("AllocConsoleWithOptions", hresult));
    }
    if result != ALLOC_CONSOLE_RESULT_NEW_CONSOLE {
        return Err(CoreError::new(
            CONSOLE_FAILED,
            format!("AllocConsoleWithOptions did not create a new console (result {result})"),
        ));
    }
    Ok(())
}

/// A failed HRESULT, carrying the Win32 code when it wraps one.
fn hresult_error(what: &str, hresult: i32) -> CoreError {
    let bits = hresult as u32;
    let code = if bits & 0xFFFF_0000 == 0x8007_0000 {
        bits & 0xFFFF
    } else {
        // Not a wrapped Win32 code: report the thread's last error, which the
        // console API also sets, alongside the HRESULT.
        unsafe { GetLastError() }
    };
    CoreError::win32(
        CONSOLE_FAILED,
        format!("{what} failed (HRESULT 0x{bits:08X})"),
        code,
    )
}

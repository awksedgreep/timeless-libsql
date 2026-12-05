//! `sqlite3_vtab_in` without rusqlite's `modern_sqlite` (#262).
//!
//! rusqlite exposes the IN-list API only with `modern_sqlite`, which makes
//! libsqlite3-sys generate its loadable-extension API table from its
//! bundled SQLite and then refuse every older host (libSQL, distro SQLite).
//! The functions themselves are stable: `sqlite3_api_routines` is an
//! append-only table of pointers, and SQLite 3.38 added `vtab_in`,
//! `vtab_in_first` and `vtab_in_next` at slots 259, 260 and 261 (as
//! libsqlite3-sys's bundled `sqlite3ext.h` and bindings agree). A loaded
//! extension reads them from the host's table when the host is 3.38 or
//! newer; the embedded build links them; anywhere else this reports the
//! API as unavailable and callers keep SQLite's one-xFilter-per-value plan.

use std::ffi::c_int;
use std::sync::atomic::{AtomicPtr, Ordering};

use rusqlite::ffi;
use rusqlite::vtab::{Filters, IndexInfo};

type VtabInFn = unsafe extern "C" fn(*mut ffi::sqlite3_index_info, c_int, c_int) -> c_int;
type InIterFn =
    unsafe extern "C" fn(*mut ffi::sqlite3_value, *mut *mut ffi::sqlite3_value) -> c_int;

const SLOT_VTAB_IN: usize = 259;
const SLOT_VTAB_IN_FIRST: usize = 260;
const SLOT_VTAB_IN_NEXT: usize = 261;
const FIRST_VERSION: i32 = 3_038_000;

/// The host's API table, recorded by the extension's entry point.
static API: AtomicPtr<ffi::sqlite3_api_routines> = AtomicPtr::new(std::ptr::null_mut());

#[cfg_attr(not(feature = "entrypoints"), allow(dead_code))]
pub(crate) fn remember_api(api: *mut ffi::sqlite3_api_routines) {
    API.store(api, Ordering::Release);
}

struct Functions {
    vtab_in: VtabInFn,
    first: InIterFn,
    next: InIterFn,
}

#[cfg(feature = "embedded")]
mod linked {
    use super::*;
    extern "C" {
        pub fn sqlite3_vtab_in(
            info: *mut ffi::sqlite3_index_info,
            i: c_int,
            handle: c_int,
        ) -> c_int;
        pub fn sqlite3_vtab_in_first(
            list: *mut ffi::sqlite3_value,
            out: *mut *mut ffi::sqlite3_value,
        ) -> c_int;
        pub fn sqlite3_vtab_in_next(
            list: *mut ffi::sqlite3_value,
            out: *mut *mut ffi::sqlite3_value,
        ) -> c_int;
    }
}

fn functions() -> Option<Functions> {
    if rusqlite::version_number() < FIRST_VERSION {
        return None;
    }
    #[cfg(feature = "embedded")]
    {
        Some(Functions {
            vtab_in: linked::sqlite3_vtab_in,
            first: linked::sqlite3_vtab_in_first,
            next: linked::sqlite3_vtab_in_next,
        })
    }
    #[cfg(not(feature = "embedded"))]
    {
        let api = API.load(Ordering::Acquire);
        if api.is_null() {
            return None;
        }
        let slot = |index: usize| unsafe { *(api as *const *const std::ffi::c_void).add(index) };
        let (vtab_in, first, next) = (
            slot(SLOT_VTAB_IN),
            slot(SLOT_VTAB_IN_FIRST),
            slot(SLOT_VTAB_IN_NEXT),
        );
        if vtab_in.is_null() || first.is_null() || next.is_null() {
            return None;
        }
        unsafe {
            Some(Functions {
                vtab_in: std::mem::transmute::<*const std::ffi::c_void, VtabInFn>(vtab_in),
                first: std::mem::transmute::<*const std::ffi::c_void, InIterFn>(first),
                next: std::mem::transmute::<*const std::ffi::c_void, InIterFn>(next),
            })
        }
    }
}

// rusqlite keeps these pointers private. Each wrapper has exactly one field,
// so equal sizes put that field at offset 0.
const _: () = assert!(
    std::mem::size_of::<IndexInfo>() == std::mem::size_of::<*mut ffi::sqlite3_index_info>()
);
const _: () = assert!(
    std::mem::size_of::<Filters<'static>>()
        == std::mem::size_of::<&'static [*mut ffi::sqlite3_value]>()
);

fn index_info_ptr(info: &IndexInfo) -> *mut ffi::sqlite3_index_info {
    unsafe { *(info as *const IndexInfo as *const *mut ffi::sqlite3_index_info) }
}

fn filter_args<'a>(args: &'a Filters<'_>) -> &'a [*mut ffi::sqlite3_value] {
    unsafe { *(args as *const Filters<'_> as *const &'a [*mut ffi::sqlite3_value]) }
}

/// Whether constraint `i` is an IN, and if so ask SQLite to pass the whole
/// list to one xFilter call. False when the API is unavailable. (The
/// request changes SQLite's planner state, not the Rust wrapper, so a
/// shared borrow suffices while constraints are being iterated.)
pub(crate) fn consume_in_list(info: &IndexInfo, i: usize) -> bool {
    let Some(functions) = functions() else {
        return false;
    };
    let info = index_info_ptr(info);
    let Ok(i) = c_int::try_from(i) else {
        return false;
    };
    unsafe { (functions.vtab_in)(info, i, -1) != 0 && (functions.vtab_in)(info, i, 1) != 0 }
}

/// The texts of the IN list passed as filter argument `index`: TEXT as is,
/// INTEGER as its digits (TEXT affinity); NULL, REAL and BLOB match no
/// message needle and are skipped.
pub(crate) fn in_list_texts(args: &Filters<'_>, index: usize) -> Result<Vec<String>, String> {
    let functions = functions().ok_or("message_contains IN: sqlite3_vtab_in is unavailable")?;
    let list = *filter_args(args)
        .get(index)
        .ok_or("message_contains IN: missing list argument")?;
    let mut texts = Vec::new();
    let mut value: *mut ffi::sqlite3_value = std::ptr::null_mut();
    let mut rc = unsafe { (functions.first)(list, &mut value) };
    while rc == ffi::SQLITE_OK {
        if !value.is_null() {
            match unsafe { ffi::sqlite3_value_type(value) } {
                ffi::SQLITE_TEXT => {
                    let bytes = unsafe { ffi::sqlite3_value_text(value) };
                    let len = unsafe { ffi::sqlite3_value_bytes(value) };
                    if !bytes.is_null() && len >= 0 {
                        let slice = unsafe { std::slice::from_raw_parts(bytes, len as usize) };
                        texts.push(String::from_utf8_lossy(slice).into_owned());
                    }
                }
                ffi::SQLITE_INTEGER => {
                    texts.push(unsafe { ffi::sqlite3_value_int64(value) }.to_string());
                }
                _ => {}
            }
        }
        rc = unsafe { (functions.next)(list, &mut value) };
    }
    if rc != ffi::SQLITE_DONE {
        return Err(format!("message_contains IN: list iteration failed ({rc})"));
    }
    Ok(texts)
}

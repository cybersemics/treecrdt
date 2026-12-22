//! SQLite extension implementation implemented against the SQLite C API.
//! This is intentionally minimal: it proves the cross-target build (native SQLite + wa-sqlite)
//! and registers a basic function to verify loading. Additional virtual tables/functions will
//! bridge to `treecrdt-core`.

#![allow(non_snake_case)]

mod append;
mod doc_id;
mod local_ops;
mod materialize;
mod node_store;
mod op_index;
mod op_storage;
mod oprefs;
mod ops;
mod payload_store;
mod schema;
mod sqlite_api;
mod statement;
mod util;

use append::{treecrdt_append_op, treecrdt_append_ops};
use doc_id::{treecrdt_doc_id, treecrdt_set_doc_id};
use local_ops::{
    treecrdt_local_delete, treecrdt_local_insert, treecrdt_local_move, treecrdt_local_payload,
};
use materialize::{append_ops_impl, ensure_materialized, treecrdt_ensure_materialized};
use oprefs::{treecrdt_oprefs_all, treecrdt_oprefs_children};
use ops::{treecrdt_ops_by_oprefs, treecrdt_ops_since};
use schema::*;
use sqlite_api::*;
use util::drop_cstring;

use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int, c_void};
use std::ptr::null_mut;
use std::slice;
use std::sync::{Arc, OnceLock};

pub(super) use treecrdt_core::{Lamport, NodeId, VersionVector};

#[cfg(any(feature = "ext-sqlite", feature = "static-link"))]
use serde_json;

const OPREF_V0_DOMAIN: &[u8] = b"treecrdt/opref/v0";
const OPREF_V0_WIDTH: usize = 16;

fn derive_op_ref_v0(doc_id: &[u8], replica: &[u8], counter: u64) -> [u8; OPREF_V0_WIDTH] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(OPREF_V0_DOMAIN);
    hasher.update(doc_id);
    hasher.update(&(replica.len() as u32).to_be_bytes());
    hasher.update(replica);
    hasher.update(&counter.to_be_bytes());
    let hash = hasher.finalize();
    let mut out = [0u8; OPREF_V0_WIDTH];
    out.copy_from_slice(&hash.as_bytes()[0..OPREF_V0_WIDTH]);
    out
}

#[cfg(any(feature = "ext-sqlite", feature = "static-link"))]
fn decode_version_vector(bytes: &[u8]) -> Result<VersionVector, c_int> {
    VersionVector::decode(bytes).map_err(|_| SQLITE_ERROR as c_int)
}

/// A simple scalar function that returns the crate version string. Useful to confirm
/// the extension is loaded in native SQLite or wa-sqlite builds.
unsafe extern "C" fn treecrdt_version_fn(
    ctx: *mut sqlite3_context,
    _argc: c_int,
    _argv: *mut *mut sqlite3_value,
) {
    let ver = CString::new(env!("CARGO_PKG_VERSION")).expect("static version");
    let len = ver.as_bytes().len() as c_int;
    // Transfer ownership to SQLite; we provide a destructor to free the CString.
    let ptr = ver.into_raw();
    sqlite_result_text(ctx, ptr as *const c_char, len, Some(drop_cstring));
}

unsafe extern "C" fn treecrdt_schema_fn(
    ctx: *mut sqlite3_context,
    _argc: c_int,
    _argv: *mut *mut sqlite3_value,
) {
    let sql = CString::new(SCHEMA_SQL).expect("schema SQL");
    let len = sql.as_bytes().len() as c_int;
    sqlite_result_text(ctx, sql.into_raw(), len, Some(drop_cstring));
}

#[no_mangle]
pub extern "C" fn sqlite3_treecrdt_init(
    db: *mut sqlite3,
    pz_err_msg: *mut *mut c_char,
    p_api: *const sqlite3_api_routines,
) -> c_int {
    if let Err(rc) = unsafe { set_sqlite3_api(p_api) } {
        return rc;
    }

    // Create op-log schema if missing.
    if let Err(rc) = ensure_schema(db) {
        unsafe {
            if !pz_err_msg.is_null() {
                let msg = CString::new("treecrdt schema init failed")
                    .unwrap_or_else(|_| CString::new("treecrdt init failed").unwrap());
                *pz_err_msg = msg.into_raw();
            }
        }
        return rc;
    }

    register_functions(db)
}

/// Register functions without accessing the database. Browser VFS implementations
/// may need to await file and lock operations, so the caller executes the schema
/// returned by treecrdt_schema() after sqlite3_open_v2 has completed.
///
/// # Safety
/// SQLite must supply a valid database handle, error-message output pointer (or
/// null), and API table for the duration of the call. Static builds ignore p_api.
#[no_mangle]
pub unsafe extern "C" fn sqlite3_treecrdt_register(
    db: *mut sqlite3,
    _pz_err_msg: *mut *mut c_char,
    p_api: *const sqlite3_api_routines,
) -> c_int {
    if let Err(rc) = unsafe { set_sqlite3_api(p_api) } {
        return rc;
    }
    register_functions(db)
}

#[derive(Default)]
struct ConnectionConfig {
    projection_sql: OnceLock<CString>,
}

unsafe extern "C" fn drop_connection_config(ptr: *mut c_void) {
    // SQLite releases each registration's reference on failure, replacement, or close.
    unsafe { drop(Arc::from_raw(ptr.cast::<ConnectionConfig>())) };
}

unsafe extern "C" fn treecrdt_set_payload_projection(
    ctx: *mut sqlite3_context,
    _argc: c_int,
    argv: *mut *mut sqlite3_value,
) {
    // The session validates the statement against the installed columns before binding it.
    let sql = util::read_text(unsafe { *argv });
    let Some(sql) = CString::new(sql).ok().filter(|sql| !sql.as_bytes().is_empty()) else {
        sqlite_result_error(ctx, c"invalid payload projection".as_ptr());
        return;
    };
    let config = unsafe { &*sqlite_user_data(ctx).cast::<ConnectionConfig>() };
    if config.projection_sql.set(sql).is_err() {
        sqlite_result_error(ctx, c"payload projection already bound".as_ptr());
        return;
    }
    sqlite_result_int(ctx, 1);
}

fn register_functions(db: *mut sqlite3) -> c_int {
    type Scalar = unsafe extern "C" fn(*mut sqlite3_context, c_int, *mut *mut sqlite3_value);
    // Each connection shares one configuration across its SQLite callbacks.
    let config = Arc::new(ConnectionConfig::default());
    let register = |name: &CStr, arity, function: Scalar, flags| {
        sqlite_create_function_v2(
            db,
            name.as_ptr(),
            arity,
            SQLITE_UTF8 as c_int | flags,
            Arc::into_raw(Arc::clone(&config)).cast_mut().cast(),
            Some(function),
            None,
            None,
            Some(drop_connection_config),
        )
    };

    let functions: &[(&CStr, c_int, Scalar)] = &[
        (c"treecrdt_schema", 0, treecrdt_schema_fn),
        (c"treecrdt_version", 0, treecrdt_version_fn),
        (c"treecrdt_append_op", 9, treecrdt_append_op),
        (c"treecrdt_append_ops", 1, treecrdt_append_ops),
        (c"treecrdt_set_doc_id", 1, treecrdt_set_doc_id),
        (c"treecrdt_doc_id", 0, treecrdt_doc_id),
        (
            c"treecrdt_ensure_materialized",
            0,
            treecrdt_ensure_materialized,
        ),
        (c"treecrdt_oprefs_all", 0, treecrdt_oprefs_all),
        (c"treecrdt_oprefs_children", 1, treecrdt_oprefs_children),
        (c"treecrdt_ops_by_oprefs", 1, treecrdt_ops_by_oprefs),
        (c"treecrdt_ops_since", -1, treecrdt_ops_since),
        (c"treecrdt_local_insert", 6, treecrdt_local_insert),
        (c"treecrdt_local_move", 5, treecrdt_local_move),
        (c"treecrdt_local_delete", 2, treecrdt_local_delete),
        (c"treecrdt_local_payload", 3, treecrdt_local_payload),
    ];
    for &(name, arity, function) in functions {
        let rc = register(name, arity, function, 0);
        if rc != SQLITE_OK as c_int {
            return rc;
        }
    }
    // Database triggers and views must never be able to supply executable projection SQL.
    register(
        c"treecrdt_set_payload_projection",
        1,
        treecrdt_set_payload_projection,
        SQLITE_DIRECTONLY as c_int,
    )
}

// Keep the init symbol alive in static-link builds even if it appears unreferenced.
#[cfg(feature = "static-link")]
#[used]
static _TREECRDT_INIT_REF: unsafe extern "C" fn(
    *mut sqlite3,
    *mut *mut c_char,
    *const sqlite3_api_routines,
) -> c_int = sqlite3_treecrdt_init;

//! C ABI over the MarciDB engine for in-process embedding (Bun `bun:ffi`, Node `koffi`).
//!
//! Contract:
//! * Every entry point catches panics ([`catch_unwind`]) — unwinding across the C ABI is UB.
//! * Calls that return a `char*` hand back a Rust-allocated, NUL-terminated UTF-8 JSON **result
//!   envelope**; the caller copies it and must release it with [`marci_free_string`].
//!   Envelope shape: `{"ok":true,"data":<value>}` or `{"ok":false,"error":"…","kind":"…"}`,
//!   where `kind` is `bad_request` | `not_found` | `internal` (mirrors the server's `ApiError`).
//! * A [`DbHandle`] guards its database with a read/write lock: data operations take the read side,
//!   schema changes (`marci_sync`, `marci_migrate`, `marci_migrate_apply`) the write side — the same split
//!   as the server. Calls may come from any thread, but [`marci_close`] must not race with other calls on
//!   the same handle. FFI calls from a single JS runtime are serialized by its event loop.
//! * Backups run on a native thread ([`marci_backup_start`] / [`marci_backup_poll`]) so the JS thread is
//!   never blocked by the copy. The snapshot point is fixed before `marci_backup_start` returns; reads,
//!   writes and schema changes all continue meanwhile — the lock is held only while the snapshot is taken,
//!   the copy itself holds nothing but its storage snapshot. [`marci_close`] waits for running backups,
//!   so a closed handle leaves complete files and releases the storage lock synchronously.
//! * [`marci_listen`] serves the server's HTTP API for this one database on a local port (the maintenance
//!   port, `port.rs`; cargo feature `http`, on by default). Its requests share the handle's lock with the
//!   FFI calls. [`marci_listen_stop`] and [`marci_close`] stop it, blocking for at most the grace period.
//! * Watches ([`marci_watch`] / [`marci_unwatch`] / [`marci_watch_poll`]): the handle is one subscriber of
//!   the engine's watches; the caller polls for the ids that changed — no call ever blocks on them.

// Every entry point takes pointers from a C caller, who owns the contract above (a live handle or NULL,
// NUL-terminated strings); marking `extern "C"` functions `unsafe fn` would change nothing for that caller.
#![allow(clippy::not_unsafe_ptr_arg_deref)]

use std::cell::RefCell;
use std::collections::HashMap;
use std::ffi::{CStr, CString};
use std::os::raw::c_char;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use marcidb::{
    BackupInfo, MarciDB, MigrateApplyError, OpError, OpenOptions, ProviderError, ProviderRegistry,
    QueryBinaryOutcome, ReindexError, RestoreOptions, Watcher, execute_batch, execute_op, execute_query_binary,
    parse_snapshot, serialize_snapshot, try_parse_schema,
};
use serde_json::{Value, json};

#[cfg(feature = "http")]
mod port;

/// Opaque handle to an open embedded database. Created by [`marci_open`] / [`marci_restore`], freed by
/// [`marci_close`]. The database is shared with backup threads, hence the `Arc<RwLock<…>>`.
pub struct DbHandle {
    db: Arc<RwLock<MarciDB>>,
    /// Backups started by [`marci_backup_start`] and not yet reported done by [`marci_backup_poll`].
    jobs: Mutex<HashMap<u64, JoinHandle<Result<BackupInfo, String>>>>,
    next_job: AtomicU64,
    /// The maintenance port started by [`marci_listen`], if one runs (at most one per database).
    #[cfg(feature = "http")]
    listener: Mutex<Option<port::Listener>>,
    /// This handle's watches ([`marci_watch`]); the caller drains them with [`marci_watch_poll`].
    watcher: Arc<Watcher>,
}

impl DbHandle {
    fn new(db: MarciDB) -> Self {
        DbHandle {
            db: Arc::new(RwLock::new(db)),
            jobs: Mutex::new(HashMap::new()),
            next_job: AtomicU64::new(1),
            #[cfg(feature = "http")]
            listener: Mutex::new(None),
            watcher: Watcher::new(|| {}),
        }
    }

    /// Stops the maintenance port if one runs (see [`port::Listener::stop`]); true when there was one.
    fn stop_listener(&self) -> bool {
        #[cfg(feature = "http")]
        {
            let running = self.listener.lock().unwrap_or_else(PoisonError::into_inner).take();
            if let Some(listener) = running {
                listener.stop();
                return true;
            }
        }
        false
    }

    /// The database for a data operation. A panic in an earlier call (caught at the boundary) may have
    /// poisoned the lock; the engine's own transactions keep the data consistent, so carry on.
    fn read(&self) -> RwLockReadGuard<'_, MarciDB> {
        self.db.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// The database for a schema change: waits for running operations.
    fn write(&self) -> RwLockWriteGuard<'_, MarciDB> {
        self.db.write().unwrap_or_else(PoisonError::into_inner)
    }
}

thread_local! {
    /// Holds the message for the most recent [`marci_open`] that returned NULL, retrievable via
    /// [`marci_last_error`]. Valid until the next FFI call on the same thread — copy it immediately.
    static LAST_ERROR: RefCell<Option<CString>> = const { RefCell::new(None) };
}

// ───────────────────────────────── error / envelope plumbing ─────────────────────────────────

/// A failure carrying the message and its error class (the envelope `kind`).
struct Fault {
    kind: &'static str,
    message: String,
    /// The `Model.field` a constraint failure is about.
    field: Option<String>,
}

impl Fault {
    fn bad_request(m: impl Into<String>) -> Self { Fault { kind: "bad_request", message: m.into(), field: None } }
    fn internal(m: impl Into<String>) -> Self { Fault { kind: "internal", message: m.into(), field: None } }
}

fn ok_envelope(data: Value) -> String {
    json!({ "ok": true, "data": data }).to_string()
}

fn err_envelope(f: &Fault) -> String {
    let mut body = json!({ "ok": false, "error": f.message, "kind": f.kind });
    if let Some(field) = &f.field { body["field"] = Value::String(field.clone()); }
    body.to_string()
}

/// Best-effort message out of a caught panic payload.
fn panic_message(p: Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = p.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = p.downcast_ref::<String>() {
        s.clone()
    } else {
        "panic in marcidb-ffi".to_string()
    }
}

/// Runs `f`, catching panics, and serializes the outcome into a freshly-allocated envelope C string.
fn run<F: FnOnce() -> Result<Value, Fault>>(f: F) -> *mut c_char {
    let envelope = match catch_unwind(AssertUnwindSafe(f)) {
        Ok(Ok(value)) => ok_envelope(value),
        Ok(Err(fault)) => err_envelope(&fault),
        Err(panic) => err_envelope(&Fault::internal(panic_message(panic))),
    };
    into_c_string(envelope)
}

/// Moves a Rust `String` into a heap C string owned by the caller (freed via [`marci_free_string`]).
fn into_c_string(s: String) -> *mut c_char {
    // JSON never contains interior NULs, so this conversion does not fail in practice.
    CString::new(s)
        .unwrap_or_else(|_| CString::new(r#"{"ok":false,"error":"result contained NUL","kind":"internal"}"#).unwrap())
        .into_raw()
}

fn set_last_error(msg: String) {
    let c = CString::new(msg).unwrap_or_else(|_| CString::new("error contained NUL").unwrap());
    LAST_ERROR.with(|e| *e.borrow_mut() = Some(c));
}

// ───────────────────────────────── argument helpers ─────────────────────────────────

/// Borrows an optional UTF-8 string from a C pointer (NULL → `None`). The returned slice is valid for the
/// duration of the call (it aliases the caller's buffer).
unsafe fn opt_str<'a>(ptr: *const c_char) -> Result<Option<&'a str>, Fault> {
    if ptr.is_null() {
        return Ok(None);
    }
    unsafe { CStr::from_ptr(ptr) }
        .to_str()
        .map(Some)
        .map_err(|_| Fault::bad_request("argument was not valid UTF-8"))
}

/// Like [`opt_str`] but NULL is an error.
unsafe fn req_str<'a>(ptr: *const c_char, name: &str) -> Result<&'a str, Fault> {
    unsafe { opt_str(ptr) }?.ok_or_else(|| Fault::bad_request(format!("argument '{}' must not be null", name)))
}

unsafe fn handle_ref<'a>(ptr: *mut DbHandle) -> Result<&'a DbHandle, Fault> {
    unsafe { ptr.as_ref() }.ok_or_else(|| Fault::bad_request("database handle is null"))
}

// ───────────────────────────────── providers ─────────────────────────────────

/// Builds the `@custom` index-provider registry. Features mirror the server's `build_providers`.
fn build_providers() -> Arc<ProviderRegistry> {
    #[allow(unused_mut)]
    let mut reg = ProviderRegistry::new();
    #[cfg(feature = "vector")]
    reg.register(Box::new(marci_vector_index::VectorIndexProvider::new()));
    #[cfg(feature = "fulltext")]
    reg.register(Box::new(marci_fulltext_index::FullTextProvider::new()));
    Arc::new(reg)
}

// ───────────────────────────────── ABI handshake ─────────────────────────────────

/// ABI contract version: the C symbol set + the binary wire format the loader depends on. **Independent of
/// the product/package version** — bump it only when that contract changes incompatibly (a new/renamed
/// symbol, or a [`BINARY_VERSION`](marcidb::BINARY_VERSION) bump). The loader reads this at open and refuses
/// a mismatched native library with a clear message, instead of a cryptic missing-symbol `dlopen` failure.
pub const MARCI_ABI_VERSION: u32 = 4;

/// Returns [`MARCI_ABI_VERSION`]. The first symbol the loader binds — its absence marks a pre-handshake
/// (too old) library.
#[unsafe(no_mangle)]
pub extern "C" fn marci_abi_version() -> u32 {
    MARCI_ABI_VERSION
}

// ───────────────────────────────── lifecycle ─────────────────────────────────

/// Opens (creating the directory if needed) an embedded database at `path`. `options_json` may be NULL or
/// `{}`; recognized keys: `{ "disableFsync": bool }` (fast, durability-unsafe — for ephemeral/test DBs).
///
/// Returns an opaque handle, or NULL on failure (call [`marci_last_error`] for the message). A freshly
/// created DB has an empty schema — apply one via [`marci_sync`] / [`marci_migrate`].
#[unsafe(no_mangle)]
pub extern "C" fn marci_open(path: *const c_char, options_json: *const c_char) -> *mut DbHandle {
    match catch_unwind(AssertUnwindSafe(|| open_inner(path, options_json))) {
        Ok(Ok(handle)) => Box::into_raw(Box::new(handle)),
        Ok(Err(fault)) => {
            set_last_error(fault.message);
            ptr::null_mut()
        }
        Err(panic) => {
            set_last_error(panic_message(panic));
            ptr::null_mut()
        }
    }
}

fn open_inner(path: *const c_char, options_json: *const c_char) -> Result<DbHandle, Fault> {
    let path = unsafe { req_str(path, "path") }?;
    let options = match unsafe { opt_str(options_json) }? {
        Some(s) if !s.trim().is_empty() => parse_options(s)?,
        _ => OpenOptions::default(),
    };

    std::fs::create_dir_all(path)
        .map_err(|e| Fault::internal(format!("cannot create data dir '{}': {}", path, e)))?;

    let db = MarciDB::try_open_with_options(path, &options)
        .map_err(|e| Fault::internal(format!("failed to open database '{}': {:?}", path, e)))?
        .with_providers(build_providers());

    Ok(DbHandle::new(db))
}

fn parse_options(s: &str) -> Result<OpenOptions, Fault> {
    let v: Value = serde_json::from_str(s).map_err(|e| Fault::bad_request(format!("invalid options JSON: {}", e)))?;
    let mut opts = OpenOptions::default();
    if let Some(b) = v.get("disableFsync").and_then(|x| x.as_bool()) {
        opts.disable_fsync = b;
    }
    Ok(opts)
}

/// How long [`marci_close`] waits for work that still holds the database (a request the port's blocking
/// pool was running when the port stopped) before dropping its own reference regardless.
const CLOSE_WAIT: Duration = Duration::from_secs(5);

/// Closes and frees a handle (releasing the underlying storage lock). Stops the maintenance port first (its
/// grace period included), then waits for running backups, so their files are complete and the last
/// reference to the database goes away here. NULL is a no-op.
#[unsafe(no_mangle)]
pub extern "C" fn marci_close(handle: *mut DbHandle) {
    if handle.is_null() {
        return;
    }
    let _ = catch_unwind(AssertUnwindSafe(|| {
        let handle = unsafe { Box::from_raw(handle) };
        handle.stop_listener();
        let jobs: Vec<_> = handle.jobs.lock().unwrap_or_else(PoisonError::into_inner).drain().collect();
        for (_, job) in jobs {
            let _ = job.join();
        }
        let deadline = Instant::now() + CLOSE_WAIT;
        while Arc::strong_count(&handle.db) > 1 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        drop(handle);
    }));
}

/// Message of the most recent [`marci_open`] that returned NULL (NULL if none). Owned by the library —
/// **do not** free it, and copy it before the next FFI call on this thread.
#[unsafe(no_mangle)]
pub extern "C" fn marci_last_error() -> *const c_char {
    LAST_ERROR.with(|e| e.borrow().as_ref().map_or(ptr::null(), |c| c.as_ptr()))
}

/// Frees a string returned by any `marci_*` call. NULL is a no-op.
#[unsafe(no_mangle)]
pub extern "C" fn marci_free_string(ptr: *mut c_char) {
    if ptr.is_null() {
        return;
    }
    unsafe { drop(CString::from_raw(ptr)) };
}

// ───────────────────────────────── data ops ─────────────────────────────────

/// Executes one operation. `op_json` is either a single `{ model, action, … }` object (search-capable,
/// own transaction) or an array of such objects (atomic transaction — same semantics as the server's
/// `$transaction`; no `$near`/`$search` inside). Returns the result envelope.
#[unsafe(no_mangle)]
pub extern "C" fn marci_exec(handle: *mut DbHandle, op_json: *const c_char) -> *mut c_char {
    run(|| {
        let h = unsafe { handle_ref(handle) }?;
        let input = unsafe { req_str(op_json, "op_json") }?;
        let value: Value =
            serde_json::from_str(input).map_err(|e| Fault::bad_request(format!("invalid op JSON: {}", e)))?;
        exec_value(&h.read(), value)
    })
}

fn exec_value(db: &MarciDB, value: Value) -> Result<Value, Fault> {
    match value {
        Value::Array(ops) => match execute_batch(db, &ops) {
            Ok(results) => Ok(Value::Array(results)),
            Err(e) => Err(Fault { kind: e.kind(), field: e.field().map(str::to_string), message: e.to_string() }),
        },
        obj @ Value::Object(_) => execute_op(db, &obj).map_err(op_fault),
        _ => Err(Fault::bad_request("operation must be a JSON object or an array of operations")),
    }
}

// ───────────────────────────────── binary read path ─────────────────────────────────

/// Executes a single read op (`findMany`/`findFirst`) and returns the result set as a **binary** buffer,
/// bypassing the JSON envelope (and the Rust-side double-serialize) for the hot read path. The op JSON is
/// the same `{ model, action, query }` shape `marci_exec` takes.
///
/// Returns a heap buffer the caller must release with [`marci_free_buffer`], framed as:
///
/// ```text
/// [u32 n_le][n bytes]      where the n bytes are: [u8 status][payload]
///   status 0 = ok          payload = binary result buffer ([u8 version][u32 row_count][rows…])
///   status 1 = err         payload = UTF-8 error message
///   status 2 = unsupported  payload = empty  → caller should fall back to the JSON path (marci_exec)
/// ```
///
/// A NULL return means allocation/`CString`-style failure could not even build a buffer (out of memory);
/// callers treat NULL as "fall back to JSON".
#[unsafe(no_mangle)]
pub extern "C" fn marci_query_binary(handle: *mut DbHandle, op_json: *const c_char) -> *mut u8 {
    match catch_unwind(AssertUnwindSafe(|| query_binary_inner(handle, op_json))) {
        Ok(Ok(QueryBinaryOutcome::Supported(bytes))) => into_framed_buffer(0, &bytes),
        Ok(Ok(QueryBinaryOutcome::Unsupported)) => into_framed_buffer(2, &[]),
        Ok(Err(fault)) => into_framed_buffer(1, fault.message.as_bytes()),
        Err(panic) => into_framed_buffer(1, panic_message(panic).as_bytes()),
    }
}

fn query_binary_inner(handle: *mut DbHandle, op_json: *const c_char) -> Result<QueryBinaryOutcome, Fault> {
    let h = unsafe { handle_ref(handle) }?;
    let input = unsafe { req_str(op_json, "op_json") }?;
    let value: Value =
        serde_json::from_str(input).map_err(|e| Fault::bad_request(format!("invalid op JSON: {}", e)))?;
    execute_query_binary(&h.read(), &value).map_err(op_fault)
}

/// Frames `(status, payload)` into a length-prefixed heap buffer owned by the caller (see
/// [`marci_query_binary`]). The buffer is a boxed slice with capacity == length, so [`marci_free_buffer`]
/// can reclaim it from `(ptr, len)` alone.
fn into_framed_buffer(status: u8, payload: &[u8]) -> *mut u8 {
    let n = 1 + payload.len();
    let mut buf = Vec::with_capacity(4 + n);
    buf.extend_from_slice(&(n as u32).to_le_bytes());
    buf.push(status);
    buf.extend_from_slice(payload);
    Box::into_raw(buf.into_boxed_slice()) as *mut u8
}

/// Frees a buffer returned by [`marci_query_binary`]. `len` is the buffer's total length (`4 + n`, which the
/// caller computes from the `u32` frame header). NULL is a no-op.
#[unsafe(no_mangle)]
pub extern "C" fn marci_free_buffer(ptr: *mut u8, len: usize) {
    if ptr.is_null() {
        return;
    }
    unsafe { drop(Box::from_raw(ptr::slice_from_raw_parts_mut(ptr, len))) };
}

/// The engine classifies its own failures (`OpError::kind`): a constraint (`unique`, `foreign_key`, `restrict`,
/// `duplicate_id`), `not_found`, `bad_request`, or `internal` for a storage fault.
fn op_fault(e: OpError) -> Fault {
    Fault { kind: e.kind(), field: e.field().map(str::to_string), message: e.to_string() }
}

// ───────────────────────────────── schema / admin ─────────────────────────────────

/// Declarative schema sync (`$sync`): `schema_text` is `.marci` source; the engine diffs it against the
/// stored schema and applies the difference. Creates models on first sync. Mirrors the server's `$sync`.
#[unsafe(no_mangle)]
pub extern "C" fn marci_sync(handle: *mut DbHandle, schema_text: *const c_char) -> *mut c_char {
    run(|| {
        let h = unsafe { handle_ref(handle) }?;
        let schema_text = unsafe { req_str(schema_text, "schema_text") }?;

        let mut db = h.write();
        let mut new_schema = try_parse_schema(schema_text).map_err(|e| Fault::bad_request(e.to_string()))?;
        marcidb_schema::reconcile(&mut new_schema, &db.schema);
        let ops = marcidb_schema::diff(&db.schema, &new_schema).map_err(|e| Fault::bad_request(e.to_string()))?;
        db.commit_schema(new_schema, &ops).map_err(migrate_fault)?;
        Ok(Value::Null)
    })
}

/// Imperative migration (`$migrate`): `migration_text` is `.march` action source; laid onto the current
/// snapshot and applied. Mirrors the server's `$migrate`. Not idempotent on its own — see
/// [`marci_migrate_apply`] for the safe-on-startup variant.
#[unsafe(no_mangle)]
pub extern "C" fn marci_migrate(handle: *mut DbHandle, migration_text: *const c_char) -> *mut c_char {
    run(|| {
        let h = unsafe { handle_ref(handle) }?;
        let migration_text = unsafe { req_str(migration_text, "migration_text") }?;
        apply_migration_text(&mut h.write(), migration_text)?;
        Ok(Value::Null)
    })
}

/// Applies one migration's `.march` actions to the DB: evolve the current snapshot, derive the physical
/// ops, and commit. Shared by [`marci_migrate`] and [`marci_migrate_apply`].
fn apply_migration_text(db: &mut MarciDB, migration_text: &str) -> Result<(), Fault> {
    let cur = serialize_snapshot(&db.schema);
    let new_text = marcidb_schema::evolve(&cur, migration_text).map_err(|e| Fault::bad_request(e.to_string()))?;
    let new_schema = parse_snapshot(&new_text).map_err(|e| Fault::bad_request(e.to_string()))?;
    let ops = marcidb_schema::migration_ops(migration_text).map_err(|e| Fault::bad_request(e.to_string()))?;
    db.commit_schema(new_schema, &ops).map_err(migrate_fault)
}

/// Normalizes snapshot text to its canonical form (parse → re-serialize), so two snapshots of the same
/// schema compare equal regardless of incidental formatting. Empty/blank text → empty string.
fn canon_snapshot(text: &str) -> Result<String, Fault> {
    if text.trim().is_empty() {
        return Ok(String::new());
    }
    let schema = parse_snapshot(text).map_err(|e| Fault::internal(format!("corrupt snapshot: {}", e)))?;
    Ok(serialize_snapshot(&schema))
}

/// Idempotent, drift-aware migrator (the embedded equivalent of `marci-migrate plan` + apply over HTTP).
/// `migrations_json` is a JSON array of `.march` file contents **in order**. Finds where the DB's current
/// schema sits in the history (by canonical-snapshot match), then applies only the migrations after that
/// point in a single commit. Returns `{ "applied": <n>, "total": <n> }`.
///
/// * A fresh DB applies the whole history; an up-to-date DB applies nothing; a newly-added migration
///   applies incrementally — so it is safe to call on every startup.
/// * If the DB's schema matches no point in the history, it errors (`bad_request`, "drift") rather than
///   guessing — the DB was changed outside these migrations.
#[unsafe(no_mangle)]
pub extern "C" fn marci_migrate_apply(handle: *mut DbHandle, migrations_json: *const c_char) -> *mut c_char {
    run(|| {
        let h = unsafe { handle_ref(handle) }?;
        let input = unsafe { req_str(migrations_json, "migrations_json") }?;
        let migrations: Vec<String> = serde_json::from_str(input)
            .map_err(|e| Fault::bad_request(format!("migrations must be a JSON array of strings: {}", e)))?;
        let mut db = h.write();

        // A fresh DB (no models yet) is the empty baseline — matches `marci-migrate`'s replay-from-empty.
        let current = if db.schema.models.is_empty() {
            String::new()
        } else {
            canon_snapshot(&serialize_snapshot(&db.schema))?
        };

        // Index of the first un-applied migration: replay the history until its cumulative snapshot
        // matches the DB's current snapshot (empty DB → start at 0, apply everything).
        let start = if current.is_empty() {
            0
        } else {
            let mut cumulative = String::new();
            let mut found = None;
            for (i, text) in migrations.iter().enumerate() {
                cumulative = marcidb_schema::evolve(&cumulative, text)
                    .map_err(|e| Fault::bad_request(format!("corrupt migration at index {}: {}", i, e)))?;
                if canon_snapshot(&cumulative)? == current {
                    found = Some(i + 1);
                    break;
                }
            }
            found.ok_or_else(|| {
                Fault::bad_request(
                    "the database schema matches no point in the migration history (drift) — \
                     it was changed outside these migrations"
                        .to_string(),
                )
            })?
        };

        // Apply the unapplied tail one migration at a time — matching the stepwise replay above, so the
        // resulting snapshot lands exactly on a history point (a single concatenated commit can canonicalize
        // differently and would then read as drift on the next run).
        for text in &migrations[start..] {
            let text = text.trim();
            if !text.is_empty() {
                apply_migration_text(&mut db, text)?;
            }
        }
        Ok(json!({ "applied": migrations.len() - start, "total": migrations.len() }))
    })
}

/// Returns the current materialized schema snapshot text (the `data` field is the snapshot string).
#[unsafe(no_mangle)]
pub extern "C" fn marci_snapshot(handle: *mut DbHandle) -> *mut c_char {
    run(|| {
        let h = unsafe { handle_ref(handle) }?;
        Ok(Value::String(serialize_snapshot(&h.read().schema)))
    })
}

/// Rebuilds every model's `@custom` indexes and `@unique(<name>)` groups from current data. Returns `{ ok, indexed: <tree count> }`.
#[unsafe(no_mangle)]
pub extern "C" fn marci_reindex_all(handle: *mut DbHandle) -> *mut c_char {
    run(|| {
        let h = unsafe { handle_ref(handle) }?;
        let db = h.read();
        let mut total = 0usize;
        for entity in db.schema.models.iter() {
            total += db.reindex_entity(entity).map_err(reindex_fault)?;
        }
        Ok(json!({ "ok": true, "indexed": total }))
    })
}

// ───────────────────────────────── backup / restore ─────────────────────────────────

/// Starts a consistent backup of the whole database into `path` (a `.marcibin` file, written as
/// `<path>.tmp` and renamed when complete). Returns `{ "job": <id> }` once the snapshot point is fixed;
/// the copy runs on a native thread — poll it with [`marci_backup_poll`]. Reads and writes continue while
/// it runs; schema changes wait for it. A failure to take the snapshot is returned here; a failure of
/// the copy is reported by the poll.
#[unsafe(no_mangle)]
pub extern "C" fn marci_backup_start(handle: *mut DbHandle, path: *const c_char) -> *mut c_char {
    run(|| {
        let h = unsafe { handle_ref(handle) }?;
        let path = unsafe { req_str(path, "path") }?.to_string();

        // `canopydb::Transaction` is `!Send`: the thread opens the snapshot itself, and this call waits
        // until it has, so the snapshot point is fixed when the call returns.
        let db = Arc::clone(&h.db);
        let (started_tx, started_rx) = mpsc::channel::<Result<(), String>>();
        let job = std::thread::Builder::new()
            .name("marci-backup".to_string())
            .spawn(move || {
                catch_unwind(AssertUnwindSafe(|| {
                    // The lock is held only to take the snapshot; the copy runs without it, so a schema
                    // change may proceed meanwhile (the snapshot is isolated from it). `db` itself stays
                    // alive until the copy is done, which is what `marci_close` waits for.
                    let snapshot = {
                        let guard = db.read().unwrap_or_else(PoisonError::into_inner);
                        match guard.backup_begin() {
                            Ok(snapshot) => snapshot,
                            Err(e) => {
                                let _ = started_tx.send(Err(e.to_string()));
                                return Err(e.to_string());
                            }
                        }
                    };
                    let _ = started_tx.send(Ok(()));
                    snapshot.write_to_file(&path).map_err(|e| e.to_string())
                }))
                .unwrap_or_else(|panic| Err(panic_message(panic)))
            })
            .map_err(|e| Fault::internal(format!("cannot start the backup thread: {}", e)))?;

        match started_rx.recv() {
            Ok(Ok(())) => {}
            Ok(Err(message)) => {
                let _ = job.join();
                return Err(Fault::internal(message));
            }
            // The thread ended without reporting: it failed before the snapshot was taken.
            Err(_) => {
                let message = job.join().map_or_else(panic_message, |r| r.err().unwrap_or_default());
                return Err(Fault::internal(format!("backup failed to start: {}", message)));
            }
        }

        let id = h.next_job.fetch_add(1, Ordering::Relaxed);
        h.jobs.lock().unwrap_or_else(PoisonError::into_inner).insert(id, job);
        Ok(json!({ "job": id }))
    })
}

/// Reports a backup started by [`marci_backup_start`]: `{ "state": "running" }`, or once finished
/// `{ "state": "done", "bytes", "trees", "entries", "schemaVersion", "createdAt" }` — or an `internal`
/// error envelope if the copy failed. A finished job is reported once and forgotten; an unknown id is a
/// `bad_request`.
#[unsafe(no_mangle)]
pub extern "C" fn marci_backup_poll(handle: *mut DbHandle, job: u64) -> *mut c_char {
    run(|| {
        let h = unsafe { handle_ref(handle) }?;
        let finished = {
            let mut jobs = h.jobs.lock().unwrap_or_else(PoisonError::into_inner);
            match jobs.get(&job) {
                None => return Err(Fault::bad_request(format!("no backup job {}", job))),
                Some(thread) if !thread.is_finished() => return Ok(json!({ "state": "running" })),
                Some(_) => jobs.remove(&job).expect("the job was just found"),
            }
        };
        let info = finished.join().unwrap_or_else(|panic| Err(panic_message(panic))).map_err(Fault::internal)?;
        let mut data = info.to_json();
        data["state"] = json!("done");
        Ok(data)
    })
}

/// Restores the `.marcibin` file at `backup_path` into the directory `dir` and opens it — the startup-time
/// alternative to [`marci_open`]. `options_json` may be NULL or `{}`; recognized keys:
/// `{ "disableFsync": bool, "overwrite": bool }`. Without `overwrite`, a `dir` that already holds a
/// database is refused; with it, that database is replaced — but never while it is open (by this
/// process or another). Returns a handle, or NULL with the message in [`marci_last_error`].
#[unsafe(no_mangle)]
pub extern "C" fn marci_restore(dir: *const c_char, backup_path: *const c_char, options_json: *const c_char) -> *mut DbHandle {
    match catch_unwind(AssertUnwindSafe(|| restore_inner(dir, backup_path, options_json))) {
        Ok(Ok(handle)) => Box::into_raw(Box::new(handle)),
        Ok(Err(fault)) => {
            set_last_error(fault.message);
            ptr::null_mut()
        }
        Err(panic) => {
            set_last_error(panic_message(panic));
            ptr::null_mut()
        }
    }
}

fn restore_inner(dir: *const c_char, backup_path: *const c_char, options_json: *const c_char) -> Result<DbHandle, Fault> {
    let dir = unsafe { req_str(dir, "dir") }?;
    let backup_path = unsafe { req_str(backup_path, "backup_path") }?;
    let mut options = RestoreOptions::default();
    if let Some(s) = unsafe { opt_str(options_json) }?.filter(|s| !s.trim().is_empty()) {
        options.open = parse_options(s)?;
        let v: Value = serde_json::from_str(s).map_err(|e| Fault::bad_request(format!("invalid options JSON: {}", e)))?;
        options.overwrite = v.get("overwrite").and_then(Value::as_bool).unwrap_or(false);
    }

    let (db, _) = MarciDB::restore_from_file(dir, backup_path, &options)
        .map_err(|e| Fault::internal(format!("cannot restore '{}' into '{}': {}", backup_path, dir, e)))?;
    Ok(DbHandle::new(db.with_providers(build_providers())))
}

// ───────────────────────────────── maintenance port ─────────────────────────────────

/// Serves the server's HTTP API for this database on a local port: `/<name>/…` answers every route but the
/// ones that would create, drop or replace a database (those are 400 — the app owns this one). `options_json`:
/// `{ "port": u16, "host"?: string, "token"?: string, "name": string, "logRequests"?: bool }`; port 0 picks
/// a free one. The host defaults to `127.0.0.1`; any non-loopback host needs a token. Binds before
/// returning `{ "port": <bound>, "host": "<ip>" }`; a bind failure, a second listen on the same handle or a
/// library built without the `http` feature is a `bad_request`.
#[unsafe(no_mangle)]
pub extern "C" fn marci_listen(handle: *mut DbHandle, options_json: *const c_char) -> *mut c_char {
    run(|| {
        let h = unsafe { handle_ref(handle) }?;
        let options = unsafe { req_str(options_json, "options_json") }?;
        listen(h, options)
    })
}

#[cfg(feature = "http")]
fn listen(h: &DbHandle, options: &str) -> Result<Value, Fault> {
    let options = port::parse_options(options)?;
    let mut slot = h.listener.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(running) = slot.as_ref() {
        return Err(Fault::bad_request(format!("this database already listens on port {} — one port per database; stop it first", running.port)));
    }
    let host = options.host;
    let listener = port::Listener::start(Arc::clone(&h.db), options)?;
    let data = json!({ "port": listener.port, "host": host.to_string() });
    *slot = Some(listener);
    Ok(data)
}

#[cfg(not(feature = "http"))]
fn listen(_: &DbHandle, _: &str) -> Result<Value, Fault> {
    Err(Fault::bad_request("this library was built without http (the `http` feature of marcidb-ffi) — no maintenance port"))
}

/// Stops the port started by [`marci_listen`]: no new connections, in-flight requests get the grace period
/// (5 s), then the rest are aborted. Blocks meanwhile. Returns `{ "stopped": bool }` (false when none ran).
#[unsafe(no_mangle)]
pub extern "C" fn marci_listen_stop(handle: *mut DbHandle) -> *mut c_char {
    run(|| {
        let h = unsafe { handle_ref(handle) }?;
        Ok(json!({ "stopped": h.stop_listener() }))
    })
}

// ───────────────────────────────── watches ─────────────────────────────────

/// Watches the read `op_json` (`{ model, action, query }` — `findMany`, `findFirst`, `count`, `aggregate`)
/// under `id`, replacing this handle's watch of that id: from now on every commit that may change the
/// op's result puts `id` into the next [`marci_watch_poll`]. Returns NULL, or an error envelope (`{"ok":
/// false,"error","kind"}`: a write op or a bad query is `bad_request`, an unknown model `not_found`) the
/// caller frees with [`marci_free_string`].
#[unsafe(no_mangle)]
pub extern "C" fn marci_watch(handle: *mut DbHandle, id: u64, op_json: *const c_char) -> *mut c_char {
    let outcome = catch_unwind(AssertUnwindSafe(|| -> Result<(), Fault> {
        let h = unsafe { handle_ref(handle) }?;
        let input = unsafe { req_str(op_json, "op_json") }?;
        let op: Value = serde_json::from_str(input).map_err(|e| Fault::bad_request(format!("invalid op JSON: {}", e)))?;
        h.read().watch(&h.watcher, id, &op).map_err(op_fault)
    }));
    match outcome {
        Ok(Ok(())) => ptr::null_mut(),
        Ok(Err(fault)) => into_c_string(err_envelope(&fault)),
        Err(panic) => into_c_string(err_envelope(&Fault::internal(panic_message(panic)))),
    }
}

/// Stops this handle's watch `id` (an unknown id is a no-op).
#[unsafe(no_mangle)]
pub extern "C" fn marci_unwatch(handle: *mut DbHandle, id: u64) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if let Ok(h) = unsafe { handle_ref(handle) } {
            h.read().unwatch(&h.watcher, id);
        }
    }));
}

/// The ids of this handle's watches whose results may have changed since the last poll, each once, as a
/// JSON array (`[7,9]`, not an envelope; `[]` for a NULL handle). Never blocks on a commit. Free it with
/// [`marci_free_string`].
#[unsafe(no_mangle)]
pub extern "C" fn marci_watch_poll(handle: *mut DbHandle) -> *mut c_char {
    let ids = catch_unwind(AssertUnwindSafe(|| match unsafe { handle_ref(handle) } {
        Ok(h) => h.watcher.take_changed(),
        Err(_) => Vec::new(),
    }))
    .unwrap_or_default();
    into_c_string(json!(ids).to_string())
}

fn migrate_fault(e: MigrateApplyError) -> Fault {
    match e {
        MigrateApplyError::Storage(_) => Fault::internal(format!("{:?}", e)),
        _ => Fault::bad_request(format!("{}", e)),
    }
}

fn reindex_fault(e: ReindexError) -> Fault {
    match &e {
        ReindexError::Storage(_) | ReindexError::Provider(ProviderError::Storage(_)) => Fault::internal(e.to_string()),
        _ => Fault::bad_request(e.to_string()),
    }
}

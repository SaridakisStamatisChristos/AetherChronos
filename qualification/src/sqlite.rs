//! Only the qualification binary links to the platform SQLite library.
use std::ffi::{c_char, c_int, c_void, CStr, CString};
use std::ptr::null_mut;

type Handle = *mut c_void;
#[cfg_attr(windows, link(name = "winsqlite3", kind = "raw-dylib"))]
#[cfg_attr(unix, link(name = "sqlite3"))]
extern "C" {
    fn sqlite3_open(name: *const c_char, db: *mut Handle) -> c_int;
    fn sqlite3_close(db: Handle) -> c_int;
    fn sqlite3_libversion() -> *const c_char;
    fn sqlite3_prepare_v2(
        db: Handle,
        sql: *const c_char,
        n: c_int,
        stmt: *mut Handle,
        tail: *mut *const c_char,
    ) -> c_int;
    fn sqlite3_bind_int64(stmt: Handle, i: c_int, val: i64) -> c_int;
    fn sqlite3_bind_blob(
        stmt: Handle,
        i: c_int,
        bytes: *const c_void,
        len: c_int,
        destructor: Option<unsafe extern "C" fn(Handle)>,
    ) -> c_int;
    fn sqlite3_step(stmt: Handle) -> c_int;
    fn sqlite3_column_bytes(stmt: Handle, col: c_int) -> c_int;
    fn sqlite3_column_blob(stmt: Handle, col: c_int) -> *const u8;
    fn sqlite3_reset(stmt: Handle) -> c_int;
    fn sqlite3_clear_bindings(stmt: Handle) -> c_int;
    fn sqlite3_finalize(stmt: Handle) -> c_int;
}
pub struct Db(Handle);
pub struct Stmt<'a>(Handle, std::marker::PhantomData<&'a Db>);
impl Drop for Db {
    fn drop(&mut self) {
        unsafe {
            sqlite3_close(self.0);
        }
    }
}
impl Drop for Stmt<'_> {
    fn drop(&mut self) {
        unsafe {
            sqlite3_finalize(self.0);
        }
    }
}

impl Db {
    pub fn open(path: &str) -> Self {
        let path = CString::new(path).unwrap();
        let mut db = null_mut();
        unsafe {
            assert_eq!(sqlite3_open(path.as_ptr(), &mut db), 0);
        }
        let db = Db(db);
        assert_eq!(
            db.prepare("PRAGMA journal_mode=DELETE").read(),
            b"delete".to_vec()
        );
        db.prepare("PRAGMA synchronous=FULL").run();
        assert_eq!(db.prepare("PRAGMA synchronous").read(), b"2".to_vec());
        db
    }
    pub fn version() -> String {
        unsafe {
            CStr::from_ptr(sqlite3_libversion())
                .to_string_lossy()
                .into_owned()
        }
    }
    pub fn prepare(&self, sql: &str) -> Stmt<'_> {
        let sql = CString::new(sql).unwrap();
        let mut stmt = null_mut();
        unsafe {
            assert_eq!(
                sqlite3_prepare_v2(self.0, sql.as_ptr(), -1, &mut stmt, null_mut()),
                0
            );
        }
        assert!(!stmt.is_null());
        Stmt(stmt, std::marker::PhantomData)
    }
}
impl Stmt<'_> {
    pub fn run(&mut self) {
        unsafe {
            assert_eq!(sqlite3_step(self.0), 101);
            assert_eq!(sqlite3_reset(self.0), 0);
        }
    }
    pub fn insert(&mut self, k: u64) {
        let value = k.to_le_bytes();
        unsafe {
            assert_eq!(sqlite3_bind_int64(self.0, 1, k as i64), 0);
            // SQLITE_STATIC: release binding before the local array goes out of scope.
            let bind = sqlite3_bind_blob(self.0, 2, value.as_ptr().cast(), 8, None);
            let step = sqlite3_step(self.0);
            let reset = sqlite3_reset(self.0);
            let clear = sqlite3_clear_bindings(self.0);
            assert_eq!((bind, step, reset, clear), (0, 101, 0, 0));
        }
    }
    fn read(&mut self) -> Vec<u8> {
        unsafe {
            assert_eq!(sqlite3_step(self.0), 100);
            let ptr = sqlite3_column_blob(self.0, 0);
            let len = sqlite3_column_bytes(self.0, 0);
            assert!(!ptr.is_null() && len > 0);
            let result = std::slice::from_raw_parts(ptr, len as usize).to_vec();
            assert_eq!(sqlite3_reset(self.0), 0);
            result
        }
    }
    pub fn get(&mut self, k: u64) -> Vec<u8> {
        unsafe {
            assert_eq!(sqlite3_bind_int64(self.0, 1, k as i64), 0);
        }
        self.read()
    }
}

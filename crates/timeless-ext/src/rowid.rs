//! Rowids for virtual-table rows that SQLite can merge across scans.
//!
//! SQLite plans an `OR` across two columns of a virtual table as a
//! MULTI-INDEX OR: one scan per branch, merged and deduplicated by rowid. A
//! rowid must therefore name the same row in every scan of one statement. A
//! scan position does not (#230, #261). A row's content does, numbered by
//! occurrence so that identical rows stay distinct: identical rows match the
//! same branches and are met in the same relative order in each scan.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::hash::{Hash, Hasher};

#[derive(Default)]
pub(crate) struct ContentRowids {
    seen: RefCell<HashMap<u64, u64>>,
    current: Cell<Option<i64>>,
}

impl ContentRowids {
    /// A new scan: occurrences restart.
    pub(crate) fn reset(&mut self) {
        self.seen.get_mut().clear();
        self.current.set(None);
    }

    /// The cursor moved to another row.
    pub(crate) fn advance(&self) {
        self.current.set(None);
    }

    /// The current row's rowid, from its content. Repeated calls for one row
    /// return the same rowid.
    pub(crate) fn rowid(&self, content: impl Hash) -> i64 {
        if let Some(rowid) = self.current.get() {
            return rowid;
        }
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        content.hash(&mut hasher);
        let hash = hasher.finish();
        let occurrence = {
            let mut seen = self.seen.borrow_mut();
            let count = seen.entry(hash).or_insert(0);
            *count += 1;
            *count - 1
        };
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        (hash, occurrence).hash(&mut hasher);
        let rowid = hasher.finish() as i64;
        self.current.set(Some(rowid));
        rowid
    }
}

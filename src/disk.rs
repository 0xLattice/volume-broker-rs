use super::*;
use lattice_cashew::validate_entry;
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params, params_from_iter};
use std::{
    path::Path,
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
const COMPLETE: &str = "vm.entry_count = (SELECT COUNT(*) FROM volume_entries manifest_members WHERE manifest_members.root = vm.root) AND EXISTS (SELECT 1 FROM volume_entries root_member WHERE root_member.root = vm.root AND root_member.cid = vm.root)";
const SCHEMA: [(&str, &str, &str); 7] = [
    (
        "table",
        "cas_data",
        "CREATE TABLE cas_data (cid TEXT PRIMARY KEY, data BLOB NOT NULL)",
    ),
    (
        "table",
        "volume_metadata",
        "CREATE TABLE volume_metadata (root TEXT PRIMARY KEY, entry_count INTEGER NOT NULL CHECK (typeof(entry_count) = 'integer' AND entry_count > 0))",
    ),
    (
        "table",
        "volume_entries",
        "CREATE TABLE volume_entries (root TEXT NOT NULL REFERENCES volume_metadata(root) ON DELETE CASCADE, cid TEXT NOT NULL REFERENCES cas_data(cid), PRIMARY KEY (root, cid))",
    ),
    (
        "table",
        "retained_roots",
        "CREATE TABLE retained_roots (scope TEXT NOT NULL, root TEXT NOT NULL, PRIMARY KEY (scope, root))",
    ),
    (
        "index",
        "idx_ve_cid",
        "CREATE INDEX idx_ve_cid ON volume_entries(cid)",
    ),
    (
        "index",
        "idx_ve_root",
        "CREATE INDEX idx_ve_root ON volume_entries(root)",
    ),
    (
        "index",
        "idx_retained_roots_root",
        "CREATE INDEX idx_retained_roots_root ON retained_roots(root)",
    ),
];
/// Leases come and go in the same pages, which are copied from the log once a
/// checkpoint: at SQLite's own 1,000 pages they are written more often.
const CHECKPOINT_FRAMES: i32 = 10_000;
/// When a write-ahead log restarts, its file is cut back to one automatic
/// checkpoint's worth. Overlapping reads keep a log from restarting, and
/// without this its file keeps the largest size it ever had.
pub fn limit_log(db: &Connection) -> Result<(), rusqlite::Error> {
    let frames: i64 = db.query_row("PRAGMA wal_autocheckpoint", [], |r| r.get(0))?;
    let page: i64 = db.query_row("PRAGMA page_size", [], |r| r.get(0))?;
    db.query_row(
        &format!("PRAGMA journal_size_limit={}", frames * page),
        [],
        |_| Ok(()),
    )
}
/// SQLite schema v2 is interoperable with the pinned Swift VolumeBroker.
/// Writes are serialized; a separate read-only WAL connection serves committed snapshots.
/// Every write is one transaction, on the disk when it returns, but for
/// leases (`store_leased`, `release_leases`) and `store_unsettled`.
pub struct DiskBroker {
    near: Option<Arc<dyn VolumeBroker>>,
    far: Option<Arc<dyn VolumeBroker>>,
    connection: Mutex<Connection>,
    reader: Mutex<Connection>,
    refused: AtomicBool,
}
impl DiskBroker {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, Error> {
        Self::with_tiers(path, None, None)
    }
    pub fn with_tiers(
        path: impl AsRef<Path>,
        near: Option<Arc<dyn VolumeBroker>>,
        far: Option<Arc<dyn VolumeBroker>>,
    ) -> Result<Self, Error> {
        let path = path.as_ref();
        let mut db = Connection::open(path)?;
        db.busy_timeout(Duration::from_secs(30))?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let version: i64 = tx.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        if version != 2 {
            let count: i64 = tx.query_row(
                "SELECT COUNT(*) FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%'",
                [],
                |r| r.get(0),
            )?;
            if version != 0 || count != 0 {
                return Err(Error::MigrationRequired {
                    found: version,
                    required: 2,
                });
            }
            for (_, _, sql) in SCHEMA {
                tx.execute_batch(sql)?;
            }
            tx.execute_batch("PRAGMA user_version=2")?;
        }
        validate_schema(&tx)?;
        tx.commit()?;
        db.execute_batch("PRAGMA foreign_keys=ON; PRAGMA synchronous=FULL;")?;
        let journal: String = db.query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))?;
        if !journal.eq_ignore_ascii_case("wal") {
            return Err(Error::InconsistentState("WAL unavailable"));
        }
        let foreign_keys: i64 = db.query_row("PRAGMA foreign_keys", [], |r| r.get(0))?;
        let sync: i64 = db.query_row("PRAGMA synchronous", [], |r| r.get(0))?;
        if foreign_keys != 1 || sync != 2 {
            return Err(Error::InconsistentState(
                "durability or foreign key enforcement unavailable",
            ));
        }
        db.busy_timeout(Duration::from_secs(5))?;
        db.execute_batch("PRAGMA cache_size=-65536; PRAGMA mmap_size=268435456; PRAGMA temp_store=MEMORY; BEGIN IMMEDIATE; COMMIT;")?;
        db.query_row(
            &format!("PRAGMA wal_autocheckpoint={CHECKPOINT_FRAMES}"),
            [],
            |_| Ok(()),
        )?;
        limit_log(&db)?;
        db.set_prepared_statement_cache_capacity(64);
        // SQLite's own checkpoints, but for one thing: it
        // says nothing of a disk that refuses one.
        db.wal_hook(Some(|wal, frames| {
            if frames < CHECKPOINT_FRAMES {
                return Ok(());
            }
            match wal.checkpoint() {
                Err(e) if e.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy) => {
                    Ok(())
                }
                done => done,
            }
        }));
        let reader = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        reader.busy_timeout(Duration::from_secs(5))?;
        reader.execute_batch("PRAGMA foreign_keys=ON; PRAGMA cache_size=-16384;")?;
        Ok(Self {
            near,
            far,
            connection: Mutex::new(db),
            reader: Mutex::new(reader),
            refused: AtomicBool::new(false),
        })
    }
    /// A stable local content view. BEGIN alone is deferred; the first SELECT
    /// fixes the WAL end mark before returning, even before the first fetch.
    /// Dropping the snapshot releases its read transaction. Writers continue;
    /// callers must bound snapshot count/lifetime to bound retained WAL history.
    /// Stable lexicographic page of one scope, without loading its full set.
    pub fn retained_roots_page(
        &self,
        scope: &str,
        after: &str,
        limit: u32,
    ) -> Result<Roots, Error> {
        let db = self.reader.lock().unwrap();
        Ok(db
            .prepare(
                "SELECT root FROM retained_roots WHERE scope=?1 AND root>?2 ORDER BY root LIMIT ?3",
            )?
            .query_map(params![scope, after, limit], |row| row.get(0))?
            .collect::<Result<_, _>>()?)
    }
    /// Page the union of scopes sharing an exact byte prefix.
    pub fn retained_prefix_roots_page(
        &self,
        prefix: &str,
        after: &str,
        limit: u32,
    ) -> Result<Roots, Error> {
        // Prefixes here are protocol/storage scope strings. Compute a Unicode
        // scalar successor to use the scope primary-key range, not a table scan.
        let mut upper = prefix.to_owned();
        let mut last = upper
            .pop()
            .ok_or(Error::InconsistentState("empty scope prefix"))? as u32;
        last += 1;
        if (0xd800..=0xdfff).contains(&last) {
            last = 0xe000;
        }
        let last = char::from_u32(last)
            .ok_or(Error::InconsistentState("scope prefix has no successor"))?;
        upper.push(last);
        let db = self.reader.lock().unwrap();
        Ok(db.prepare("SELECT DISTINCT root FROM retained_roots WHERE scope>=?1 AND scope<?2 AND root>?3 ORDER BY root LIMIT ?4")?
            .query_map(params![prefix, upper, after, limit], |row| row.get(0))?
            .collect::<Result<_, _>>()?)
    }
    pub fn read_snapshot(&self) -> Result<DiskReadSnapshot, Error> {
        let reader = self.reader.lock().unwrap();
        let path = reader
            .path()
            .ok_or(Error::InconsistentState("missing database path"))?;
        let db = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        db.busy_timeout(Duration::from_secs(5))?;
        db.execute_batch("PRAGMA query_only=ON; PRAGMA cache_size=-1024; BEGIN DEFERRED;")?;
        let _: Option<String> = db
            .query_row("SELECT cid FROM cas_data LIMIT 1", [], |r| r.get(0))
            .optional()?;
        Ok(DiskReadSnapshot {
            reader: Mutex::new(db),
        })
    }
    /// Fold committed WAL pages into the database; stores are already durable without it.
    pub fn checkpoint(&self) -> Result<(), Error> {
        self.connection
            .lock()
            .unwrap()
            .execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")?;
        Ok(())
    }
    /// One transaction. `Order` does not wait for the disk: a power loss may
    /// take the latest of those, each whole. `Disk` waits until what it wrote,
    /// and every commit before it, is there. A transaction that changes
    /// nothing waits for nothing, so content a lease stored is safe once a
    /// lasting scope has taken it over, not once it is stored again.
    ///
    /// After a commit the disk refused, what it holds of the ones before is
    /// not known, and a later sync that succeeds does not tell: no write is
    /// taken until the store is opened again.
    fn commit<T>(
        &self,
        wait: Wait,
        write: impl FnOnce(&Connection) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let mut db = self.connection.lock().unwrap();
        if self.refused.load(Ordering::Relaxed) {
            return Err(Error::InconsistentState("the disk refused a write"));
        }
        db.execute_batch(match wait {
            Wait::Disk => "PRAGMA synchronous=FULL",
            Wait::Order => "PRAGMA synchronous=NORMAL",
        })?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let value = write(&tx)?;
        tx.commit()
            .inspect_err(|_| self.refused.store(true, Ordering::Relaxed))?;
        Ok(value)
    }
    fn retain(&self, scope: &str, roots: &Roots, replace: bool) -> Result<(), Error> {
        validate_retention(scope, roots)?;
        self.commit(Wait::Disk, |tx| retain_in(tx, scope, roots, replace))
    }
    /// Stores `volumes` and adds roots to the scopes that name them, in one
    /// commit: a commit waits for the disk.
    pub fn store_retained(
        &self,
        volumes: &[SerializedVolume],
        scopes: &BTreeMap<String, Roots>,
    ) -> Result<(), Error> {
        self.store_in_scopes(Wait::Disk, volumes, scopes)
    }
    /// The same for scopes a start throws away: it does not wait for the disk.
    /// A scope that outlives the process takes the content over with a write
    /// of its own, which waits for both.
    pub fn store_leased(
        &self,
        volumes: &[SerializedVolume],
        leases: &BTreeMap<String, Roots>,
    ) -> Result<(), Error> {
        self.store_in_scopes(Wait::Order, volumes, leases)
    }
    /// The same for scopes that outlive the process, when more follows before
    /// anything relies on it: `settle` then waits for all of it at once.
    pub fn store_unsettled(
        &self,
        volumes: &[SerializedVolume],
        scopes: &BTreeMap<String, Roots>,
    ) -> Result<(), Error> {
        self.store_in_scopes(Wait::Order, volumes, scopes)
    }
    /// Waits until every write before it is on the disk.
    pub fn settle(&self) -> Result<(), Error> {
        // Only a commit that writes a page waits, and it waits for the whole log.
        self.commit(Wait::Disk, |tx| {
            Ok(tx.execute_batch("PRAGMA user_version=2")?)
        })
    }
    fn store_in_scopes(
        &self,
        wait: Wait,
        volumes: &[SerializedVolume],
        scopes: &BTreeMap<String, Roots>,
    ) -> Result<(), Error> {
        for (scope, roots) in scopes {
            validate_retention(scope, roots)?;
        }
        let batch = validate_batch(volumes)?;
        self.commit(wait, |tx| {
            store_in(tx, &batch)?;
            for (scope, roots) in scopes {
                retain_in(tx, scope, roots, false)?;
            }
            Ok(())
        })
    }
    /// Those of `roots` that `scope` does not retain.
    pub fn not_retained(&self, scope: &str, roots: &Roots) -> Result<Roots, Error> {
        let db = self.reader.lock().unwrap();
        let mut held =
            db.prepare_cached("SELECT 1 FROM retained_roots WHERE scope=?1 AND root=?2")?;
        let mut missing = Roots::new();
        for root in roots {
            if !held.exists([scope, root])? {
                missing.insert(root.clone());
            }
        }
        Ok(missing)
    }
    /// Releases every root of `leases`, and the content nothing else retains,
    /// in one commit that does not wait for the disk.
    pub fn release_leases(&self, leases: &[String]) -> Result<usize, Error> {
        self.commit(Wait::Order, |tx| {
            let mut removed = 0;
            for scope in leases {
                loop {
                    let roots = tx
                        .prepare_cached("SELECT root FROM retained_roots WHERE scope=?1 LIMIT 256")?
                        .query_map([scope], |r| r.get(0))?
                        .collect::<Result<Roots, _>>()?;
                    if roots.is_empty() {
                        break;
                    }
                    removed += release_in(tx, scope, &roots)?;
                }
            }
            Ok(removed)
        })
    }
}
/// What a commit waits for.
enum Wait {
    Disk,
    Order,
}
fn retain_in(tx: &Connection, scope: &str, roots: &Roots, replace: bool) -> Result<(), Error> {
    for root in roots {
        if !complete(tx, root)? {
            return Err(Error::MissingRetainedRoot(root.clone()));
        }
    }
    if replace {
        tx.prepare_cached("DELETE FROM retained_roots WHERE scope=?1")?
            .execute([scope])?;
    }
    for root in roots {
        tx.prepare_cached("INSERT OR IGNORE INTO retained_roots(scope,root) VALUES(?1,?2)")?
            .execute(params![scope, root])?;
    }
    Ok(())
}
fn canonical_sql(sql: &str) -> String {
    let chars: Vec<_> = sql.trim().chars().collect();
    let mut result = String::new();
    let mut quote = None;
    let mut space = false;
    let mut i = 0;
    let word = |c: char| c.is_alphanumeric() || c == '_' || c == '$';
    let separator =
        |a: char, b: char| (word(a) && word(b)) || "'\"`".contains(a) || "'\"`".contains(b);
    while i < chars.len() {
        let c = chars[i];
        if let Some(q) = quote {
            result.push(c);
            if c == q {
                if chars.get(i + 1) == Some(&q) {
                    i += 1;
                    result.push(q);
                } else {
                    quote = None
                }
            }
        } else if "'\"`".contains(c) {
            if space && result.chars().last().is_some_and(|p| separator(p, c)) {
                result.push(' ')
            }
            space = false;
            quote = Some(c);
            result.push(c);
        } else if c.is_whitespace() {
            space = true;
        } else {
            if space && result.chars().last().is_some_and(|p| separator(p, c)) {
                result.push(' ')
            }
            space = false;
            result.push(c);
        }
        i += 1;
    }
    result
}
fn validate_schema(db: &Connection) -> Result<(), Error> {
    for (kind, name, sql) in SCHEMA {
        let stored: Option<String> = db
            .query_row(
                "SELECT sql FROM sqlite_schema WHERE type=?1 AND name=?2",
                params![kind, name],
                |r| r.get(0),
            )
            .optional()?;
        if stored.as_deref().map(canonical_sql) != Some(canonical_sql(sql)) {
            return Err(Error::InvalidSchema);
        }
    }
    let protected = "'cas_data','volume_metadata','volume_entries','retained_roots'";
    for query in [
        format!(
            "SELECT COUNT(*) FROM sqlite_schema WHERE type='trigger' AND tbl_name IN ({protected})"
        ),
        format!(
            "SELECT COUNT(*) FROM sqlite_schema WHERE type='index' AND tbl_name IN ({protected}) AND sql IS NOT NULL AND name NOT IN ('idx_ve_cid','idx_ve_root','idx_retained_roots_root')"
        ),
        format!(
            "SELECT COUNT(*) FROM sqlite_schema child JOIN pragma_foreign_key_list(child.name) fk WHERE child.type='table' AND child.name NOT IN ({protected}) AND fk.\"table\" COLLATE NOCASE IN ({protected})"
        ),
        "SELECT COUNT(*) FROM pragma_foreign_key_check".into(),
    ] {
        let count: i64 = db.query_row(&query, [], |r| r.get(0))?;
        if count != 0 {
            return Err(Error::InvalidSchema);
        }
    }
    Ok(())
}
fn complete(db: &Connection, root: &str) -> Result<bool, Error> {
    Ok(db
        .prepare_cached(&format!(
            "SELECT 1 FROM volume_metadata vm WHERE vm.root=?1 AND {COMPLETE}"
        ))?
        .query_row([root], |r| r.get::<_, i64>(0))
        .optional()?
        .is_some())
}
fn members(db: &Connection, root: &str) -> Result<Roots, Error> {
    Ok(db
        .prepare_cached("SELECT cid FROM volume_entries WHERE root=?1")?
        .query_map([root], |r| r.get(0))?
        .collect::<Result<Roots, _>>()?)
}
fn load_volume(db: &Connection, root: &str) -> Result<Option<SerializedVolume>, Error> {
    let sql = format!(
        "SELECT ve.cid,cd.data FROM volume_metadata vm JOIN volume_entries ve ON ve.root=vm.root JOIN cas_data cd ON cd.cid=ve.cid WHERE vm.root=?1 AND {COMPLETE}"
    );
    let entries: Entries = db
        .prepare_cached(&sql)?
        .query_map([root], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<Result<_, _>>()?;
    if entries.is_empty() || entries.iter().any(|(c, d)| validate_entry(c, d).is_err()) {
        return Ok(None);
    }
    Ok(Some(SerializedVolume::new(root, entries)))
}
impl VolumeBroker for DiskBroker {
    fn near(&self) -> Option<&Arc<dyn VolumeBroker>> {
        self.near.as_ref()
    }
    fn far(&self) -> Option<&Arc<dyn VolumeBroker>> {
        self.far.as_ref()
    }
    fn has_volume(&self, root: &str) -> bool {
        complete(&self.reader.lock().unwrap(), root).unwrap_or(false)
    }
    fn fetch_volume_local(&self, root: &str) -> Option<SerializedVolume> {
        load_volume(&self.reader.lock().unwrap(), root)
            .ok()
            .flatten()
    }
    fn fetch_data_local(&self, cids: &Roots) -> Entries {
        load_entries(&self.reader.lock().unwrap(), cids).unwrap_or_default()
    }
    fn store_volumes_local(&self, volumes: &[SerializedVolume]) -> Result<(), Error> {
        let batch = validate_batch(volumes)?;
        if batch.0.is_empty() {
            return Ok(());
        }
        self.commit(Wait::Disk, |tx| store_in(tx, &batch))
    }
}
fn release_in(tx: &Connection, scope: &str, roots: &Roots) -> Result<usize, Error> {
    for r in roots {
        tx.prepare_cached("DELETE FROM retained_roots WHERE scope=?1 AND root=?2")?
            .execute(params![scope, r])?;
    }
    let mut removed = 0;
    for r in roots {
        let cids = members(tx, r)?;
        if tx.prepare_cached("DELETE FROM volume_metadata WHERE root=?1 AND NOT EXISTS (SELECT 1 FROM retained_roots WHERE root=?1)")?.execute([r])?>0{removed+=1;for cid in cids{tx.prepare_cached("DELETE FROM cas_data WHERE cid=?1 AND NOT EXISTS (SELECT 1 FROM volume_entries WHERE cid=?1)")?.execute([cid])?;}}
    }
    Ok(removed)
}
fn store_in(
    tx: &Connection,
    (memberships, content): &(BTreeMap<String, Roots>, Entries),
) -> Result<(), Error> {
    for (root, expected) in memberships {
        let count: Option<i64> = tx
            .prepare_cached("SELECT entry_count FROM volume_metadata WHERE root=?1")?
            .query_row([root], |r| r.get(0))
            .optional()?;
        let existing = members(tx, root)?;
        if count.is_some_and(|n| n != expected.len() as i64 || existing != *expected)
            || count.is_none() && !existing.is_empty()
        {
            return Err(Error::ConflictingVolume(root.clone()));
        }
    }
    for (cid, data) in content {
        let old: Option<Vec<u8>> = tx
            .prepare_cached("SELECT data FROM cas_data WHERE cid=?1")?
            .query_row([cid], |r| r.get(0))
            .optional()?;
        if old
            .as_ref()
            .is_some_and(|o| o != data && validate_entry(cid, o).is_ok())
        {
            return Err(Error::ConflictingContent(cid.clone()));
        }
    }
    for (root, entries) in memberships {
        tx.prepare_cached("INSERT OR IGNORE INTO volume_metadata(root,entry_count) VALUES(?1,?2)")?
            .execute(params![root, entries.len() as i64])?;
    }
    for (cid, data) in content {
        tx.prepare_cached("INSERT INTO cas_data(cid,data) VALUES(?1,?2) ON CONFLICT(cid) DO UPDATE SET data=excluded.data WHERE cas_data.data != excluded.data")?.execute(params![cid,data])?;
    }
    for (root, entries) in memberships {
        for cid in entries {
            tx.prepare_cached("INSERT OR IGNORE INTO volume_entries(root,cid) VALUES(?1,?2)")?
                .execute(params![root, cid])?;
        }
        if !complete(tx, root)? {
            return Err(Error::ConflictingVolume(root.clone()));
        }
    }
    Ok(())
}
impl RetainedRootBroker for DiskBroker {
    fn advance_retained_roots(&self, scope: &str, roots: &Roots) -> Result<(), Error> {
        self.retain(scope, roots, true)
    }
    fn merge_retained_roots(&self, scope: &str, roots: &Roots) -> Result<(), Error> {
        self.retain(scope, roots, false)
    }
    fn retained_roots(&self, scope: &str) -> Result<Roots, Error> {
        if scope.is_empty() || scope.contains('\0') {
            return Ok(Roots::new());
        }
        let db = self.reader.lock().unwrap();
        Ok(db
            .prepare_cached("SELECT root FROM retained_roots WHERE scope=?1 ORDER BY root")?
            .query_map([scope], |r| r.get(0))?
            .collect::<Result<_, _>>()?)
    }
    fn retained_scopes(&self, prefix: &str) -> Result<Vec<String>, Error> {
        if prefix.contains('\0') {
            return Ok(vec![]);
        }
        let db = self.reader.lock().unwrap();
        let sql = "WITH RECURSIVE found(scope) AS (SELECT min(scope) FROM retained_roots WHERE scope >= ?1 UNION ALL SELECT (SELECT min(scope) FROM retained_roots WHERE scope > found.scope) FROM found WHERE scope IS NOT NULL AND substr(CAST(scope AS BLOB),1,length(CAST(?1 AS BLOB)))=CAST(?1 AS BLOB)) SELECT scope FROM found WHERE scope IS NOT NULL AND substr(CAST(scope AS BLOB),1,length(CAST(?1 AS BLOB)))=CAST(?1 AS BLOB)";
        Ok(db
            .prepare_cached(sql)?
            .query_map([prefix], |r| r.get(0))?
            .collect::<Result<_, _>>()?)
    }
    fn release_retained_roots(&self, scope: &str, roots: &Roots) -> Result<usize, Error> {
        validate_retention(scope, roots)?;
        self.commit(Wait::Disk, |tx| release_in(tx, scope, roots))
    }
    fn sweep(&self) -> Result<usize, Error> {
        self.commit(Wait::Disk, |tx| {
            let removed = tx.prepare_cached("DELETE FROM volume_metadata WHERE root NOT IN (SELECT root FROM retained_roots)")?.execute([])?;
            tx.prepare_cached("DELETE FROM cas_data WHERE NOT EXISTS (SELECT 1 FROM volume_entries ve WHERE ve.cid=cas_data.cid)")?.execute([])?;
            Ok(removed)
        })
    }
}

fn load_entries(db: &Connection, cids: &Roots) -> Result<Entries, Error> {
    let mut found = Entries::new();
    let ordered: Vec<_> = cids.iter().collect();
    for chunk in ordered.chunks(500) {
        let placeholders = vec!["?"; chunk.len()].join(",");
        let sql = format!(
            "SELECT cd.cid,cd.data FROM cas_data cd WHERE cd.cid IN ({placeholders}) AND EXISTS (SELECT 1 FROM volume_entries owner JOIN volume_metadata vm ON vm.root=owner.root WHERE owner.cid=cd.cid AND {COMPLETE})"
        );
        let mut stmt = db.prepare_cached(&sql)?;
        let rows = stmt.query_map(params_from_iter(chunk.iter()), |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, Vec<u8>>(1)?))
        })?;
        for row in rows {
            let (cid, data) = row?;
            if validate_entry(&cid, &data).is_ok() {
                found.insert(cid, data);
            }
        }
    }
    Ok(found)
}

/// Read-only WAL lease; no content or authority is synthesized by this view.
pub struct DiskReadSnapshot {
    reader: Mutex<Connection>,
}
impl DiskReadSnapshot {
    pub fn fetch_volume(&self, root: &str) -> Result<Option<SerializedVolume>, Error> {
        load_volume(&self.reader.lock().unwrap(), root)
    }
    /// Return an authenticated complete owner of readable CID bytes, even if
    /// the CID is not itself a stored Volume boundary. Never invent a manifest.
    pub fn fetch_covering_volume(&self, cid: &str) -> Result<Option<SerializedVolume>, Error> {
        let db = self.reader.lock().unwrap();
        let sql = format!(
            "SELECT vm.root FROM volume_entries owner JOIN volume_metadata vm ON vm.root=owner.root WHERE owner.cid=?1 AND {COMPLETE} ORDER BY vm.root"
        );
        let mut stmt = db.prepare_cached(&sql)?;
        let mut rows = stmt.query([cid])?;
        while let Some(row) = rows.next()? {
            let root: String = row.get(0)?;
            if let Some(volume) = load_volume(&db, &root)? {
                return Ok(Some(volume));
            }
        }
        Ok(None)
    }
    pub fn fetch_data(&self, cids: &Roots) -> Result<Entries, Error> {
        load_entries(&self.reader.lock().unwrap(), cids)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn canonical_sql_preserves_quoted_content() {
        assert_eq!(
            canonical_sql("  CREATE  TABLE x (a TEXT CHECK (a = 'a b'))  "),
            "CREATE TABLE x(a TEXT CHECK(a= 'a b'))"
        );
        assert_ne!(
            canonical_sql("CHECK(a='a b')"),
            canonical_sql("CHECK(a='ab')")
        );
    }
}

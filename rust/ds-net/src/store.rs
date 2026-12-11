//! A simple on-disk chunk store: one append-only data file plus an
//! in-memory address→(offset,len) index persisted as a sidecar, so a
//! scheduled fetch can land chunks from many connections and a later
//! reassembly pass (the M1 joiner) reads them back by address without
//! refetching. Resume = reopen the index and skip present chunks.
//!
//! ## What a run that is killed keeps
//!
//! The sidecar is a journal: a flush appends the entries added since
//! the last one, after the data they point to has been synced. A flush
//! happens when a chunk is stored and the last flush is
//! [`FLUSH_INTERVAL`] or more ago, and at the run's end. So a run that
//! is killed (or loses power) forgets at most the chunks of its last
//! second or so; a later run on the same store fetches only those
//! again. Their bytes stay in the data file, unused.
//!
//! Until 2026-12-11 a flush rewrote the whole sidecar and happened
//! every 2,048 chunks: a killed run forgot up to 2,047 chunks it had
//! fetched and paid for (of a 16 MiB file, up to half), and at 1 GiB
//! each flush wrote some 20 MB while every connection waited for the
//! store.
//!
//! The file format is as it was: a magic line, a second line that
//! readers skip, then one `address,offset,length` line per chunk. A
//! last line without its newline (a write cut short) is not read, and
//! an entry that reaches past the data file's end is dropped. When
//! either is found, or a line cannot be read, the sidecar is rewritten
//! from what was read before anything is added: such an entry must
//! not come to point into bytes stored later. The reader takes the
//! sidecar line by line: a line that cannot be read costs that line,
//! not the index. A sidecar that cannot be read at all, or whose first
//! line is not ours, is left as it is and the store does not open:
//! only a sidecar that is not there, or that holds nothing but the
//! beginning of the first line, means a new store.
//!
//! Builds up to a845193 read a last line that has no newline as an
//! entry: after a kill in the middle of an index write such a build
//! can take the cut line for a shorter chunk. This build does not, and
//! it repairs the sidecar when it opens it. Do not open a store with
//! an older build after a kill.

use ant_retrieval::ChunkFetcher;
use async_trait::async_trait;
use std::collections::HashMap;
use std::error::Error as StdError;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Where each chunk's wire bytes lie in the data file: offset, length.
type Index = HashMap<[u8; 32], (u64, u32)>;

/// Append-only keyed chunk store.
pub struct ChunkStore {
    data_path: PathBuf,
    index_path: PathBuf,
    inner: Mutex<Inner>,
}

struct Inner {
    data: std::fs::File,
    /// The sidecar, open for appending.
    journal: std::fs::File,
    end: u64,
    index: Index,
    /// Index entries not yet appended to the sidecar.
    pending: Vec<([u8; 32], u64, u32)>,
    last_flush: Instant,
    /// A write to the sidecar failed: it may have stopped inside a line.
    torn: bool,
}

const INDEX_MAGIC: &str = "directswarm-chunkstore v1";
/// A stored chunk is on disk, data and index, at most this long after
/// it was stored, as long as chunks keep arriving. See the module text.
pub const FLUSH_INTERVAL: Duration = Duration::from_secs(1);

impl ChunkStore {
    /// Open (or create) a store at `base` (`base.dat` + `base.idx`),
    /// recovering any prior index for resume.
    ///
    /// # Errors
    /// Fails if the data file or its parent cannot be opened/created,
    /// and if there is an index that cannot be read or is not a chunk
    /// store's: it is left untouched.
    pub fn open(base: &Path) -> std::io::Result<Self> {
        let data_path = with_ext(base, "dat");
        let index_path = with_ext(base, "idx");
        if let Some(parent) = data_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let data = std::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&data_path)?;
        let end = data.metadata()?.len();
        let (index, clean) = load_index(&index_path, end)?;
        if !clean {
            rewrite_index(&index_path, &index)?;
        }
        let journal = std::fs::OpenOptions::new().append(true).open(&index_path)?;
        Ok(Self {
            data_path,
            index_path,
            inner: Mutex::new(Inner {
                data,
                journal,
                end,
                index,
                pending: Vec::new(),
                last_flush: Instant::now(),
                torn: false,
            }),
        })
    }

    /// Remove the files of the store at `base`, if they exist.
    pub fn remove_files(base: &Path) {
        let _ = std::fs::remove_file(with_ext(base, "dat"));
        let _ = std::fs::remove_file(with_ext(base, "idx"));
    }

    /// Number of chunks stored.
    #[must_use]
    pub fn len(&self) -> usize {
        self.inner.lock().map_or(0, |g| g.index.len())
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Whether `addr` is already stored (resume check).
    #[must_use]
    pub fn contains(&self, addr: &[u8; 32]) -> bool {
        self.inner.lock().is_ok_and(|g| g.index.contains_key(addr))
    }

    /// Append a chunk's wire bytes. Idempotent: a duplicate address is
    /// ignored (the first copy was already CAC-validated).
    ///
    /// # Errors
    /// Fails on a write or seek error.
    ///
    /// # Panics
    /// Panics if the store mutex was poisoned by a prior panic.
    pub fn put(&self, addr: [u8; 32], wire: &[u8]) -> std::io::Result<()> {
        let mut g = self.inner.lock().expect("store mutex");
        if g.index.contains_key(&addr) {
            return Ok(());
        }
        let offset = g.end;
        g.data.seek(SeekFrom::Start(offset))?;
        g.data.write_all(wire)?;
        let len = u32::try_from(wire.len())
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "chunk too large"))?;
        g.end += u64::from(len);
        g.index.insert(addr, (offset, len));
        g.pending.push((addr, offset, len));
        if g.last_flush.elapsed() >= FLUSH_INTERVAL {
            // A failure here is not this chunk's: the entries stay
            // pending and the run's closing flush reports it.
            let _ = flush_locked(&mut g);
        }
        Ok(())
    }

    /// Read a chunk's wire bytes back.
    ///
    /// # Errors
    /// Fails if the address is absent or the read fails.
    ///
    /// # Panics
    /// Panics if the store mutex was poisoned by a prior panic.
    pub fn get(&self, addr: &[u8; 32]) -> std::io::Result<Vec<u8>> {
        let mut g = self.inner.lock().expect("store mutex");
        let (offset, len) = *g.index.get(addr).ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::NotFound, "chunk not in store")
        })?;
        g.data.seek(SeekFrom::Start(offset))?;
        let mut buf = vec![0u8; len as usize];
        g.data.read_exact(&mut buf)?;
        Ok(buf)
    }

    /// Sync the data file, then append the new index entries to the
    /// sidecar and sync it.
    ///
    /// # Errors
    /// Fails on a write/sync error.
    ///
    /// # Panics
    /// Panics if the store mutex was poisoned by a prior panic.
    pub fn flush(&self) -> std::io::Result<()> {
        let mut g = self.inner.lock().expect("store mutex");
        flush_locked(&mut g)
    }

    /// Remove both files (call after a verified reassembly).
    ///
    /// # Errors
    /// Fails if a file cannot be removed.
    pub fn cleanup(self) -> std::io::Result<()> {
        let _ = std::fs::remove_file(&self.data_path);
        let _ = std::fs::remove_file(&self.index_path);
        Ok(())
    }
}

/// The data first, then the entries that point into it: an entry on
/// disk never points to bytes that are not.
fn flush_locked(g: &mut Inner) -> std::io::Result<()> {
    g.last_flush = Instant::now();
    if g.pending.is_empty() {
        return Ok(());
    }
    g.data.sync_data()?;
    let mut lines = String::with_capacity(g.pending.len() * 80 + 1);
    if g.torn {
        // The failed write may have stopped inside a line. End that
        // line so that it cannot run into the first one of this batch,
        // and spoil the field it stopped in: cut inside its length, the
        // stump would otherwise read as an entry with a shorter length.
        lines.push_str(TORN_LINE_END);
    }
    for (addr, off, len) in &g.pending {
        lines.push_str(&entry_line(addr, *off, *len));
    }
    // One write for the batch. If it or the sync fails the entries stay
    // pending and are written again: the same entry twice is the same
    // entry, and the reader drops what is not a whole entry line.
    g.torn = true;
    g.journal.write_all(lines.as_bytes())?;
    g.journal.sync_data()?;
    g.torn = false;
    g.pending.clear();
    Ok(())
}

/// What ends a line that a failed write may have cut short: a byte
/// that no field can hold. Whatever the stump was, the line is no
/// entry: not to this reader, and not to the reader of builds up to
/// a845193 either (it ignored a fourth field, so a field too many
/// would not have done). That holds once the write that carries this
/// has landed whole; until then see the module text on older builds.
const TORN_LINE_END: &str = "x\n";

fn entry_line(addr: &[u8; 32], off: u64, len: u32) -> String {
    format!("{},{off},{len}\n", hex::encode(addr))
}

/// Write the sidecar anew from `index`, through a temporary file.
fn rewrite_index(index_path: &Path, index: &Index) -> std::io::Result<()> {
    let tmp = with_ext(index_path, "tmp");
    let mut body = format!("{INDEX_MAGIC}\n{SECOND_LINE}\n");
    for (addr, (off, len)) in index {
        body.push_str(&entry_line(addr, *off, *len));
    }
    {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(body.as_bytes())?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, index_path)
}

/// Every reader skips the sidecar's second line. It used to hold the
/// data file's length at the last rewrite; the data file's own length
/// is what counts.
const SECOND_LINE: &str = "end=0";

/// The index as the sidecar gives it, and whether the sidecar can be
/// appended to as it stands. It cannot when it is missing or empty or
/// has only the beginning of its first line, when its last line was
/// cut short, or when a line was unreadable or pointed past the data
/// file's end.
///
/// # Errors
/// The sidecar is there but cannot be read, or its first line is not a
/// chunk store's. The caller must not write to it then: before
/// 2026-12-11 such a sidecar was taken for none and replaced by an
/// empty one, and every chunk of the store was fetched and paid again.
fn load_index(index_path: &Path, data_end: u64) -> std::io::Result<(Index, bool)> {
    let mut index = HashMap::new();
    let left_alone = |why: &str| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "chunk store index {}: {why}. It is left as it is: repair it or move it away, or use another store",
                index_path.display()
            ),
        )
    };
    let bytes = match std::fs::read(index_path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok((index, false)),
        Err(err) => return Err(left_alone(&format!("cannot be read ({err})"))),
    };
    // Empty, or the first line cut short: a new store whose first
    // write did not land whole. Ours goes through a temporary file and
    // a rename, so only a file system that broke its sync promise
    // leaves this. No entry can be in such a file: nothing to lose.
    let first_line = format!("{INDEX_MAGIC}\n");
    if bytes.len() < first_line.len() && first_line.as_bytes().starts_with(&bytes) {
        return Ok((index, false));
    }
    let mut clean = bytes.last() == Some(&b'\n');
    // Whole lines only: what follows the last newline was cut short.
    let whole = bytes
        .iter()
        .rposition(|b| *b == b'\n')
        .map_or(&[][..], |last| &bytes[..last]);
    // (A line may end in CR LF: nothing here writes that, an editor may.)
    let mut lines = whole
        .split(|b| *b == b'\n')
        .map(|line| line.strip_suffix(b"\r").unwrap_or(line));
    if lines.next() != Some(INDEX_MAGIC.as_bytes()) {
        return Err(left_alone(&format!(
            "its first line is not \"{INDEX_MAGIC}\""
        )));
    }
    if lines.next().is_none() {
        clean = false;
    }
    for line in lines {
        // Line by line: bytes that are not text spoil their own line,
        // not the index.
        match std::str::from_utf8(line).ok().and_then(parse_entry) {
            // Guard against a torn data file: no entry past its end.
            Some((addr, off, len)) if off.saturating_add(u64::from(len)) <= data_end => {
                index.insert(addr, (off, len));
            }
            _ => clean = false,
        }
    }
    Ok((index, clean))
}

fn parse_entry(line: &str) -> Option<([u8; 32], u64, u32)> {
    let mut parts = line.split(',');
    let (addr_hex, off, len) = (parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some() {
        return None;
    }
    let mut addr = [0u8; 32];
    hex::decode_to_slice(addr_hex, &mut addr).ok()?;
    Some((addr, off.parse().ok()?, len.parse().ok()?))
}

fn with_ext(base: &Path, ext: &str) -> PathBuf {
    let mut os = base.as_os_str().to_owned();
    os.push(".");
    os.push(ext);
    PathBuf::from(os)
}

/// [`ChunkFetcher`] reading only from the store — used to drive the M1
/// joiner over already-fetched chunks (no network).
pub struct StoreFetcher<'a>(pub &'a ChunkStore);

#[async_trait]
impl ChunkFetcher for StoreFetcher<'_> {
    async fn fetch(&self, addr: [u8; 32]) -> Result<Vec<u8>, Box<dyn StdError + Send + Sync>> {
        self.0.get(&addr).map_err(std::convert::Into::into)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn put_get_persist_resume() {
        let dir = std::env::temp_dir().join(format!("ds-store-test-{}", std::process::id()));
        let base = dir.join("chunks");
        let _ = std::fs::remove_dir_all(&dir);
        let a = [1u8; 32];
        let b = [2u8; 32];
        {
            let store = ChunkStore::open(&base).unwrap();
            store.put(a, b"hello-chunk-a").unwrap();
            store.put(b, b"chunk-b-data").unwrap();
            store.put(a, b"dup-ignored").unwrap(); // idempotent
            assert_eq!(store.len(), 2);
            store.flush().unwrap();
        }
        // reopen: resume from sidecar
        let store = ChunkStore::open(&base).unwrap();
        assert_eq!(store.len(), 2);
        assert!(store.contains(&a));
        assert_eq!(store.get(&a).unwrap(), b"hello-chunk-a");
        assert_eq!(store.get(&b).unwrap(), b"chunk-b-data");
        store.cleanup().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn fresh_base(tag: &str) -> (PathBuf, PathBuf) {
        let dir = std::env::temp_dir().join(format!("ds-store-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let base = dir.join("chunks");
        (dir, base)
    }

    /// A killed run: no closing flush. What was flushed before is kept,
    /// what came after is forgotten, and a later chunk lands behind the
    /// forgotten bytes without disturbing anything.
    #[test]
    fn a_killed_run_keeps_what_was_flushed_and_forgets_only_the_rest() {
        let (dir, base) = fresh_base("killed");
        let (a, b, c) = ([1u8; 32], [2u8; 32], [3u8; 32]);
        {
            let store = ChunkStore::open(&base).unwrap();
            store.put(a, b"chunk-a").unwrap();
            store.flush().unwrap();
            store.put(b, b"chunk-b, never indexed").unwrap();
            // dropped without a flush
        }
        let store = ChunkStore::open(&base).unwrap();
        assert_eq!(store.len(), 1);
        assert!(store.contains(&a));
        assert!(!store.contains(&b));
        store.put(c, b"chunk-c").unwrap();
        store.put(b, b"chunk-b again").unwrap();
        store.flush().unwrap();
        drop(store);

        let store = ChunkStore::open(&base).unwrap();
        assert_eq!(store.len(), 3);
        assert_eq!(store.get(&a).unwrap(), b"chunk-a");
        assert_eq!(store.get(&b).unwrap(), b"chunk-b again");
        assert_eq!(store.get(&c).unwrap(), b"chunk-c");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A flush appends the new entries; it does not write the old ones
    /// again.
    #[test]
    fn a_flush_appends_only_the_new_entries() {
        let (dir, base) = fresh_base("append");
        let store = ChunkStore::open(&base).unwrap();
        let idx = with_ext(&base, "idx");
        store.put([1u8; 32], b"one").unwrap();
        store.flush().unwrap();
        let first = std::fs::read_to_string(&idx).unwrap();
        assert_eq!(first.lines().count(), 3, "{first}");
        store.put([2u8; 32], b"two").unwrap();
        store.flush().unwrap();
        store.flush().unwrap(); // nothing new: nothing written
        let second = std::fs::read_to_string(&idx).unwrap();
        assert!(second.starts_with(&first));
        assert_eq!(second.lines().count(), 4, "{second}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Chunks keep arriving: each is on disk within the interval,
    /// without a closing flush.
    #[test]
    fn a_chunk_stored_after_the_interval_takes_the_pending_ones_to_disk() {
        let (dir, base) = fresh_base("interval");
        {
            let store = ChunkStore::open(&base).unwrap();
            store.put([1u8; 32], b"early").unwrap();
            store.inner.lock().unwrap().last_flush = Instant::now()
                .checked_sub(FLUSH_INTERVAL)
                .expect("a clock that has run for a second");
            store.put([2u8; 32], b"after the interval").unwrap();
            store.put([3u8; 32], b"right behind it: pending").unwrap();
        }
        let store = ChunkStore::open(&base).unwrap();
        assert_eq!(store.len(), 2);
        assert_eq!(store.get(&[1u8; 32]).unwrap(), b"early");
        assert_eq!(store.get(&[2u8; 32]).unwrap(), b"after the interval");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A sidecar whose last line was cut short: the whole lines count,
    /// the stump does not, and it cannot swallow the next entry.
    #[test]
    fn a_line_cut_short_is_not_read_and_does_not_spoil_the_next_one() {
        let (dir, base) = fresh_base("torn");
        let idx = with_ext(&base, "idx");
        let (a, b) = ([1u8; 32], [2u8; 32]);
        {
            let store = ChunkStore::open(&base).unwrap();
            store.put(a, b"chunk-a").unwrap();
            store.put(b, b"chunk-b-data").unwrap();
            store.flush().unwrap();
        }
        // Cut the last line short, inside its length field (12 -> 1):
        // read as it stands it would be an entry with a wrong length.
        let text = std::fs::read_to_string(&idx).unwrap();
        assert!(text.ends_with(",7,12\n"), "{text}");
        let stump = &text[..text.len() - 2];
        assert!(parse_entry(stump.lines().last().unwrap()).is_some());
        std::fs::write(&idx, stump).unwrap();

        let store = ChunkStore::open(&base).unwrap();
        assert_eq!(store.len(), 1, "only the whole line counts");
        assert!(!store.contains(&b));
        let c = [3u8; 32];
        store.put(c, b"chunk-c").unwrap();
        store.flush().unwrap();
        drop(store);

        let store = ChunkStore::open(&base).unwrap();
        assert_eq!(store.len(), 2);
        assert_eq!(store.get(&c).unwrap(), b"chunk-c");
        let whole = std::fs::read_to_string(&idx).unwrap();
        assert!(whole.ends_with('\n'));
        assert_eq!(whole.lines().count(), 4, "{whole}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A write to the sidecar fails inside a line's length field. The
    /// stump must never be read as an entry: not when the next write
    /// goes through, and not when it is cut short as well.
    #[test]
    fn a_stump_left_by_a_failed_write_is_never_read_as_an_entry() {
        let (dir, base) = fresh_base("stump");
        let idx = with_ext(&base, "idx");
        let (a, b, c) = ([1u8; 32], [2u8; 32], [3u8; 32]);
        let store = ChunkStore::open(&base).unwrap();
        store.put(a, b"chunk-a").unwrap();
        store.put(b, b"chunk-b-data").unwrap();
        store.flush().unwrap();
        store.put(c, b"chunk-c-twelve-bytes").unwrap();
        // What a failed write of c's line may leave: all of it but the
        // last digit of its length and the newline (20 -> 2).
        let line = entry_line(&c, 19, 20);
        let stump = &line[..line.len() - 2];
        assert!(parse_entry(stump).is_some(), "the stump reads as an entry");
        let append = |bytes: &[u8]| {
            let mut f = std::fs::OpenOptions::new().append(true).open(&idx).unwrap();
            f.write_all(bytes).unwrap();
        };
        append(stump.as_bytes());
        store.inner.lock().unwrap().torn = true;

        // The next write is cut short too, right after the marker.
        let before = std::fs::read(&idx).unwrap();
        append(TORN_LINE_END.as_bytes());
        let (index, clean) = load_index(&idx, u64::MAX).unwrap();
        assert!(!clean);
        assert_eq!(index.len(), 2, "the stump is not an entry");
        assert!(!index.contains_key(&c));
        std::fs::write(&idx, &before).unwrap();

        // The next write goes through: c is there with its whole length.
        store.flush().unwrap();
        assert!(!store.inner.lock().unwrap().torn);
        drop(store);
        let store = ChunkStore::open(&base).unwrap();
        assert_eq!(store.len(), 3);
        assert_eq!(store.get(&c).unwrap(), b"chunk-c-twelve-bytes");
        // Rewritten at open: every line is an entry again.
        let text = std::fs::read_to_string(&idx).unwrap();
        assert!(
            text.lines().skip(2).all(|l| parse_entry(l).is_some()),
            "{text}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A sidecar that is there but is not a chunk store's (or whose
    /// first line is damaged) is not replaced by an empty one: the
    /// store does not open, and the file stays as it was.
    #[test]
    fn a_sidecar_that_is_not_ours_is_left_alone() {
        let (dir, base) = fresh_base("notours");
        let idx = with_ext(&base, "idx");
        let a = [1u8; 32];
        {
            let store = ChunkStore::open(&base).unwrap();
            store.put(a, b"chunk-a").unwrap();
            store.flush().unwrap();
        }
        let good = std::fs::read(&idx).unwrap();
        // One byte of the first line damaged.
        let mut bad = good.clone();
        bad[3] ^= 0x01;
        std::fs::write(&idx, &bad).unwrap();
        let err = ChunkStore::open(&base).err().expect("must not open");
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert_eq!(std::fs::read(&idx).unwrap(), bad, "left as it was");
        // Repaired by hand, the store is whole again.
        std::fs::write(&idx, &good).unwrap();
        let store = ChunkStore::open(&base).unwrap();
        assert_eq!(store.get(&a).unwrap(), b"chunk-a");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A first line cut short, at any byte: a new store. No entry can
    /// be in such a file. (One wrong byte in a whole first line is
    /// another matter: see the test above.)
    #[test]
    fn a_first_line_cut_short_is_a_new_store() {
        let (dir, base) = fresh_base("cutfirst");
        std::fs::create_dir_all(&dir).unwrap();
        let idx = with_ext(&base, "idx");
        let first = format!("{INDEX_MAGIC}\n");
        for cut in 1..first.len() {
            std::fs::write(&idx, &first.as_bytes()[..cut]).unwrap();
            let store = ChunkStore::open(&base).unwrap();
            assert_eq!(store.len(), 0, "cut at {cut}");
            drop(store);
            assert!(
                std::fs::read(&idx).unwrap().starts_with(first.as_bytes()),
                "written whole again, cut at {cut}"
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// An empty sidecar is a new store's; one with CR LF line ends is
    /// read like any other.
    #[test]
    fn an_empty_sidecar_is_new_and_cr_lf_is_read() {
        let (dir, base) = fresh_base("crlf");
        let idx = with_ext(&base, "idx");
        let (a, b) = ([1u8; 32], [2u8; 32]);
        {
            let store = ChunkStore::open(&base).unwrap();
            store.put(a, b"chunk-a").unwrap();
            store.put(b, b"chunk-b-data").unwrap();
            store.flush().unwrap();
        }
        let text = std::fs::read_to_string(&idx).unwrap();
        std::fs::write(&idx, text.replace('\n', "\r\n")).unwrap();
        let store = ChunkStore::open(&base).unwrap();
        assert_eq!(store.len(), 2);
        assert_eq!(store.get(&b).unwrap(), b"chunk-b-data");
        drop(store);

        std::fs::write(&idx, b"").unwrap();
        let store = ChunkStore::open(&base).unwrap();
        assert_eq!(store.len(), 0);
        store.put(a, b"chunk-a").unwrap();
        store.flush().unwrap();
        drop(store);
        assert_eq!(ChunkStore::open(&base).unwrap().len(), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Bytes that are not text, in the middle of the sidecar: that line
    /// is lost, the entries before and after it are not.
    #[test]
    fn bytes_that_are_not_text_cost_one_line_not_the_index() {
        let (dir, base) = fresh_base("notext");
        let idx = with_ext(&base, "idx");
        let (a, b, c) = ([1u8; 32], [2u8; 32], [3u8; 32]);
        {
            let store = ChunkStore::open(&base).unwrap();
            store.put(a, b"chunk-a").unwrap();
            store.put(b, b"chunk-b-data").unwrap();
            store.put(c, b"chunk-c").unwrap();
            store.flush().unwrap();
        }
        let mut bytes = std::fs::read(&idx).unwrap();
        // Spoil b's line, inside its address.
        let b_line = entry_line(&b, 7, 12);
        let at = bytes
            .windows(b_line.len())
            .position(|w| w == b_line.as_bytes())
            .unwrap();
        bytes[at + 3] = 0xff;
        bytes[at + 4] = 0xfe;
        assert!(std::str::from_utf8(&bytes).is_err());
        std::fs::write(&idx, &bytes).unwrap();

        let store = ChunkStore::open(&base).unwrap();
        assert_eq!(store.len(), 2, "one line lost, not the index");
        assert_eq!(store.get(&a).unwrap(), b"chunk-a");
        assert_eq!(store.get(&c).unwrap(), b"chunk-c");
        assert!(!store.contains(&b));
        // The sidecar was rewritten: it is text again, and b can be
        // stored anew.
        assert!(std::fs::read_to_string(&idx).is_ok());
        store.put(b, b"chunk-b-data").unwrap();
        store.flush().unwrap();
        drop(store);
        let store = ChunkStore::open(&base).unwrap();
        assert_eq!(store.len(), 3);
        assert_eq!(store.get(&b).unwrap(), b"chunk-b-data");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// An entry that reaches past the data file's end is dropped, and
    /// dropped for good: bytes stored later must not be read under its
    /// address.
    #[test]
    fn an_entry_past_the_data_files_end_never_comes_back() {
        let (dir, base) = fresh_base("past-end");
        let (a, b, c) = ([1u8; 32], [2u8; 32], [3u8; 32]);
        {
            let store = ChunkStore::open(&base).unwrap();
            store.put(a, b"chunk-a").unwrap();
            store.put(b, b"chunk-b").unwrap();
            store.flush().unwrap();
        }
        // The data file loses its second chunk.
        let dat = with_ext(&base, "dat");
        let f = std::fs::OpenOptions::new().write(true).open(&dat).unwrap();
        f.set_len(7).unwrap();
        drop(f);
        {
            let store = ChunkStore::open(&base).unwrap();
            assert_eq!(store.len(), 1);
            assert!(!store.contains(&b));
            // Seven bytes again, where chunk-b's were. Killed after.
            store.put(c, b"other!!").unwrap();
        }
        let store = ChunkStore::open(&base).unwrap();
        assert!(
            !store.contains(&b),
            "the dropped entry points into another chunk now"
        );
        assert_eq!(store.get(&a).unwrap(), b"chunk-a");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A sidecar written before 2026-12-11 (rewritten whole, with the
    /// data length on its second line) reads as before.
    #[test]
    fn a_sidecar_of_the_old_kind_is_read_and_added_to() {
        let (dir, base) = fresh_base("old-kind");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(with_ext(&base, "dat"), b"chunk-achunk-b").unwrap();
        let old = format!(
            "{INDEX_MAGIC}\nend=14\n{},0,7\n{},7,7\n",
            hex::encode([1u8; 32]),
            hex::encode([2u8; 32])
        );
        std::fs::write(with_ext(&base, "idx"), &old).unwrap();
        let store = ChunkStore::open(&base).unwrap();
        assert_eq!(store.len(), 2);
        assert_eq!(store.get(&[2u8; 32]).unwrap(), b"chunk-b");
        store.put([3u8; 32], b"chunk-c").unwrap();
        store.flush().unwrap();
        let now = std::fs::read_to_string(with_ext(&base, "idx")).unwrap();
        assert!(
            now.starts_with(&old),
            "an intact sidecar is added to, not rewritten"
        );
        assert_eq!(now.lines().count(), 5);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

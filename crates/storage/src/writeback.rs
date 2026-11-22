//! Background writeback for appended log bytes.
//!
//! A segment asks the kernel to start writing its recent appends out every
//! few megabytes (see `Segment::append_batch`). On Linux that is one
//! non-blocking `sync_file_range` call. Not every filesystem honours it —
//! overlayfs, which is what a container's root is, returns an error — and
//! the only portable way to make the kernel write a file out is
//! `fdatasync`, which blocks until it has. That must not happen on the
//! partition actor, so it is handed to a small pool of threads whose whole
//! job is to sit in `fdatasync` so nothing else has to.
//!
//! It is a pool, not a thread, because `fdatasync` is latency-bound rather
//! than bandwidth-bound: each call waits for the device to acknowledge a
//! journal commit, and a single thread doing them back to back for six
//! partitions tops out well below what the device can absorb when the
//! calls overlap. Measured on the benchmark host, twenty-four 8 MiB syncs
//! took 418 ms through one thread and 68 ms spread across six files. When
//! the one thread fell behind the ingest rate, dirty pages piled up until
//! the kernel parked every writer for seconds at once — the stall that
//! 0.10.1 set out to remove, back at a higher ingest rate.
//!
//! Requests are coalesced per file: a segment that has already queued a
//! sync does not queue another until that one has run. The channel is
//! unbounded, but the coalescing bounds it to one entry per open segment,
//! and the useful concurrency to the number of segments being appended.

use std::fs::File;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex, OnceLock};

/// One queued request: the file to sync and the flag to clear afterwards,
/// which is what lets the segment queue the next one.
struct Request {
    file: Arc<File>,
    queued: Arc<AtomicBool>,
}

/// How many syncs may be in flight at once. One per CPU, never fewer than
/// four so a small host still overlaps the syncs of a handful of
/// partitions, and never so many that an idle broker carries a crowd of
/// parked threads.
fn pool_size() -> usize {
    std::thread::available_parallelism()
        .map(|cpus| cpus.get())
        .unwrap_or(4)
        .clamp(4, 16)
}

fn flusher() -> &'static Sender<Request> {
    static FLUSHER: OnceLock<Sender<Request>> = OnceLock::new();
    FLUSHER.get_or_init(|| {
        let (sender, receiver) = mpsc::channel::<Request>();
        let receiver = Arc::new(Mutex::new(receiver));
        for index in 0..pool_size() {
            let receiver = Arc::clone(&receiver);
            std::thread::Builder::new()
                .name(format!("brahmaputra-writeback-{index}"))
                .spawn(move || worker(&receiver))
                .expect("spawn a writeback thread");
        }
        sender
    })
}

/// Take requests until every sender is gone. The lock is held only to take
/// the next request, never across the sync, so the other workers keep
/// draining while this one waits on the device.
fn worker(receiver: &Mutex<Receiver<Request>>) {
    loop {
        let next = match receiver.lock() {
            Ok(receiver) => receiver.recv(),
            Err(_) => return,
        };
        let Ok(request) = next else { return };
        // A failed sync here is not a durability event — the flush policy
        // owns durability — so it is not reported.
        let _ = request.file.sync_data();
        request.queued.store(false, Ordering::Release);
    }
}

/// Queue `file` for a background `fdatasync` unless one is already queued
/// for it. Returns whether a request was queued.
pub(crate) fn request_sync(file: &Arc<File>, queued: &Arc<AtomicBool>) -> bool {
    if queued
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return false;
    }
    let request = Request {
        file: Arc::clone(file),
        queued: Arc::clone(queued),
    };
    if flusher().send(request).is_err() {
        queued.store(false, Ordering::Release);
        return false;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    fn wait_until_clear(queued: &AtomicBool) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while queued.load(Ordering::Acquire) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(
            !queued.load(Ordering::Acquire),
            "the sync must run and clear the flag"
        );
    }

    /// One request per file at a time: the second ask while one is queued
    /// is dropped, and once a worker has run the sync a new ask queues.
    #[test]
    fn requests_coalesce_per_file_until_the_sync_has_run() {
        let dir = tempfile::tempdir().unwrap();
        let file = Arc::new(File::create(dir.path().join("segment.log")).unwrap());
        let queued = Arc::new(AtomicBool::new(false));

        assert!(request_sync(&file, &queued), "the first request queues");
        // Either the sync already ran (flag cleared) or it is still queued
        // (flag set); in the latter case a second request must coalesce.
        if queued.load(Ordering::Acquire) {
            assert!(
                !request_sync(&file, &queued),
                "a queued file is not queued twice"
            );
        }
        wait_until_clear(&queued);
        assert!(
            request_sync(&file, &queued),
            "after it has run, the file can be queued again"
        );
    }

    /// Many segments queued at once are all synced: no request is lost to
    /// the hand-off between workers, and every flag comes back down.
    #[test]
    fn every_queued_file_is_synced_when_many_are_queued_at_once() {
        let dir = tempfile::tempdir().unwrap();
        let segments: Vec<(Arc<File>, Arc<AtomicBool>)> = (0..32)
            .map(|index| {
                let path = dir.path().join(format!("{index}.log"));
                let mut file = File::create(&path).unwrap();
                std::io::Write::write_all(&mut file, &[index as u8; 4096]).unwrap();
                (Arc::new(file), Arc::new(AtomicBool::new(false)))
            })
            .collect();
        for (file, queued) in &segments {
            assert!(request_sync(file, queued));
        }
        for (_, queued) in &segments {
            wait_until_clear(queued);
        }
        assert!(pool_size() >= 4, "at least four syncs may overlap");
    }
}

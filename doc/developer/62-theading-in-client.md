# Threads in the client of CVMFS

This page is meant to provide a reference for the architecture of CVMFS client with respect to how different entities are mapped to threads and how those threads and entities communicate with each other.
To make this architecture document more understandable and grounded we will build it around traces obtained using [uftrace](61-profiling-with-uftrace.md) of different operations which exhibit the various entities of the client, until we obtain a complete view.
The results of those traces are visualized in the [figures](doc/developer/figures).

> **_NOTE_** &nbsp;
> The figures show the *order* of actions. Vertical distance is not time.

## 1. The case of `open()`
This first part is woven around `open()`, in four different scenarios which are the cross product of: a shared vs a private cache and a cold vs a warm open.
For the tracing of those operations we used a test repository `test.cern.ch` which included small regular (unchunked files), served by a local Apache server.
This document will focus on the case of a cold open on a private cache, since it includes the interference of the `DownloadManager` (hence the cold cache version) without including a separate `QuotaManager` which is not directly involved in the `open()` face (hence the private cache version).
For the rest of the scenarios, you can find the corresponding figures in `doc/developer/figures/`

![Threads involved in a cold open with a private cache](figures/open-threads-cold.svg)

The numbers match the figure.

1. **Application.** The process calls `open()` and blocks until the kernel has
   an answer.

2. **Kernel path walk.** The kernel resolves the path one component at a time.
   It has no cached directory entry for the directory or for the file, so it
   sends one `FUSE_LOOKUP` request for each.

3. **`cvmfs_lookup()` for the directory.** A worker translates the parent inode
   into a path (`GetPathForInode`) and looks up the directory entry for the
   child (`GetDirentForPath`). The in-memory caches have no entry yet, so
   `AbstractCatalogManager::LookupPath` queries the SQLite catalog. The inode
   is registered in the inode tracker (`InodeTracker::VfsGet`) because the
   kernel now holds a reference to it. The reply tells the kernel how long it
   may cache the entry.

4. **`cvmfs_lookup()` for the file.** The same steps, usually on another
   worker.

5. **`cvmfs_open()` starts.** A worker resolves the inode back to a path and a
   directory entry. The lookups filled the path-keyed cache but not the
   inode-keyed one, so the catalog is queried once more.
   `PageCacheTracker::Open` decides whether the kernel may keep page cache
   content it already has for this inode. `Fetcher::Fetch` then asks the cache
   manager for the object by its content hash, and `PosixCacheManager::Open`
   reports a miss. The worker opens a cache transaction (`StartTxn`, a
   temporary file in the cache directory) and calls `DownloadManager::Fetch`,
   which writes a pointer to the job description onto the jobs pipe and blocks
   in `Tube::PopFront`.

6. **Download thread starts the transfer.** The download thread sits in
   `poll()` on the jobs pipe and its sockets. It wakes up, takes a curl handle
   (`AcquireCurlHandle`), prepares the request (`InitializeRequest`,
   `SetUrlOptions`: proxy, host and URL) and hands it to libcurl, which sends
   the HTTP request.

7. **Download thread receives.** libcurl calls back for every header line
   (`CallbackCurlHeader`) and for every piece of the body (`CallbackCurlData`).
   The data callback updates the running content hash and puts the still
   compressed data into the job's `Tube`. It does not decompress and does not
   write to disk.

8. **Both threads work concurrently.** The worker wakes up with the data,
   decompresses it (`zlib::DecompressZStream2Sink`) and writes the result into
   the temporary file, then waits for the next element. Decompression runs on
   the worker on purpose, so that concurrent opens do not queue behind the
   single download thread. Meanwhile the download thread finishes the transfer:
   `VerifyAndFinalize` completes the hash and compares it with the expected
   content hash, the curl handle is released, and a stop marker goes into the
   `Tube` together with the result code on the job's result pipe.

9. **`cvmfs_open()` completes.** The worker sees the stop marker and reads the
   result. `OpenFromTxn` flushes the temporary file and yields a file
   descriptor. The descriptor comes from `FdRefcountMgr`, which keeps one
   read-only descriptor per cached object together with an open count; this
   open creates the entry with a count of 1 (the *refcount* marker in the
   figure). `CommitTxn` then renames the file to its final place in the
   cache. `SignalWaitingThreads` passes the result to any other worker that
   asked for the same object in the meantime; such workers wait instead of
   starting a second download. The worker replies with `fuse_reply_open`, and
   the kernel returns the file descriptor to the application.

10. **Release.** When the application closes the file, the kernel sends
    `FUSE_RELEASE`. `cvmfs_release()` updates the page cache tracker and closes
    the descriptor in the cache manager. `FdRefcountMgr::Close` lowers the
    count from 1 to 0, so the descriptor is really closed and its entry
    removed.

The essential point for threading: a cold open occupies one FUSE worker for its
whole duration, and that worker spends the network transfer blocked on a queue
that the single download thread fills.

In a warm cache scenario, the `dentry` is already cached so there is no `cvmfs_lookup()` involved.
Moreover, There is not need to involve the `DownloadManager` since `Fetcher::Fetch()` will be a hit and `PosixCacheManager::Open` will return the file descriptor for the file already present.

For the case of a cold open on a shared cache, things only differ after the decompression of the object:

9. **`cvmfs_open()` commits.** As before, the worker flushes the temporary
   file (`OpenFromTxn`) and renames it into the cache (`CommitTxn`). With a
   quota limit, `CommitTxn` then calls `PosixQuotaManager::Insert`. It writes
   one `kInsert` command with the content hash, the size and the path onto the
   cache manager's FIFO and returns. It does not wait for an answer.

10. **Worker and cache manager work concurrently.** The worker finishes the
    open as in the private case (`SignalWaitingThreads`, `FillOpenFlags`) and
    replies to the kernel. In the cache manager process,
    `MainCommandServer` reads the command and appends it to its command
    buffer. It does not touch the cache database at this point.

11. **Release.** As with a private cache.

12. **The cache manager applies the buffer.** Commands are applied in batches:
    when 32 commands are buffered, or when a command arrives that needs an
    answer (for instance a cleanup or a listing from `cvmfs_talk`). In the
    recorded run nothing else happened, so the batch was applied at unmount.
    `ProcessCommandBunch` runs one SQLite transaction for the whole buffer and
    records the new object with its size and a sequence number. If the new
    object would push the cache over its limit, the cache manager evicts
    objects at this point, in its own process.

The essential point for threading: the cache manager is told about the new
object, but the open does not wait for it. The cache database lags behind the
cache directory by up to one buffer of commands.

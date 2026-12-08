# Threads Involved in Opening a File

This page follows a single `open()` on a CernVM-FS mount through the client and
shows which thread does what, and in which order. It covers two scenarios:

- **Cold open**: the file content is not in the local cache and has to be
  downloaded.
- **Warm open**: the same file is opened again and is served from the cache.

Each scenario is shown for two cache configurations:

| Configuration | Settings | Sections |
|--|--|--|
| Private cache, no quota limit | `CVMFS_SHARED_CACHE=no`, `CVMFS_QUOTA_LIMIT=-1` | 3 and 4 |
| Shared cache with a quota limit (the packaged default) | `CVMFS_SHARED_CACHE=yes`, `CVMFS_QUOTA_LIMIT=4000` | 5 and 6 |

The private cache is the simpler case, because everything happens inside one
process. The shared cache adds a separate cache manager process.

The chain of actions was recorded with
[uftrace](61-profiling-with-uftrace.md) on an instrumented `cvmfs2`. The first
part of this page explains that setup so the traces can be reproduced; the
second part walks through each scenario.

> **_NOTE_** &nbsp;
> The figures show the *order* of actions. Vertical distance is not time.

The recordings were made under these conditions:

| Item | Details |
|--|--|
| Repository | `test.cern.ch`, a test repository whose stratum 0 runs on the same machine and is served by Apache at `http://localhost/cvmfs/test.cern.ch`. Revision 3, a single (root) catalog, no nested catalogs |
| Repository content | 61 small regular files, 1409 bytes in total: `bad` in the root directory and `good/1` to `good/60` |
| File opened | `good/1`: 22 bytes, stored as one zlib-compressed object (not chunked, not external). The figures and commands call it `dir/file` |
| Access | `open(O_RDONLY)` directly followed by `close()`, without reading. Done twice on the same mount, one second apart: the first open is the cold case, the second the warm case |
| Cache | empty cache directory at mount time, one recording per cache configuration |
| Network | direct connection to the server, no proxy |
| Client | built from this source tree (version 2.15.0) with `-pg`, mounted by an unprivileged user through `fusermount3` and run in the foreground |
| System | Ubuntu 24.04, Linux 7.0.0, libfuse 3.14.0, uftrace 0.20 |

Because the file is so small, its content arrives in a single piece. For a
larger file the receive and decompress steps of the cold open repeat once per
piece of data; the order of the other steps does not change. The path has two
components below the mount point, which is why the cold open shows exactly two
lookups.


## 1. Setup

Nothing here needs root: the client is mounted privately with `fusermount3`
and runs from the build tree.

### 1.1 Instrumented client

Build uftrace (v0.20 or newer) as described in
[Function-level Profiling with uftrace](61-profiling-with-uftrace.md), then
build a client with `-pg` instrumentation in its own build directory:

```bash
mkdir build-uftrace && cd build-uftrace
cmake -DENABLE_UFTRACE=ON \
      -DBUILD_SERVER=OFF -DBUILD_RECEIVER=OFF -DBUILD_UNITTESTS=OFF \
      -DBUILD_LIBCVMFS=OFF -DBUILD_LIBCVMFS_CACHE=OFF ../
make -j$(nproc)
```

The client consists of three pieces, and all of them appear in the trace:

| Binary | Role | Namespace in the trace |
|--|--|--|
| `cvmfs2` | small executable that loads the stub | `stub::` |
| `libcvmfs_fuse3_stub.so` | loader: mounts, owns the FUSE session, forwards each callback | `loader::` |
| `libcvmfs_fuse3.so` | the file system itself | `cvmfs::`, `catalog::`, `download::`, ... |

Every FUSE request therefore enters through a `loader::stub_<op>` wrapper,
which calls the matching `cvmfs::cvmfs_<op>` function.

### 1.2 Mount configuration

Any repository works. The example uses a repository served from the same
machine (see [Setup CVMFS Server](40-setup-cvmfs-server.md)), which keeps the
network out of the picture.

```bash
W=$PWD/trace-open               # working directory for this experiment
mkdir -p $W/cache $W/mnt

cat > $W/private.conf <<EOF
CVMFS_CACHE_BASE=$W/cache
CVMFS_RELOAD_SOCKETS=$W/cache
CVMFS_SERVER_URL=http://localhost/cvmfs/test.cern.ch
CVMFS_HTTP_PROXY=DIRECT
CVMFS_PUBLIC_KEY=/etc/cvmfs/keys/test.cern.ch.pub
CVMFS_SHARED_CACHE=no
CVMFS_QUOTA_LIMIT=-1
CVMFS_CLAIM_OWNERSHIP=yes
CVMFS_AUTO_UPDATE=no
EOF
```

With these settings the cache manager is not a thread. It is an object
(`PosixCacheManager`) whose methods run on whichever FUSE worker calls them,
and `CVMFS_QUOTA_LIMIT=-1` selects a quota manager that does nothing
(`NoopQuotaManager`). The whole open path therefore stays on the threads of
one process.

For the shared cache runs, use a second working directory and change two
lines of the configuration to the packaged defaults:

```bash
CVMFS_SHARED_CACHE=yes
CVMFS_QUOTA_LIMIT=4000
```

The first mount then starts the cache manager as a separate process
(`cvmfs2 __cachemgr__`), which keeps the cache database and evicts objects
when the cache is full. Nothing else has to change for the recording: uftrace
follows the new process, and the process inherits `LD_PRELOAD` and
`CVMFS_LIBRARY_PATH`. The cache manager exits when its last mount goes away,
so here it ends together with the client.

### 1.3 Record

Start the client under uftrace in the foreground, open a file twice, unmount.
Unmounting ends the client and with it the recording.

```bash
B=/path/to/build-uftrace/cvmfs

rm -rf $W/cache/* $W/uftrace.data      # empty cache: the first open is cold

DEBUGINFOD_URLS= CVMFS_LIBRARY_PATH=$B \
LD_PRELOAD=$B/libcvmfs_util.so:$B/libcvmfs_crypto.so:$B/libcvmfs_fuse3_stub.so:$B/libcvmfs_fuse3.so \
  uftrace record --no-event -d $W/uftrace.data \
  $B/cvmfs2 -f -o config=$W/private.conf test.cern.ch $W/mnt &

until mountpoint -q $W/mnt; do sleep 0.5; done; sleep 2

# open(2) followed by close(2), nothing else; dir/file stands for any regular
# file one directory below the repository root
OPENER='import os,sys; os.close(os.open(sys.argv[1], os.O_RDONLY))'
python3 -c "$OPENER" $W/mnt/dir/file     # cold
sleep 1
python3 -c "$OPENER" $W/mnt/dir/file     # warm

fusermount3 -u $W/mnt
wait
```

The invocation differs from the server recipe on the uftrace page in three
ways:

| Setting | Why |
|--|--|
| `CVMFS_LIBRARY_PATH=$B` | makes the loader pick up the instrumented libraries from the build tree instead of `/usr/lib` |
| `LD_PRELOAD` of the four CernVM-FS libraries | `cvmfs2` loads them with `dlopen()`. uftrace registers a `dlopen()`ed library but not the libraries it depends on, so functions from `libcvmfs_util` and `libcvmfs_crypto` show up as raw addresses. In addition, `uftrace replay -F <function>` cannot filter on symbols of libraries that were only `dlopen()`ed. Preloading puts all four into the initial module map and fixes both |
| no `--estimate-return` | the client open path records correctly with exact return hooks. With `--estimate-return` the nesting and durations of the FUSE callbacks come out wrong |

### 1.4 Inspect

Function names must be fully qualified when used as a filter.

```bash
# The FUSE callbacks in the order they were served, with the serving thread
uftrace replay -d $W/uftrace.data -D 1 -F '^loader::stub_' -f time,tid

# The call tree of the open handler
uftrace replay -d $W/uftrace.data -F 'cvmfs::cvmfs_open'

# The same, without standard library and string helper noise
uftrace replay -d $W/uftrace.data -F 'cvmfs::cvmfs_open' \
    -N '^std::' -N '^ShortString::' -N 'shash::Digest::Hex::operator.*'

# Everything all threads did in a time window
# (take the timestamps from the first command)
uftrace replay -d $W/uftrace.data -r <start>~<end> -f time,tid
```

The last form is what reveals the hand-over between threads: the FUSE worker
and the download thread have separate call trees, and only the common time
window puts them side by side.

In a shared cache recording the cache manager is a second `cvmfs2` entry in
`uftrace info`. Its main thread runs `PosixQuotaManager::MainCommandServer`;
select it with `--tid <pid of the cache manager>`.

libcurl, libfuse and the kernel are not instrumented. They appear as time spent
inside the CernVM-FS function that calls them. SQLite is compiled into the
client and is instrumented, so catalog queries expand into many `sqlite3*`
calls; add `-N '^sqlite3.*'` to hide them.


## 2. Threads of the Client

A mounted client has the following threads. Only the first two rows take part
in an open.

| Thread | Entry function | Part in `open()` |
|--|--|--|
| FUSE workers | libfuse thread pool, calling `loader::stub_<op>` | serve the lookup, open and release requests |
| Download thread | `download::DownloadManager::MainDownload` | performs the HTTP transfer on a cold open |
| Download thread for external data | `download::DownloadManager::MainDownload` | none |
| Main thread | `main`, then the libfuse session loop | none, it only manages the worker pool |
| Invalidator | `FuseInvalidator::MainInvalidator` | none |
| Dentry cleaner | `glue::DentryTracker::MainCleaner` | none |
| Talk responder | `TalkManager::MainResponder` | none |
| Loader talk | `loader::loader_talk::MainTalk` | none |
| Watchdog listener | `Watchdog::MainWatchdogListener` | none |

libfuse hands each request to any idle worker. Consecutive requests that belong
to the same `open()` system call therefore usually run on different workers.
The worker numbers in the figures are the ones observed in one run and carry
no meaning beyond that.

With a shared cache and a quota limit there is more:

| Where | Thread | Entry function | Part in `open()` |
|--|--|--|--|
| Cache manager process | Main thread | `PosixQuotaManager::MainCommandServer` | receives the insert and touch commands |
| Cache manager process | Watchdog listener | `Watchdog::MainWatchdogListener` | none |
| Client | Unpin listener | `quota::MainUnpinListener` | none, it releases pinned catalogs when the cache manager asks for it |
| Client | Cache manager watchdog | `quota::MainWatchdogListener` | none |


## 3. Private Cache: Cold Open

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


## 4. Private Cache: Warm Open

![Threads involved in a warm open with a private cache](figures/open-threads-warm.svg)

1. **Application.** The process opens the same file again.

2. **Kernel path walk.** The directory entries from the earlier lookups are
   still valid in the kernel, so no `FUSE_LOOKUP` is sent. The kernel goes
   straight to `FUSE_OPEN`.

3. **`cvmfs_open()`.** The path cache and the inode cache both answer, so the
   catalog is not queried. `PageCacheTracker::Open` runs as before.
   `Fetcher::Fetch` asks the cache manager for the object, and
   `PosixCacheManager::Open` finds it and returns a file descriptor. The
   release of the first open had closed the descriptor, so `FdRefcountMgr::Open`
   opens the cached file again and starts a new count at 1. The worker replies
   immediately.

4. **Release.** As in the cold case.

The download thread is never woken and the server is not contacted. The whole
request is handled by one FUSE worker.

If the kernel has dropped the directory entries in the meantime (the cache
timeout expired, or memory pressure), the lookups of the cold case come back
while the content is still served from the cache.


## 5. Shared Cache: Cold Open

![Threads involved in a cold open with a shared cache](figures/open-threads-shared-cold.svg)

Steps 1 to 8 are the same as with a private cache (section 3). The difference
starts when the downloaded object is committed.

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


## 6. Shared Cache: Warm Open

![Threads involved in a warm open with a shared cache](figures/open-threads-shared-warm.svg)

1. **Application.** The process opens the same file again.

2. **Kernel path walk.** No lookups, as with a private cache.

3. **`cvmfs_open()`.** The in-memory caches answer, and
   `PosixCacheManager::Open` finds the object and returns a file descriptor.
   With a quota limit, the cache manager is told that the object was used:
   `PosixQuotaManager::Touch` writes one `kTouch` command with the content
   hash onto the FIFO and returns without waiting.

4. **Worker and cache manager work concurrently.** The worker replies to the
   kernel. The cache manager reads the command and buffers it.

5. **Release.** As with a private cache.

6. **The cache manager applies the buffer.** `ProcessCommandBunch` gives the
   object a new sequence number. Objects with the lowest sequence numbers are
   evicted first, so the touch moves the object to the back of that queue.

Unlike the private cache, a warm open is no longer confined to one FUSE
worker: every open of a cached file sends one command to the cache manager.
The download thread and the server are still not involved.


## 7. Variations Not Shown

The traces cover a regular, non-chunked file. The chain differs in these
cases:

- **Chunked files.** `cvmfs_open()` does not download anything. It registers
  the chunk list and replies; the chunks are fetched on `read()`.
- **External files.** The fetch goes through the external fetcher and the
  second download thread.
- **Overlapping opens of the same file.** In the recorded runs each open is
  released before the next one, so the open count in `FdRefcountMgr` only
  moves between 0 and 1. If a file is opened while an earlier open of the same
  content is still active, `FdRefcountMgr::Open` returns the existing
  descriptor and raises the count instead of opening the file again, and the
  descriptor is closed only when the last of them is released. This was not
  recorded; the statement comes from the source.
- **Private cache with a quota limit.** The insert and touch commands of
  sections 5 and 6 are sent in the same way, over a pipe instead of a FIFO.
  The receiver, `PosixQuotaManager::MainCommandServer`, runs as one more
  thread of the client instead of a separate process. This combination was not
  recorded; the statement comes from the source.

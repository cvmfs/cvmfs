/**
 * This file is part of the CernVM File System.
 */

#include <gtest/gtest.h>
#include <pthread.h>
#include <unistd.h>

#include <cassert>
#include <cstdio>
#include <memory>
#include <string>

#include "aux/tar_files.h"
#include "duplex_libarchive.h"
#include "mock/m_sync_mediator.h"
#include "sync_item.h"
#include "sync_union_tarball.h"
#include "util/atomic.h"
#include "util/posix.h"
#include "util/string.h"

namespace {

class T_SyncUnionTarball : public ::testing::Test {
 protected:
  void SetUp() { m_sync_mediator_.reset(new publish::MockSyncMediator()); }

  std::string CreateTarFile(const std::string &tar_filename,
                            const std::string &base64_data) {
    std::string data_binary;
    Debase64(base64_data, &data_binary);

    std::string tmp_dir = CreateTempDir("test_sync_union");
    assert(!tmp_dir.empty());
    tmp_tar_filename_ = CreateTempPath(tmp_dir + "t_sync_union_tarball", 0666);
    assert(!tmp_tar_filename_.empty());
    assert(SafeWriteToFile(data_binary, tmp_tar_filename_, 0600));

    return tmp_tar_filename_;
  }

  std::string CreateTarWithNestedFile(const std::string &file_path,
                                      const uid_t uid, const gid_t gid) {
    const std::string tmp_dir = CreateTempDir("test_sync_union");
    assert(!tmp_dir.empty());
    tmp_tar_filename_ = CreateTempPath(tmp_dir + "t_sync_union_tarball", 0600);
    assert(!tmp_tar_filename_.empty());

    struct archive *a = archive_write_new();
    assert(a != NULL);
    assert(archive_write_set_format_ustar(a) == ARCHIVE_OK);
    assert(archive_write_open_filename(a, tmp_tar_filename_.c_str())
           == ARCHIVE_OK);

    struct archive_entry *entry = archive_entry_new();
    assert(entry != NULL);
    const char payload[] = "data";
    archive_entry_set_pathname(entry, file_path.c_str());
    archive_entry_set_size(entry, sizeof(payload) - 1);
    archive_entry_set_filetype(entry, AE_IFREG);
    archive_entry_set_perm(entry, 0644);
    archive_entry_set_uid(entry, uid);
    archive_entry_set_gid(entry, gid);
    assert(archive_write_header(a, entry) == ARCHIVE_OK);
    assert(archive_write_data(a, payload, sizeof(payload) - 1)
           == static_cast<la_ssize_t>(sizeof(payload) - 1));
    archive_entry_free(entry);
    assert(archive_write_close(a) == ARCHIVE_OK);
    assert(archive_write_free(a) == ARCHIVE_OK);

    return tmp_tar_filename_;
  }

  virtual void TearDown() { unlink(tmp_tar_filename_.c_str()); }

  std::unique_ptr<publish::MockSyncMediator> m_sync_mediator_;
  std::string tmp_tar_filename_;
};

struct TraverseCtx {
  publish::SyncUnionTarball *sync_union;
  atomic_int32 done;
};

static void *TraverseWorker(void *arg) {
  TraverseCtx *ctx = static_cast<TraverseCtx *>(arg);
  ctx->sync_union->Traverse();
  atomic_inc32(&ctx->done);
  return NULL;
}

TEST_F(T_SyncUnionTarball, Simple) {
  std::string tar_filename = CreateTarFile("tar.tar", simple_tar);
  publish::SyncUnionTarball sync_union(m_sync_mediator_.get(), "", tar_filename,
                                       "tmpsync", -1u, -1u, "", false);

  EXPECT_TRUE(sync_union.Initialize());
  EXPECT_EQ(1, m_sync_mediator_->n_register);

  sync_union.Traverse();
  EXPECT_EQ(2, m_sync_mediator_->n_reg);
  EXPECT_EQ(3, m_sync_mediator_->n_dir);
}

TEST_F(T_SyncUnionTarball, FourEmptyFiles) {
  std::string tar_filename = CreateTarFile("tar.tar", four_empty_files);
  publish::SyncUnionTarball sync_union(m_sync_mediator_.get(), "", tar_filename,
                                       "tmpsync", -1u, -1u, "", false);

  EXPECT_TRUE(sync_union.Initialize());
  EXPECT_EQ(1, m_sync_mediator_->n_register);

  sync_union.Traverse();
  EXPECT_EQ(4, m_sync_mediator_->n_reg);
  EXPECT_EQ(1, m_sync_mediator_->n_dir);
}

TEST_F(T_SyncUnionTarball, Complex) {
  std::string tar_filename = CreateTarFile("tar.tar", complex_tar);
  publish::SyncUnionTarball sync_union(m_sync_mediator_.get(), "", tar_filename,
                                       "tmpsync", -1u, -1u, "", false);

  EXPECT_TRUE(sync_union.Initialize());
  EXPECT_EQ(1, m_sync_mediator_->n_register);

  sync_union.Traverse();
  EXPECT_EQ(3, m_sync_mediator_->n_reg);
  EXPECT_EQ(1, m_sync_mediator_->n_lnk);
  EXPECT_EQ(3, m_sync_mediator_->n_dir);
}

// A tar header block with a bad checksum makes libarchive return
// ARCHIVE_RETRY from archive_read_next_header2().  Traverse() must re-arm the
// read signal before retrying, otherwise it waits forever (see #4127).
// The garbage block is spliced in after the first entry so that libarchive
// still recognizes the archive format; libarchive skips the block on retry
// and the remaining entries are ingested as in the Simple test.  Traverse()
// runs in a worker thread so that a regression shows up as a test failure
// instead of a hang.
TEST_F(T_SyncUnionTarball, DamagedHeaderBlockDoesNotDeadlock) {
  std::string data_binary;
  ASSERT_TRUE(Debase64(simple_tar, &data_binary));
  ASSERT_EQ(4096U, data_binary.size());
  data_binary.insert(512, std::string(512, 'x'));

  const std::string tar_filename = CreateTarFile("tar.tar",
                                                 Base64(data_binary));
  publish::SyncUnionTarball sync_union(m_sync_mediator_.get(), "", tar_filename,
                                       "tmpsync", -1u, -1u, "", false);

  EXPECT_TRUE(sync_union.Initialize());
  EXPECT_EQ(1, m_sync_mediator_->n_register);

  const unsigned kTimeoutMs = 10000;
  TraverseCtx ctx;
  ctx.sync_union = &sync_union;
  atomic_init32(&ctx.done);

  pthread_t worker;
  ASSERT_EQ(0, pthread_create(&worker, NULL, TraverseWorker, &ctx));

  unsigned elapsed_ms = 0;
  while (!atomic_read32(&ctx.done) && elapsed_ms < kTimeoutMs) {
    SafeSleepMs(50);
    elapsed_ms += 50;
  }

  if (!atomic_read32(&ctx.done)) {
    // The worker is stuck in Signal::Wait() and the union engine cannot be
    // destroyed underneath it, so report the failure and abort the process
    // rather than hang at tear-down.
    ADD_FAILURE() << "Traverse() deadlocked on a damaged tar header block";
    fflush(stdout);
    fflush(stderr);
    _exit(1);
  }
  ASSERT_EQ(0, pthread_join(worker, NULL));
  EXPECT_EQ(2, m_sync_mediator_->n_reg);
  EXPECT_EQ(3, m_sync_mediator_->n_dir);
}

TEST_F(T_SyncUnionTarball, FastDeletePassedToRemove) {
  // Create a SyncUnionTarball with fast_delete=true and a to_delete path
  // but no actual tarball (empty string means delete-only mode)
  publish::SyncUnionTarball sync_union(
      m_sync_mediator_.get(), "", "", "", -1u, -1u, "some/nested/dir",
      false /* create_catalog_on_root */, true /* fast_delete */);

  EXPECT_TRUE(sync_union.Initialize());

  sync_union.Traverse();
  // Verify Remove was called with fast_delete=true
  EXPECT_EQ(1, m_sync_mediator_->n_remove);
  EXPECT_TRUE(m_sync_mediator_->last_fast_delete);
}

TEST_F(T_SyncUnionTarball, NoFastDeleteByDefault) {
  // Create a SyncUnionTarball with default fast_delete (false) and a
  // to_delete path
  publish::SyncUnionTarball sync_union(m_sync_mediator_.get(), "", "", "", -1u,
                                       -1u, "some/dir",
                                       false /* create_catalog_on_root */);

  EXPECT_TRUE(sync_union.Initialize());

  sync_union.Traverse();
  // Verify Remove was called with fast_delete=false (default)
  EXPECT_EQ(1, m_sync_mediator_->n_remove);
  EXPECT_FALSE(m_sync_mediator_->last_fast_delete);
}

TEST_F(T_SyncUnionTarball, FastDeleteMultiplePaths) {
  // Test that fast_delete is passed for each path when deleting multiple
  // paths (using the path delimiter ":")
  publish::SyncUnionTarball sync_union(
      m_sync_mediator_.get(), "", "", "", -1u, -1u, "dir/a:dir/b",
      false /* create_catalog_on_root */, true /* fast_delete */);

  EXPECT_TRUE(sync_union.Initialize());

  sync_union.Traverse();
  // Verify Remove was called twice, both with fast_delete=true
  EXPECT_EQ(2, m_sync_mediator_->n_remove);
  EXPECT_TRUE(m_sync_mediator_->last_fast_delete);
}

TEST_F(T_SyncUnionTarball,
       SyntheticParentDirUsesProcessOwnerWhenKeepingOwnership) {
  // Reproduces #4439: a tarball omits parent directory headers and is ingested
  // with -k (uid = -1u, gid = -1u). Synthetic parent directories must not
  // inherit the (uid_t)-1 / (gid_t)-1 sentinel.
  const std::string tar_filename = CreateTarWithNestedFile(
      "parent/sub/file.txt", 1001, 1002);
  publish::SyncUnionTarball sync_union(m_sync_mediator_.get(), "", tar_filename,
                                       "base", static_cast<uid_t>(-1),
                                       static_cast<gid_t>(-1), "", false);

  ASSERT_TRUE(sync_union.Initialize());
  sync_union.Traverse();

  EXPECT_EQ(1, m_sync_mediator_->n_reg);
  EXPECT_EQ(3, m_sync_mediator_->n_dir);

  const char * const kExpectedDirs[] = {"base", "base/parent",
                                        "base/parent/sub"};
  for (size_t i = 0; i < sizeof(kExpectedDirs) / sizeof(kExpectedDirs[0]);
       ++i) {
    ASSERT_EQ(1u, m_sync_mediator_->dir_entries.count(kExpectedDirs[i]))
        << "Missing synthetic directory: " << kExpectedDirs[i];
    const catalog::DirectoryEntryBase
        &dirent = m_sync_mediator_->dir_entries[kExpectedDirs[i]];
    EXPECT_NE(static_cast<uid_t>(-1), dirent.uid());
    EXPECT_NE(static_cast<gid_t>(-1), dirent.gid());
    EXPECT_EQ(getuid(), dirent.uid());
    EXPECT_EQ(getgid(), dirent.gid());
  }
}

TEST_F(T_SyncUnionTarball, SyntheticParentDirUsesExplicitUidGidOverride) {
  const std::string tar_filename = CreateTarWithNestedFile(
      "parent/sub/file.txt", 1001, 1002);
  const uid_t kCustomUid = 1234;
  const gid_t kCustomGid = 5678;
  publish::SyncUnionTarball sync_union(m_sync_mediator_.get(), "", tar_filename,
                                       "base", kCustomUid, kCustomGid, "",
                                       false);

  ASSERT_TRUE(sync_union.Initialize());
  sync_union.Traverse();

  EXPECT_EQ(3, m_sync_mediator_->n_dir);
  const char * const kExpectedDirs[] = {"base", "base/parent",
                                        "base/parent/sub"};
  for (size_t i = 0; i < sizeof(kExpectedDirs) / sizeof(kExpectedDirs[0]);
       ++i) {
    ASSERT_EQ(1u, m_sync_mediator_->dir_entries.count(kExpectedDirs[i]));
    const catalog::DirectoryEntryBase
        &dirent = m_sync_mediator_->dir_entries[kExpectedDirs[i]];
    EXPECT_EQ(kCustomUid, dirent.uid());
    EXPECT_EQ(kCustomGid, dirent.gid());
  }
}

TEST_F(T_SyncUnionTarball,
       SyntheticParentDirPartialUidOverrideFallsBackPerField) {
  const std::string tar_filename = CreateTarWithNestedFile("parent/file.txt",
                                                           1001, 1002);
  const uid_t kCustomUid = 1234;
  publish::SyncUnionTarball sync_union(m_sync_mediator_.get(), "", tar_filename,
                                       "base", kCustomUid,
                                       static_cast<gid_t>(-1), "", false);

  ASSERT_TRUE(sync_union.Initialize());
  sync_union.Traverse();

  ASSERT_EQ(1u, m_sync_mediator_->dir_entries.count("base/parent"));
  const catalog::DirectoryEntryBase &dirent = m_sync_mediator_
                                                  ->dir_entries["base/parent"];
  EXPECT_EQ(kCustomUid, dirent.uid());
  EXPECT_NE(static_cast<gid_t>(-1), dirent.gid());
  EXPECT_EQ(getgid(), dirent.gid());
}

}  // namespace

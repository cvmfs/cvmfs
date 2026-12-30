/**
 * This file is part of the CernVM File System.
 */

#include <archive.h>
#include <archive_entry.h>
#include <gtest/gtest.h>
#include <pthread.h>
#include <unistd.h>

#include <cassert>
#include <cstdio>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include "aux/tar_files.h"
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

  std::string WriteTarFile(const std::string &data_binary) {
    return CreateTarFile("tar.tar", Base64(data_binary));
  }

  virtual void TearDown() { unlink(tmp_tar_filename_.c_str()); }

  std::unique_ptr<publish::MockSyncMediator> m_sync_mediator_;
  std::string tmp_tar_filename_;
};

struct TarMember {
  TarMember(const std::string &p, mode_t t, mode_t m = 0644,
            const std::string &l = "")
      : path(p), type(t), perm(m), link(l) { }
  std::string path;
  mode_t type;  ///< AE_IFREG, AE_IFDIR, ... or 0 for a hard link to `link`
  mode_t perm;
  std::string link;
};

/**
 * Builds a tar archive with empty members.  If end_marker is false the
 * archive stops right after the last member, as if the stream was cut at a
 * block boundary.
 */
std::string BuildTar(const std::vector<TarMember> &members,
                     bool end_marker = true) {
  std::vector<char> buffer(1 << 20);
  size_t used = 0;
  struct archive *a = archive_write_new();
  assert(archive_write_set_format_pax_restricted(a) == ARCHIVE_OK);
  // Unblocked writes so that `used` is exact after each member
  assert(archive_write_set_bytes_per_block(a, 0) == ARCHIVE_OK);
  assert(archive_write_open_memory(a, &buffer[0], buffer.size(), &used)
         == ARCHIVE_OK);
  for (unsigned i = 0; i < members.size(); ++i) {
    const TarMember &m = members[i];
    struct archive_entry *entry = archive_entry_new();
    archive_entry_set_pathname(entry, m.path.c_str());
    if (m.type == 0) {
      archive_entry_set_filetype(entry, AE_IFREG);
      archive_entry_set_hardlink(entry, m.link.c_str());
    } else {
      archive_entry_set_filetype(entry, m.type);
      if (m.type == AE_IFLNK)
        archive_entry_set_symlink(entry, m.link.c_str());
    }
    archive_entry_set_perm(entry, m.perm);
    archive_entry_set_size(entry, 0);
    assert(archive_write_header(a, entry) == ARCHIVE_OK);
    archive_entry_free(entry);
  }
  const size_t members_end = used;
  assert(archive_write_close(a) == ARCHIVE_OK);
  archive_write_free(a);
  return std::string(&buffer[0], end_marker ? used : members_end);
}

/**
 * Remembers the order in which files are added and nested catalogs are created
 */
class OrderSyncMediator : public publish::MockSyncMediator {
 public:
  virtual void Add(SharedPtr<publish::SyncItem> entry) {
    Record(entry);
    publish::MockSyncMediator::Add(entry);
  }
  virtual void Touch(SharedPtr<publish::SyncItem> entry) { Record(entry); }

  std::string order;
  unsigned last_catalog_mode = 0;  ///< mode of the last nested catalog root

 private:
  void Record(SharedPtr<publish::SyncItem> entry) {
    if (entry->IsDirectory() && entry->HasCatalogMarker()) {
      order += "[" + entry->GetRelativePath() + "] ";
      last_catalog_mode = entry->CreateBasicCatalogDirent(false).mode();
    } else if (entry->IsRegularFile()) {
      order += entry->GetRelativePath() + " ";
    }
  }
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

// The nested catalog is created as soon as its marker is found, so that the
// files that follow go directly into it.
TEST_F(T_SyncUnionTarball, EarlyNestedCatalog) {
  std::vector<TarMember> members;
  members.push_back(TarMember("pkg", AE_IFDIR, 0755));
  members.push_back(TarMember("pkg/.cvmfscatalog", AE_IFREG));
  members.push_back(TarMember("pkg/file", AE_IFREG));
  const std::string tar_filename = WriteTarFile(BuildTar(members));
  OrderSyncMediator mediator;
  publish::SyncUnionTarball sync_union(&mediator, "", tar_filename, "tmpsync",
                                       -1u, -1u, "", false);
  EXPECT_TRUE(sync_union.Initialize());
  sync_union.Traverse();
  EXPECT_EQ("tmpsync/pkg/.cvmfscatalog [tmpsync/pkg] tmpsync/pkg/file ",
            mediator.order);
}

// If the directory itself comes later in the archive, its final attributes are
// not known yet and the nested catalog has to wait until the end.
TEST_F(T_SyncUnionTarball, LateNestedCatalog) {
  std::vector<TarMember> members;
  members.push_back(TarMember("pkg/.cvmfscatalog", AE_IFREG));
  members.push_back(TarMember("pkg/file", AE_IFREG));
  members.push_back(TarMember("pkg", AE_IFDIR, 0755));
  const std::string tar_filename = WriteTarFile(BuildTar(members));
  OrderSyncMediator mediator;
  publish::SyncUnionTarball sync_union(&mediator, "", tar_filename, "tmpsync",
                                       -1u, -1u, "", false);
  EXPECT_TRUE(sync_union.Initialize());
  sync_union.Traverse();
  EXPECT_EQ("tmpsync/pkg/.cvmfscatalog tmpsync/pkg/file [tmpsync/pkg] ",
            mediator.order);
}

// The catalog on the base directory is created before all the entries.  If the
// archive has an entry for its root, the attributes from there are used.
TEST_F(T_SyncUnionTarball, EarlyRootCatalog) {
  for (unsigned root_position = 0; root_position <= 2; ++root_position) {
    SCOPED_TRACE(root_position);
    std::vector<TarMember> members;
    if (root_position == 1)
      members.push_back(TarMember("./", AE_IFDIR, 0700));
    members.push_back(TarMember("file", AE_IFREG));
    if (root_position == 2)
      members.push_back(TarMember("./", AE_IFDIR, 0700));
    const std::string tar_filename = WriteTarFile(BuildTar(members));
    OrderSyncMediator mediator;
    publish::SyncUnionTarball sync_union(&mediator, "", tar_filename, "base",
                                         -1u, -1u, "",
                                         true /* create_catalog_on_root */);
    EXPECT_TRUE(sync_union.Initialize());
    sync_union.Traverse();
    const bool has_root = root_position > 0;
    EXPECT_EQ(std::string("base/.cvmfscatalog [base] base/file ")
                  + (has_root ? "[base] " : ""),
              mediator.order);
    EXPECT_EQ(has_root ? 0700U : 0755U, mediator.last_catalog_mode & 07777);
  }
}

// If the directory is repeated after its nested catalog was created, as in
// archives extended by `tar -r`, the attributes of the last entry are used.
TEST_F(T_SyncUnionTarball, RepeatedNestedCatalogDirectory) {
  std::vector<TarMember> members;
  members.push_back(TarMember("pkg", AE_IFDIR, 0755));
  members.push_back(TarMember("pkg/.cvmfscatalog", AE_IFREG));
  members.push_back(TarMember("pkg", AE_IFDIR, 0750));
  members.push_back(TarMember("pkg", AE_IFDIR, 0700));
  members.push_back(TarMember("pkg/file", AE_IFREG));
  const std::string tar_filename = WriteTarFile(BuildTar(members));
  OrderSyncMediator mediator;
  publish::SyncUnionTarball sync_union(&mediator, "", tar_filename, "tmpsync",
                                       -1u, -1u, "", false);
  EXPECT_TRUE(sync_union.Initialize());
  sync_union.Traverse();
  EXPECT_EQ("tmpsync/pkg/.cvmfscatalog [tmpsync/pkg] tmpsync/pkg/file "
            "[tmpsync/pkg] ",
            mediator.order);
  EXPECT_EQ(0700U, mediator.last_catalog_mode & 07777);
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

// Archive paths are added to the catalog verbatim, so "." and ".." components
// would end up as entries with these names instead of being resolved
TEST_F(T_SyncUnionTarball, RejectsDotComponents) {
  const char *paths[] = {"../escape", "a/../../escape", "a/..",
                         "a/./b",     "./../escape",    "/../escape"};
  for (unsigned i = 0; i < sizeof(paths) / sizeof(paths[0]); ++i) {
    SCOPED_TRACE(paths[i]);
    std::vector<TarMember> members;
    members.push_back(TarMember("a/", AE_IFDIR, 0755));
    members.push_back(TarMember(paths[i], AE_IFREG));
    const std::string tar_filename = WriteTarFile(BuildTar(members));
    publish::MockSyncMediator mediator;
    publish::SyncUnionTarball sync_union(&mediator, "", tar_filename, "base",
                                         -1u, -1u, "", false);
    EXPECT_TRUE(sync_union.Initialize());
    EXPECT_THROW(sync_union.Traverse(), std::runtime_error);
  }
}

TEST_F(T_SyncUnionTarball, RejectsDotComponentsInHardlinkTarget) {
  std::vector<TarMember> members;
  members.push_back(TarMember("a", 0, 0644, "../outside"));
  const std::string tar_filename = WriteTarFile(BuildTar(members));
  publish::SyncUnionTarball sync_union(m_sync_mediator_.get(), "", tar_filename,
                                       "base", -1u, -1u, "", false);
  EXPECT_TRUE(sync_union.Initialize());
  EXPECT_THROW(sync_union.Traverse(), std::runtime_error);
}

// GNU tar writes "./" for the root of the archive and Python's tarfile "."
TEST_F(T_SyncUnionTarball, AcceptsArchiveRoot) {
  std::vector<TarMember> members;
  members.push_back(TarMember(".", AE_IFDIR, 0755));
  members.push_back(TarMember("./", AE_IFDIR, 0755));
  members.push_back(TarMember("./a/", AE_IFDIR, 0755));
  members.push_back(TarMember("./a/file", AE_IFREG));
  members.push_back(TarMember("./a/link", 0, 0644, "./a/file"));
  members.push_back(TarMember("b..c", AE_IFREG));
  const std::string tar_filename = WriteTarFile(BuildTar(members));
  publish::SyncUnionTarball sync_union(m_sync_mediator_.get(), "", tar_filename,
                                       "base", -1u, -1u, "", false);
  EXPECT_TRUE(sync_union.Initialize());
  sync_union.Traverse();
  EXPECT_EQ(2, m_sync_mediator_->n_reg);
}

// libarchive treats input ending at a block boundary as the end of the archive
TEST_F(T_SyncUnionTarball, RejectsMissingEndOfArchiveMarker) {
  std::vector<TarMember> members;
  members.push_back(TarMember("a/", AE_IFDIR, 0755));
  members.push_back(TarMember("a/file", AE_IFREG));
  const std::string tar_filename = WriteTarFile(BuildTar(members, false));
  publish::SyncUnionTarball sync_union(m_sync_mediator_.get(), "", tar_filename,
                                       "base", -1u, -1u, "", false);
  EXPECT_TRUE(sync_union.Initialize());
  EXPECT_THROW(sync_union.Traverse(), std::runtime_error);
}

TEST_F(T_SyncUnionTarball, AcceptsSingleZeroBlockMarker) {
  std::vector<TarMember> members;
  members.push_back(TarMember("file", AE_IFREG));
  const std::string tar_filename = WriteTarFile(BuildTar(members, false)
                                                + std::string(512, '\0'));
  publish::SyncUnionTarball sync_union(m_sync_mediator_.get(), "", tar_filename,
                                       "base", -1u, -1u, "", false);
  EXPECT_TRUE(sync_union.Initialize());
  sync_union.Traverse();
  EXPECT_EQ(1, m_sync_mediator_->n_reg);
}

TEST_F(T_SyncUnionTarball, AcceptsEmptyInput) {
  const std::string tar_filename = WriteTarFile("");
  publish::SyncUnionTarball sync_union(m_sync_mediator_.get(), "", tar_filename,
                                       "base", -1u, -1u, "", false);
  EXPECT_TRUE(sync_union.Initialize());
  sync_union.Traverse();
  EXPECT_EQ(0, m_sync_mediator_->n_reg);
}

}  // namespace

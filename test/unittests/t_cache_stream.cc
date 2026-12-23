/**
 * This file is part of the CernVM File System.
 */

#include <cache_posix.h>
#include <cache_stream.h>
#include <compression/compression.h>
#include <crypto/hash.h>
#include <gtest/gtest.h>
#include <network/download.h>
#include <statistics.h>
#include <util/posix.h>

#include <cstdlib>
#include <memory>

class T_StreamingCacheManager : public ::testing::Test {
 protected:
  void StageFile(const std::string &content, shash::Any *hash) {
    void *zipped_buf;
    uint64_t zipped_size;
    zlib::CompressMem2Mem(content.data(),
                          static_cast<int64_t>(content.length()), &zipped_buf,
                          &zipped_size);
    std::string zipped_data(reinterpret_cast<char *>(zipped_buf), zipped_size);
    free(zipped_buf);
    HashString(zipped_data, hash);
    EXPECT_TRUE(SafeWriteToFile(zipped_data, "data/" + hash->MakePath(), 0600));
  }

  virtual void SetUp() {
    statistics_.reset(new perf::Statistics());
    download_mgr_.reset(new download::DownloadManager(
        16, perf::StatisticsTemplate("download", statistics_.get())));
    download_mgr_->SetHostChain("file://" + GetCurrentWorkingDirectory());
    backing_cache_.reset(
        PosixCacheManager::Create("cache", true /* alien_cache */));
    backing_cache_ref_ = backing_cache_.get();
    streaming_cache_.reset(new StreamingCacheManager(
        32, backing_cache_.release(), download_mgr_.get(), NULL, 1000,
        statistics_.get()));

    EXPECT_TRUE(MkdirDeep("data", 0700));
    EXPECT_TRUE(MakeCacheDirectories("data", 0700));
    hash_demo_.algorithm = shash::kShake128;
    demo_ = "Hello, World!";
    StageFile(demo_, &hash_demo_);
  }

  virtual void TearDown() {
    streaming_cache_.reset();
    download_mgr_.reset();
    statistics_.reset();
  }

  std::unique_ptr<perf::Statistics> statistics_;
  std::unique_ptr<download::DownloadManager> download_mgr_;
  std::unique_ptr<PosixCacheManager> backing_cache_;
  std::unique_ptr<StreamingCacheManager> streaming_cache_;

  CacheManager *backing_cache_ref_;
  std::string demo_;
  shash::Any hash_demo_;
};


TEST_F(T_StreamingCacheManager, Basics) {
  CacheManager::LabeledObject labeled_obj(hash_demo_);
  labeled_obj.label.size = demo_.length();

  int fd = streaming_cache_->Open(labeled_obj);
  EXPECT_GE(fd, 0);
  EXPECT_EQ(0, streaming_cache_->counters().n_downloads->Get());
  EXPECT_EQ(static_cast<int64_t>(demo_.length()),
            streaming_cache_->GetSize(fd));
  EXPECT_EQ(1, streaming_cache_->counters().n_downloads->Get());
  EXPECT_EQ(1, streaming_cache_->counters().n_buffer_objects->Get());
  EXPECT_EQ(static_cast<int64_t>(demo_.length()),
            streaming_cache_->counters().sz_transferred_bytes->Get());
  char W = 0;
  EXPECT_EQ(1, streaming_cache_->Pread(fd, &W, 1, 7));
  EXPECT_EQ('W', W);
  EXPECT_EQ(1, streaming_cache_->counters().n_buffer_hits->Get());
  EXPECT_EQ(0, streaming_cache_->Close(fd));
  EXPECT_EQ(-ENOENT, backing_cache_ref_->Open(labeled_obj));
}


TEST_F(T_StreamingCacheManager, UnknownSize) {
  CacheManager::LabeledObject labeled_obj(hash_demo_);
  int fd = streaming_cache_->Open(labeled_obj);
  EXPECT_GE(fd, 0);
  EXPECT_EQ(static_cast<int64_t>(demo_.length()),
            streaming_cache_->GetSize(fd));
  EXPECT_EQ(1, streaming_cache_->counters().n_downloads->Get());
  EXPECT_EQ(1, streaming_cache_->counters().n_buffer_obstacles->Get());
  EXPECT_EQ(static_cast<int64_t>(demo_.length()),
            streaming_cache_->counters().sz_transferred_bytes->Get());
  char W = 0;
  EXPECT_EQ(1, streaming_cache_->Pread(fd, &W, 1, 7));
  EXPECT_EQ('W', W);
  EXPECT_EQ(0, streaming_cache_->Close(fd));
  EXPECT_EQ(-ENOENT, backing_cache_ref_->Open(labeled_obj));
}


TEST_F(T_StreamingCacheManager, SaveState) {
  const CacheManager::LabeledObject object(hash_demo_);
  const int fd_closed = streaming_cache_->Open(object);
  const int fd = streaming_cache_->Open(object);
  EXPECT_GE(fd_closed, 0);
  EXPECT_GE(fd, 0);
  EXPECT_EQ(0, streaming_cache_->Close(fd_closed));

  void *data = streaming_cache_->SaveState(-1);
  perf::Statistics new_statistics;
  streaming_cache_.reset(new StreamingCacheManager(
      32, PosixCacheManager::Create("cache", true /* alien_cache */),
      download_mgr_.get(), NULL, 1000, &new_statistics));
  streaming_cache_->RestoreState(-1, data);
  streaming_cache_->FreeState(-1, data);

  char buffer[64];
  EXPECT_EQ(static_cast<int64_t>(demo_.length()),
            streaming_cache_->Pread(fd, buffer, sizeof(buffer), 0));
  EXPECT_EQ(demo_, std::string(buffer, demo_.length()));
  EXPECT_EQ(-EBADF, streaming_cache_->Close(fd_closed));
  EXPECT_EQ(fd_closed, streaming_cache_->Open(object));
  EXPECT_EQ(0, streaming_cache_->Close(fd_closed));
  EXPECT_EQ(0, streaming_cache_->Close(fd));
  streaming_cache_.reset();
}

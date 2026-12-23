/**
 * This file is part of the CernVM File System.
 */

#include <gtest/gtest.h>

#include <map>
#include <memory>
#include <new>

#include "fd_table.h"
#include "util/prng.h"

using namespace std;  // NOLINT

class T_FdTable : public ::testing::Test {
 protected:
  virtual void SetUp() { fd_table_ = new FdTable<int>(5, -1); }

  virtual void TearDown() { delete fd_table_; }

  FdTable<int> *fd_table_;
};


TEST_F(T_FdTable, Basics) {
  EXPECT_GE(fd_table_->OpenFd(0), 0);
  EXPECT_GE(fd_table_->OpenFd(1), 0);
  EXPECT_GE(fd_table_->OpenFd(2), 0);
  EXPECT_GE(fd_table_->OpenFd(3), 0);
  EXPECT_GE(fd_table_->OpenFd(4), 0);

  EXPECT_EQ(-ENFILE, fd_table_->OpenFd(5));

  EXPECT_EQ(0, fd_table_->CloseFd(0));
  int fd = fd_table_->OpenFd(5);
  EXPECT_GE(fd, 0);
  EXPECT_EQ(-1, fd_table_->GetHandle(5));
  EXPECT_EQ(-1, fd_table_->GetHandle(-1));
  EXPECT_EQ(5, fd_table_->GetHandle(fd));
  EXPECT_EQ(-EBADF, fd_table_->CloseFd(5));
  EXPECT_EQ(-EBADF, fd_table_->CloseFd(-1));
  EXPECT_EQ(0, fd_table_->CloseFd(fd));
  EXPECT_EQ(-EBADF, fd_table_->CloseFd(fd));
  EXPECT_EQ(-1, fd_table_->GetHandle(fd));
  EXPECT_GE(fd_table_->OpenFd(6), 0);
}


TEST_F(T_FdTable, Stress) {
  map<int, int> open_fds;
  Prng prng;
  prng.InitLocaltime();
  for (unsigned i = 0; i < 1000000; ++i) {
    int op = prng.Next(2);
    if (op % 2 == 0) {
      // Open
      int fd = fd_table_->OpenFd(i);
      if (open_fds.size() < 5) {
        EXPECT_GE(fd, 0);
        open_fds[fd] = i;
      } else {
        EXPECT_EQ(-ENFILE, fd);
      }
    } else {
      // Access & Close
      if (open_fds.size() == 0) {
        int fd = prng.Next(5);
        EXPECT_EQ(-1, fd_table_->GetHandle(fd));
        EXPECT_EQ(-EBADF, fd_table_->CloseFd(fd));
      } else {
        unsigned fd_idx = (open_fds.size() > 1) ? prng.Next(open_fds.size())
                                                : 0;
        map<int, int>::const_iterator iter = open_fds.begin();
        for (unsigned i = 0; i < fd_idx; ++i, ++iter) {
        }
        EXPECT_EQ(iter->second, fd_table_->GetHandle(iter->first));
        EXPECT_EQ(0, fd_table_->CloseFd(iter->first));
        open_fds.erase(iter->first);
      }
    }
  }
}


namespace {

const unsigned kBlock = 1u << LazyFdTable<int>::kBlockShift;

/**
 * Opens and closes the same descriptors in both tables, which have to return
 * the same numbers.
 */
void RandomOps(FdTable<int> *eager, LazyFdTable<int> *lazy, Prng *prng,
               unsigned num_ops, unsigned percent_open) {
  for (unsigned i = 0; i < num_ops; ++i) {
    if (prng->Next(100) < percent_open) {
      ASSERT_EQ(eager->OpenFd(i), lazy->OpenFd(i));
    } else {
      const int fd = static_cast<int>(prng->Next(eager->GetMaxFds() + 2)) - 1;
      ASSERT_EQ(eager->CloseFd(fd), lazy->CloseFd(fd));
    }
  }
}

void ExpectSame(FdTable<int> *eager, LazyFdTable<int> *lazy) {
  ASSERT_EQ(eager->GetMaxFds(), lazy->GetMaxFds());
  for (int fd = -1; fd <= static_cast<int>(eager->GetMaxFds()); ++fd)
    ASSERT_EQ(eager->GetHandle(fd), lazy->GetHandle(fd));
}

/**
 * Closes everything and fills up the tables, which compares the entire order
 * of the free numbers.
 */
void DrainAndFill(FdTable<int> *eager, LazyFdTable<int> *lazy) {
  for (unsigned i = 0; i < eager->GetMaxFds(); ++i)
    ASSERT_EQ(eager->CloseFd(i), lazy->CloseFd(i));
  for (unsigned i = 0; i <= eager->GetMaxFds(); ++i)
    ASSERT_EQ(eager->OpenFd(i), lazy->OpenFd(i));
}

/**
 * Given two tables with the same content, reloads from the old to the new
 * version and vice versa.
 */
void CheckReload(FdTable<int> *eager, LazyFdTable<int> *lazy) {
  // The capacity is taken from the saved state
  FdTable<int> old_version(5, -1);
  old_version.AssignFrom(*std::unique_ptr<FdTable<int> >(lazy->SaveToLegacy()));
  LazyFdTable<int> new_version(5, -1);
  new_version.RestoreFromLegacy(
      *std::unique_ptr<FdTable<int> >(eager->Clone()));

  ExpectSame(eager, &new_version);
  ExpectSame(&old_version, lazy);
  DrainAndFill(&old_version, &new_version);
}

/**
 * Copying throws once copies_until_failure copies have been made.  A failed
 * assignment leaves a modified handle.
 */
struct FragileHandle {
  static int copies_until_failure;
  static void CountCopy() {
    if (copies_until_failure-- == 0)
      throw std::bad_alloc();
  }
  explicit FragileHandle(int v) : value(v) { }
  FragileHandle(const FragileHandle &other) : value(other.value) {
    CountCopy();
  }
  FragileHandle(FragileHandle &&other) noexcept : value(other.value) { }
  FragileHandle &operator=(const FragileHandle &other) {
    value = other.value;
    CountCopy();
    return *this;
  }
  FragileHandle &operator=(FragileHandle &&other) noexcept {
    value = other.value;
    return *this;
  }
  bool operator==(const FragileHandle &o) const { return value == o.value; }
  bool operator!=(const FragileHandle &o) const { return value != o.value; }
  int value;
};
int FragileHandle::copies_until_failure = -1;

}  // anonymous namespace


TEST_F(T_FdTable, LazyNumbering) {
  Prng prng;
  prng.InitSeed(4318);
  // The last block has only 10 descriptors
  FdTable<int> eager(2 * kBlock + 10, -1);
  LazyFdTable<int> lazy(2 * kBlock + 10, -1);
  RandomOps(&eager, &lazy, &prng, 40000, 90);
  ExpectSame(&eager, &lazy);
  RandomOps(&eager, &lazy, &prng, 40000, 30);
  ExpectSame(&eager, &lazy);
}


TEST_F(T_FdTable, LazyCapacity) {
  LazyFdTable<int> lazy(kBlock + 1, -1);
  EXPECT_EQ(kBlock + 1, lazy.GetMaxFds());
  EXPECT_EQ(-EINVAL, lazy.OpenFd(-1));
  EXPECT_EQ(-EBADF, lazy.CloseFd(0));
  EXPECT_EQ(-1, lazy.GetHandle(kBlock));
  for (unsigned i = 0; i <= kBlock; ++i)
    ASSERT_EQ(static_cast<int>(i), lazy.OpenFd(i));
  EXPECT_EQ(-ENFILE, lazy.OpenFd(1));
  EXPECT_EQ(0, lazy.CloseFd(7));
  EXPECT_EQ(7, lazy.OpenFd(1));
  EXPECT_EQ(-ENFILE, lazy.OpenFd(1));
}


TEST_F(T_FdTable, LazySavedState) {
  Prng prng;
  prng.InitSeed(4318);
  const unsigned capacity = 2 * kBlock + 10;
  FdTable<int> eager(capacity, -1);
  LazyFdTable<int> lazy(capacity, -1);

  // Few descriptors, all in their initial place
  for (int i = 0; i < 10; ++i)
    ASSERT_EQ(eager.OpenFd(i), lazy.OpenFd(i));
  CheckReload(&eager, &lazy);

  // Full, and the numbers were reused in random order
  RandomOps(&eager, &lazy, &prng, 40000, 60);
  for (unsigned i = 0; i < capacity; ++i)
    ASSERT_EQ(eager.OpenFd(i), lazy.OpenFd(i));
  CheckReload(&eager, &lazy);

  // Sparse
  RandomOps(&eager, &lazy, &prng, 40000, 10);
  CheckReload(&eager, &lazy);
}


TEST_F(T_FdTable, LazyFailedAllocation) {
  LazyFdTable<FragileHandle> lazy(2, FragileHandle(-1));
  const FragileHandle handle(11);
  // Every copy fails once: of the handle and of those in the first block
  int fd = -1;
  int num_failures = 0;
  const int kMaxAttempts = 100;
  for (int i = 0; i < kMaxAttempts && fd < 0; ++i) {
    FragileHandle::copies_until_failure = i;
    try {
      fd = lazy.OpenFd(handle);
    } catch (const std::bad_alloc &) {
      ++num_failures;
    }
    FragileHandle::copies_until_failure = -1;
    if (fd < 0) {
      ASSERT_EQ(-1, lazy.GetHandle(0).value);
    }
  }
  ASSERT_EQ(0, fd) << "OpenFd failed after " << kMaxAttempts << " attempts";
  EXPECT_GT(num_failures, 1);
  EXPECT_EQ(1, lazy.OpenFd(handle));
  EXPECT_EQ(-ENFILE, lazy.OpenFd(handle));
  EXPECT_EQ(11, lazy.GetHandle(0).value);
  EXPECT_EQ(11, lazy.GetHandle(1).value);
}

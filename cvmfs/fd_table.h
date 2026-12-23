/**
 * This file is part of the CernVM File System.
 */

#ifndef CVMFS_FD_TABLE_H_
#define CVMFS_FD_TABLE_H_

#include <errno.h>
#include <inttypes.h>
#include <stdint.h>

#include <cassert>
#include <cstddef>
#include <memory>
#include <utility>
#include <vector>

#include "util/single_copy.h"

template<class HandleT>
class LazyFdTable;

/**
 * Maintains integers mapped to custom open file descriptors.  File descriptors
 * can be added, removed, and accessed.  All operations take constant time.  The
 * maximum file descriptor number needs to be known upfront.
 *
 * Note that new file descriptors do not necessarily have the smallest available
 * number but any number between 0..max_open_fds.
 *
 * This class is used by a couple of cache managers.
 */
template<class HandleT>
class FdTable : SingleCopy {
  // Converts to and from the saved state of a reload
  template<class>
  friend class LazyFdTable;

 public:
  FdTable(unsigned max_open_fds, const HandleT &invalid_handle)
      : invalid_handle_(invalid_handle)
      , fd_pivot_(0)
      , fd_index_(max_open_fds)
      , open_fds_(max_open_fds, FdWrapper(invalid_handle_, 0)) {
    assert(max_open_fds > 0);
    for (unsigned i = 0; i < max_open_fds; ++i) {
      fd_index_[i] = i;
      open_fds_[i].index = i;
    }
  }

  /**
   * Used to restore the state.
   */
  void AssignFrom(const FdTable<HandleT> &other) {
    invalid_handle_ = other.invalid_handle_;
    fd_pivot_ = other.fd_pivot_;
    fd_index_.resize(other.fd_index_.size());
    open_fds_.resize(other.open_fds_.size(), FdWrapper(invalid_handle_, 0));
    for (unsigned i = 0; i < fd_index_.size(); ++i) {
      fd_index_[i] = other.fd_index_[i];
      open_fds_[i] = other.open_fds_[i];
    }
  }

  /**
   * Used to save the state.
   */
  FdTable<HandleT> *Clone() {
    FdTable<HandleT> *result = new FdTable<HandleT>(open_fds_.size(),
                                                    invalid_handle_);
    result->fd_pivot_ = fd_pivot_;
    for (unsigned i = 0; i < fd_index_.size(); ++i) {
      result->fd_index_[i] = fd_index_[i];
      result->open_fds_[i] = open_fds_[i];
    }
    return result;
  }


  /**
   * Registers fd with a currently unused number.  If the table is full,
   * returns -ENFILE;
   */
  int OpenFd(const HandleT &handle) {
    if (handle == invalid_handle_)
      return -EINVAL;
    if (fd_pivot_ >= fd_index_.size())
      return -ENFILE;

    size_t const next_fd = fd_index_[fd_pivot_];
    assert(next_fd < open_fds_.size());
    assert(open_fds_[next_fd].handle == invalid_handle_);
    open_fds_[next_fd] = FdWrapper(handle, fd_pivot_);
    ++fd_pivot_;
    return next_fd;
  }

  /**
   * For invalid and unused numbers, the invalid handle is returned.
   */
  HandleT GetHandle(int fd) {
    return IsValid(fd) ? open_fds_[fd].handle : invalid_handle_;
  }


  /**
   * Releases fd back to the set of available numbers.  Gracefully handles
   * invalid handles (-EBADFD)
   */
  int CloseFd(int fd) {
    if (!IsValid(fd))
      return -EBADF;

    unsigned const index = open_fds_[fd].index;
    assert(index < fd_index_.size());
    assert(fd_pivot_ <= fd_index_.size());
    assert(fd_pivot_ > 0);
    open_fds_[fd].handle = invalid_handle_;
    --fd_pivot_;
    if (index < fd_pivot_) {
      unsigned const other = fd_index_[fd_pivot_];
      assert(other < open_fds_.size());
      assert(open_fds_[other].handle != invalid_handle_);
      open_fds_[other].index = index;
      fd_index_[index] = other;
      fd_index_[fd_pivot_] = fd;
    }
    return 0;
  }

  unsigned GetMaxFds() const { return fd_index_.size(); }

 private:
  struct FdWrapper {
    FdWrapper(HandleT h, unsigned i) : handle(h), index(i) { }

    HandleT handle;
    /**
     * Back-pointer into fd_index_, which is needed when closing a file.
     */
    unsigned index;
  };


  inline bool IsValid(int fd) {
    if ((fd < 0) || (static_cast<unsigned>(fd) >= open_fds_.size()))
      return false;
    return open_fds_[fd].handle != invalid_handle_;
  }

  /**
   * An unused (available) file descriptor.
   */
  HandleT invalid_handle_;
  /**
   * The index of the first available file descriptor in fd_index_.
   */
  unsigned fd_pivot_;
  /**
   * Maps into open_fds_.  Until fd_pivot_, file descriptors are used.  As of
   * fd_pivot_, points to free file descriptors.  Used to acquire new file
   * descriptors in constant time.
   */
  std::vector<unsigned> fd_index_;
  /**
   * The file descriptor number mapped to a user-defined file descriptor
   * (struct).  The fd integer passed to users of the file descriptor table
   * points into this array.
   */
  std::vector<FdWrapper> open_fds_;
};  // class FdTable


/**
 * The descriptor table of the streaming and the external cache managers.  It
 * hands out the same numbers as FdTable (the most recently released number
 * first, otherwise the smallest number never used), but it allocates memory
 * in blocks of kBlockSize descriptors as they are needed instead of for all
 * max_open_fds descriptors upfront.
 *
 * Across a reload, the open descriptors are saved as an FdTable, because that
 * is what versions without LazyFdTable save and restore: the layout of FdTable
 * must not change.
 */
template<class HandleT>
class LazyFdTable : SingleCopy {
 public:
  static const unsigned kBlockShift = 12;  // 4096 descriptors per block

  LazyFdTable(unsigned max_open_fds, const HandleT &invalid_handle)
      : invalid_handle_(invalid_handle)
      , fd_pivot_(0)
      , num_slots_(0)
      , max_open_fds_(max_open_fds) {
    assert(max_open_fds > 0);
    // At most 8 bytes per block; afterwards only OpenFd allocates (a block)
    blocks_.reserve((max_open_fds >> kBlockShift)
                    + ((max_open_fds & kBlockMask) != 0));
  }

  /**
   * Registers fd with a currently unused number.  If the table is full,
   * returns -ENFILE.
   */
  int OpenFd(const HandleT &handle) {
    if (handle == invalid_handle_)
      return -EINVAL;
    if (fd_pivot_ >= max_open_fds_)
      return -ENFILE;
    // Copy first, so that a failed allocation leaves the table unchanged
    HandleT new_handle(handle);
    if (fd_pivot_ == num_slots_)
      AddBlock();

    const unsigned next_fd = Slot(fd_pivot_).fd_at_index;
    assert(Slot(next_fd).handle == invalid_handle_);
    Slot(next_fd).handle = std::move(new_handle);
    Slot(next_fd).index = fd_pivot_;
    ++fd_pivot_;
    return next_fd;
  }

  /**
   * For invalid and unused numbers, the invalid handle is returned.  Does not
   * modify the table.
   */
  HandleT GetHandle(int fd) const {
    return IsValid(fd) ? Slot(fd).handle : invalid_handle_;
  }

  /**
   * Releases fd back to the set of available numbers.  Gracefully handles
   * invalid handles (-EBADF)
   */
  int CloseFd(int fd) {
    if (!IsValid(fd))
      return -EBADF;

    const unsigned index = Slot(fd).index;
    assert(fd_pivot_ > 0);
    Slot(fd).handle = invalid_handle_;
    --fd_pivot_;
    if (index < fd_pivot_) {
      const unsigned other = Slot(fd_pivot_).fd_at_index;
      assert(Slot(other).handle != invalid_handle_);
      Slot(other).index = index;
      Slot(index).fd_at_index = other;
      Slot(fd_pivot_).fd_at_index = fd;
    }
    return 0;
  }

  unsigned GetMaxFds() const { return max_open_fds_; }

  /**
   * Used to save the state.  The result has the full capacity, like
   * FdTable::Clone(), because older versions take its size as their capacity.
   */
  FdTable<HandleT> *SaveToLegacy() const {
    std::unique_ptr<FdTable<HandleT> > result(
        new FdTable<HandleT>(max_open_fds_, invalid_handle_));
    result->fd_pivot_ = fd_pivot_;
    for (unsigned i = 0; i < num_slots_; ++i) {
      result->fd_index_[i] = Slot(i).fd_at_index;
      result->open_fds_[i].handle = Slot(i).handle;
      result->open_fds_[i].index = Slot(i).index;
    }
    return result.release();
  }

  /**
   * Used to restore the state saved by any version.  Like FdTable::AssignFrom,
   * the capacity becomes the size of the saved table.
   */
  void RestoreFromLegacy(const FdTable<HandleT> &other) {
    // Trailing descriptors that are free and in their initial place need not
    // be copied; AddBlock() recreates them
    unsigned n = other.fd_index_.size();
    while ((n > other.fd_pivot_) && (other.fd_index_[n - 1] == n - 1))
      --n;

    LazyFdTable<HandleT> restored(other.fd_index_.size(),
                                  other.invalid_handle_);
    while (restored.num_slots_ < n)
      restored.AddBlock();
    for (unsigned i = 0; i < n; ++i) {
      restored.Slot(i).fd_at_index = other.fd_index_[i];
      restored.Slot(i).handle = other.open_fds_[i].handle;
      restored.Slot(i).index = other.open_fds_[i].index;
    }
    restored.fd_pivot_ = other.fd_pivot_;

    invalid_handle_ = restored.invalid_handle_;
    fd_pivot_ = restored.fd_pivot_;
    num_slots_ = restored.num_slots_;
    max_open_fds_ = restored.max_open_fds_;
    blocks_.swap(restored.blocks_);
  }

 private:
  static const unsigned kBlockSize = 1u << kBlockShift;
  static const unsigned kBlockMask = kBlockSize - 1;

  /**
   * Index i and descriptor i are always in the same block, so one slot holds
   * both: FdTable's fd_index_[i] and open_fds_[i].
   */
  struct FdSlot {
    explicit FdSlot(const HandleT &h) : handle(h), index(0), fd_at_index(0) { }

    HandleT handle;
    /**
     * Back-pointer into the index, which is needed when closing a file.
     */
    unsigned index;
    /**
     * Until fd_pivot_, the used file descriptors.  As of fd_pivot_, the free
     * ones.  Used to acquire new file descriptors in constant time.
     */
    unsigned fd_at_index;
  };
  typedef std::vector<FdSlot> Block;

  /**
   * Appends the next block.  The table is unchanged if the allocation fails.
   */
  void AddBlock() {
    const unsigned first = num_slots_;
    const unsigned size = (max_open_fds_ - first < kBlockSize)
                              ? max_open_fds_ - first
                              : kBlockSize;
    std::unique_ptr<Block> block(new Block(size, FdSlot(invalid_handle_)));
    for (unsigned i = 0; i < size; ++i) {
      (*block)[i].index = first + i;
      (*block)[i].fd_at_index = first + i;
    }
    blocks_.push_back(std::move(block));
    num_slots_ = first + size;
  }

  FdSlot &Slot(unsigned i) {
    return (*blocks_[i >> kBlockShift])[i & kBlockMask];
  }
  const FdSlot &Slot(unsigned i) const {
    return (*blocks_[i >> kBlockShift])[i & kBlockMask];
  }

  inline bool IsValid(int fd) const {
    if ((fd < 0) || (static_cast<unsigned>(fd) >= num_slots_))
      return false;
    return Slot(fd).handle != invalid_handle_;
  }

  /**
   * An unused (available) file descriptor.
   */
  HandleT invalid_handle_;
  /**
   * The index of the first available file descriptor, as in FdTable.
   */
  unsigned fd_pivot_;
  /**
   * The slots [0, num_slots_) exist; it grows by whole blocks.
   */
  unsigned num_slots_;
  unsigned max_open_fds_;
  std::vector<std::unique_ptr<Block> > blocks_;
};  // class LazyFdTable

#endif  // CVMFS_FD_TABLE_H_

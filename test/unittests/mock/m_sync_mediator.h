/**
 * This file is part of the CernVM File System.
 *
 * It provide a basic mock for AbstractSyncMediator
 */

#ifndef TEST_UNITTESTS_MOCK_M_SYNC_MEDIATOR_H_
#define TEST_UNITTESTS_MOCK_M_SYNC_MEDIATOR_H_

#include <map>
#include <memory>
#include <string>

#include "directory_entry.h"
#include "ingestion/ingestion_source.h"
#include "sync_item.h"
#include "sync_mediator.h"
#include "util/shared_ptr.h"

namespace publish {

class MockSyncMediator : public AbstractSyncMediator {
 public:
  MockSyncMediator()
      : n_register(0)
      , n_reg(0)
      , n_lnk(0)
      , n_dir(0)
      , n_remove(0)
      , last_fast_delete(false) { }
  virtual ~MockSyncMediator() { }

  virtual void RegisterUnionEngine(SyncUnion * /* engine */) { n_register++; }

  virtual void Add(SharedPtr<SyncItem> entry) {
    if (entry->IsRegularFile()) {
      // wake up the tar engine
      std::unique_ptr<IngestionSource> is(entry->CreateIngestionSource());
      is->Close();
      n_reg++;
    } else {
      n_lnk++;
    }
  }
  virtual void Touch(SharedPtr<SyncItem> /* entry */) { }
  virtual void Remove(SharedPtr<SyncItem> /* entry */,
                      bool fast_delete = false) {
    n_remove++;
    last_fast_delete = fast_delete;
  }
  virtual void Replace(SharedPtr<SyncItem> /* entry */) { }
  virtual bool Clone(const std::string /* from */, const std::string /* to */,
                     bool /* fail_if_source_missing */) {
    return true;
  }

  virtual void AddUnmaterializedDirectory(SharedPtr<SyncItem> entry) {
    n_dir++;
    dir_entries[entry->GetRelativePath()] = entry->CreateBasicCatalogDirent(
        false);
  }

  virtual void EnterDirectory(SharedPtr<SyncItem> /* entry */) { }
  virtual void LeaveDirectory(SharedPtr<SyncItem> /* entry */) { }

  virtual bool Commit(manifest::Manifest * /* manifest */) { return true; }

  virtual bool IsExternalData() const { return false; }
  virtual bool IsDirectIo() const { return false; }
  virtual zlib::Algorithms GetCompressionAlgorithm() const {
    return zlib::kZlibDefault;
  }

  int n_register;
  int n_reg;
  int n_lnk;
  int n_dir;
  int n_remove;
  bool last_fast_delete;
  std::map<std::string, catalog::DirectoryEntryBase> dir_entries;
};  // class MockSyncMediator

}  // namespace publish

#endif  // TEST_UNITTESTS_MOCK_M_SYNC_MEDIATOR_H_

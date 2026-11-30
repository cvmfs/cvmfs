/**
 * This file is part of the CernVM File System.
 */

#include "config_object.h"

#include <string>

#include "catalog_mgr_ro.h"
#include "network/download.h"
#include "network/jobinfo.h"
#include "network/sink_mem.h"
#include "statistics.h"

using namespace std;  // NOLINT

namespace config_object {

namespace {

class StratumReader {
 public:
  StratumReader(const string &stratum0, download::DownloadManager *download_mgr)
      : stratum0_(stratum0), download_mgr_(download_mgr) { }

  bool Read(const string &path, const catalog::DirectoryEntry &dirent,
            string *content, string *error) {
    const shash::Any hash = dirent.checksum();
    const string url = stratum0_ + "/data/" + hash.MakePath();
    const bool compressed = (dirent.compression_algorithm()
                             != zlib::kNoCompression);
    cvmfs::MemSink sink;
    download::JobInfo job(&url, compressed, false /* probe_hosts */, &hash,
                          &sink);
    const download::Failures retval = download_mgr_->Fetch(&job);
    if (retval != download::kFailOk) {
      *error = path + ": download failed (" + download::Code2Ascii(retval)
               + ")";
      return false;
    }
    content->assign(reinterpret_cast<char *>(sink.data()), sink.pos());
    if (content->size() != dirent.size()) {
      *error = path + ": size mismatch";
      return false;
    }
    return true;
  }

 private:
  string stratum0_;
  download::DownloadManager *download_mgr_;
};

}  // anonymous namespace


bool Build(const string &fqrn, const shash::Any &root_hash, uint64_t revision,
           const string &stratum0, const string &temp_dir,
           download::DownloadManager *download_mgr, string *object,
           string *error) {
  perf::Statistics statistics;
  catalog::SimpleCatalogManager catalog_mgr(root_hash, stratum0, temp_dir,
                                            download_mgr, &statistics,
                                            true /* manage_catalog_files */);
  if (!catalog_mgr.Init()) {
    *error = "failed to load the root catalog";
    return false;
  }

  ConfigRepoTree tree;
  tree.fqrn = fqrn;
  tree.revision = revision;
  tree.root_hash = root_hash.ToString();
  catalog::DirectoryEntry dirent;
  if (catalog_mgr.LookupPath(string(kConfigSubtree), catalog::kLookupDefault,
                             &dirent)
      && dirent.IsDirectory()) {
    StratumReader reader(stratum0, download_mgr);
    uint64_t total_size = 0;
    if (!WalkTree(&catalog_mgr, &reader, kConfigSubtree, &total_size, &tree,
                  error)) {
      return false;
    }
  }
  *object = Encode(tree);
  return true;
}

}  // namespace config_object

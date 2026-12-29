/**
 * This file is part of the CernVM File System.
 *
 * The config object is one content-addressed object with the complete
 * etc/cvmfs tree of a config repository, including the public keys.  The
 * signed manifest references it, so clients can read the configuration with
 * a single download instead of walking the catalog.
 */

#ifndef CVMFS_CONFIG_OBJECT_H_
#define CVMFS_CONFIG_OBJECT_H_

#include <cstring>
#include <string>

#include "catalog_mgr.h"
#include "directory_entry.h"
#include "options.h"
#include "shortstring.h"

namespace download {
class DownloadManager;
}

namespace config_object {

const char kConfigSubtree[] = "/etc/cvmfs";
// The version is part of the magic; the tree serialization is not stable
const char kMagic[] = "CVMFSCFGOBJECT1\n";

inline std::string Encode(const ConfigRepoTree &tree) {
  return std::string(kMagic) + tree.Serialize();
}

inline bool Decode(const std::string &buf, ConfigRepoTree *tree) {
  const size_t len = strlen(kMagic);
  if ((buf.size() < len) || (buf.compare(0, len, kMagic) != 0))
    return false;
  return ConfigRepoTree::Deserialize(buf.substr(len), tree);
}

/**
 * Collects the files and symlinks below dir_path.  reader->Read(path, dirent,
 * &content, error) provides the content of regular files.
 */
template<class CatalogMgrT, class ReaderT>
bool WalkTree(CatalogMgrT *catalog_mgr, ReaderT *reader,
              const std::string &dir_path, uint64_t *total_size,
              ConfigRepoTree *tree, std::string *error) {
  catalog::StatEntryList listing;
  PathString dir;
  dir.Assign(dir_path.data(), dir_path.length());
  if (!catalog_mgr->ListingStat(dir, &listing)) {
    *error = dir_path + ": listing failed";
    return false;
  }
  for (unsigned i = 0; i < listing.size(); ++i) {
    const std::string path = dir_path + "/" + listing.AtPtr(i)->name.ToString();
    catalog::DirectoryEntry dirent;
    if (!catalog_mgr->LookupPath(path, catalog::kLookupDefault, &dirent)) {
      *error = path + ": lookup failed";
      return false;
    }
    if (tree->files.size() + tree->symlinks.size()
        >= ConfigRepoTree::kMaxEntries) {
      *error = "too many entries";
      return false;
    }
    // Tree paths are relative to the repository root
    const std::string rel_path = path.substr(1);
    if (dirent.IsDirectory()) {
      if (!WalkTree(catalog_mgr, reader, path, total_size, tree, error))
        return false;
    } else if (dirent.IsLink()) {
      tree->symlinks[rel_path] = dirent.symlink().ToString();
    } else if (dirent.IsRegular()) {
      if (dirent.IsChunkedFile() || dirent.IsExternalFile()) {
        *error = path + ": chunked or external files are not supported";
        return false;
      }
      if (dirent.size() > ConfigRepoTree::kMaxFileSize) {
        *error = path + ": file too large";
        return false;
      }
      std::string content;
      if (!reader->Read(path, dirent, &content, error))
        return false;
      *total_size += content.size();
      if (*total_size > ConfigRepoTree::kMaxTotalSize) {
        *error = "config repository tree too large";
        return false;
      }
      tree->files[rel_path] = content;
    }
  }
  return true;
}

/**
 * Builds the config object for revision root_hash of repository fqrn from the
 * objects on stratum0.  Server side only.
 */
bool Build(const std::string &fqrn, const shash::Any &root_hash,
           uint64_t revision, const std::string &stratum0,
           const std::string &temp_dir,
           download::DownloadManager *download_mgr, std::string *object,
           std::string *error);

}  // namespace config_object

#endif  // CVMFS_CONFIG_OBJECT_H_

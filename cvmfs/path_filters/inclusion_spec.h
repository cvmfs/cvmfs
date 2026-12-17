/**
 * This file is part of the CernVM File System.
 */

#ifndef CVMFS_PATH_FILTERS_INCLUSION_SPEC_H_
#define CVMFS_PATH_FILTERS_INCLUSION_SPEC_H_

#include <string>
#include <vector>

#include "pathspec/pathspec.h"

namespace catalog {

/**
 * InclusionSpec implements a versioned inclusion specification for partial
 * replication of CVMFS Stratum-1 servers.
 *
 * The spec file format:
 *   version 1
 *   # comment
 *   /path/to/include
 *   !/path/to/include/but/not/this
 *   /path/to/include/but/not/this/except/here
 *
 * Paths listed (without !) are INCLUDED in object replication, together with
 * everything below them. Paths prefixed with ! are excluded, together with
 * everything below them. Anything not covered by a rule is excluded. Patterns
 * may contain * and ? wildcards; for absolute patterns they do not cross a /.
 *
 * Rules can be nested to any depth: for a given path, the rule matching the
 * deepest ancestor-or-self of the path decides. If several rules match at that
 * level, the one with more wildcard-free path components wins, and if that is
 * still a tie, the exclusion wins. Rule order in the file does not matter.
 * Hence
 *   /sw/icelake
 *   !/sw/icelake/accel/nvidia/ *
 *   /sw/icelake/accel/nvidia/cc80
 * replicates icelake with only the cc80 GPU subtree. Relative ! patterns
 * (e.g. !*.debug) match at any depth, as in .cvmfsdirtab.
 *
 * Directories on the way to an included path are never excluded, so that the
 * included subtree remains reachable. This is conservative for wildcard rules:
 * a directory counts as on the way if a positive rule could match below it.
 *
 * The Stratum-1 replicates per catalog: a nested catalog is pruned only if its
 * transition point is excluded, so only rules on transition points matter
 * there.
 */
class InclusionSpec {
 public:
  static const int kCurrentVersion = 1;

  InclusionSpec();
  ~InclusionSpec();

  /**
   * Creates an InclusionSpec from a file on disk.
   * Returns NULL on failure (file not found, parse error).
   * Caller takes ownership.
   */
  static InclusionSpec *Create(const std::string &spec_path);

  /**
   * Parse a spec string. Returns true on success.
   */
  bool Parse(const std::string &spec);

  /**
   * Returns true if the given path should have its data objects
   * EXCLUDED from replication (i.e., objects should NOT be downloaded).
   *
   * The root path "" or "/" is never excluded.
   */
  bool IsExcluded(const std::string &path) const;

  /**
   * Returns true if parsing succeeded and version is supported.
   */
  bool IsValid() const { return valid_; }

  /**
   * Returns the parsed version number, or -1 if not parsed.
   */
  int version() const { return version_; }

  /**
   * Returns the original spec content for upload to backend storage.
   */
  const std::string &content() const { return content_; }

 private:
  struct Rule {
    Rule(const std::string &pattern, bool negation);

    Pathspec pathspec;
    bool is_negation;
    // Number of path components without wildcards; breaks ties between
    // rules matching at the same depth.
    unsigned num_literal;
    // ancestors[i] matches the first i + 1 path components of the pattern;
    // used to keep directories on the way to an included path.
    std::vector<Pathspec> ancestors;
  };

  bool ParseVersion(const std::string &line);
  std::string StripVersionLine(const std::string &spec) const;
  bool ParseRule(const std::string &line);
  bool IsOnTheWayToInclusion(const std::string &path, unsigned depth) const;

  bool valid_;
  int version_;
  std::string content_;
  std::vector<Rule> rules_;
};

}  // namespace catalog

#endif  // CVMFS_PATH_FILTERS_INCLUSION_SPEC_H_

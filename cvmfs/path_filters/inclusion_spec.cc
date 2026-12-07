/**
 * This file is part of the CernVM File System.
 */

#include "path_filters/inclusion_spec.h"

#include <cassert>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <vector>

#include "util/logging.h"
#include "util/posix.h"
#include "util/string.h"

using namespace catalog;  // NOLINT


namespace {

bool HasWildcard(const std::string &glob) {
  for (size_t i = 0; i < glob.size(); ++i) {
    if (glob[i] == Pathspec::kEscaper) {
      ++i;
    } else if (Pathspec::IsSpecialChar(glob[i])) {
      return true;
    }
  }
  return false;
}

}  // anonymous namespace


InclusionSpec::Rule::Rule(const std::string &pattern, bool negation)
    : pathspec(pattern), is_negation(negation), num_literal(0) {
  if (!pathspec.IsValid())
    return;

  const Pathspec::GlobStringSequence &elements =
      pathspec.GetGlobStringSequence();
  for (size_t i = 0; i < elements.size(); ++i) {
    if (!HasWildcard(elements[i]))
      ++num_literal;
  }

  if (is_negation || !pathspec.IsAbsolute())
    return;
  for (size_t i = 1; i < pattern.size(); ++i) {
    if (pattern[i] == Pathspec::kEscaper) {
      ++i;
    } else if (pattern[i] == Pathspec::kSeparator) {
      ancestors.push_back(Pathspec(pattern.substr(0, i)));
    }
  }
}


InclusionSpec::InclusionSpec() : valid_(false), version_(-1) {}

InclusionSpec::~InclusionSpec() {}


InclusionSpec *InclusionSpec::Create(const std::string &spec_path) {
  InclusionSpec *spec = new InclusionSpec();

  FILE *f = fopen(spec_path.c_str(), "r");
  if (f == NULL) {
    LogCvmfs(kLogCvmfs, kLogStderr,
             "InclusionSpec: cannot open spec file '%s'",
             spec_path.c_str());
    delete spec;
    return NULL;
  }

  std::string content;
  char buf[4096];
  size_t nbytes;
  while ((nbytes = fread(buf, 1, sizeof(buf), f)) > 0) {
    content.append(buf, nbytes);
  }
  fclose(f);

  if (!spec->Parse(content)) {
    delete spec;
    return NULL;
  }
  return spec;
}


bool InclusionSpec::Parse(const std::string &spec) {
  valid_ = false;
  content_ = spec;

  // Split into lines and find the version line
  std::vector<std::string> lines = SplitString(spec, '\n');

  // Find the first non-comment, non-blank line — must be "version N"
  bool found_version = false;
  for (size_t i = 0; i < lines.size(); ++i) {
    std::string line = Trim(lines[i]);
    if (line.empty() || line[0] == '#') {
      continue;
    }
    if (!ParseVersion(line)) {
      LogCvmfs(kLogCvmfs, kLogStderr,
               "InclusionSpec: first non-comment line must be 'version N', "
               "got '%s'",
               line.c_str());
      return false;
    }
    found_version = true;
    break;
  }

  if (!found_version) {
    LogCvmfs(kLogCvmfs, kLogStderr,
             "InclusionSpec: spec file is empty or contains only comments");
    return false;
  }

  if (version_ != kCurrentVersion) {
    LogCvmfs(kLogCvmfs, kLogStderr,
             "InclusionSpec: unsupported version %d (expected %d)",
             version_, kCurrentVersion);
    return false;
  }

  rules_.clear();
  const std::vector<std::string> rule_lines = SplitString(
      StripVersionLine(spec), '\n');
  for (size_t i = 0; i < rule_lines.size(); ++i) {
    if (!ParseRule(rule_lines[i])) {
      LogCvmfs(kLogCvmfs, kLogStderr,
               "InclusionSpec: failed to parse path rule '%s'",
               rule_lines[i].c_str());
      rules_.clear();
      return false;
    }
  }

  for (size_t i = 0; i < rules_.size(); ++i) {
    for (size_t j = i + 1; j < rules_.size(); ++j) {
      if (rules_[i].is_negation != rules_[j].is_negation
          && rules_[i].pathspec == rules_[j].pathspec) {
        LogCvmfs(kLogCvmfs, kLogStderr,
                 "InclusionSpec: path both included and excluded: '%s'",
                 rules_[i].pathspec.GetGlobString().c_str());
        rules_.clear();
        return false;
      }
    }
  }

  // Pathspec compiles its regexes lazily, which would race in the
  // multithreaded client
  for (size_t i = 0; i < rules_.size(); ++i) {
    rules_[i].pathspec.IsMatching("/");
    rules_[i].pathspec.IsMatchingRelaxed("/");
    for (size_t j = 0; j < rules_[i].ancestors.size(); ++j)
      rules_[i].ancestors[j].IsMatching("/");
  }

  valid_ = true;
  return true;
}


bool InclusionSpec::ParseRule(const std::string &line) {
  std::string rule = Trim(line, true /* trim_newline */);
  if (rule.empty() || rule[0] == '#')
    return true;

  bool is_negation = false;
  if (rule[0] == '!') {
    is_negation = true;
    rule = Trim(rule.substr(1));
  }
  while (rule.size() > 1 && rule[rule.size() - 1] == Pathspec::kSeparator)
    rule.erase(rule.size() - 1);
  if (rule.empty())
    return false;

  const Rule parsed(rule, is_negation);
  if (!parsed.pathspec.IsValid()
      || (!is_negation && !parsed.pathspec.IsAbsolute())) {
    return false;
  }
  rules_.push_back(parsed);
  return true;
}


bool InclusionSpec::IsExcluded(const std::string &path) const {
  if (!valid_)
    return false;

  std::string normalized = path;
  while (!normalized.empty()
         && normalized[normalized.size() - 1] == Pathspec::kSeparator) {
    normalized.erase(normalized.size() - 1);
  }
  // Root catalog is never excluded
  if (normalized.empty())
    return false;
  if (normalized[0] != Pathspec::kSeparator)
    normalized = Pathspec::kSeparator + normalized;

  unsigned depth = 0;
  for (size_t i = 0; i < normalized.size(); ++i) {
    if (normalized[i] == Pathspec::kSeparator)
      ++depth;
  }

  // Walk from the path up to the top level; the deepest level any rule
  // matches decides.
  for (std::string level = normalized; !level.empty();
       level.erase(level.find_last_of(Pathspec::kSeparator))) {
    const Rule *decisive = NULL;
    for (size_t i = 0; i < rules_.size(); ++i) {
      const Rule &rule = rules_[i];
      const bool matches = rule.pathspec.IsAbsolute()
                               ? rule.pathspec.IsMatching(level)
                               : rule.pathspec.IsMatchingRelaxed(level);
      if (!matches)
        continue;
      if (decisive == NULL || rule.num_literal > decisive->num_literal
          || (rule.num_literal == decisive->num_literal && rule.is_negation)) {
        decisive = &rule;
      }
    }
    if (decisive != NULL) {
      if (!decisive->is_negation)
        return false;
      break;
    }
  }

  return !IsOnTheWayToInclusion(normalized, depth);
}


bool InclusionSpec::IsOnTheWayToInclusion(const std::string &path,
                                          unsigned depth) const {
  assert(depth > 0);
  for (size_t i = 0; i < rules_.size(); ++i) {
    const Rule &rule = rules_[i];
    if (rule.ancestors.size() >= depth
        && rule.ancestors[depth - 1].IsMatching(path)) {
      return true;
    }
  }
  return false;
}


bool InclusionSpec::ParseVersion(const std::string &line) {
  // Expected format: "version N"
  const std::string trimmed = Trim(line);
  if (trimmed.substr(0, 8) != "version ") {
    return false;
  }
  std::string version_str = Trim(trimmed.substr(8));
  if (version_str.empty()) {
    return false;
  }
  // Check all digits
  for (size_t i = 0; i < version_str.size(); ++i) {
    if (version_str[i] < '0' || version_str[i] > '9') {
      return false;
    }
  }
  version_ = static_cast<int>(String2Uint64(version_str));
  return true;
}


std::string InclusionSpec::StripVersionLine(const std::string &spec) const {
  // Remove everything up to and including the version line
  std::vector<std::string> lines = SplitString(spec, '\n');
  std::string result;
  bool past_version = false;

  for (size_t i = 0; i < lines.size(); ++i) {
    if (!past_version) {
      std::string trimmed = Trim(lines[i]);
      if (!trimmed.empty() && trimmed[0] != '#'
          && trimmed.substr(0, 7) == "version") {
        past_version = true;
        continue;
      }
    }
    if (past_version) {
      result += lines[i] + "\n";
    }
  }
  return result;
}

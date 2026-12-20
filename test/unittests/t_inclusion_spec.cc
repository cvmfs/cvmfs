/**
 * This file is part of the CernVM File System.
 */

#include <gtest/gtest.h>

#include <string>

#include "path_filters/inclusion_spec.h"
#include "util/posix.h"

class T_InclusionSpec : public ::testing::Test {
 protected:
  catalog::InclusionSpec spec;
};


TEST_F(T_InclusionSpec, ValidVersionParsing) {
  EXPECT_TRUE(spec.Parse("version 1\n"
                         "/some/path\n"));
  EXPECT_TRUE(spec.IsValid());
  EXPECT_EQ(1, spec.version());
}


TEST_F(T_InclusionSpec, VersionWithLeadingComments) {
  EXPECT_TRUE(spec.Parse("# This is a comment\n"
                         "\n"
                         "version 1\n"
                         "/some/path\n"));
  EXPECT_TRUE(spec.IsValid());
  EXPECT_EQ(1, spec.version());
}


TEST_F(T_InclusionSpec, MissingVersion) {
  EXPECT_FALSE(spec.Parse("/some/path\n"));
  EXPECT_FALSE(spec.IsValid());
}


TEST_F(T_InclusionSpec, UnsupportedVersion) {
  EXPECT_FALSE(spec.Parse("version 99\n"
                          "/some/path\n"));
  EXPECT_FALSE(spec.IsValid());
  EXPECT_EQ(99, spec.version());
}


TEST_F(T_InclusionSpec, EmptySpec) {
  EXPECT_FALSE(spec.Parse(""));
  EXPECT_FALSE(spec.IsValid());
}


TEST_F(T_InclusionSpec, CommentsOnly) {
  EXPECT_FALSE(spec.Parse("# just a comment\n"
                          "# another comment\n"));
  EXPECT_FALSE(spec.IsValid());
}


TEST_F(T_InclusionSpec, VersionOnly) {
  EXPECT_TRUE(spec.Parse("version 1\n"));
  EXPECT_TRUE(spec.IsValid());
}


TEST_F(T_InclusionSpec, BasicInclusion) {
  EXPECT_TRUE(spec.Parse("version 1\n"
                         "/software/releases/old\n"
                         "/data/simulation/2019\n"));
  EXPECT_TRUE(spec.IsValid());

  // Root is never excluded
  EXPECT_FALSE(spec.IsExcluded(""));
  EXPECT_FALSE(spec.IsExcluded("/"));

  // Included paths are not excluded
  EXPECT_FALSE(spec.IsExcluded("/software/releases/old"));
  EXPECT_FALSE(spec.IsExcluded("/data/simulation/2019"));

  // Sub-paths of included paths are also included
  EXPECT_FALSE(spec.IsExcluded("/software/releases/old/sub1"));
  EXPECT_FALSE(spec.IsExcluded("/data/simulation/2019/run1"));

  // Parent paths of included paths are not excluded either, so that the
  // included subtree stays reachable
  EXPECT_FALSE(spec.IsExcluded("/software"));
  EXPECT_FALSE(spec.IsExcluded("/software/releases"));

  // Anything not covered by an inclusion rule is excluded
  EXPECT_TRUE(spec.IsExcluded("/software/releases/new"));
  EXPECT_TRUE(spec.IsExcluded("/data/simulation/2020"));
  EXPECT_TRUE(spec.IsExcluded("/completely/different"));
}


TEST_F(T_InclusionSpec, Negation) {
  EXPECT_TRUE(spec.Parse("version 1\n"
                         "/software/releases/old\n"
                         "!/software/releases/old/critical\n"));
  EXPECT_TRUE(spec.IsValid());

  // Included
  EXPECT_FALSE(spec.IsExcluded("/software/releases/old"));
  EXPECT_FALSE(spec.IsExcluded("/software/releases/old/other"));

  // Excluded via negation
  EXPECT_TRUE(spec.IsExcluded("/software/releases/old/critical"));
  EXPECT_TRUE(spec.IsExcluded("/software/releases/old/critical/sub"));
}


TEST_F(T_InclusionSpec, WildcardInclusion) {
  EXPECT_TRUE(spec.Parse("version 1\n"
                         "/data/scratch/*\n"));
  EXPECT_TRUE(spec.IsValid());

  EXPECT_FALSE(spec.IsExcluded("/data/scratch/temp1"));
  EXPECT_FALSE(spec.IsExcluded("/data/scratch/temp2"));
  // The parent of the wildcard is on the way to included paths
  EXPECT_FALSE(spec.IsExcluded("/data/scratch"));

  // Unrelated paths are excluded
  EXPECT_TRUE(spec.IsExcluded("/data/other"));
}


TEST_F(T_InclusionSpec, ReincludeBelowExclusion) {
  EXPECT_TRUE(spec.Parse("version 1\n"
                         "/sw/icelake\n"
                         "!/sw/icelake/accel\n"
                         "/sw/icelake/accel/nvidia/cc80\n"));

  EXPECT_FALSE(spec.IsExcluded("/sw/icelake"));
  EXPECT_FALSE(spec.IsExcluded("/sw/icelake/software"));
  EXPECT_FALSE(spec.IsExcluded("/sw/icelake/accel/nvidia/cc80"));
  EXPECT_FALSE(spec.IsExcluded("/sw/icelake/accel/nvidia/cc80/sub"));
  // On the way to cc80
  EXPECT_FALSE(spec.IsExcluded("/sw/icelake/accel"));
  EXPECT_FALSE(spec.IsExcluded("/sw/icelake/accel/nvidia"));

  EXPECT_TRUE(spec.IsExcluded("/sw/icelake/accel/amd"));
  EXPECT_TRUE(spec.IsExcluded("/sw/icelake/accel/nvidia/cc70"));
  EXPECT_TRUE(spec.IsExcluded("/sw/icelake/accel/nvidia/cc90/sub"));
}


TEST_F(T_InclusionSpec, ReincludeBelowWildcardExclusion) {
  EXPECT_TRUE(spec.Parse("version 1\n"
                         "/versions/*/sw/icelake\n"
                         "!/versions/*/sw/icelake/accel/nvidia/*\n"
                         "/versions/*/sw/icelake/accel/nvidia/cc80\n"));

  EXPECT_FALSE(spec.IsExcluded("/versions"));
  EXPECT_FALSE(spec.IsExcluded("/versions/2023.06"));
  EXPECT_FALSE(spec.IsExcluded("/versions/2023.06/sw/icelake/accel/amd"));
  EXPECT_FALSE(spec.IsExcluded("/versions/2023.06/sw/icelake/accel/nvidia"));
  EXPECT_FALSE(
      spec.IsExcluded("/versions/2023.06/sw/icelake/accel/nvidia/cc80"));
  EXPECT_FALSE(
      spec.IsExcluded("/versions/2023.06/sw/icelake/accel/nvidia/cc80/sub"));

  EXPECT_TRUE(spec.IsExcluded("/versions/2023.06/sw/zen4"));
  EXPECT_TRUE(
      spec.IsExcluded("/versions/2023.06/sw/icelake/accel/nvidia/cc70"));
  EXPECT_TRUE(
      spec.IsExcluded("/versions/2023.06/sw/icelake/accel/nvidia/cc100/sub"));
}


TEST_F(T_InclusionSpec, RuleOrderIrrelevant) {
  EXPECT_TRUE(spec.Parse("version 1\n"
                         "/a/b/c\n"
                         "!/a/b\n"
                         "/a\n"));

  EXPECT_FALSE(spec.IsExcluded("/a/x"));
  EXPECT_FALSE(spec.IsExcluded("/a/b"));
  EXPECT_FALSE(spec.IsExcluded("/a/b/c/d"));
  EXPECT_TRUE(spec.IsExcluded("/a/b/x"));
}


TEST_F(T_InclusionSpec, AlternatingNesting) {
  EXPECT_TRUE(spec.Parse("version 1\n"
                         "/a\n"
                         "!/a/b\n"
                         "/a/b/c\n"
                         "!/a/b/c/d\n"));

  EXPECT_FALSE(spec.IsExcluded("/a/x"));
  EXPECT_TRUE(spec.IsExcluded("/a/b/x"));
  EXPECT_FALSE(spec.IsExcluded("/a/b/c/x"));
  EXPECT_TRUE(spec.IsExcluded("/a/b/c/d"));
  EXPECT_TRUE(spec.IsExcluded("/a/b/c/d/x"));
}


TEST_F(T_InclusionSpec, ExcludedAncestorOnTheWay) {
  EXPECT_TRUE(spec.Parse("version 1\n"
                         "!/a\n"
                         "/a/b/c\n"));

  EXPECT_FALSE(spec.IsExcluded("/a"));
  EXPECT_FALSE(spec.IsExcluded("/a/b"));
  EXPECT_FALSE(spec.IsExcluded("/a/b/c"));
  EXPECT_TRUE(spec.IsExcluded("/a/x"));
  EXPECT_TRUE(spec.IsExcluded("/a/b/x"));
}


TEST_F(T_InclusionSpec, SameDepthTieBreak) {
  // More wildcard-free components win
  EXPECT_TRUE(spec.Parse("version 1\n"
                         "/a/*\n"
                         "!/a/b\n"));
  EXPECT_FALSE(spec.IsExcluded("/a/c"));
  EXPECT_TRUE(spec.IsExcluded("/a/b"));

  catalog::InclusionSpec spec2;
  EXPECT_TRUE(spec2.Parse("version 1\n"
                          "!/a/*\n"
                          "/a/b\n"));
  EXPECT_TRUE(spec2.IsExcluded("/a/c"));
  EXPECT_FALSE(spec2.IsExcluded("/a/b"));

  // Equally specific: exclusion wins
  catalog::InclusionSpec spec3;
  EXPECT_TRUE(spec3.Parse("version 1\n"
                          "/a/*x\n"
                          "!/a/y*\n"));
  EXPECT_FALSE(spec3.IsExcluded("/a/zx"));
  EXPECT_TRUE(spec3.IsExcluded("/a/yx"));
}


TEST_F(T_InclusionSpec, WildcardDoesNotCrossSlash) {
  EXPECT_TRUE(spec.Parse("version 1\n"
                         "/a\n"
                         "!/a/*/c\n"));
  EXPECT_TRUE(spec.IsExcluded("/a/x/c"));
  EXPECT_TRUE(spec.IsExcluded("/a/x/c/sub"));
  EXPECT_FALSE(spec.IsExcluded("/a/x/y/c"));
}


TEST_F(T_InclusionSpec, RelativeNegation) {
  EXPECT_TRUE(spec.Parse("version 1\n"
                         "/a\n"
                         "!*.debug\n"
                         "/a/b/x.debug\n"));
  EXPECT_FALSE(spec.IsExcluded("/a/b"));
  EXPECT_TRUE(spec.IsExcluded("/a/y.debug"));
  EXPECT_TRUE(spec.IsExcluded("/a/b/y.debug/sub"));
  EXPECT_FALSE(spec.IsExcluded("/a/b/x.debug"));
}


TEST_F(T_InclusionSpec, ContradictingRules) {
  EXPECT_FALSE(spec.Parse("version 1\n"
                          "/a/b\n"
                          "!/a/b/\n"));
  EXPECT_FALSE(spec.IsValid());
  EXPECT_FALSE(spec.IsExcluded("/x"));
}


TEST_F(T_InclusionSpec, RelativeInclusionRejected) {
  EXPECT_FALSE(spec.Parse("version 1\n"
                          "a/b\n"));
}


TEST_F(T_InclusionSpec, TrailingSlashIgnored) {
  EXPECT_TRUE(spec.Parse("version 1\n"
                         "/software/releases/old/\n"));
  EXPECT_TRUE(spec.IsValid());

  EXPECT_FALSE(spec.IsExcluded("/software/releases/old"));
  EXPECT_FALSE(spec.IsExcluded("/software/releases/old/sub"));
  EXPECT_TRUE(spec.IsExcluded("/software/releases/new"));
}


TEST_F(T_InclusionSpec, InvalidPathNotExcluded) {
  // Without successful parse, nothing is excluded
  catalog::InclusionSpec bad_spec;
  EXPECT_FALSE(bad_spec.IsExcluded("/any/path"));
}


TEST_F(T_InclusionSpec, CreateFromFile) {
  std::string content = "version 1\n/sw/repo/ASG\n";
  std::string spec_path;
  FILE *f = CreateTempFile("./cvmfs-spec", 0600, "w", &spec_path);
  ASSERT_TRUE(f != NULL);
  fwrite(content.data(), content.size(), 1, f);
  fclose(f);

  catalog::InclusionSpec *spec_from_file =
      catalog::InclusionSpec::Create(spec_path);
  ASSERT_TRUE(spec_from_file != NULL);
  EXPECT_TRUE(spec_from_file->IsValid());
  EXPECT_EQ(1, spec_from_file->version());
  EXPECT_FALSE(spec_from_file->IsExcluded("/sw/repo/ASG"));
  EXPECT_FALSE(spec_from_file->IsExcluded("/sw/repo/ASG/AnalysisTop"));
  EXPECT_TRUE(spec_from_file->IsExcluded("/sw/repo/other"));

  delete spec_from_file;
  unlink(spec_path.c_str());
}


TEST_F(T_InclusionSpec, CreateFromNonexistentFile) {
  catalog::InclusionSpec *spec_from_file =
      catalog::InclusionSpec::Create("/nonexistent/path/to/spec");
  EXPECT_TRUE(spec_from_file == NULL);
}


TEST_F(T_InclusionSpec, ContentPreserved) {
  std::string input = "version 1\n/some/path\n";
  EXPECT_TRUE(spec.Parse(input));
  EXPECT_EQ(input, spec.content());
}


TEST_F(T_InclusionSpec, NonAbsolutePositiveRuleRejected) {
  // The rule lacks a leading slash, so the underlying RelaxedPathFilter must
  // reject it and Parse() must report the failure instead of looping.
  EXPECT_FALSE(spec.Parse("version 1\n"
                          "software\n"));
  EXPECT_FALSE(spec.IsValid());
}

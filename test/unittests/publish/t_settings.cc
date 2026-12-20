/**
 * This file is part of the CernVM File System.
 */

#include <gtest/gtest.h>
#include <stdint.h>

#include <string>

#include "options.h"
#include "publish/settings.h"

using namespace std;  // NOLINT

namespace publish {

class T_Settings : public ::testing::Test {
 protected:
  virtual void SetUp() { }

 protected:
};

TEST_F(T_Settings, Setting) {
  Setting<int32_t> sint;
  EXPECT_TRUE(sint.is_default());
  EXPECT_EQ(0, sint());
  sint = 42;
  EXPECT_FALSE(sint.is_default());
  EXPECT_EQ(42, sint());
  EXPECT_FALSE(sint.SetIfDefault(1));
  EXPECT_EQ(42, sint());

  Setting<std::string> sstring("abc");
  EXPECT_TRUE(sstring.is_default());
  EXPECT_STREQ("abc", sstring().c_str());
}

TEST_F(T_Settings, DownloadRetryDefaultsAndPropagation) {
  SettingsRepository repo_settings("test.cvmfs.io");
  EXPECT_EQ(SettingsRepository::kDefaultDownloadTimeout,
            repo_settings.download_timeout());
  EXPECT_EQ(SettingsRepository::kDefaultDownloadRetries,
            repo_settings.download_retries());
  EXPECT_EQ(SettingsRepository::kDefaultDownloadBackoffInitMs,
            repo_settings.download_backoff_init_ms());
  EXPECT_EQ(SettingsRepository::kDefaultDownloadBackoffMaxMs,
            repo_settings.download_backoff_max_ms());

  repo_settings.SetDownloadTimeout(30);
  repo_settings.SetDownloadRetries(5);
  repo_settings.SetDownloadBackoffInitMs(1000);
  repo_settings.SetDownloadBackoffMaxMs(4000);

  SettingsPublisher pub_settings(repo_settings);
  EXPECT_EQ(30U, pub_settings.download_timeout());
  EXPECT_EQ(5U, pub_settings.download_retries());
  EXPECT_EQ(1000U, pub_settings.download_backoff_init_ms());
  EXPECT_EQ(4000U, pub_settings.download_backoff_max_ms());

  pub_settings.SetDownloadTimeout(45);
  pub_settings.SetDownloadRetries(7);
  pub_settings.SetDownloadBackoffInitMs(500);
  pub_settings.SetDownloadBackoffMaxMs(3000);

  SettingsRepository repo_from_pub(pub_settings);
  EXPECT_EQ(45U, repo_from_pub.download_timeout());
  EXPECT_EQ(7U, repo_from_pub.download_retries());
  EXPECT_EQ(500U, repo_from_pub.download_backoff_init_ms());
  EXPECT_EQ(3000U, repo_from_pub.download_backoff_max_ms());
}

TEST_F(T_Settings, DownloadRetryOptionsFromServerConf) {
  SimpleOptionsParser options;
  options.SetValue("CVMFS_TIMEOUT", "25");
  options.SetValue("CVMFS_MAX_RETRIES", "6");
  options.SetValue("CVMFS_BACKOFF_INIT", "1");
  options.SetValue("CVMFS_BACKOFF_MAX", "4");

  SettingsPublisher pub_settings("test.cvmfs.io");
  SettingsBuilder builder;
  builder.ApplyOptionsFromServerPath(options, &pub_settings);

  EXPECT_EQ(25U, pub_settings.download_timeout());
  EXPECT_EQ(6U, pub_settings.download_retries());
  EXPECT_EQ(1000U, pub_settings.download_backoff_init_ms());
  EXPECT_EQ(4000U, pub_settings.download_backoff_max_ms());
}

TEST_F(T_Settings, DownloadRetryInvalidOptionsKeepDefaults) {
  SimpleOptionsParser options;
  options.SetValue("CVMFS_TIMEOUT", "30s");
  options.SetValue("CVMFS_MAX_RETRIES", "abc");
  options.SetValue("CVMFS_BACKOFF_INIT", "-1");
  options.SetValue("CVMFS_BACKOFF_MAX", "0.5");

  SettingsPublisher pub_settings("test.cvmfs.io");
  SettingsBuilder builder;
  builder.ApplyOptionsFromServerPath(options, &pub_settings);

  EXPECT_EQ(SettingsRepository::kDefaultDownloadTimeout,
            pub_settings.download_timeout());
  EXPECT_EQ(SettingsRepository::kDefaultDownloadRetries,
            pub_settings.download_retries());
  EXPECT_EQ(SettingsRepository::kDefaultDownloadBackoffInitMs,
            pub_settings.download_backoff_init_ms());
  EXPECT_EQ(SettingsRepository::kDefaultDownloadBackoffMaxMs,
            pub_settings.download_backoff_max_ms());
}

}  // namespace publish

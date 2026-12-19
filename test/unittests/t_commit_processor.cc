/**
 * This file is part of the CernVM File System.
 */

#include <gtest/gtest.h>
#include <sys/stat.h>
#include <time.h>

#include <cstdlib>
#include <string>

#include "receiver/commit_processor.h"

using receiver::ParseRelativeTimespan;

namespace {
// Fixed reference point so the parser is deterministic: 2023-11-14T22:13:20Z.
const time_t kNow = 1700000000;

class ScopedTimezone {
 public:
  explicit ScopedTimezone(const char *tz) : had_tz_(false) {
    const char * const prev = getenv("TZ");
    if (prev != NULL) {
      had_tz_ = true;
      prev_tz_ = prev;
    }
    Set(tz);
  }

  ~ScopedTimezone() {
    if (had_tz_) {
      setenv("TZ", prev_tz_.c_str(), 1);
    } else {
      unsetenv("TZ");
    }
    tzset();
  }

  void Set(const char *tz) {
    if (tz != NULL) {
      setenv("TZ", tz, 1);
    } else {
      unsetenv("TZ");
    }
    tzset();
  }

 private:
  ScopedTimezone(const ScopedTimezone &);
  ScopedTimezone &operator=(const ScopedTimezone &);

  bool had_tz_;
  std::string prev_tz_;
};

time_t ExpectedCalendarAgo(const time_t now, const int months_ago,
                           const int years_ago) {
  tzset();
  struct tm broken_time;
  localtime_r(&now, &broken_time);
  broken_time.tm_mon -= months_ago;
  broken_time.tm_year -= years_ago;
  return mktime(&broken_time);
}
}  // anonymous namespace

class T_ParseRelativeTimespan : public ::testing::Test {};

TEST_F(T_ParseRelativeTimespan, FixedLengthUnits) {
  EXPECT_EQ(kNow - 1, ParseRelativeTimespan("1 second ago", kNow));
  EXPECT_EQ(kNow - 45, ParseRelativeTimespan("45 seconds ago", kNow));
  EXPECT_EQ(kNow - 90 * 60, ParseRelativeTimespan("90 minutes ago", kNow));
  EXPECT_EQ(kNow - 3 * 3600, ParseRelativeTimespan("3 hours ago", kNow));
  EXPECT_EQ(kNow - 30 * 86400, ParseRelativeTimespan("30 days ago", kNow));
  EXPECT_EQ(kNow - 4 * 604800, ParseRelativeTimespan("4 weeks ago", kNow));
  // "0 ... ago" resolves to exactly now (everything strictly older is removed).
  EXPECT_EQ(kNow, ParseRelativeTimespan("0 days ago", kNow));
}

TEST_F(T_ParseRelativeTimespan, AbbreviatedUnits) {
  EXPECT_EQ(kNow - 10, ParseRelativeTimespan("10 sec ago", kNow));
  EXPECT_EQ(kNow - 5 * 60, ParseRelativeTimespan("5 min ago", kNow));
}

TEST_F(T_ParseRelativeTimespan, CaseAndWhitespaceInsensitive) {
  EXPECT_EQ(kNow - 30 * 86400, ParseRelativeTimespan("30 DAYS AGO", kNow));
  EXPECT_EQ(kNow - 7 * 86400, ParseRelativeTimespan("7 Days Ago", kNow));
  EXPECT_EQ(kNow - 30 * 86400,
            ParseRelativeTimespan("  30   days   ago  ", kNow));
}

TEST_F(T_ParseRelativeTimespan, CalendarUnitsAreCalendarAware) {
  // Months and years go through mktime() to stay calendar-accurate, matching
  // GNU date. Compare against the same broken-down-time arithmetic.
  const time_t one_month_ago = ExpectedCalendarAgo(kNow, 1, 0);
  EXPECT_EQ(one_month_ago, ParseRelativeTimespan("1 month ago", kNow));

  const time_t six_months_ago = ExpectedCalendarAgo(kNow, 6, 0);
  EXPECT_EQ(six_months_ago, ParseRelativeTimespan("6 months ago", kNow));

  const time_t two_years_ago = ExpectedCalendarAgo(kNow, 0, 2);
  EXPECT_EQ(two_years_ago, ParseRelativeTimespan("2 years ago", kNow));
}

TEST_F(T_ParseRelativeTimespan, NonUtcAndDstTimezones) {
  const char * const kPosixZones[] = {"UTC0", "IST-5:30",
                                      "PST8PDT,M3.2.0,M11.1.0"};
  ScopedTimezone tz_guard("UTC0");

  for (size_t i = 0; i < sizeof(kPosixZones) / sizeof(kPosixZones[0]); ++i) {
    tz_guard.Set(kPosixZones[i]);
    EXPECT_EQ(kNow - 30 * 86400, ParseRelativeTimespan("30 days ago", kNow));
    EXPECT_EQ(ExpectedCalendarAgo(kNow, 1, 0),
              ParseRelativeTimespan("1 month ago", kNow));
    EXPECT_EQ(ExpectedCalendarAgo(kNow, 6, 0),
              ParseRelativeTimespan("6 months ago", kNow));
    EXPECT_EQ(ExpectedCalendarAgo(kNow, 0, 2),
              ParseRelativeTimespan("2 years ago", kNow));
  }

  struct stat tmpbuf;
  if (stat("/usr/share/zoneinfo", &tmpbuf) == 0) {
    const char * const kIanaZones[] = {"America/Los_Angeles", "Asia/Kolkata"};
    for (size_t i = 0; i < sizeof(kIanaZones) / sizeof(kIanaZones[0]); ++i) {
      tz_guard.Set(kIanaZones[i]);
      EXPECT_EQ(ExpectedCalendarAgo(kNow, 1, 0),
                ParseRelativeTimespan("1 month ago", kNow));
      EXPECT_EQ(ExpectedCalendarAgo(kNow, 6, 0),
                ParseRelativeTimespan("6 months ago", kNow));
      EXPECT_EQ(ExpectedCalendarAgo(kNow, 0, 2),
                ParseRelativeTimespan("2 years ago", kNow));
    }
  }
}

TEST_F(T_ParseRelativeTimespan, ConsistentAfterTimezoneEnvChangeWithoutTzset) {
  ScopedTimezone tz_guard("PST8PDT,M3.2.0,M11.1.0");
  // Change TZ without calling tzset() to mimic a prior test or caller that
  // mutated TZ without refreshing libc's cached timezone state.
  setenv("TZ", "UTC0", 1);

  const time_t expected = ExpectedCalendarAgo(kNow, 1, 0);
  // Reset back to PST + stale UTC0 env so ParseRelativeTimespan itself hits
  // the unrefreshed TZ state.
  tz_guard.Set("PST8PDT,M3.2.0,M11.1.0");
  setenv("TZ", "UTC0", 1);
  EXPECT_EQ(expected, ParseRelativeTimespan("1 month ago", kNow));
}

TEST_F(T_ParseRelativeTimespan, RejectsUnsupportedInput) {
  EXPECT_EQ(0, ParseRelativeTimespan("", kNow));
  EXPECT_EQ(0, ParseRelativeTimespan("garbage", kNow));
  EXPECT_EQ(0, ParseRelativeTimespan("30 days", kNow));       // missing "ago"
  EXPECT_EQ(0, ParseRelativeTimespan("tomorrow", kNow));      // single token
  EXPECT_EQ(0, ParseRelativeTimespan("2024-01-01", kNow));    // absolute date
  EXPECT_EQ(0, ParseRelativeTimespan("days ago", kNow));      // no number
  EXPECT_EQ(0, ParseRelativeTimespan("3x days ago", kNow));   // non-numeric N
  EXPECT_EQ(0, ParseRelativeTimespan("30 fortnights ago", kNow));  // bad unit
  EXPECT_EQ(0, ParseRelativeTimespan("30 days hence", kNow));      // bad tail
}

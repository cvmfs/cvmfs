/**
 * This file is part of the CernVM File System.
 */

#include <gtest/gtest.h>

#include "../c_http_server.h"
#include "c_repository.h"
#include "publish/except.h"
#include "publish/repository.h"
#include "publish/settings.h"

using namespace std;  // NOLINT

namespace publish {

namespace {

struct FlakyMasterReplicaState {
  int fail_code;
  int num_failures;
  int num_requests;

  FlakyMasterReplicaState(int code, int failures)
      : fail_code(code), num_failures(failures), num_requests(0) { }
};

HTTPResponse FlakyMasterReplicaHandler(const HTTPRequest & /* request */,
                                       void *user_data) {
  FlakyMasterReplicaState *state = static_cast<FlakyMasterReplicaState *>(
      user_data);
  state->num_requests++;
  HTTPResponse response;
  if (state->num_requests <= state->num_failures) {
    response.code = state->fail_code;
    response.reason = "Transient Error";
  } else {
    response.code = 200;
    response.reason = "OK";
  }
  response.AddHeader("Content-Length", "0");
  return response;
}

}  // namespace

class T_Repository : public ::testing::Test {
 protected:
  virtual void SetUp() { }

 protected:
};


TEST_F(T_Repository, MasterReplica) {
  Publisher *publisher = GetTestPublisher();

  EXPECT_FALSE(publisher->IsMasterReplica());
  publisher->MarkReplicatible(true);
  EXPECT_TRUE(publisher->IsMasterReplica());
  publisher->MarkReplicatible(false);
  EXPECT_FALSE(publisher->IsMasterReplica());

  delete publisher;
}


TEST_F(T_Repository, DownloadRetriesTransientHttpError) {
  FlakyMasterReplicaState state(503, 3);
  MockHTTPServer server(8091);
  server.SetResponseCallback(FlakyMasterReplicaHandler, &state);
  ASSERT_TRUE(server.Start());

  SettingsRepository settings("test.cvmfs.io");
  settings.SetUrl("http://127.0.0.1:8091");
  settings.SetDownloadBackoffInitMs(1);
  settings.SetDownloadBackoffMaxMs(2);

  Repository repo(settings, false /* exists */);
  EXPECT_TRUE(repo.IsMasterReplica());
  EXPECT_EQ(4, state.num_requests);
}


TEST_F(T_Repository, DownloadRetriesExhaustedThrows) {
  FlakyMasterReplicaState state(503, 4);
  MockHTTPServer server(8095);
  server.SetResponseCallback(FlakyMasterReplicaHandler, &state);
  ASSERT_TRUE(server.Start());

  SettingsRepository settings("test.cvmfs.io");
  settings.SetUrl("http://127.0.0.1:8095");
  settings.SetDownloadBackoffInitMs(1);
  settings.SetDownloadBackoffMaxMs(2);

  Repository repo(settings, false /* exists */);
  EXPECT_THROW(repo.IsMasterReplica(), EPublish);
  EXPECT_EQ(4, state.num_requests);
}


TEST_F(T_Repository, DownloadRetriesDisabledFailsImmediately) {
  FlakyMasterReplicaState state(503, 1);
  MockHTTPServer server(8092);
  server.SetResponseCallback(FlakyMasterReplicaHandler, &state);
  ASSERT_TRUE(server.Start());

  SettingsRepository settings("test.cvmfs.io");
  settings.SetUrl("http://127.0.0.1:8092");
  settings.SetDownloadRetries(0);

  Repository repo(settings, false /* exists */);
  EXPECT_THROW(repo.IsMasterReplica(), EPublish);
  EXPECT_EQ(1, state.num_requests);
}


TEST_F(T_Repository, DownloadNoRetryOn404) {
  FlakyMasterReplicaState state(404, 10);
  MockHTTPServer server(8093);
  server.SetResponseCallback(FlakyMasterReplicaHandler, &state);
  ASSERT_TRUE(server.Start());

  SettingsRepository settings("test.cvmfs.io");
  settings.SetUrl("http://127.0.0.1:8093");
  settings.SetDownloadBackoffInitMs(1);
  settings.SetDownloadBackoffMaxMs(2);

  Repository repo(settings, false /* exists */);
  EXPECT_FALSE(repo.IsMasterReplica());
  EXPECT_EQ(1, state.num_requests);
}


TEST_F(T_Repository, DownloadHappyPathSingleRequest) {
  FlakyMasterReplicaState state(200, 0);
  MockHTTPServer server(8094);
  server.SetResponseCallback(FlakyMasterReplicaHandler, &state);
  ASSERT_TRUE(server.Start());

  SettingsRepository settings("test.cvmfs.io");
  settings.SetUrl("http://127.0.0.1:8094");

  Repository repo(settings, false /* exists */);
  EXPECT_TRUE(repo.IsMasterReplica());
  EXPECT_EQ(1, state.num_requests);
}

}  // namespace publish

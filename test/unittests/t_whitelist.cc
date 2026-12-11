/**
 * This file is part of the CernVM File System.
 */

#include <gtest/gtest.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/pkcs7.h>
#include <openssl/x509v3.h>

#include <cstdio>
#include <ctime>

#include "crypto/signature.h"
#include "network/download.h"
#include "statistics.h"
#include "util/posix.h"
#include "util/string.h"
#include "whitelist.h"

using namespace std;  // NOLINT

namespace whitelist {

class T_Whitelist : public ::testing::Test {
 protected:
  virtual void SetUp() { wl_ = NULL; }

  virtual void TearDown() { delete wl_; }

  Whitelist *wl_;
};

TEST_F(T_Whitelist, ParseWhitelist) {
  wl_ = new Whitelist();  // private constructor;
  wl_->fqrn_ = "abc";

  string text;
  EXPECT_EQ(
      kFailMalformed,
      wl_->ParseWhitelist(reinterpret_cast<const unsigned char *>(text.data()),
                          text.size()));
  text = "XXXXXXXXXXXXXX\n19840403000000";
  EXPECT_EQ(
      kFailMalformed,
      wl_->ParseWhitelist(reinterpret_cast<const unsigned char *>(text.data()),
                          text.size()));
  text = "XXXXXXXXXXXXXX\nE19840403000000";
  EXPECT_EQ(
      kFailExpired,
      wl_->ParseWhitelist(reinterpret_cast<const unsigned char *>(text.data()),
                          text.size()));
  time_t timestamp_earlier = time(NULL) - 7200;
  struct tm now;
  ASSERT_TRUE(gmtime_r(&timestamp_earlier, &now) != NULL);
  char buffer[16];
  snprintf(buffer, sizeof(buffer), "%04d%02d%02d%02d%02d%02d",
           now.tm_year + 1900, now.tm_mon + 1, now.tm_mday, now.tm_hour,
           now.tm_min, now.tm_sec);
  text = "XXXXXXXXXXXXXX\nE" + string(buffer);
  EXPECT_EQ(
      kFailExpired,
      wl_->ParseWhitelist(reinterpret_cast<const unsigned char *>(text.data()),
                          text.size()));
  time_t timestamp_later = time(NULL) + 7200;
  ASSERT_TRUE(gmtime_r(&timestamp_later, &now) != NULL);
  snprintf(buffer, sizeof(buffer), "%04d%02d%02d%02d%02d%02d",
           now.tm_year + 1900, now.tm_mon + 1, now.tm_mday, now.tm_hour,
           now.tm_min, now.tm_sec);
  text = "XXXXXXXXXXXXXX\nE" + string(buffer);
  EXPECT_EQ(
      kFailNameMismatch,
      wl_->ParseWhitelist(reinterpret_cast<const unsigned char *>(text.data()),
                          text.size()));
  text += "\nNabc";
  EXPECT_EQ(kFailOk, wl_->ParseWhitelist(
                         reinterpret_cast<const unsigned char *>(text.data()),
                         text.size()));
}

TEST_F(T_Whitelist, Create) {
  signature::SignatureManager smgr;
  smgr.Init();
  smgr.GenerateMasterKeyPair();
  smgr.GenerateCertificate("test.cvmfs.io");
  std::string whitelist_valid = Whitelist::CreateString(
      "test.cvmfs.io", 1, shash::kShake128, &smgr);
  std::string whitelist_err_fqrn = Whitelist::CreateString(
      "other.cvmfs.io", 1, shash::kShake128, &smgr);
  std::string whitelist_err_expired = Whitelist::CreateString(
      "test.cvmfs.io", -1, shash::kShake128, &smgr);

  wl_ = new Whitelist("test.cvmfs.io", NULL, &smgr);
  EXPECT_EQ(whitelist::kFailOk, wl_->LoadMem(whitelist_valid));
  EXPECT_EQ(whitelist::kFailOk, wl_->LoadMem(wl_->ExportString()));
  EXPECT_EQ(whitelist::kFailNameMismatch, wl_->LoadMem(whitelist_err_fqrn));
  EXPECT_EQ(whitelist::kFailExpired, wl_->LoadMem(whitelist_err_expired));

  smgr.Fini();
}


class T_WhitelistPkcs7 : public ::testing::Test {
 protected:
  T_WhitelistPkcs7()
      : fqrn_("test.cvmfs.io")
      , download_mgr_(NULL)
      , wl_(NULL)
      , signer_key_(NULL)
      , signer_cert_(NULL) { }

  virtual void SetUp() {
    tmp_path_ = CreateTempDir(GetCurrentWorkingDirectory()
                              + "/cvmfs_ut_whitelist");
    ASSERT_FALSE(tmp_path_.empty());
    ca_path_ = tmp_path_ + "/ca";
    ASSERT_TRUE(MkdirDeep(ca_path_, 0700));
    download_mgr_ = new download::DownloadManager(
        1, perf::StatisticsTemplate("test", &statistics_));
    signature_mgr_.Init();
    wl_ = new Whitelist(fqrn_, download_mgr_, &signature_mgr_);
  }

  virtual void TearDown() {
    delete wl_;
    delete download_mgr_;
    signature_mgr_.Fini();
    X509_free(signer_cert_);
    EVP_PKEY_free(signer_key_);
    RemoveTree(tmp_path_);
  }

  string WhitelistText(const string &fingerprint) {
    const time_t now = time(NULL);
    return WhitelistTimestamp(now) + "\nE"
           + WhitelistTimestamp(now + 2 * 24 * 3600) + "\nN" + fqrn_
           + "\nVpkcs7\n" + (fingerprint.empty() ? "" : fingerprint + "\n")
           + "--\n";
  }

  // Creates a self-signed signer with SAN URI cvmfs:<fqrn> and makes it the
  // trusted CA of the signature manager
  void CreateTrustedSigner() {
    EVP_PKEY_CTX *key_ctx = EVP_PKEY_CTX_new_id(EVP_PKEY_RSA, NULL);
    ASSERT_TRUE(key_ctx != NULL);
    ASSERT_EQ(1, EVP_PKEY_keygen_init(key_ctx));
    ASSERT_EQ(1, EVP_PKEY_CTX_set_rsa_keygen_bits(key_ctx, 2048));
    ASSERT_EQ(1, EVP_PKEY_keygen(key_ctx, &signer_key_));
    EVP_PKEY_CTX_free(key_ctx);

    signer_cert_ = X509_new();
    X509_set_version(signer_cert_, 2);
    ASN1_INTEGER_set(X509_get_serialNumber(signer_cert_), 1);
    X509_gmtime_adj(X509_get_notBefore(signer_cert_), -3600);
    X509_gmtime_adj(X509_get_notAfter(signer_cert_), 24 * 3600);
    X509_set_pubkey(signer_cert_, signer_key_);
    X509_NAME *name = X509_get_subject_name(signer_cert_);
    X509_NAME_add_entry_by_txt(
        name, "CN", MBSTRING_ASC,
        reinterpret_cast<const unsigned char *>("whitelist signer"), -1, -1, 0);
    X509_set_issuer_name(signer_cert_, name);
    X509V3_CTX ext_ctx;
    X509V3_set_ctx_nodb(&ext_ctx);
    X509V3_set_ctx(&ext_ctx, signer_cert_, signer_cert_, NULL, NULL, 0);
    string san = "URI:cvmfs:" + fqrn_;
    X509_EXTENSION *ext = X509V3_EXT_conf_nid(
        NULL, &ext_ctx, NID_subject_alt_name, const_cast<char *>(san.c_str()));
    ASSERT_TRUE(ext != NULL);
    X509_add_ext(signer_cert_, ext, -1);
    X509_EXTENSION_free(ext);
    ASSERT_GT(X509_sign(signer_cert_, signer_key_, EVP_sha256()), 0);

    char hash_name[16];
    snprintf(hash_name, sizeof(hash_name), "%08lx.0",
             X509_subject_name_hash(signer_cert_));
    FILE *f = fopen((ca_path_ + "/" + hash_name).c_str(), "w");
    ASSERT_TRUE(f != NULL);
    EXPECT_EQ(1, PEM_write_X509(f, signer_cert_));
    fclose(f);
    ASSERT_TRUE(signature_mgr_.LoadTrustedCaCrl(ca_path_));
  }

  string SignPkcs7(const string &content) {
    BIO *in = BIO_new_mem_buf(const_cast<char *>(content.data()),
                              static_cast<int>(content.size()));
    PKCS7 *pkcs7 = PKCS7_sign(signer_cert_, signer_key_, NULL, in,
                              PKCS7_BINARY);
    BIO_free(in);
    EXPECT_TRUE(pkcs7 != NULL);
    BIO *out = BIO_new(BIO_s_mem());
    EXPECT_EQ(1, PEM_write_bio_PKCS7(out, pkcs7));
    char *data;
    const long size = BIO_get_mem_data(out, &data);  // NOLINT
    string result(data, size);
    BIO_free(out);
    PKCS7_free(pkcs7);
    return result;
  }

  void Publish(const string &plain, const string &pkcs7) {
    ASSERT_TRUE(SafeWriteToFile(plain, tmp_path_ + "/.cvmfswhitelist", 0644));
    ASSERT_TRUE(
        SafeWriteToFile(pkcs7, tmp_path_ + "/.cvmfswhitelist.pkcs7", 0644));
  }

  string fqrn_;
  string tmp_path_;
  string ca_path_;
  perf::Statistics statistics_;
  download::DownloadManager *download_mgr_;
  signature::SignatureManager signature_mgr_;
  Whitelist *wl_;
  EVP_PKEY *signer_key_;
  X509 *signer_cert_;
};


TEST_F(T_WhitelistPkcs7, LoadUrlFetchesPkcs7File) {
  // The pkcs#7 file is found next to .cvmfswhitelist and rejected as invalid
  // rather than reported as missing
  Publish(WhitelistText(""), "not a pkcs#7 structure");
  EXPECT_EQ(kFailBadPkcs7, wl_->LoadUrl("file://" + tmp_path_));

  download_mgr_->SetHostChain("file://" + tmp_path_);
  EXPECT_EQ(kFailBadPkcs7, wl_->LoadUrl(""));
}


TEST_F(T_WhitelistPkcs7, LoadUrlVerified) {
  signature_mgr_.GenerateMasterKeyPair();
  signature_mgr_.GenerateCertificate(fqrn_);
  const string fingerprint = signature_mgr_.FingerprintCertificate(
      shash::kSha1);
  CreateTrustedSigner();

  // Only the signed content lists the certificate
  const string plain = WhitelistText("");
  const string pkcs7 = SignPkcs7(WhitelistText(fingerprint));
  Publish(plain, pkcs7);
  ASSERT_EQ(kFailOk, wl_->LoadUrl("file://" + tmp_path_));
  EXPECT_EQ(Whitelist::kStAvailable, wl_->status());
  EXPECT_EQ(kFailOk, wl_->VerifyLoadedCertificate());

  // The downloaded files are kept for replication
  EXPECT_EQ(plain, wl_->ExportString());
  unsigned plain_size, pkcs7_size;
  unsigned char *plain_buf, *pkcs7_buf;
  wl_->CopyBuffers(&plain_size, &plain_buf, &pkcs7_size, &pkcs7_buf);
  ASSERT_EQ(plain.size(), plain_size);
  ASSERT_EQ(pkcs7.size(), pkcs7_size);
  EXPECT_EQ(plain, string(reinterpret_cast<char *>(plain_buf), plain_size));
  EXPECT_EQ(pkcs7, string(reinterpret_cast<char *>(pkcs7_buf), pkcs7_size));
  free(plain_buf);
  free(pkcs7_buf);

  // A certificate listed only in the unsigned file is not accepted
  Publish(WhitelistText(fingerprint), SignPkcs7(WhitelistText("")));
  ASSERT_EQ(kFailOk, wl_->LoadUrl("file://" + tmp_path_));
  EXPECT_EQ(kFailNotListed, wl_->VerifyLoadedCertificate());
}

}  // namespace whitelist

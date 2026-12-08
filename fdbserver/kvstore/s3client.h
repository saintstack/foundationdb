// Minimal synchronous S3 client over libcurl, enough for a rocksdb::FileSystem.
// Talks path-style to MockS3Server (no auth). Counts requests, bytes and latency per verb.
#pragma once

#include <atomic>
#include <cstdint>
#include <mutex>
#include <string>
#include <vector>

#include "s3sign.h"

struct S3Result {
	long http = 0; // 0 on transport failure
	std::string body;
	std::string etag;
	bool retried = false; // true if an earlier attempt of this request may have taken effect
	bool ok() const { return http >= 200 && http < 300; }
};

enum Verb { V_PUT, V_PART, V_GET, V_HEAD, V_DELETE, V_LIST, V_MPU_CTL, V_COUNT };
extern const char* verbName[V_COUNT];

struct VerbStats {
	std::atomic<uint64_t> count{ 0 };
	std::atomic<uint64_t> bytes{ 0 };
	std::mutex m;
	std::vector<double> latMs;
};

class S3Client {
public:
	// Plain HTTP path-style against MockS3Server by default. If S3_AWS_REGION is set the client talks TLS to
	// https://<bucket>.s3.<region>.amazonaws.com with SigV4 (unsigned payload), credentials from the AWS_* environment variables,
	// and S3_SSE (default aws:kms, "none" to omit) on object-creating requests.
	S3Client(std::string endpoint, std::string bucket);
	~S3Client();
	// Instance-role credentials (S3_CREDS_IMDS=1): fetched from the instance metadata service, refreshed shortly before they expire and
	// whenever S3 answers ExpiredToken/InvalidToken. Static AWS_* credentials cannot outlive their session (~6 h for a node role).
	std::atomic<uint64_t> credRefreshes{ 0 };
	bool aws() const { return awsMode; }

	S3Result put(const std::string& key, const char* data, size_t len);
	// Conditional create (If-None-Match: *) when ifMatch is null, else replace only while the object's ETag is ifMatch.
	// http 412 = condition failed, 404 = If-Match on a missing object.
	S3Result putIf(const std::string& key, const char* data, size_t len, const std::string* ifMatch);
	S3Result getRange(const std::string& key, uint64_t offset, size_t len);
	S3Result getAll(const std::string& key);
	S3Result head(const std::string& key, int64_t* size);
	// ifMatch: delete only while the object's ETag is that value (412 otherwise).
	S3Result del(const std::string& key, const std::string* ifMatch = nullptr);
	// Keys (full) and sizes under prefix.
	bool list(const std::string& prefix, std::vector<std::pair<std::string, uint64_t>>* out, std::vector<std::string>* etags = nullptr);
	bool multipartUpload(const std::string& key, const char* data, size_t len, size_t partSize);

	VerbStats stats[V_COUNT];
	// PUT payload by object type: 0 = .sst, 1 = MANIFEST, 2 = other.
	std::atomic<uint64_t> catCount[3]{}, catBytes[3]{};
	void resetStats();
	std::string report() const;

	// Retry accounting (every attempt, including retries, is also counted in stats[]).
	std::atomic<uint64_t> retries{ 0 }, slowDowns{ 0 }, transportErrors{ 0 }, serverErrors{ 0 }, gaveUp{ 0 };

private:
	S3Result performOnce(Verb v, const char* method, const std::string& pathAndQuery, const char* body, size_t bodyLen,
	                     const std::string& range, bool nobody, uint64_t* bytesMoved,
	                     const std::vector<std::string>* extraHeaders = nullptr);
	S3Result perform(Verb v, const char* method, const std::string& pathAndQuery, const char* body, size_t bodyLen,
	                 const std::string& range, bool nobody, uint64_t* bytesMoved,
	                 const std::vector<std::string>* extraHeaders = nullptr);
	std::string endpoint, bucket;
	bool awsMode = false;
	AwsCreds creds;
	std::mutex credMu;
	bool imds = false;
	int64_t credExpiry = 0; // unix seconds
	bool refreshCreds(bool force);
	std::string sse;
	std::string host;
	std::string enc(const std::string& s) const { return awsMode ? uriEncode(s, false) : s; }
};

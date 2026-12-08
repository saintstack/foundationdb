// AWS Signature Version 4 for S3 with an unsigned payload (HTTPS only), plus the SHA-256/HMAC it needs so the prototype has no OpenSSL dependency.
#pragma once

#include <cstdint>
#include <string>
#include <utility>
#include <vector>

std::string sha256Raw(const std::string& data);
std::string hmacSha256Raw(const std::string& key, const std::string& data);
std::string toHex(const std::string& raw);
// RFC 3986 percent-encoding; '/' is kept when keepSlash is set (object key paths) and encoded otherwise (query components).
std::string uriEncode(const std::string& s, bool keepSlash);

struct AwsCreds {
	std::string accessKey, secretKey, sessionToken, region;
	bool valid() const { return !accessKey.empty() && !secretKey.empty(); }
};

// Reads AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY / AWS_SESSION_TOKEN / S3_AWS_REGION from the environment.
AwsCreds awsCredsFromEnv();

// Returns the extra request headers ("Name: value") to send: x-amz-date, x-amz-content-sha256, x-amz-security-token,
// optionally x-amz-server-side-encryption, and Authorization. `host` is what curl will send as Host; `pathAndQuery` is the raw
// resource after the host, beginning with '/'. `amzDate` is "YYYYMMDDTHHMMSSZ" (injected so tests can pin it).
std::vector<std::string> sigV4Headers(const AwsCreds& c, const std::string& method, const std::string& host,
                                      const std::string& pathAndQuery, const std::string& sse, const std::string& amzDate);

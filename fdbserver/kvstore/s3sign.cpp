#include "s3sign.h"

#include <algorithm>
#include <cstdlib>
#include <cstring>

namespace {

const uint32_t K[64] = {
	0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be,
	0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa,
	0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85,
	0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3,
	0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f,
	0x682e6ff3, 0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2
};

inline uint32_t rotr(uint32_t x, int n) { return (x >> n) | (x << (32 - n)); }

void compress(uint32_t h[8], const uint8_t* p) {
	uint32_t w[64];
	for (int i = 0; i < 16; i++)
		w[i] = (uint32_t)p[i * 4] << 24 | (uint32_t)p[i * 4 + 1] << 16 | (uint32_t)p[i * 4 + 2] << 8 | p[i * 4 + 3];
	for (int i = 16; i < 64; i++) {
		uint32_t s0 = rotr(w[i - 15], 7) ^ rotr(w[i - 15], 18) ^ (w[i - 15] >> 3);
		uint32_t s1 = rotr(w[i - 2], 17) ^ rotr(w[i - 2], 19) ^ (w[i - 2] >> 10);
		w[i] = w[i - 16] + s0 + w[i - 7] + s1;
	}
	uint32_t a = h[0], b = h[1], c = h[2], d = h[3], e = h[4], f = h[5], g = h[6], hh = h[7];
	for (int i = 0; i < 64; i++) {
		uint32_t S1 = rotr(e, 6) ^ rotr(e, 11) ^ rotr(e, 25);
		uint32_t ch = (e & f) ^ (~e & g);
		uint32_t t1 = hh + S1 + ch + K[i] + w[i];
		uint32_t S0 = rotr(a, 2) ^ rotr(a, 13) ^ rotr(a, 22);
		uint32_t mj = (a & b) ^ (a & c) ^ (b & c);
		uint32_t t2 = S0 + mj;
		hh = g; g = f; f = e; e = d + t1; d = c; c = b; b = a; a = t1 + t2;
	}
	h[0] += a; h[1] += b; h[2] += c; h[3] += d; h[4] += e; h[5] += f; h[6] += g; h[7] += hh;
}

std::string getenvStr(const char* n) {
	const char* v = getenv(n);
	return v ? v : "";
}

} // namespace

std::string sha256Raw(const std::string& data) {
	uint32_t h[8] = { 0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19 };
	size_t full = data.size() / 64;
	for (size_t i = 0; i < full; i++)
		compress(h, (const uint8_t*)data.data() + i * 64);
	uint8_t tail[128] = { 0 };
	size_t rem = data.size() - full * 64;
	memcpy(tail, data.data() + full * 64, rem);
	tail[rem] = 0x80;
	size_t tailLen = rem + 1 + 8 <= 64 ? 64 : 128;
	uint64_t bits = (uint64_t)data.size() * 8;
	for (int i = 0; i < 8; i++)
		tail[tailLen - 1 - i] = (uint8_t)(bits >> (8 * i));
	compress(h, tail);
	if (tailLen == 128)
		compress(h, tail + 64);
	std::string out(32, '\0');
	for (int i = 0; i < 8; i++)
		for (int j = 0; j < 4; j++)
			out[i * 4 + j] = (char)(h[i] >> (24 - 8 * j));
	return out;
}

std::string hmacSha256Raw(const std::string& key, const std::string& data) {
	std::string k = key.size() > 64 ? sha256Raw(key) : key;
	k.resize(64, '\0');
	std::string ipad(64, '\0'), opad(64, '\0');
	for (int i = 0; i < 64; i++) {
		ipad[i] = k[i] ^ 0x36;
		opad[i] = k[i] ^ 0x5c;
	}
	return sha256Raw(opad + sha256Raw(ipad + data));
}

std::string toHex(const std::string& raw) {
	static const char* d = "0123456789abcdef";
	std::string out;
	for (unsigned char c : raw) {
		out += d[c >> 4];
		out += d[c & 15];
	}
	return out;
}

std::string uriEncode(const std::string& s, bool keepSlash) {
	static const char* d = "0123456789ABCDEF";
	std::string out;
	for (unsigned char c : s) {
		if ((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' || c == '~' ||
		    (c == '/' && keepSlash)) {
			out += (char)c;
		} else {
			out += '%';
			out += d[c >> 4];
			out += d[c & 15];
		}
	}
	return out;
}

AwsCreds awsCredsFromEnv() {
	AwsCreds c;
	c.accessKey = getenvStr("AWS_ACCESS_KEY_ID");
	c.secretKey = getenvStr("AWS_SECRET_ACCESS_KEY");
	c.sessionToken = getenvStr("AWS_SESSION_TOKEN");
	c.region = getenvStr("S3_AWS_REGION");
	return c;
}

std::vector<std::string> sigV4Headers(const AwsCreds& c, const std::string& method, const std::string& host,
                                      const std::string& pathAndQuery, const std::string& sse, const std::string& amzDate) {
	const std::string payloadHash = "UNSIGNED-PAYLOAD";
	std::string path = pathAndQuery, query;
	size_t q = pathAndQuery.find('?');
	if (q != std::string::npos) {
		path = pathAndQuery.substr(0, q);
		query = pathAndQuery.substr(q + 1);
	}
	// pathAndQuery must already be percent-encoded exactly as it is sent; S3 uses the single-encoded path.
	std::string canonicalUri = path.empty() ? "/" : path;

	// Canonical query: each component encoded, sorted by name. The request itself carries the same encoded form.
	std::vector<std::pair<std::string, std::string>> params;
	size_t pos = 0;
	while (pos <= query.size() && !query.empty()) {
		size_t amp = query.find('&', pos);
		std::string kv = query.substr(pos, amp == std::string::npos ? std::string::npos : amp - pos);
		size_t eq = kv.find('=');
		params.emplace_back(kv.substr(0, eq), eq == std::string::npos ? "" : kv.substr(eq + 1));
		if (amp == std::string::npos)
			break;
		pos = amp + 1;
	}
	std::sort(params.begin(), params.end());
	std::string canonicalQuery;
	for (size_t i = 0; i < params.size(); i++) {
		if (i)
			canonicalQuery += '&';
		canonicalQuery += params[i].first + "=" + params[i].second;
	}

	std::vector<std::pair<std::string, std::string>> hdrs = { { "host", host },
		                                                      { "x-amz-content-sha256", payloadHash },
		                                                      { "x-amz-date", amzDate } };
	if (!c.sessionToken.empty())
		hdrs.emplace_back("x-amz-security-token", c.sessionToken);
	if (!sse.empty())
		hdrs.emplace_back("x-amz-server-side-encryption", sse);
	std::sort(hdrs.begin(), hdrs.end());
	std::string canonicalHeaders, signedHeaders;
	for (size_t i = 0; i < hdrs.size(); i++) {
		canonicalHeaders += hdrs[i].first + ":" + hdrs[i].second + "\n";
		signedHeaders += (i ? ";" : "") + hdrs[i].first;
	}
	std::string canonicalRequest = method + "\n" + canonicalUri + "\n" + canonicalQuery + "\n" + canonicalHeaders + "\n" + signedHeaders + "\n" + payloadHash;

	std::string date = amzDate.substr(0, 8);
	std::string scope = date + "/" + c.region + "/s3/aws4_request";
	std::string stringToSign = "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n" + toHex(sha256Raw(canonicalRequest));
	std::string k = hmacSha256Raw("AWS4" + c.secretKey, date);
	k = hmacSha256Raw(k, c.region);
	k = hmacSha256Raw(k, "s3");
	k = hmacSha256Raw(k, "aws4_request");
	std::string signature = toHex(hmacSha256Raw(k, stringToSign));

	std::vector<std::string> out = { "x-amz-date: " + amzDate, "x-amz-content-sha256: " + payloadHash };
	if (!c.sessionToken.empty())
		out.push_back("x-amz-security-token: " + c.sessionToken);
	if (!sse.empty())
		out.push_back("x-amz-server-side-encryption: " + sse);
	out.push_back("Authorization: AWS4-HMAC-SHA256 Credential=" + c.accessKey + "/" + scope + ", SignedHeaders=" + signedHeaders +
	              ", Signature=" + signature);
	return out;
}

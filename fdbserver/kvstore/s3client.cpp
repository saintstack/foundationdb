#include "s3client.h"

#include <curl/curl.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <random>
#include <thread>
#include <shared_mutex>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <cstring>

S3Client::S3Client(std::string ep, std::string b) : endpoint(std::move(ep)), bucket(std::move(b)) {
	creds = awsCredsFromEnv();
	imds = getenv("S3_CREDS_IMDS") && strcmp(getenv("S3_CREDS_IMDS"), "0") != 0;
	if (!creds.region.empty()) {
		if (imds && !refreshCreds(true)) {
			fprintf(stderr, "S3_CREDS_IMDS is set but instance credentials could not be fetched\n");
			abort();
		}
		if (!creds.valid()) {
			fprintf(stderr, "S3_AWS_REGION is set but AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY are not\n");
			abort();
		}
		if (imds && getenv("S3_TEST_CORRUPT_TOKEN"))
			creds.sessionToken = "corrupted-" + creds.sessionToken.substr(10); // test hook: forces one InvalidToken, then a refresh
		awsMode = true;
		if (const char* eb = getenv("S3_BUCKET"))
			bucket = eb;
		host = bucket + ".s3." + creds.region + ".amazonaws.com";
		endpoint = "https://" + host;
		const char* e = getenv("S3_SSE");
		sse = e ? (strcmp(e, "none") == 0 ? "" : e) : "aws:kms";
	}
}

namespace {
size_t httpWrite(char* p, size_t sz, size_t n, void* ud) {
	static_cast<std::string*>(ud)->append(p, sz * n);
	return sz * n;
}

std::string httpText(const std::string& url, const char* method, const std::vector<std::string>& headers) {
	CURL* h = curl_easy_init();
	std::string out;
	curl_easy_setopt(h, CURLOPT_URL, url.c_str());
	curl_easy_setopt(h, CURLOPT_CUSTOMREQUEST, method);
	curl_easy_setopt(h, CURLOPT_WRITEFUNCTION, httpWrite);
	curl_easy_setopt(h, CURLOPT_WRITEDATA, &out);
	curl_easy_setopt(h, CURLOPT_TIMEOUT, 5L);
	curl_easy_setopt(h, CURLOPT_NOSIGNAL, 1L);
	curl_slist* l = nullptr;
	for (auto& x : headers)
		l = curl_slist_append(l, x.c_str());
	if (strcmp(method, "PUT") == 0)
		curl_easy_setopt(h, CURLOPT_POSTFIELDSIZE, 0L);
	curl_easy_setopt(h, CURLOPT_HTTPHEADER, l);
	CURLcode rc = curl_easy_perform(h);
	long code = 0;
	curl_easy_getinfo(h, CURLINFO_RESPONSE_CODE, &code);
	curl_slist_free_all(l);
	curl_easy_cleanup(h);
	return rc == CURLE_OK && code == 200 ? out : "";
}

std::string jsonString(const std::string& j, const char* key) {
	std::string k = std::string("\"") + key + "\"";
	size_t p = j.find(k);
	if (p == std::string::npos)
		return "";
	p = j.find('"', j.find(':', p) + 1);
	size_t e = j.find('"', p + 1);
	return p == std::string::npos || e == std::string::npos ? "" : j.substr(p + 1, e - p - 1);
}
} // namespace

// IMDSv2: token, role name, then the role's current credentials. Returns false (leaving the old credentials in place) on any failure.
bool S3Client::refreshCreds(bool force) {
	if (!imds)
		return false;
	std::lock_guard<std::mutex> g(credMu);
	if (!force && credExpiry - time(nullptr) > 180)
		return true;
	const std::string base = "http://169.254.169.254/latest/";
	std::string tok = httpText(base + "api/token", "PUT", { "X-aws-ec2-metadata-token-ttl-seconds: 300" });
	if (tok.empty())
		return false;
	std::vector<std::string> th = { "X-aws-ec2-metadata-token: " + tok };
	std::string role = httpText(base + "meta-data/iam/security-credentials/", "GET", th);
	role = role.substr(0, role.find('\n'));
	if (role.empty())
		return false;
	std::string j = httpText(base + "meta-data/iam/security-credentials/" + role, "GET", th);
	std::string ak = jsonString(j, "AccessKeyId"), sk = jsonString(j, "SecretAccessKey"), st = jsonString(j, "Token"), exp = jsonString(j, "Expiration");
	if (ak.empty() || sk.empty() || st.empty())
		return false;
	struct tm tmv = {};
	if (strptime(exp.c_str(), "%Y-%m-%dT%H:%M:%SZ", &tmv))
		credExpiry = timegm(&tmv);
	else
		credExpiry = time(nullptr) + 600;
	creds.accessKey = ak;
	creds.secretKey = sk;
	creds.sessionToken = st;
	if (creds.region.empty()) {
		const char* r = getenv("S3_AWS_REGION");
		creds.region = r ? r : "";
	}
	credRefreshes++;
	return true;
}

S3Client::~S3Client() {
	// Silent unless something was retried, so normal runs stay quiet; the fault-injection tests rely on this line to show the retries happened.
	if (credRefreshes > 1)
		fprintf(stderr, "s3 client: credential refreshes=%llu\n", (unsigned long long)credRefreshes.load());
	if (retries || gaveUp)
		fprintf(stderr, "s3 client: retries=%llu slowdowns=%llu transport-errors=%llu server-errors=%llu gave-up=%llu\n", (unsigned long long)retries.load(),
		        (unsigned long long)slowDowns.load(), (unsigned long long)transportErrors.load(), (unsigned long long)serverErrors.load(), (unsigned long long)gaveUp.load());
}

const char* verbName[V_COUNT] = { "PUT", "PUT_PART", "GET", "HEAD", "DELETE", "LIST", "MPU_CTL" };

namespace {

size_t writeBody(char* p, size_t sz, size_t n, void* ud) {
	static_cast<std::string*>(ud)->append(p, sz * n);
	return sz * n;
}

size_t writeHeader(char* p, size_t sz, size_t n, void* ud) {
	size_t len = sz * n;
	if (len > 5 && strncasecmp(p, "ETag:", 5) == 0) {
		std::string v(p + 5, len - 5);
		size_t a = v.find_first_not_of(" \t");
		size_t b = v.find_last_not_of(" \t\r\n");
		if (a != std::string::npos)
			*static_cast<std::string*>(ud) = v.substr(a, b - a + 1);
	}
	return len;
}

CURL* threadHandle() {
	thread_local CURL* h = curl_easy_init();
	return h;
}

std::string between(const std::string& s, const std::string& open, const std::string& close, size_t from,
                    size_t* next) {
	size_t a = s.find(open, from);
	if (a == std::string::npos)
		return "";
	a += open.size();
	size_t b = s.find(close, a);
	if (b == std::string::npos)
		return "";
	if (next)
		*next = b + close.size();
	return s.substr(a, b - a);
}

} // namespace

// CRASH_REQ=N CRASH_PHASE=before|after: _exit(137) at a request boundary (before sending request N, or after its
// response). The mock server segfaults if a client dies mid-request, so crashes are only injected between requests.
static std::shared_mutex gInflight; // held shared by every request; the crash path takes it exclusive so no other thread has a request in flight

static void crashPoint(bool after) {
	static const long target = getenv("CRASH_REQ") ? atol(getenv("CRASH_REQ")) : -1;
	static const bool wantAfter = getenv("CRASH_PHASE") && !strcmp(getenv("CRASH_PHASE"), "after");
	static std::atomic<long> seq{ 0 };
	if (target < 0 || wantAfter != after)
		return;
	if (++seq == target) {
		gInflight.lock();
		_exit(137);
	}
}

// Retries transport failures, 429 and 5xx with full-jitter exponential backoff (50 ms base, 2 s cap). 4xx other than 429 is a real answer
// (404 absent, 412 condition failed) and is never retried. A retried conditional request can fail against its own earlier success, so the
// result is marked and callers that care re-read the object (see S3FS::RenameFile and the part/SST uploads).
S3Result S3Client::perform(Verb v, const char* method, const std::string& pathAndQuery, const char* body, size_t bodyLen,
                           const std::string& range, bool nobody, uint64_t* bytesMoved, const std::vector<std::string>* extraHeaders) {
	static const int maxAttempts = getenv("S3_MAX_ATTEMPTS") ? atoi(getenv("S3_MAX_ATTEMPTS")) : 6;
	thread_local std::mt19937_64 rng(std::random_device{}());
	S3Result r;
	for (int attempt = 0;; attempt++) {
		bool prior = r.retried || attempt > 0;
		r = performOnce(v, method, pathAndQuery, body, bodyLen, range, nobody, bytesMoved, extraHeaders);
		r.retried = prior;
		bool transient = r.http == 0 || r.http == 429 || r.http >= 500;
		bool tokenProblem = imds && (r.http == 400 || r.http == 403) &&
		                    (r.body.find("ExpiredToken") != std::string::npos || r.body.find("InvalidToken") != std::string::npos);
		if (tokenProblem) {
			// The metadata service rotates credentials shortly before expiry; a few attempts cover the gap.
			if (attempt + 1 < maxAttempts && refreshCreds(true)) {
				retries++;
				continue;
			}
		}
		if (!transient)
			return r;
		if (r.http == 0)
			transportErrors++;
		else if (r.http == 503 || r.http == 429)
			slowDowns++;
		else
			serverErrors++;
		if (attempt + 1 >= maxAttempts) {
			gaveUp++;
			return r;
		}
		retries++;
		uint64_t capMs = std::min<uint64_t>(2000, 50ULL << std::min(attempt, 10));
		std::this_thread::sleep_for(std::chrono::milliseconds(rng() % (capMs + 1)));
	}
}

S3Result S3Client::performOnce(Verb v, const char* method, const std::string& pathAndQuery, const char* body,
                               size_t bodyLen, const std::string& range, bool nobody, uint64_t* bytesMoved,
                               const std::vector<std::string>* extraHeaders) {
	CURL* h = threadHandle();
	curl_easy_reset(h);
	S3Result r;
	std::string hdrEtag;
	std::string url;
	std::vector<std::string> signed_;
	if (awsMode) {
		size_t q = pathAndQuery.find('?');
		std::string rawPath = q == std::string::npos ? pathAndQuery : pathAndQuery.substr(0, q);
		std::string query = q == std::string::npos ? "" : pathAndQuery.substr(q);
		std::string resource = "/" + uriEncode(rawPath, true) + query; // the query was encoded by the caller
		url = endpoint + resource;
		// Server-side encryption is requested only where an object is created: PutObject and multipart initiate, not UploadPart.
		bool creates = (std::string(method) == "PUT" && pathAndQuery.find("uploadId=") == std::string::npos) ||
		               (std::string(method) == "POST" && pathAndQuery.find("?uploads") != std::string::npos);
		char amz[32];
		time_t now = time(nullptr);
		struct tm tmv;
		gmtime_r(&now, &tmv);
		strftime(amz, sizeof amz, "%Y%m%dT%H%M%SZ", &tmv);
		if (imds)
			refreshCreds(false);
		AwsCreds c;
		{
			std::lock_guard<std::mutex> g(credMu);
			c = creds;
		}
		signed_ = sigV4Headers(c, method, host, resource, creates ? sse : "", amz);
	} else {
		url = endpoint + "/" + bucket + "/" + pathAndQuery;
	}
	curl_easy_setopt(h, CURLOPT_URL, url.c_str());
	curl_easy_setopt(h, CURLOPT_CUSTOMREQUEST, method);
	curl_easy_setopt(h, CURLOPT_WRITEFUNCTION, writeBody);
	curl_easy_setopt(h, CURLOPT_WRITEDATA, &r.body);
	curl_easy_setopt(h, CURLOPT_HEADERFUNCTION, writeHeader);
	curl_easy_setopt(h, CURLOPT_HEADERDATA, &hdrEtag);
	curl_easy_setopt(h, CURLOPT_NOSIGNAL, 1L);
	if (nobody)
		curl_easy_setopt(h, CURLOPT_NOBODY, 1L);
	if (!range.empty())
		curl_easy_setopt(h, CURLOPT_RANGE, range.c_str());
	curl_slist* hdrs = nullptr;
	hdrs = curl_slist_append(hdrs, "Expect:");
	if (body != nullptr) {
		curl_easy_setopt(h, CURLOPT_POSTFIELDS, body);
		curl_easy_setopt(h, CURLOPT_POSTFIELDSIZE_LARGE, (curl_off_t)bodyLen);
		// Without this curl labels the body application/x-www-form-urlencoded, and S3 then parses a POST body (the multipart
		// completion XML) as query parameters, so the signature never matches.
		hdrs = curl_slist_append(hdrs, strcmp(method, "POST") == 0 ? "Content-Type: application/xml" : "Content-Type: application/octet-stream");
	} else {
		// MockS3Server rejects requests that carry no Content-Length, GET included.
		hdrs = curl_slist_append(hdrs, "Content-Length: 0");
	}
	for (auto& e : signed_)
		hdrs = curl_slist_append(hdrs, e.c_str());
	if (extraHeaders)
		for (auto& e : *extraHeaders)
			hdrs = curl_slist_append(hdrs, e.c_str());
	curl_easy_setopt(h, CURLOPT_HTTPHEADER, hdrs);

	crashPoint(false);
	static const bool trace = getenv("S3_TRACE") != nullptr;
	if (trace)
		fprintf(stderr, "S3 %s %s %s\n", method, pathAndQuery.c_str(), range.c_str());
	gInflight.lock_shared();
	auto t0 = std::chrono::steady_clock::now();
	CURLcode rc = curl_easy_perform(h);
	gInflight.unlock_shared();
	double ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();
	curl_slist_free_all(hdrs);
	if (rc == CURLE_OK) {
		curl_easy_getinfo(h, CURLINFO_RESPONSE_CODE, &r.http);
		r.etag = hdrEtag;
		static std::atomic<int> shown{ 0 };
		if (awsMode && (r.http == 400 || r.http == 403) && shown++ < 3)
			fprintf(stderr, "s3 %s %s -> %ld: %s\n", method, url.c_str(), r.http, r.body.substr(0, 3000).c_str());
	} else {
		fprintf(stderr, "s3 %s %s: curl error %s\n", method, url.c_str(), curl_easy_strerror(rc));
	}

	// S3_FAULT_RATE=p: after a request has really been served, pretend with probability p that the response was lost. This is the case
	// retry logic gets wrong: the effect happened, the client does not know, and the retry of a conditional write then fails against it.
	static const double faultRate = getenv("S3_FAULT_RATE") ? atof(getenv("S3_FAULT_RATE")) : 0.0;
	if (faultRate > 0 && r.http != 0) {
		thread_local std::mt19937_64 frng(std::random_device{}());
		if ((frng() % 1000000) < faultRate * 1000000) {
			r.http = 0;
			r.body.clear();
		}
	}
	crashPoint(true);
	VerbStats& s = stats[v];
	s.count++;
	s.bytes += body ? bodyLen : r.body.size();
	if (v == V_PUT || v == V_PART) {
		int cat = pathAndQuery.find(".sst") != std::string::npos ? 0 : pathAndQuery.find("MANIFEST") != std::string::npos ? 1 : 2;
		catCount[cat]++;
		catBytes[cat] += bodyLen;
	}
	std::lock_guard<std::mutex> g(s.m);
	s.latMs.push_back(ms);
	return r;
}

S3Result S3Client::put(const std::string& key, const char* data, size_t len) {
	return perform(V_PUT, "PUT", key, data ? data : "", len, "", false, nullptr);
}

S3Result S3Client::putIf(const std::string& key, const char* data, size_t len, const std::string* ifMatch) {
	std::vector<std::string> hdrs{ ifMatch ? "If-Match: " + *ifMatch : std::string("If-None-Match: *") };
	return perform(V_PUT, "PUT", key, data ? data : "", len, "", false, nullptr, &hdrs);
}

S3Result S3Client::getRange(const std::string& key, uint64_t offset, size_t len) {
	if (len == 0)
		return S3Result{ 206, "", "" };
	std::string range = std::to_string(offset) + "-" + std::to_string(offset + len - 1);
	return perform(V_GET, "GET", key, nullptr, 0, range, false, nullptr);
}

S3Result S3Client::getAll(const std::string& key) {
	return perform(V_GET, "GET", key, nullptr, 0, "", false, nullptr);
}

S3Result S3Client::head(const std::string& key, int64_t* size) {
	CURL* h = threadHandle();
	S3Result r = perform(V_HEAD, "HEAD", key, nullptr, 0, "", true, nullptr);
	if (size) {
		curl_off_t cl = -1;
		curl_easy_getinfo(h, CURLINFO_CONTENT_LENGTH_DOWNLOAD_T, &cl);
		*size = cl;
	}
	return r;
}

S3Result S3Client::del(const std::string& key, const std::string* ifMatch) {
	std::vector<std::string> hdrs;
	if (ifMatch)
		hdrs.push_back("If-Match: " + *ifMatch);
	return perform(V_DELETE, "DELETE", key, nullptr, 0, "", false, nullptr, ifMatch ? &hdrs : nullptr);
}

bool S3Client::list(const std::string& prefix, std::vector<std::pair<std::string, uint64_t>>* out, std::vector<std::string>* etags) {
	std::string token;
	while (true) {
		std::string q = "?list-type=2&prefix=" + enc(prefix);
		if (!token.empty()) {
			if (awsMode) {
				q += "&continuation-token=" + uriEncode(token, false);
			} else {
				char* esc = curl_easy_escape(threadHandle(), token.c_str(), token.size());
				q += std::string("&continuation-token=") + esc;
				curl_free(esc);
			}
		}
		S3Result r = perform(V_LIST, "GET", q, nullptr, 0, "", false, nullptr);
		if (!r.ok())
			return false;
		size_t pos = 0;
		while (true) {
			size_t next = 0;
			std::string block = between(r.body, "<Contents>", "</Contents>", pos, &next);
			if (block.empty())
				break;
			pos = next;
			std::string key = between(block, "<Key>", "</Key>", 0, nullptr);
			std::string size = between(block, "<Size>", "</Size>", 0, nullptr);
			out->emplace_back(key, size.empty() ? 0 : std::stoull(size));
			if (etags) {
				std::string e = between(block, "<ETag>", "</ETag>", 0, nullptr);
				// Real S3 XML-escapes the quotes ("&quot;"); the header form is the literal quoted string.
				for (size_t p; (p = e.find("&quot;")) != std::string::npos;)
					e.replace(p, 6, "\"");
				etags->push_back(e);
			}
		}
		if (r.body.find("<IsTruncated>true") == std::string::npos)
			return true;
		// Real S3 returns NextContinuationToken; MockS3Server returns NextMarker (the last key) and accepts it as the token.
		token = between(r.body, "<NextContinuationToken>", "</NextContinuationToken>", 0, nullptr);
		if (token.empty())
			token = between(r.body, "<NextMarker>", "</NextMarker>", 0, nullptr);
		if (token.empty())
			return false;
	}
}

bool S3Client::multipartUpload(const std::string& key, const char* data, size_t len, size_t partSize) {
	S3Result init = perform(V_MPU_CTL, "POST", key + "?uploads", "", 0, "", false, nullptr);
	if (!init.ok())
		return false;
	std::string uploadId = between(init.body, "<UploadId>", "</UploadId>", 0, nullptr);
	if (uploadId.empty())
		return false;
	std::string complete = "<CompleteMultipartUpload>";
	int part = 1;
	for (size_t off = 0; off < len; off += partSize, part++) {
		size_t n = std::min(partSize, len - off);
		S3Result p = perform(V_PART,
		                     "PUT",
		                     key + "?partNumber=" + std::to_string(part) + "&uploadId=" + uploadId,
		                     data + off,
		                     n,
		                     "",
		                     false,
		                     nullptr);
		if (!p.ok())
			return false;
		complete += "<Part><PartNumber>" + std::to_string(part) + "</PartNumber><ETag>" + p.etag + "</ETag></Part>";
	}
	complete += "</CompleteMultipartUpload>";
	S3Result c =
	    perform(V_MPU_CTL, "POST", key + "?uploadId=" + uploadId, complete.data(), complete.size(), "", false, nullptr);
	return c.ok();
}

void S3Client::resetStats() {
	for (auto& s : stats) {
		s.count = 0;
		s.bytes = 0;
		for (int i = 0; i < 3; i++) {
			catCount[i] = 0;
			catBytes[i] = 0;
		}
		std::lock_guard<std::mutex> g(s.m);
		s.latMs.clear();
	}
}

std::string S3Client::report() const {
	std::string out;
	char buf[256];
	for (int i = 0; i < V_COUNT; i++) {
		auto& s = const_cast<VerbStats&>(stats[i]);
		if (s.count == 0)
			continue;
		std::vector<double> l;
		{
			std::lock_guard<std::mutex> g(s.m);
			l = s.latMs;
		}
		std::sort(l.begin(), l.end());
		auto pct = [&](double p) { return l.empty() ? 0.0 : l[std::min(l.size() - 1, size_t(p * l.size()))]; };
		snprintf(buf,
		         sizeof buf,
		         "  %-9s n=%-7llu bytes=%-12llu lat_ms p50=%.2f p99=%.2f max=%.2f\n",
		         verbName[i],
		         (unsigned long long)s.count.load(),
		         (unsigned long long)s.bytes.load(),
		         pct(0.5),
		         pct(0.99),
		         l.empty() ? 0.0 : l.back());
		out += buf;
	}
	static const char* cats[3] = { "sst", "manifest", "other" };
	for (int i = 0; i < 3; i++) {
		snprintf(buf, sizeof buf, "  PUT payload %-8s n=%-6llu bytes=%llu\n", cats[i], (unsigned long long)catCount[i].load(),
		         (unsigned long long)catBytes[i].load());
		out += buf;
	}
	return out;
}

#ifdef WITH_ROCKSDB
#include "s3fs.h"

#include <sys/stat.h>

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <map>
#include <set>
#include <sstream>

using namespace rocksdb;
namespace fs = std::filesystem;

namespace {

// Objects up to S3_SINGLE_MAX_MB (default 16) go as one PUT; larger ones as multipart uploads of S3_PART_MB (default 8) parts.
// A single PUT is one request instead of one per part plus the two multipart control requests, and unlike multipart it is a
// conditional create.
size_t envMB(const char* name, size_t dflt) {
	const char* v = getenv(name);
	return (v ? (size_t)atoll(v) : dflt) << 20;
}
const size_t kSinglePutMax = envMB("S3_SINGLE_MAX_MB", 16);
const size_t kPartSize = envMB("S3_PART_MB", 8);

std::string baseName(const std::string& key) {
	size_t p = key.rfind('/');
	return p == std::string::npos ? key : key.substr(p + 1);
}

bool endsWith(const std::string& s, const char* suf) {
	size_t n = strlen(suf);
	return s.size() >= n && s.compare(s.size() - n, n, suf) == 0;
}

std::string readLocalRange(const std::string& path, uint64_t from, uint64_t to) {
	std::ifstream in(path, std::ios::binary);
	in.seekg(from);
	std::string out(to - from, '\0');
	in.read(out.data(), out.size());
	out.resize(in.gcount());
	return out;
}

class NoopDirectory : public FSDirectory {
public:
	IOStatus Fsync(const IOOptions&, IODebugContext*) override { return IOStatus::OK(); }
};

class NoopLock : public FileLock {};

class BufferSeq : public FSSequentialFile {
public:
	explicit BufferSeq(std::string d) : data(std::move(d)) {}
	IOStatus Read(size_t n, const IOOptions&, Slice* result, char* scratch, IODebugContext*) override {
		size_t k = std::min(n, data.size() - pos);
		memcpy(scratch, data.data() + pos, k);
		pos += k;
		*result = Slice(scratch, k);
		return IOStatus::OK();
	}
	IOStatus Skip(uint64_t n) override {
		pos = std::min<uint64_t>(data.size(), pos + n);
		return IOStatus::OK();
	}

private:
	std::string data;
	size_t pos = 0;
};

class BufferRA : public FSRandomAccessFile {
public:
	explicit BufferRA(std::string d) : data(std::move(d)) {}
	IOStatus Read(uint64_t off, size_t n, const IOOptions&, Slice* result, char* scratch, IODebugContext*) const override {
		size_t k = off >= data.size() ? 0 : std::min<uint64_t>(n, data.size() - off);
		if (k)
			memcpy(scratch, data.data() + off, k);
		*result = Slice(scratch, k);
		return IOStatus::OK();
	}

private:
	std::string data;
};

// Sequential reader over a manifest stored as parts. At EOF it re-lists and picks up bytes appended since, which is what
// DB::TryCatchUpWithPrimary needs from a secondary instance.
class ManifestTail : public FSSequentialFile {
public:
	ManifestTail(S3FS* fs, std::string key) : fs(fs), key(std::move(key)) {}

	IOStatus Read(size_t n, const IOOptions&, Slice* result, char* scratch, IODebugContext*) override {
		if (rpos >= buf.size())
			refresh();
		if (racedOut)
			return IOStatus::IOError("fenced: manifest read raced with a concurrent writer deleting its parts");
		size_t k = std::min(n, buf.size() - rpos);
		memcpy(scratch, buf.data() + rpos, k);
		rpos += k;
		*result = Slice(scratch, k);
		return IOStatus::OK();
	}
	IOStatus Skip(uint64_t n) override {
		while (rpos + n > buf.size()) {
			size_t before = buf.size();
			refresh();
			if (buf.size() == before)
				break;
		}
		rpos = std::min<uint64_t>(buf.size(), rpos + n);
		return IOStatus::OK();
	}
	bool exists() {
		refresh();
		return !buf.empty();
	}

private:
	void refresh() {
		for (int attempt = 0; attempt < 4; attempt++) {
			std::vector<ManifestPart> chain;
			if (!fs->manifestChain(key, buf.size(), &chain) || chain.empty())
				return;
			bool raced = false;
			for (auto& p : chain) {
				S3Result g = fs->s3->getAll(p.key);
				if (!g.ok()) {
					raced = true; // a merge replaced this part between list and get
					break;
				}
				buf.append(g.body, buf.size() - p.start, std::string::npos);
			}
			if (!raced) {
				fs->noteManifestRead();
				return;
			}
		}
		racedOut = true; // returning what we have would look like a clean end of file and silently drop the tail of the history
	}

	S3FS* fs;
	std::string key;
	std::string buf;
	size_t rpos = 0;
	bool racedOut = false;
};

// Writes go to the local cache file. Sync/Fsync/Close re-upload the whole file if changed (S3 has no append).
class UploadingFile : public FSWritableFileOwnerWrapper {
public:
	UploadingFile(std::unique_ptr<FSWritableFile>&& inner, S3FS* fs, std::string key, std::string local)
	  : FSWritableFileOwnerWrapper(std::move(inner)), fs(fs), key(std::move(key)), local(std::move(local)) {}

	IOStatus Append(const Slice& d, const IOOptions& o, IODebugContext* g) override {
		dirty = true;
		return FSWritableFileOwnerWrapper::Append(d, o, g);
	}
	IOStatus Append(const Slice& d, const IOOptions& o, const DataVerificationInfo& v, IODebugContext* g) override {
		dirty = true;
		return FSWritableFileOwnerWrapper::Append(d, o, v, g);
	}
	IOStatus Sync(const IOOptions& o, IODebugContext* g) override { return up(FSWritableFileOwnerWrapper::Sync(o, g), o, g); }
	IOStatus Fsync(const IOOptions& o, IODebugContext* g) override { return up(FSWritableFileOwnerWrapper::Fsync(o, g), o, g); }
	IOStatus Close(const IOOptions& o, IODebugContext* g) override {
		IOStatus s = FSWritableFileOwnerWrapper::Close(o, g);
		return s.ok() ? upload() : s;
	}

private:
	IOStatus up(IOStatus s, const IOOptions& o, IODebugContext* g) {
		if (!s.ok())
			return s;
		FSWritableFileOwnerWrapper::Flush(o, g);
		return upload();
	}
	IOStatus upload() {
		if (dirty) {
			IOStatus s = fs->uploadLocal(key, local);
			if (!s.ok())
				return s;
			dirty = false;
		}
		return IOStatus::OK();
	}
	S3FS* fs;
	std::string key, local;
	bool dirty = false;
};

// MANIFEST writer: each Sync uploads only the bytes appended since the last one as an immutable part object. After
// `mergeEvery` parts the writer uploads one object covering [0, uploaded) and deletes what it replaced, so a cold reader
// fetches a handful of objects, not one per version edit.
class ManifestFile : public FSWritableFileOwnerWrapper {
public:
	ManifestFile(std::unique_ptr<FSWritableFile>&& inner, S3FS* fs, std::string key, std::string local)
	  : FSWritableFileOwnerWrapper(std::move(inner)), fs(fs), key(std::move(key)), local(std::move(local)) {}

	IOStatus Sync(const IOOptions& o, IODebugContext* g) override { return up(FSWritableFileOwnerWrapper::Sync(o, g), o, g); }
	IOStatus Fsync(const IOOptions& o, IODebugContext* g) override { return up(FSWritableFileOwnerWrapper::Fsync(o, g), o, g); }
	IOStatus Close(const IOOptions& o, IODebugContext* g) override {
		IOStatus s = FSWritableFileOwnerWrapper::Close(o, g);
		if (!s.ok())
			return s;
		if (fenced || fs->fencedFlag)
			return IOStatus::IOError("fenced");
		s = uploadDelta();
		if (!s.ok())
			return s;
		if (!parts.empty())
			merge();
		return IOStatus::OK();
	}

private:
	IOStatus up(IOStatus s, const IOOptions& o, IODebugContext* g) {
		if (!s.ok())
			return s;
		if (fenced || fs->fencedFlag)
			return IOStatus::IOError("fenced");
		FSWritableFileOwnerWrapper::Flush(o, g);
		s = uploadDelta();
		if (!s.ok())
			return s;
		if (parts.size() >= fs->mergeEvery)
			merge();
		return IOStatus::OK();
	}
	// Each part is create-only: if another writer already created the part at this offset, we have been fenced, unless
	// the object holds exactly our bytes (a retry of our own request).
	IOStatus uploadDelta() {
		uint64_t size = fs::file_size(local);
		if (size == uploaded)
			return IOStatus::OK();
		std::string data = readLocalRange(local, uploaded, size);
		std::string pk = S3FS::partKey(key, uploaded);
		S3Result r = fs->s3->putIf(pk, data.data(), data.size(), nullptr);
		if (r.http == 412) {
			S3Result g = fs->s3->getAll(pk);
			if (!g.ok() || g.body != data) {
				fenced = true;
				fs->fencedFlag = true;
				fs->fencedAppends++;
				return IOStatus::IOError("fenced: manifest offset " + std::to_string(uploaded) + " already taken");
			}
		} else if (!r.ok()) {
			return IOStatus::IOError("manifest part upload http " + std::to_string(r.http));
		}
		parts.push_back(pk);
		uploaded = size;
		return IOStatus::OK();
	}
	void merge() {
		if (fs->fencedFlag)
			return; // deleting this manifest's parts could pull history out from under the new owner's replay
		std::string data = readLocalRange(local, 0, uploaded);
		std::string mk = S3FS::mergedKey(key, uploaded);
		if (!fs->s3->put(mk, data.data(), data.size()).ok()) {
			fprintf(stderr, "manifest merge upload failed %s\n", mk.c_str());
			abort();
		}
		// Only after the merged object is durable: delete what it supersedes.
		for (auto& p : parts)
			fs->s3->del(p);
		if (!merged.empty() && merged != mk)
			fs->s3->del(merged);
		parts.clear();
		merged = mk;
	}

	S3FS* fs;
	std::string key, local;
	uint64_t uploaded = 0;
	bool fenced = false;
	std::vector<std::string> parts;
	std::string merged;
};

// Ranged reads in aligned chunks through the FS-wide chunk cache. Contiguous missing chunks are fetched with one GET.
class RangedFile : public FSRandomAccessFile {
public:
	RangedFile(S3FS* fs, std::string key, uint64_t size) : fs(fs), key(std::move(key)), size(size) {}

	// Sequential detection: a read that starts where the previous one ended grows the readahead window (doubling, capped at
	// fs->readaheadMax); anything else resets it. The window is appended to the GET that serves a missing run, so a scan pays one
	// request per window instead of one per RocksDB readahead step.
	size_t nextWindow(uint64_t off, uint64_t end) const {
		const size_t cb = fs->chunkBytes, cap = fs->readaheadMax.load();
		uint64_t prevEnd = lastEnd.exchange(end);
		size_t w = window.load();
		w = (off == prevEnd) ? std::max<size_t>(cb, w * 2) : 0;
		w = std::min(w, cap);
		window = w;
		return w;
	}

	IOStatus Read(uint64_t off, size_t n, const IOOptions&, Slice* result, char* scratch, IODebugContext*) const override {
		if (off >= size || n == 0) {
			*result = Slice(scratch, 0);
			return IOStatus::OK();
		}
		uint64_t end = std::min<uint64_t>(off + n, size);
		const size_t cb = fs->chunkBytes;
		uint64_t first = off / cb, last = (end - 1) / cb;
		const size_t ra = nextWindow(off, end);
		std::vector<std::shared_ptr<const std::string>> got(last - first + 1);
		for (uint64_t c = first; c <= last; c++) {
			got[c - first] = fs->chunks.get(chunkKey(c));
			(got[c - first] ? fs->chunks.hits : fs->chunks.misses)++;
		}
		for (uint64_t c = first; c <= last;) {
			if (got[c - first]) {
				c++;
				continue;
			}
			uint64_t run = c;
			while (run + 1 <= last && !got[run + 1 - first])
				run++;
			if (run == last && ra) {
				const uint64_t lastChunk = (size - 1) / cb;
				for (uint64_t extra = 0; extra < ra / cb && run < lastChunk && !fs->chunks.get(chunkKey(run + 1)); extra++)
					run++;
			}
			uint64_t from = c * cb, to = std::min<uint64_t>((run + 1) * cb, size);
			S3Result r = fs->s3->getRange(key, from, to - from);
			if (!r.ok()) {
				if (r.http == 404)
					fs->missingObjectReads++;
				return IOStatus::IOError("ranged GET " + key + " http " + std::to_string(r.http));
			}
			for (uint64_t k = c; k <= run; k++) {
				uint64_t s = k * cb - from, e = std::min<uint64_t>(s + cb, r.body.size());
				auto chunk = std::make_shared<const std::string>(r.body.substr(s, e - s));
				fs->chunks.put(chunkKey(k), chunk);
				if (k <= last)
					got[k - first] = chunk;
			}
			c = run + 1;
		}
		size_t out = 0;
		for (uint64_t c = first; c <= last; c++) {
			uint64_t cs = c * cb;
			uint64_t from = std::max<uint64_t>(off, cs), to = std::min<uint64_t>(end, cs + got[c - first]->size());
			if (to > from)
				memcpy(scratch + out, got[c - first]->data() + (from - cs), to - from);
			out += to > from ? to - from : 0;
		}
		*result = Slice(scratch, out);
		return IOStatus::OK();
	}

private:
	std::string chunkKey(uint64_t c) const { return key + "@" + std::to_string(c); }
	mutable std::atomic<uint64_t> lastEnd{ ~0ULL };
	mutable std::atomic<size_t> window{ 0 };
	S3FS* fs;
	std::string key;
	uint64_t size;
};

} // namespace

bool isManifestKey(const std::string& key) {
	return baseName(key).rfind("MANIFEST-", 0) == 0 && key.find(".parts/") == std::string::npos;
}

bool isCacheableKey(const std::string& key) {
	return endsWith(key, ".sst") || endsWith(key, ".blob");
}

std::shared_ptr<const std::string> ChunkCache::get(const std::string& k) {
	std::lock_guard<std::mutex> g(m);
	auto it = idx.find(k);
	if (it == idx.end())
		return nullptr;
	lru.splice(lru.begin(), lru, it->second);
	return it->second->second;
}

void ChunkCache::put(const std::string& k, std::shared_ptr<const std::string> v) {
	std::lock_guard<std::mutex> g(m);
	auto it = idx.find(k);
	if (it != idx.end()) {
		used -= it->second->second->size();
		lru.erase(it->second);
		idx.erase(it);
	}
	used += v->size();
	lru.emplace_front(k, std::move(v));
	idx[k] = lru.begin();
	while (used > cap && !lru.empty()) {
		used -= lru.back().second->size();
		idx.erase(lru.back().first);
		lru.pop_back();
	}
}

void ChunkCache::clear() {
	std::lock_guard<std::mutex> g(m);
	lru.clear();
	idx.clear();
	used = 0;
	hits = 0;
	misses = 0;
}

S3FS::S3FS(std::shared_ptr<S3Client> s3, std::string cacheDir, ReadMode mode, size_t chunkBytes, size_t chunkCacheBytes,
           size_t manifestMergeEvery)
  : FileSystemWrapper(FileSystem::Default()), s3(std::move(s3)), chunks(chunkCacheBytes), chunkBytes(chunkBytes),
    mergeEvery(manifestMergeEvery), cacheDir(std::move(cacheDir)), mode(mode) {
	fs::create_directories(this->cacheDir);
	if (const char* r = getenv("S3_READAHEAD_MB"))
		readaheadMax = (size_t)atol(r) << 20;
	reaper = std::thread([this] { reapLoop(); });
}

S3FS::~S3FS() {
	stopReaper = true;
	reaper.join();
}

static int64_t nowNs() {
	return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();
}

void S3FS::own(const std::string& key, const std::string& etag) {
	std::lock_guard<std::mutex> g(ownMu);
	owned[key] = etag;
}

bool S3FS::owns(const std::string& key, std::string* etag) {
	std::lock_guard<std::mutex> g(ownMu);
	auto it = owned.find(key);
	if (it == owned.end())
		return false;
	*etag = it->second;
	return true;
}

std::vector<std::string> S3FS::deletedKeys() {
	std::lock_guard<std::mutex> g(delLogMu);
	return delLog;
}

void S3FS::logDelete(const std::string& key) {
	std::lock_guard<std::mutex> g(delLogMu);
	delLog.push_back(key);
}

size_t S3FS::pendingNow() {
	std::lock_guard<std::mutex> g(pendMu);
	return pending.size();
}

void S3FS::reapLoop() {
	while (!stopReaper) {
		std::vector<Pending> due;
		{
			std::lock_guard<std::mutex> g(pendMu);
			while (!pending.empty() && pending.front().dueNs <= nowNs()) {
				pendingBytes -= pending.front().size;
				due.push_back(std::move(pending.front()));
				pending.pop_front();
			}
		}
		for (auto& p : due) {
			s3->del(p.key, p.etag.empty() ? nullptr : &p.etag);
			std::lock_guard<std::mutex> g(sizeMu);
			sizes.erase(p.key);
		}
		std::this_thread::sleep_for(std::chrono::milliseconds(20));
	}
}

std::string S3FS::keyOf(const std::string& p) const {
	std::string k = p.substr(strlen(kMount));
	while (!k.empty() && k.back() == '/')
		k.pop_back();
	return k;
}

std::string S3FS::partKey(const std::string& key, uint64_t start) {
	char b[64];
	snprintf(b, sizeof b, ".parts/p%012llu", (unsigned long long)start);
	return key + b;
}

std::string S3FS::mergedKey(const std::string& key, uint64_t end) {
	char b[64];
	snprintf(b, sizeof b, ".parts/m%012llu", (unsigned long long)end);
	return key + b;
}

// "p<start>" holds [start, start+size); "m<end>" holds [0, end). An empty part is a fence tombstone and is never chosen.
bool S3FS::manifestChain(const std::string& key, uint64_t from, std::vector<ManifestPart>* chain) {
	std::vector<std::pair<std::string, uint64_t>> objs;
	std::string prefix = key + ".parts/";
	if (!s3->list(prefix, &objs))
		return false;
	std::vector<ManifestPart> all;
	for (auto& [k, sz] : objs) {
		const char* name = k.c_str() + prefix.size();
		unsigned long long n;
		if (name[0] == 'p' && sscanf(name + 1, "%llu", &n) == 1)
			all.push_back({ n, n + sz, k });
		else if (name[0] == 'm' && sscanf(name + 1, "%llu", &n) == 1)
			all.push_back({ 0, n, k });
	}
	uint64_t pos = from;
	while (true) {
		const ManifestPart* best = nullptr;
		for (auto& p : all)
			if (p.start <= pos && p.end > pos && (!best || p.end > best->end))
				best = &p;
		if (!best)
			return true;
		chain->push_back(*best);
		pos = best->end;
	}
}

// SST/blob numbers are never reused and an SST is uploaded before any manifest edit references it, so a 404 on one is
// permanent for a reader and is cached; this matters because a secondary replaying a long manifest probes files that
// the primary has already compacted away.
void S3FS::noteManifestRead() {
	lastManifestReadNs = nowNs();
}

bool S3FS::listingAuthoritative(const std::string& dirPrefix) {
	std::lock_guard<std::mutex> g(listAtMu);
	auto it = listedAt.find(dirPrefix);
	return it != listedAt.end() && it->second > lastManifestReadNs.load();
}

void S3FS::refreshListing(const std::string& dirPrefix) {
	std::vector<std::pair<std::string, uint64_t>> objs;
	int64_t start = nowNs();
	if (!s3->list(dirPrefix, &objs))
		return;
	listRefreshes++;
	{
		std::lock_guard<std::mutex> g(sizeMu);
		for (auto& [k, sz] : objs)
			if (isCacheableKey(k))
				sizes[k] = sz;
	}
	std::lock_guard<std::mutex> g(listAtMu);
	listedAt[dirPrefix] = start;
}

// SST/blob numbers are never reused and an SST is uploaded before any manifest edit references it, so a 404 on one is
// permanent for a reader and is cached; this matters because a secondary replaying a long manifest probes files that
// the primary has already compacted away.
bool S3FS::remoteSize(const std::string& key, uint64_t* size) {
	const bool cacheMiss = isCacheableKey(key);
	{
		std::lock_guard<std::mutex> g(sizeMu);
		auto it = sizes.find(key);
		if (it != sizes.end()) {
			if (it->second == kMissing)
				return false;
			*size = it->second;
			return true;
		}
	}
	if (cacheMiss && listingNegatives) {
		std::string dir = key.substr(0, key.rfind('/') + 1);
		if (!listingAuthoritative(dir))
			refreshListing(dir);
		if (listingAuthoritative(dir)) {
			std::lock_guard<std::mutex> g(sizeMu);
			auto it = sizes.find(key);
			if (it != sizes.end() && it->second != kMissing) {
				*size = it->second;
				return true;
			}
			headsAvoided++;
			return false; // not cached as missing: the next manifest read re-evaluates
		}
	}
	int64_t sz = -1;
	headsIssued++;
	S3Result hr = s3->head(key, &sz);
	if (!hr.ok()) {
		if (hr.http == 404 && cacheMiss) {
			std::lock_guard<std::mutex> g(sizeMu);
			sizes[key] = kMissing;
		}
		return false;
	}
	std::lock_guard<std::mutex> g(sizeMu);
	sizes[key] = sz;
	*size = sz;
	return true;
}

IOStatus S3FS::toStatus(const S3Result& r, const std::string& what) const {
	if (r.ok())
		return IOStatus::OK();
	if (r.http == 404)
		return IOStatus::NotFound(what);
	return IOStatus::IOError(what + " http " + std::to_string(r.http));
}

IOStatus S3FS::uploadLocal(const std::string& key, const std::string& local) {
	if (fencedFlag)
		return IOStatus::IOError("fenced: upload refused");
	std::string data = readLocalRange(local, 0, fs::file_size(local));
	if (getenv("S3_TRACE"))
		fprintf(stderr, "upload %s size=%zu singleMax=%zu partSize=%zu\n", key.c_str(), data.size(), kSinglePutMax, kPartSize);
	if (isCacheableKey(key) && data.size() <= kSinglePutMax) {
		// File numbers are never legitimately reused, so an SST is create-only: a second writer using the same number
		// gets a 412 instead of silently replacing a file the first writer's manifest may reference.
		S3Result r = s3->putIf(key, data.data(), data.size(), nullptr);
		if (r.ok()) {
			own(key, r.etag);
			return IOStatus::OK();
		}
		if (r.http == 412) {
			S3Result g = s3->getAll(key);
			if (g.ok() && g.body == data) {
				own(key, g.etag);
				return IOStatus::OK();
			}
			sstCollisions++;
			fencedFlag = true;
			return IOStatus::IOError("fenced: " + key + " already exists with different content");
		}
		return IOStatus::IOError("upload " + key + " http " + std::to_string(r.http));
	}
	bool ok = data.size() <= kSinglePutMax ? s3->put(key, data.data(), data.size()).ok()
	                                       : s3->multipartUpload(key, data.data(), data.size(), kPartSize);
	if (ok)
		own(key);
	return ok ? IOStatus::OK() : IOStatus::IOError("upload " + key);
}

// Creates the empty tombstone part at the manifest's current end. A 412 means a part (or an earlier tombstone) is already there:
// an empty one means it is already fenced; a real one means the writer appended first, so look again.
IOStatus S3FS::tombstoneManifestEnd(const std::string& mkey, uint64_t* endOffset) {
	for (int attempt = 0; attempt < 50; attempt++) {
		std::vector<ManifestPart> chain;
		if (!manifestChain(mkey, 0, &chain))
			return IOStatus::IOError("list manifest parts");
		uint64_t end = chain.empty() ? 0 : chain.back().end;
		std::string tk = partKey(mkey, end);
		S3Result t = s3->putIf(tk, "", 0, nullptr);
		if (t.ok()) {
			*endOffset = end;
			return IOStatus::OK();
		}
		if (t.http != 412)
			return IOStatus::IOError("tombstone http " + std::to_string(t.http));
		S3Result g = s3->getAll(tk);
		if (g.ok() && g.body.empty()) {
			*endOffset = end;
			return IOStatus::OK();
		}
	}
	return IOStatus::IOError("could not fence: writer keeps appending");
}

IOStatus S3FS::fenceCurrentManifest(const std::string& dbDir, uint64_t* endOffset) {
	std::string dbKey = keyOf(dbDir);
	S3Result cur = s3->getAll(dbKey + "/CURRENT");
	if (!cur.ok())
		return toStatus(cur, dbKey + "/CURRENT");
	std::string name = cur.body;
	while (!name.empty() && (name.back() == '\n' || name.back() == '\r'))
		name.pop_back();
	return tombstoneManifestEnd(dbKey + "/" + name, endOffset);
}

IOStatus S3FS::ensureLocal(const std::string& key) {
	std::string local = localOf(key);
	if (fs::exists(local))
		return IOStatus::OK();
	S3Result r = s3->getAll(key);
	if (!r.ok())
		return toStatus(r, key);
	fs::create_directories(fs::path(local).parent_path());
	std::string tmp = local + ".dl";
	{
		std::ofstream out(tmp, std::ios::binary);
		out.write(r.body.data(), r.body.size());
	}
	fs::rename(tmp, local);
	return IOStatus::OK();
}

void S3FS::dropCache() {
	fs::remove_all(cacheDir);
	fs::create_directories(cacheDir);
	chunks.clear();
	std::lock_guard<std::mutex> g(sizeMu);
	sizes.clear();
}

size_t S3FS::prefetchTails(const std::string& dirKey, size_t tailBytes, int threads) {
	std::vector<std::pair<std::string, uint64_t>> objs;
	if (!s3->list(dirKey + "/", &objs))
		return 0;
	std::vector<std::pair<std::string, uint64_t>> ssts;
	{
		std::lock_guard<std::mutex> g(sizeMu);
		for (auto& [k, sz] : objs)
			if (isCacheableKey(k)) {
				sizes[k] = sz;
				ssts.emplace_back(k, sz);
			}
	}
	std::atomic<size_t> next{ 0 };
	std::vector<std::thread> pool;
	for (int t = 0; t < threads; t++)
		pool.emplace_back([&] {
			std::string buf;
			for (size_t i; (i = next++) < ssts.size();) {
				auto& [key, size] = ssts[i];
				if (size == 0)
					continue;
				RangedFile rf(this, key, size);
				uint64_t off = size > tailBytes ? size - tailBytes : 0;
				buf.resize(size - off);
				Slice sl;
				rf.Read(off, size - off, IOOptions(), &sl, buf.data(), nullptr);
			}
		});
	for (auto& t : pool)
		t.join();
	return ssts.size();
}

uint64_t S3FS::prefetchAll(const std::string& dirKey, int threads) {
	std::vector<std::pair<std::string, uint64_t>> objs;
	if (!s3->list(dirKey + "/", &objs))
		return 0;
	std::vector<std::pair<std::string, uint64_t>> ssts;
	{
		std::lock_guard<std::mutex> g(sizeMu);
		for (auto& [k, sz] : objs)
			if (isCacheableKey(k)) {
				sizes[k] = sz;
				ssts.emplace_back(k, sz);
			}
	}
	std::atomic<size_t> next{ 0 };
	std::atomic<uint64_t> bytes{ 0 };
	std::vector<std::thread> pool;
	for (int t = 0; t < threads; t++)
		pool.emplace_back([&] {
			for (size_t i; (i = next++) < ssts.size();)
				if (ensureLocal(ssts[i].first).ok())
					bytes += ssts[i].second;
		});
	for (auto& t : pool)
		t.join();
	return bytes;
}

IOStatus S3FS::NewSequentialFile(const std::string& f, const FileOptions& o, std::unique_ptr<FSSequentialFile>* r,
                                 IODebugContext* d) {
	if (!isRemote(f))
		return target()->NewSequentialFile(f, o, r, d);
	std::string key = keyOf(f);
	if (isManifestKey(key)) {
		auto t = std::make_unique<ManifestTail>(this, key);
		if (!t->exists())
			return IOStatus::NotFound(key);
		*r = std::move(t);
		return IOStatus::OK();
	}
	if (isCacheableKey(key)) {
		IOStatus s = ensureLocal(key);
		return s.ok() ? target()->NewSequentialFile(localOf(key), o, r, d) : s;
	}
	S3Result g = s3->getAll(key);
	if (!g.ok())
		return toStatus(g, key);
	if (baseName(key) == "CURRENT" && takeoverMode) {
		fencedFlag = false;
		// Fence what CURRENT names, then confirm CURRENT did not move meanwhile; otherwise the old writer may have rolled to a
		// manifest we did not fence, and this open would recover from it while the writer keeps appending.
		for (int attempt = 0;; attempt++) {
			std::string name = g.body;
			while (!name.empty() && (name.back() == '\n' || name.back() == '\r'))
				name.pop_back();
			uint64_t end = 0;
			IOStatus ts = tombstoneManifestEnd(key.substr(0, key.size() - strlen("CURRENT")) + name, &end);
			if (!ts.ok())
				return ts;
			int64_t unused;
			S3Result h = s3->head(key, &unused);
			if (h.ok() && h.etag == g.etag)
				break;
			if (attempt >= 50)
				return IOStatus::IOError("CURRENT keeps moving");
			g = s3->getAll(key);
			if (!g.ok())
				return toStatus(g, key);
		}
	}
	if (baseName(key) == "CURRENT") {
		std::lock_guard<std::mutex> lk(etagMu);
		currentEtag[key] = g.etag;
	}
	r->reset(new BufferSeq(std::move(g.body)));
	return IOStatus::OK();
}

IOStatus S3FS::NewRandomAccessFile(const std::string& f, const FileOptions& o, std::unique_ptr<FSRandomAccessFile>* r,
                                   IODebugContext* d) {
	if (!isRemote(f))
		return target()->NewRandomAccessFile(f, o, r, d);
	std::string key = keyOf(f);
	if (!isCacheableKey(key)) {
		S3Result g = s3->getAll(key);
		if (!g.ok())
			return toStatus(g, key);
		r->reset(new BufferRA(std::move(g.body)));
		return IOStatus::OK();
	}
	if (fs::exists(localOf(key)))
		return target()->NewRandomAccessFile(localOf(key), o, r, d);
	if (mode == ReadMode::Ranged) {
		uint64_t size;
		if (!remoteSize(key, &size))
			return IOStatus::NotFound(key);
		auto rf = std::make_unique<RangedFile>(this, key, size);
		// Fetch the footer chunk now (RocksDB reads it first anyway): a file deleted since the HEAD becomes NotFound
		// here, where the caller treats it as absent, rather than an IOError from a later read.
		if (size > 0) {
			char b;
			Slice sl;
			IOStatus ps = rf->Read(size - 1, 1, IOOptions(), &sl, &b, nullptr);
			if (!ps.ok()) {
				if (ps.ToString().find("http 404") != std::string::npos) {
					std::lock_guard<std::mutex> g(sizeMu);
					sizes[key] = kMissing;
					return IOStatus::NotFound(key);
				}
				return ps;
			}
		}
		*r = std::move(rf);
		return IOStatus::OK();
	}
	IOStatus s = ensureLocal(key);
	return s.ok() ? target()->NewRandomAccessFile(localOf(key), o, r, d) : s;
}

IOStatus S3FS::NewWritableFile(const std::string& f, const FileOptions& o, std::unique_ptr<FSWritableFile>* r,
                               IODebugContext* d) {
	if (!isRemote(f))
		return target()->NewWritableFile(f, o, r, d);
	if (fencedFlag)
		return IOStatus::IOError("fenced: no new files");
	std::string key = keyOf(f), local = localOf(key);
	{
		std::lock_guard<std::mutex> g(sizeMu);
		sizes.erase(key);
	}
	fs::create_directories(fs::path(local).parent_path());
	std::unique_ptr<FSWritableFile> inner;
	IOStatus s = target()->NewWritableFile(local, o, &inner, d);
	if (!s.ok())
		return s;
	own(key);
	if (isManifestKey(key))
		r->reset(new ManifestFile(std::move(inner), this, key, local));
	else
		r->reset(new UploadingFile(std::move(inner), this, key, local));
	return IOStatus::OK();
}

IOStatus S3FS::NewDirectory(const std::string& n, const IOOptions& o, std::unique_ptr<FSDirectory>* r,
                            IODebugContext* d) {
	if (!isRemote(n))
		return target()->NewDirectory(n, o, r, d);
	r->reset(new NoopDirectory());
	return IOStatus::OK();
}

IOStatus S3FS::FileExists(const std::string& f, const IOOptions& o, IODebugContext* d) {
	if (!isRemote(f))
		return target()->FileExists(f, o, d);
	std::string key = keyOf(f);
	if (isManifestKey(key)) {
		std::vector<ManifestPart> chain;
		return manifestChain(key, 0, &chain) && !chain.empty() ? IOStatus::OK() : IOStatus::NotFound(key);
	}
	if (isCacheableKey(key) && fs::exists(localOf(key)))
		return IOStatus::OK();
	uint64_t size;
	return remoteSize(key, &size) ? IOStatus::OK() : IOStatus::NotFound(key);
}

IOStatus S3FS::GetChildren(const std::string& dir, const IOOptions& o, std::vector<std::string>* r, IODebugContext* d) {
	if (!isRemote(dir))
		return target()->GetChildren(dir, o, r, d);
	std::string prefix = keyOf(dir) + "/";
	std::vector<std::pair<std::string, uint64_t>> objs;
	std::vector<std::string> etags;
	int64_t listStart = nowNs();
	if (!s3->list(prefix, &objs, &etags))
		return IOStatus::IOError("list " + prefix);
	{
		std::lock_guard<std::mutex> g(listAtMu);
		listedAt[prefix] = listStart;
	}
	std::set<std::string> names;
	{
		std::lock_guard<std::mutex> g(sizeMu);
		for (auto& [k, sz] : objs)
			if (isCacheableKey(k))
				sizes[k] = sz;
	}
	for (auto& [k, sz] : objs) {
		std::string rel = k.substr(prefix.size());
		size_t pp = rel.find(".parts/");
		if (rel.find('/') == std::string::npos)
			names.insert(rel);
		else if (pp != std::string::npos && rel.find('/') == pp + 6)
			names.insert(rel.substr(0, pp));
	}
	r->assign(names.begin(), names.end());
	{
		std::lock_guard<std::mutex> g(ownMu);
		if (!firstListingDone) {
			firstListingDone = true;
			for (size_t i = 0; i < objs.size(); i++) {
				const std::string& k = objs[i].first;
				if (k.find(".parts/", prefix.size()) == std::string::npos && k.find('/', prefix.size()) == std::string::npos)
					owned[k] = etags[i];
			}
			for (auto& n : names) // manifest part directories: ownership is per logical manifest name
				if (!owned.count(keyOf(dir) + "/" + n))
					owned[keyOf(dir) + "/" + n] = "";
		}
	}
	return IOStatus::OK();
}

IOStatus S3FS::DeleteFile(const std::string& f, const IOOptions& o, IODebugContext* d) {
	if (!isRemote(f))
		return target()->DeleteFile(f, o, d);
	std::string key = keyOf(f);
	if (fencedFlag) {
		fencedBlocked++;
		return IOStatus::OK(); // a fenced writer leaves S3 alone; the new owner cleans up
	}
	std::string ownedEtag;
	if (ownershipFencing && !owns(key, &ownedEtag)) {
		blockedDeletes++;
		return IOStatus::OK(); // pretend success; the object belongs to another writer
	}
	logDelete(key);
	fs::remove(localOf(key));
	if (isManifestKey(key)) {
		std::vector<std::pair<std::string, uint64_t>> objs;
		if (!s3->list(key + ".parts/", &objs))
			return IOStatus::IOError("list " + key);
		for (auto& [k, sz] : objs)
			if (sz > 0) // an empty part is a fence tombstone and must outlive the manifest
				s3->del(k);
		return IOStatus::OK();
	}
	uint64_t grace = deleteGraceMs.load();
	if (grace > 0 && isCacheableKey(key)) {
		uint64_t sz = 0;
		remoteSize(key, &sz);
		std::lock_guard<std::mutex> g(pendMu);
		pending.push_back({ key, ownedEtag, nowNs() + int64_t(grace) * 1000000, sz });
		pendingBytes += sz;
		peakPendingObjs = std::max<uint64_t>(peakPendingObjs, pending.size());
		peakPendingBytes = std::max<uint64_t>(peakPendingBytes, pendingBytes);
		return IOStatus::OK();
	}
	{
		std::lock_guard<std::mutex> g(sizeMu);
		sizes.erase(key);
	}
	// Conditional on the ETag recorded at creation: if another writer has since replaced the object under this key, leave it.
	S3Result r = s3->del(key, ownedEtag.empty() ? nullptr : &ownedEtag);
	if (r.http == 412) {
		conditionalDeleteMismatches++;
		return IOStatus::OK();
	}
	return r.ok() || r.http == 404 ? IOStatus::OK() : toStatus(r, key);
}

IOStatus S3FS::CreateDir(const std::string& n, const IOOptions& o, IODebugContext* d) {
	return isRemote(n) ? IOStatus::OK() : target()->CreateDir(n, o, d);
}

IOStatus S3FS::CreateDirIfMissing(const std::string& n, const IOOptions& o, IODebugContext* d) {
	return isRemote(n) ? IOStatus::OK() : target()->CreateDirIfMissing(n, o, d);
}

IOStatus S3FS::DeleteDir(const std::string& n, const IOOptions& o, IODebugContext* d) {
	return isRemote(n) ? IOStatus::OK() : target()->DeleteDir(n, o, d);
}

IOStatus S3FS::GetFileSize(const std::string& f, const IOOptions& o, uint64_t* size, IODebugContext* d) {
	if (!isRemote(f))
		return target()->GetFileSize(f, o, size, d);
	std::string key = keyOf(f);
	if (isManifestKey(key)) {
		std::vector<ManifestPart> chain;
		if (!manifestChain(key, 0, &chain) || chain.empty())
			return IOStatus::NotFound(key);
		*size = chain.back().end;
		return IOStatus::OK();
	}
	if (isCacheableKey(key) && fs::exists(localOf(key))) {
		*size = fs::file_size(localOf(key));
		return IOStatus::OK();
	}
	return remoteSize(key, size) ? IOStatus::OK() : IOStatus::NotFound(key);
}

IOStatus S3FS::RenameFile(const std::string& s, const std::string& t, const IOOptions& o, IODebugContext* d) {
	if (!isRemote(s) || !isRemote(t))
		return target()->RenameFile(s, t, o, d);
	if (fencedFlag)
		return IOStatus::IOError("fenced: no CURRENT swap");
	std::string sk = keyOf(s), tk = keyOf(t);
	std::string data;
	if (fs::exists(localOf(sk))) {
		data = readLocalRange(localOf(sk), 0, fs::file_size(localOf(sk)));
	} else {
		S3Result g = s3->getAll(sk);
		if (!g.ok())
			return toStatus(g, sk);
		data = std::move(g.body);
	}
	own(tk);
	S3Result p;
	if (baseName(tk) == "CURRENT") {
		// Creating/replacing CURRENT is the commit point of a manifest switch: only the writer that last saw the
		// current value may do it, so a fenced writer cannot move readers onto its own manifest.
		std::string seen;
		bool have = false;
		{
			std::lock_guard<std::mutex> lk(etagMu);
			auto it = currentEtag.find(tk);
			if (it != currentEtag.end()) {
				seen = it->second;
				have = true;
			}
		}
		p = s3->putIf(tk, data.data(), data.size(), have ? &seen : nullptr);
		if (p.http == 412 && p.retried) {
			// An earlier attempt may have succeeded and made our ETag stale; if CURRENT already holds exactly our bytes, it did.
			S3Result g = s3->getAll(tk);
			if (g.ok() && g.body == data) {
				p = g;
				p.http = 200;
			}
		}
		if (p.http == 412 || (have && p.http == 404)) {
			fencedCurrent++;
			fencedFlag = true;
			return IOStatus::IOError("fenced: CURRENT changed since it was read");
		}
		if (p.ok()) {
			std::lock_guard<std::mutex> lk(etagMu);
			currentEtag[tk] = p.etag;
		}
	} else {
		p = s3->put(tk, data.data(), data.size());
	}
	if (!p.ok())
		return toStatus(p, tk);
	s3->del(sk);
	fs::remove(localOf(sk));
	return IOStatus::OK();
}

IOStatus S3FS::LockFile(const std::string& f, const IOOptions& o, FileLock** l, IODebugContext* d) {
	if (!isRemote(f))
		return target()->LockFile(f, o, l, d);
	*l = new NoopLock();
	return IOStatus::OK();
}

IOStatus S3FS::UnlockFile(FileLock* l, const IOOptions& o, IODebugContext* d) {
	if (dynamic_cast<NoopLock*>(l) == nullptr)
		return target()->UnlockFile(l, o, d);
	delete l;
	return IOStatus::OK();
}

IOStatus S3FS::IsDirectory(const std::string& p, const IOOptions& o, bool* isDir, IODebugContext* d) {
	if (!isRemote(p))
		return target()->IsDirectory(p, o, isDir, d);
	std::vector<std::string> kids;
	IOStatus s = GetChildren(p, o, &kids, d);
	*isDir = s.ok() && !kids.empty();
	return s;
}
#endif // WITH_ROCKSDB

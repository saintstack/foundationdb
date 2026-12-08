// rocksdb::FileSystem whose files live in S3, with a local directory as write-through / read cache.
// Paths under kMount are remote (key = path minus mount); everything else goes to the local FS.
//
// Object layout under the DB prefix:
//   NNNNNN.sst        immutable, uploaded once on Sync/Close
//   MANIFEST-N        stored as "MANIFEST-N.parts/<start>-<end>" objects (byte ranges of the logical file); each
//                     Sync uploads only the new bytes, and every few syncs the writer merges parts into [0,end)
//   everything else   (CURRENT, OPTIONS, IDENTITY...) a plain object, never cached locally because it is mutable
#pragma once

#include <atomic>
#include <condition_variable>
#include <deque>
#include <list>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>

#include "rocksdb/file_system.h"
#include "s3client.h"

enum class ReadMode {
	WholeFile, // first open of an SST downloads it into the cache dir; reads are local
	Ranged, // SST reads are ranged GETs of aligned chunks held in a bounded in-memory LRU
};

class ChunkCache {
public:
	explicit ChunkCache(size_t capBytes) : cap(capBytes) {}
	std::shared_ptr<const std::string> get(const std::string& k);
	void put(const std::string& k, std::shared_ptr<const std::string> v);
	void clear();
	std::atomic<uint64_t> hits{ 0 }, misses{ 0 };

private:
	using Entry = std::pair<std::string, std::shared_ptr<const std::string>>;
	std::mutex m;
	std::list<Entry> lru;
	std::unordered_map<std::string, std::list<Entry>::iterator> idx;
	size_t cap, used = 0;
};

struct ManifestPart {
	uint64_t start, end;
	std::string key;
};

class S3FS : public rocksdb::FileSystemWrapper {
public:
	static constexpr const char* kMount = "/s3mnt/";

	S3FS(std::shared_ptr<S3Client> s3, std::string cacheDir, ReadMode mode, size_t chunkBytes = 256 << 10,
	     size_t chunkCacheBytes = 64 << 20, size_t manifestMergeEvery = 32);

	~S3FS() override;
	const char* Name() const override { return "S3FS"; }

	rocksdb::IOStatus NewSequentialFile(const std::string& f,
	                                    const rocksdb::FileOptions& o,
	                                    std::unique_ptr<rocksdb::FSSequentialFile>* r,
	                                    rocksdb::IODebugContext* d) override;
	rocksdb::IOStatus NewRandomAccessFile(const std::string& f,
	                                      const rocksdb::FileOptions& o,
	                                      std::unique_ptr<rocksdb::FSRandomAccessFile>* r,
	                                      rocksdb::IODebugContext* d) override;
	rocksdb::IOStatus NewWritableFile(const std::string& f,
	                                  const rocksdb::FileOptions& o,
	                                  std::unique_ptr<rocksdb::FSWritableFile>* r,
	                                  rocksdb::IODebugContext* d) override;
	rocksdb::IOStatus NewDirectory(const std::string& n,
	                               const rocksdb::IOOptions& o,
	                               std::unique_ptr<rocksdb::FSDirectory>* r,
	                               rocksdb::IODebugContext* d) override;
	rocksdb::IOStatus FileExists(const std::string& f, const rocksdb::IOOptions& o, rocksdb::IODebugContext* d) override;
	rocksdb::IOStatus GetChildren(const std::string& dir,
	                              const rocksdb::IOOptions& o,
	                              std::vector<std::string>* r,
	                              rocksdb::IODebugContext* d) override;
	rocksdb::IOStatus DeleteFile(const std::string& f, const rocksdb::IOOptions& o, rocksdb::IODebugContext* d) override;
	rocksdb::IOStatus CreateDir(const std::string& n, const rocksdb::IOOptions& o, rocksdb::IODebugContext* d) override;
	rocksdb::IOStatus CreateDirIfMissing(const std::string& n,
	                                     const rocksdb::IOOptions& o,
	                                     rocksdb::IODebugContext* d) override;
	rocksdb::IOStatus DeleteDir(const std::string& n, const rocksdb::IOOptions& o, rocksdb::IODebugContext* d) override;
	rocksdb::IOStatus GetFileSize(const std::string& f,
	                              const rocksdb::IOOptions& o,
	                              uint64_t* size,
	                              rocksdb::IODebugContext* d) override;
	rocksdb::IOStatus RenameFile(const std::string& s,
	                             const std::string& t,
	                             const rocksdb::IOOptions& o,
	                             rocksdb::IODebugContext* d) override;
	rocksdb::IOStatus LockFile(const std::string& f,
	                           const rocksdb::IOOptions& o,
	                           rocksdb::FileLock** l,
	                           rocksdb::IODebugContext* d) override;
	rocksdb::IOStatus UnlockFile(rocksdb::FileLock* l, const rocksdb::IOOptions& o, rocksdb::IODebugContext* d) override;
	rocksdb::IOStatus IsDirectory(const std::string& p,
	                              const rocksdb::IOOptions& o,
	                              bool* isDir,
	                              rocksdb::IODebugContext* d) override;

	// Empties the local cache dir, the chunk cache and the size cache, as on a fresh host.
	void dropCache();

	// Fetch the last `tailBytes` of every SST under dirKey into the chunk cache using `threads` concurrent requests (what RocksDB reads
	// first when it opens a table: footer, index and filter). Returns the number of files.
	size_t prefetchTails(const std::string& dirKey, size_t tailBytes, int threads);
	// Download every SST/blob under dirKey into the local cache dir with `threads` concurrent GETs. Returns bytes downloaded.
	uint64_t prefetchAll(const std::string& dirKey, int threads);
	rocksdb::IOStatus uploadLocal(const std::string& key, const std::string& localPath);

	// While set, reading CURRENT (what DB::Open does) first fences the manifest it names and only returns once a re-read shows
	// CURRENT unchanged, so the manifest the open recovers from is the one that was fenced. Set by the new writer around its open.
	std::atomic<bool> takeoverMode{ false };

	// Takeover step 1 (standalone form; takeoverMode is the race-free one): stop whichever writer owns the manifest CURRENT names from appending to it, by creating an empty part at
	// the manifest's current end (parts are create-only, so the old writer's next append gets a 412). Retries while the old
	// writer wins a race to append. Returns the manifest end offset the new writer will recover from. NotFound = no DB yet.
	rocksdb::IOStatus fenceCurrentManifest(const std::string& dbDir, uint64_t* endOffset);

	// Contiguous chain of manifest parts covering [from, end); each element may start before `from` if it is a merge.
	bool manifestChain(const std::string& key, uint64_t from, std::vector<ManifestPart>* chain);
	static std::string partKey(const std::string& key, uint64_t start);
	static std::string mergedKey(const std::string& key, uint64_t end);

	std::shared_ptr<S3Client> s3;
	// Cap on the sequential readahead added to ranged GETs (S3_READAHEAD_MB, default 16; 0 disables).
	std::atomic<size_t> readaheadMax{ 16ULL << 20 };
	ChunkCache chunks;
	size_t chunkBytes;
	size_t mergeEvery;
	// SST/blob deletes are queued and executed this long after RocksDB asks, so followers lagging behind the writer's
	// version can still read files it has already compacted away. 0 = delete immediately.
	std::atomic<uint64_t> deleteGraceMs{ 0 };
	std::atomic<uint64_t> peakPendingObjs{ 0 }, peakPendingBytes{ 0 };
	size_t pendingNow();
	std::atomic<uint64_t> missingObjectReads{ 0 };
	// Every key this FS asked S3 to delete (or queued for deletion), in order.
	std::vector<std::string> deletedKeys();
	std::atomic<uint64_t> fencedAppends{ 0 }, fencedCurrent{ 0 }, sstCollisions{ 0 }, blockedDeletes{ 0 }, conditionalDeleteMismatches{ 0 };
	std::atomic<bool> ownershipFencing{ true };
	// Once this writer learns it has been fenced (a manifest append, a CURRENT swap or an SST create lost to another writer) it must stop
	// changing S3 at all: no new manifest, no CURRENT swap, no uploads, no deletes. Without this a fenced writer's recovery path (RocksDB
	// starts a fresh manifest after a failed write) can move CURRENT to its own manifest and delete the old manifest's parts while the new
	// owner is still replaying them. A takeover attempt clears the flag because it deliberately acquires ownership.
	std::atomic<bool> fencedFlag{ false };
	std::atomic<uint64_t> fencedBlocked{ 0 }; // ranged reads that hit a deleted object

	bool remoteSize(const std::string& key, uint64_t* size);

	// HEAD avoidance. A key missing from a listing taken AFTER the last manifest read is genuinely absent: an object is uploaded before
	// the manifest edit that names it, and S3 listings are strongly consistent. So after one fresh LIST a replay of N dead files costs
	// no HEADs. Off switch for A/B measurement.
	std::atomic<bool> listingNegatives{ true };
	std::atomic<uint64_t> headsAvoided{ 0 }, listRefreshes{ 0 }, headsIssued{ 0 };
	void noteManifestRead();

private:
	bool isRemote(const std::string& p) const { return p.rfind(kMount, 0) == 0; }
	std::string keyOf(const std::string& p) const;
	std::string localOf(const std::string& key) const { return cacheDir + "/" + key; }
	rocksdb::IOStatus ensureLocal(const std::string& key);
	rocksdb::IOStatus tombstoneManifestEnd(const std::string& manifestKey, uint64_t* endOffset);
	rocksdb::IOStatus toStatus(const S3Result& r, const std::string& what) const;

	void reapLoop();
	struct Pending {
		std::string key;
		std::string etag;
		int64_t dueNs;
		uint64_t size;
	};
	std::mutex pendMu;
	std::deque<Pending> pending;
	uint64_t pendingBytes = 0;
	std::atomic<bool> stopReaper{ false };
	std::thread reaper;

	std::string cacheDir;
	ReadMode mode;
	static constexpr uint64_t kMissing = ~0ULL;
	// Delete fencing: this FS may delete only keys it created or saw in the directory's first listing (what the opening
	// writer inherits). Anything that appears later belongs to another writer, e.g. a new owner after a takeover, and a fenced
	// writer's cleanup of "unreferenced" files must not touch it.
	std::mutex ownMu;
	std::unordered_map<std::string, std::string> owned; // key -> ETag recorded when created/inherited ("" = unknown)
	bool firstListingDone = false;
	void own(const std::string& key, const std::string& etag = "");
	bool owns(const std::string& key, std::string* etag);
	std::atomic<int64_t> lastManifestReadNs{ 0 };
	std::mutex listAtMu;
	std::unordered_map<std::string, int64_t> listedAt; // directory key prefix -> time its listing was started
	bool listingAuthoritative(const std::string& dirPrefix);
	void refreshListing(const std::string& dirPrefix);
	std::mutex delLogMu;
	std::vector<std::string> delLog;
	void logDelete(const std::string& key);
	std::mutex etagMu;
	std::unordered_map<std::string, std::string> currentEtag; // CURRENT key -> ETag this process last read or wrote
	std::mutex sizeMu;
	std::unordered_map<std::string, uint64_t> sizes;
};

bool isManifestKey(const std::string& key);
bool isCacheableKey(const std::string& key);

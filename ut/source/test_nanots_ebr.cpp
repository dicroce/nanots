
#include "test_nanots_ebr.h"
#include "nanots.h"

#include <algorithm>
#include <atomic>
#include <functional>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <thread>
#include <vector>

REGISTER_TEST_FIXTURE(test_nanots_ebr);

namespace {

constexpr const char* EBR_FILE = "nanots_test_ebr.nts";
constexpr uint32_t    EBR_BLOCK_SIZE = 65536;   // 64 KB
constexpr uint32_t    EBR_N_BLOCKS   = 8;

int64_t _now_us_test() {
  using namespace std::chrono;
  return duration_cast<microseconds>(
             steady_clock::now().time_since_epoch())
      .count();
}

void _whack_ebr_files() {
  for (const char* suffix : {".nts", ".db", ".db-shm", ".db-wal"}) {
    std::string p = std::string("nanots_test_ebr") + suffix;
    if (rtf_file_exists(p)) rtf_remove_file(p);
  }
}

// Build a payload where every 8-byte word equals the timestamp. A reader can
// verify data integrity by checking that all words in the payload match the
// frame's reported timestamp; a corrupted/torn read would produce mismatches.
void _fill_payload_with_ts(std::vector<uint8_t>& buf, int64_t ts) {
  size_t n = buf.size() / sizeof(int64_t);
  auto* p = reinterpret_cast<int64_t*>(buf.data());
  for (size_t i = 0; i < n; ++i) p[i] = ts;
  // Tail bytes (if not aligned) are left at whatever they were.
}

bool _verify_payload_matches_ts(const uint8_t* data, size_t size, int64_t ts) {
  size_t n = size / sizeof(int64_t);
  auto* p = reinterpret_cast<const int64_t*>(data);
  for (size_t i = 0; i < n; ++i) {
    if (p[i] != ts) return false;
  }
  return true;
}

}  // namespace

void test_nanots_ebr::setup() {
  _whack_ebr_files();
  nanots_writer::allocate(EBR_FILE, EBR_BLOCK_SIZE, EBR_N_BLOCKS);
}

void test_nanots_ebr::teardown() {
  _whack_ebr_files();
}

// ---------------------------------------------------------------------------
// Test: auto_reclaim works the same as before when no readers are active.
// ---------------------------------------------------------------------------
void test_nanots_ebr::test_basic_auto_reclaim_no_readers() {
  // Smaller frame size so we get a few frames per block; with 8 blocks of
  // 64 KB each, we want to fill+reclaim several times.
  constexpr size_t FRAME_SIZE = 4096;
  constexpr int    N_FRAMES   = 2000;   // ~16× the block pool

  std::vector<uint8_t> payload(FRAME_SIZE, 0xAB);

  nanots_writer writer(EBR_FILE, /*auto_reclaim=*/true);
  auto wctx = writer.create_write_context("stream_a", "meta");

  for (int i = 0; i < N_FRAMES; ++i) {
    int64_t ts = 1000 + i * 100;
    _fill_payload_with_ts(payload, ts);
    RTF_ASSERT_NO_THROW(
        writer.write(wctx, payload.data(), payload.size(), 0, ts));
  }
  // If we got here, auto_reclaim worked. With no readers, every retire
  // should clear limbo immediately and migrate to ready.
}

// ---------------------------------------------------------------------------
// Test: an active iterator pins reclaim; destroying it allows reclaim.
// ---------------------------------------------------------------------------
//
// Directly probes the registry: after an iterator does an op, can_recycle()
// for retire epochs >= that op's epoch should return false. After the
// iterator is destroyed (slot goes INACTIVE), can_recycle should return true.
//
void test_nanots_ebr::test_reader_pins_then_releases() {
  // Write a few frames so the iterator has something to point at.
  {
    nanots_writer writer(EBR_FILE, /*auto_reclaim=*/false);
    auto wctx = writer.create_write_context("stream_a", "meta");
    std::vector<uint8_t> payload(256, 0xCD);
    for (int i = 0; i < 32; ++i) {
      int64_t ts = 1000 + i * 100;
      _fill_payload_with_ts(payload, ts);
      writer.write(wctx, payload.data(), payload.size(), 0, ts);
    }
  }

  auto registry = nanots_epoch_registry::get_or_create(EBR_FILE);
  uint64_t epoch_before_iter = registry->global_epoch_load();

  {
    nanots_iterator iter(EBR_FILE, "stream_a");
    RTF_ASSERT(iter.valid());

    // The iterator's op_begin during construction published the current
    // global_epoch. Any future retire bumps the global_epoch, so a retire
    // happening now would be at a strictly later epoch than what the
    // iterator's slot holds — and can_recycle should return false.
    uint64_t simulated_retire_epoch = registry->global_epoch_bump();
    RTF_ASSERT(simulated_retire_epoch >= epoch_before_iter);

    bool can = registry->can_recycle(simulated_retire_epoch, _now_us_test());
    RTF_ASSERT(can == false);  // iterator's slot pins this retire
  }

  // Iterator destroyed → slot INACTIVE. Same retire epoch should now be
  // reclaimable.
  uint64_t retire_epoch = registry->global_epoch_load() - 1;
  RTF_ASSERT(registry->can_recycle(retire_epoch, _now_us_test()) == true);
}

// ---------------------------------------------------------------------------
// Test: an INACTIVE slot does not pin reclaim.
// ---------------------------------------------------------------------------
//
// Ensures that slots which have never been populated, or which were released,
// don't accidentally block reclaim. Specifically this guards against the slot
// pool growing without an iterator (which would default-construct slots with
// epoch=INACTIVE and never block).
//
void test_nanots_ebr::test_inactive_slot_does_not_pin() {
  auto registry = nanots_epoch_registry::get_or_create(EBR_FILE);

  // With no iterators alive, any retire should be reclaimable immediately.
  uint64_t e = registry->global_epoch_bump();
  RTF_ASSERT(registry->can_recycle(e, _now_us_test()) == true);

  // Even with many bumps, still reclaimable.
  for (int i = 0; i < 100; ++i) e = registry->global_epoch_bump();
  RTF_ASSERT(registry->can_recycle(e, _now_us_test()) == true);
}

// ---------------------------------------------------------------------------
// Test: an idle iterator remains pinned until it is destroyed.
// ---------------------------------------------------------------------------
//
// Frame::data points directly into the mapped block and remains valid between
// iterator operations. Time passing therefore cannot safely make the slot
// reclaimable; only releasing the iterator can do that.
//
void test_nanots_ebr::test_stale_heartbeat_still_pins() {
  // Write a few frames so the iterator can find something.
  {
    nanots_writer writer(EBR_FILE, false);
    auto wctx = writer.create_write_context("stream_a", "meta");
    std::vector<uint8_t> payload(256, 0xEF);
    for (int i = 0; i < 8; ++i) {
      writer.write(wctx, payload.data(), payload.size(), 0, 1000 + i * 100);
    }
  }

  auto registry = nanots_epoch_registry::get_or_create(EBR_FILE);

  nanots_iterator iter(EBR_FILE, "stream_a");
  RTF_ASSERT(iter.valid());

  uint64_t retire_epoch = registry->global_epoch_bump();

  // Sanity: live iterator pins this retire.
  RTF_ASSERT(registry->can_recycle(retire_epoch, _now_us_test()) == false);

  // Simulate more than 60 seconds without an iterator operation.
  // The iterator still owns its slot and may still expose mapped frame data.
  registry->slot(0).heartbeat_us.store(0, std::memory_order_relaxed);

  RTF_ASSERT(registry->can_recycle(retire_epoch, _now_us_test()) == false);
}

// ---------------------------------------------------------------------------
// Test: equivalent path spellings share one in-process EBR registry.
// ---------------------------------------------------------------------------
//
// A writer opened with an absolute path and an iterator opened with a relative
// path still access the same physical file, so they must see the same reader
// slots. Otherwise reclamation through one spelling can overwrite memory held
// by a reader opened through the other.
//
void test_nanots_ebr::test_equivalent_paths_share_registry() {
  auto relative = nanots_epoch_registry::get_or_create(EBR_FILE);
  auto absolute = nanots_epoch_registry::get_or_create(
      std::filesystem::absolute(EBR_FILE).string());

  RTF_ASSERT(relative.get() == absolute.get());
}

// ---------------------------------------------------------------------------
// Test: each iterator op advances the slot's published epoch.
// ---------------------------------------------------------------------------
//
// This is what allows the writer to make reclaim progress when a long-lived
// iterator continues to do operations: between ops, the writer's retires
// might be stuck, but as the iterator calls another op, the slot advances
// to the current global epoch, freeing up older retires.
//
void test_nanots_ebr::test_iterator_op_advances_epoch() {
  {
    nanots_writer writer(EBR_FILE, false);
    auto wctx = writer.create_write_context("stream_a", "meta");
    std::vector<uint8_t> payload(256, 0x11);
    for (int i = 0; i < 8; ++i) {
      writer.write(wctx, payload.data(), payload.size(), 0, 1000 + i * 100);
    }
  }

  auto registry = nanots_epoch_registry::get_or_create(EBR_FILE);
  nanots_iterator iter(EBR_FILE, "stream_a");

  uint64_t e_after_ctor = registry->slot(0).epoch.load(std::memory_order_acquire);

  // Bump the global epoch.
  for (int i = 0; i < 5; ++i) registry->global_epoch_bump();

  uint64_t e_after_bumps = registry->global_epoch_load();
  RTF_ASSERT(e_after_bumps > e_after_ctor);

  // Iterator's slot is still at e_after_ctor (hasn't done an op).
  RTF_ASSERT_EQUAL(registry->slot(0).epoch.load(std::memory_order_acquire),
                   e_after_ctor);

  // Do an iterator op — should advance the slot.
  iter.reset();

  uint64_t e_after_op = registry->slot(0).epoch.load(std::memory_order_acquire);
  RTF_ASSERT(e_after_op >= e_after_bumps);
}

// How many frames a stress test needs written and read to have tested anything.
static constexpr uint64_t STRESS_MIN_FRAMES = 100;

// Lets a stress test's threads run for at least min_run, and then until both
// have made progress: how much gets done in a fixed time depends on the machine
// and its load. Gives up after a minute, for the caller's assertions to report.
static void _run_stress(std::chrono::seconds min_run,
                        const std::atomic<uint64_t>& frames_written,
                        const std::atomic<uint64_t>& frames_read) {
  const auto start = std::chrono::steady_clock::now();
  std::this_thread::sleep_for(min_run);
  while ((frames_written.load() <= STRESS_MIN_FRAMES ||
          frames_read.load() <= STRESS_MIN_FRAMES) &&
         std::chrono::steady_clock::now() - start < std::chrono::seconds(60))
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
}

// ---------------------------------------------------------------------------
// Stress test: concurrent writer + readers with auto_reclaim.
// ---------------------------------------------------------------------------
//
// Payload integrity check: every frame's payload is the frame's timestamp
// repeated. Any torn read (writer overwriting bytes the reader is observing)
// would produce a payload that doesn't match the timestamp. If EBR is broken
// or absent, this should detect the corruption.
//
void test_nanots_ebr::test_stress_concurrent_writer_readers() {
  constexpr size_t FRAME_SIZE   = 1024;
  constexpr int    N_READERS    = 4;
  constexpr int    RUN_SECONDS  = 2;   // keep total test time bounded

  std::atomic<bool>     stop{false};
  std::atomic<uint64_t> frames_written{0};
  std::atomic<uint64_t> frames_read{0};
  std::atomic<uint64_t> integrity_failures{0};
  std::atomic<int64_t>  max_written_ts{0};

  // Producer thread.
  std::thread writer_thread([&]() {
    nanots_writer writer(EBR_FILE, /*auto_reclaim=*/true);
    auto wctx = writer.create_write_context("stream_a", "stress");
    std::vector<uint8_t> payload(FRAME_SIZE, 0);

    int64_t ts = 1000;
    while (!stop.load(std::memory_order_relaxed)) {
      _fill_payload_with_ts(payload, ts);
      try {
        writer.write(wctx, payload.data(), payload.size(), 0, ts);
        frames_written.fetch_add(1, std::memory_order_relaxed);
        max_written_ts.store(ts, std::memory_order_relaxed);
        ts += 100;
      } catch (const nanots_exception&) {
        // Limbo cap might fire under extreme reader pressure; tolerate it.
        std::this_thread::yield();
      }
    }
  });

  // Consumer threads. Each runs nanots_reader::read() over the latest
  // committed timestamp range. Verifies every frame's payload matches its ts.
  std::vector<std::thread> reader_threads;
  reader_threads.reserve(N_READERS);
  for (int r = 0; r < N_READERS; ++r) {
    reader_threads.emplace_back([&, r]() {
      nanots_reader reader(EBR_FILE);
      while (!stop.load(std::memory_order_relaxed)) {
        int64_t hi = max_written_ts.load(std::memory_order_relaxed);
        if (hi < 1000) {
          std::this_thread::yield();
          continue;
        }
        int64_t lo = hi > 100000 ? hi - 100000 : 1000;
        try {
          reader.read("stream_a", lo, NANOTS_SEC_KEY_UNSET, hi, INT64_MAX,
              [&](const uint8_t* data, size_t size, uint32_t /*flags*/,
                  int64_t ts, int64_t /*sec_key*/,
                  int64_t /*block_seq*/,
                  const std::string& /*meta*/) {
                if (!_verify_payload_matches_ts(data, size, ts)) {
                  integrity_failures.fetch_add(1, std::memory_order_relaxed);
                }
                frames_read.fetch_add(1, std::memory_order_relaxed);
              });
        } catch (const nanots_exception&) {
          // Stream might be empty or the requested range may have been
          // recycled out from under us — tolerate.
        }
        (void)r;
      }
    });
  }

  _run_stress(std::chrono::seconds(RUN_SECONDS), frames_written, frames_read);
  stop.store(true, std::memory_order_relaxed);

  writer_thread.join();
  for (auto& t : reader_threads) t.join();

  // Must have made meaningful progress, or the integrity assertion below, the
  // real one, would hold for want of anything to check.
  RTF_ASSERT(frames_written.load() > STRESS_MIN_FRAMES);
  RTF_ASSERT(frames_read.load() > STRESS_MIN_FRAMES);

  // Load-bearing assertion: every frame's payload-vs-timestamp invariant
  // held across every observed read. If EBR were broken (writer overwriting
  // bytes a reader was dereferencing), this would be non-zero.
  RTF_ASSERT_EQUAL(integrity_failures.load(), 0u);
}

// ---------------------------------------------------------------------------
// Stress test: concurrent writer + iterators with auto_reclaim.
// ---------------------------------------------------------------------------
//
// The same payload-vs-timestamp check as above, through nanots_iterator: each
// reader finds a frame near the start of the newest window and walks forward
// to the end of it, forward and then back. The iterator looks a block up in
// the catalog and only then pins it, so the writer can recycle a block it has
// just looked up unless the pin is checked afterwards.
//
void test_nanots_ebr::test_stress_concurrent_writer_iterators() {
  constexpr size_t FRAME_SIZE   = 1024;
  constexpr int    N_READERS    = 4;
  constexpr int    RUN_SECONDS  = 2;

  std::atomic<bool>     stop{false};
  std::atomic<uint64_t> frames_written{0};
  std::atomic<uint64_t> frames_read{0};
  std::atomic<uint64_t> integrity_failures{0};
  std::atomic<int64_t>  max_written_ts{0};

  std::thread writer_thread([&]() {
    nanots_writer writer(EBR_FILE, /*auto_reclaim=*/true);
    auto wctx = writer.create_write_context("stream_a", "stress");
    std::vector<uint8_t> payload(FRAME_SIZE, 0);

    int64_t ts = 1000;
    while (!stop.load(std::memory_order_relaxed)) {
      _fill_payload_with_ts(payload, ts);
      try {
        writer.write(wctx, payload.data(), payload.size(), 0, ts);
        frames_written.fetch_add(1, std::memory_order_relaxed);
        max_written_ts.store(ts, std::memory_order_relaxed);
        ts += 100;
      } catch (const nanots_exception&) {
        std::this_thread::yield();
      }
    }
  });

  std::vector<std::thread> reader_threads;
  reader_threads.reserve(N_READERS);
  for (int r = 0; r < N_READERS; ++r) {
    reader_threads.emplace_back([&]() {
      while (!stop.load(std::memory_order_relaxed)) {
        int64_t hi = max_written_ts.load(std::memory_order_relaxed);
        if (hi < 1000) {
          std::this_thread::yield();
          continue;
        }
        int64_t lo = hi > 100000 ? hi - 100000 : 1000;
        try {
          nanots_iterator iter(EBR_FILE, "stream_a");
          if (!iter.find(lo, NANOTS_SEC_KEY_UNSET)) continue;
          int64_t last_ts = lo;
          int steps = 0;
          // Forward over the window...
          while (iter.valid() && iter->timestamp <= hi && steps < 5000 &&
                 !stop.load(std::memory_order_relaxed)) {
            if (!_verify_payload_matches_ts(iter->data, iter->size,
                                            iter->timestamp))
              integrity_failures.fetch_add(1, std::memory_order_relaxed);
            frames_read.fetch_add(1, std::memory_order_relaxed);
            last_ts = iter->timestamp;
            ++iter;
            ++steps;
          }
          // ...and back again, which moves into earlier blocks.
          (void)last_ts;
          int back = 0;
          if (iter.valid() || iter.seek_end()) {
            while (iter.valid() && back < 2000 &&
                   !stop.load(std::memory_order_relaxed)) {
              if (!_verify_payload_matches_ts(iter->data, iter->size,
                                              iter->timestamp))
                integrity_failures.fetch_add(1, std::memory_order_relaxed);
              frames_read.fetch_add(1, std::memory_order_relaxed);
              --iter;
              ++back;
            }
          }
        } catch (const nanots_exception&) {
          // Empty stream or a range recycled under us — tolerate.
        }
      }
    });
  }

  _run_stress(std::chrono::seconds(RUN_SECONDS), frames_written, frames_read);
  stop.store(true, std::memory_order_relaxed);

  writer_thread.join();
  for (auto& t : reader_threads) t.join();

  RTF_ASSERT(frames_written.load() > STRESS_MIN_FRAMES);
  RTF_ASSERT(frames_read.load() > STRESS_MIN_FRAMES);
  RTF_ASSERT_EQUAL(integrity_failures.load(), 0u);
}

// ---------------------------------------------------------------------------
// Test: ts_index refresh picks up new blocks written after construction.
// ---------------------------------------------------------------------------
//
// An iterator builds its timestamp index lazily on the first navigation op.
// After that snapshot, a writer may append more blocks to the stream. A
// subsequent find() for a timestamp in the newly-written range must trigger
// a tail refresh and locate the block.
//
void test_nanots_ebr::test_ts_index_refresh_finds_new_blocks() {
  // Small payloads so two phases of writes fit comfortably in the 8-block
  // pool without needing auto_reclaim.
  std::vector<uint8_t> payload(512, 0x55);

  // Phase 1: write enough frames to fill multiple blocks.
  {
    nanots_writer writer(EBR_FILE, /*auto_reclaim=*/false);
    auto wctx = writer.create_write_context("stream_a", "meta");
    for (int i = 0; i < 32; ++i) {
      int64_t ts = 1000 + i * 100;
      _fill_payload_with_ts(payload, ts);
      writer.write(wctx, payload.data(), payload.size(), 0, ts);
    }
  }

  // Open iterator; do a find() to force ts_index build.
  nanots_iterator iter(EBR_FILE, "stream_a");
  RTF_ASSERT(iter.find(1000));
  RTF_ASSERT_EQUAL(iter->timestamp, (int64_t)1000);

  // Phase 2: append more frames at later timestamps. The iterator's snapshot
  // doesn't know about these.
  {
    nanots_writer writer(EBR_FILE, /*auto_reclaim=*/false);
    auto wctx = writer.create_write_context("stream_a", "meta");
    for (int i = 32; i < 64; ++i) {
      int64_t ts = 1000 + i * 100;
      _fill_payload_with_ts(payload, ts);
      writer.write(wctx, payload.data(), payload.size(), 0, ts);
    }
  }

  // find() for a NEW timestamp. Without refresh, this would return false;
  // with refresh, the iterator detects the miss past the cached end, refreshes
  // its ts_index, and locates the block.
  int64_t new_ts = 1000 + 50 * 100;
  RTF_ASSERT(iter.find(new_ts));
  RTF_ASSERT_EQUAL(iter->timestamp, new_ts);

  // operator++ across the boundary should also work via refresh.
  RTF_ASSERT(iter.find(1000 + 30 * 100));  // last frame of original batch
  ++iter;
  RTF_ASSERT(iter.valid());
  ++iter;
  RTF_ASSERT(iter.valid());
  // We should now be reading into the post-refresh region.
  RTF_ASSERT(iter->timestamp > 1000 + 31 * 100);
}

// A ring writer must not fail because a reader happens to pin the oldest
// block: the acquisition parks the pinned victim in limbo and retires the
// next-oldest instead, so the write SUCCEEDS while the pinned block's bytes
// stay untouched (that is the Frame::data contract). Once the reader releases
// its pin, the parked victim must be reused rather than retiring yet another
// block. Pins are per-block, so a parked reader wedges only its own block —
// never the whole file.
void test_nanots_ebr::test_blocked_reclaim_advances_past_pinned_victim() {
  nanots_writer writer(EBR_FILE, /*auto_reclaim=*/true);
  auto wctx = writer.create_write_context("stream_a", "reclaim bound");
  std::vector<uint8_t> payload(EBR_BLOCK_SIZE / 2, 0x7C);

  // This payload permits exactly one frame per block. Fill the eight-block
  // pool, leaving the eighth block open until the ninth write rolls it over.
  for (int i = 0; i < static_cast<int>(EBR_N_BLOCKS); ++i)
    writer.write(wctx, payload.data(), payload.size(), 0, 1000 + i * 100);

  auto count_segment_blocks = []() -> int64_t {
    nts_sqlite_conn conn("nanots_test_ebr.db", false, false);
    auto rows = conn.exec("SELECT COUNT(*) AS n FROM segment_blocks;");
    return std::stoll(rows.front()["n"].value());
  };

  RTF_ASSERT_EQUAL(count_segment_blocks(),
                   static_cast<int64_t>(EBR_N_BLOCKS));

  {
    // The iterator sits on the stream's first frame, pinning the oldest
    // block — exactly the block reclaim wants first.
    nanots_iterator pinned(EBR_FILE, "stream_a");
    RTF_ASSERT(pinned.valid());
    RTF_ASSERT_EQUAL(pinned->timestamp, static_cast<int64_t>(1000));

    // The write must succeed: the pinned victim parks in limbo and the
    // next-oldest block is retired and recycled in its place.
    RTF_ASSERT_NO_THROW(
        writer.write(wctx, payload.data(), payload.size(), 0, 1800));

    // Two rows retired (pinned victim + its unpinned replacement), one row
    // created for the new block — not a drain of the whole catalog.
    RTF_ASSERT_EQUAL(count_segment_blocks(),
                     static_cast<int64_t>(EBR_N_BLOCKS - 1));

    // The pinned reader's frame bytes were never overwritten.
    RTF_ASSERT(pinned.valid());
    RTF_ASSERT_EQUAL(pinned->timestamp, static_cast<int64_t>(1000));
  }

  // The parked victim is now unpinned. The next roll must reuse it from the
  // ready list rather than retiring another block, restoring the pool.
  RTF_ASSERT_NO_THROW(
      writer.write(wctx, payload.data(), payload.size(), 0, 1900));
  RTF_ASSERT_EQUAL(count_segment_blocks(),
                   static_cast<int64_t>(EBR_N_BLOCKS));

  nanots_iterator verify(EBR_FILE, "stream_a");
  RTF_ASSERT(verify.find(1800));
  RTF_ASSERT_EQUAL(verify->timestamp, static_cast<int64_t>(1800));
  RTF_ASSERT(verify.find(1900));
  RTF_ASSERT_EQUAL(verify->timestamp, static_cast<int64_t>(1900));
}

// ---------------------------------------------------------------------------
// Test: several write contexts on one writer, driven from separate threads,
// all cycle through block transitions at once. Every transition runs its
// catalog transactions on the writer's single persistent SQLite connection,
// so this exercises the _conn_mu serialization (SQLite is opened NOMUTEX; an
// unguarded shared connection would corrupt state or trip SQLITE_MISUSE).
// Each stream's most recent window must read back intact afterwards.
// ---------------------------------------------------------------------------
void test_nanots_ebr::test_concurrent_contexts_share_catalog_connection() {
  constexpr int    N_STREAMS   = 3;
  constexpr size_t FRAME_SIZE  = 4096;
  // ~15 frames per 64 KB block; 20 blocks' worth per stream means each
  // stream goes through ~20 transitions and the 8-block ring reclaims
  // constantly while the other streams are mid-transition.
  constexpr int    N_FRAMES    = 300;

  nanots_writer writer(EBR_FILE, /*auto_reclaim=*/true);

  std::vector<write_context> contexts;
  contexts.reserve(N_STREAMS);
  for (int i = 0; i < N_STREAMS; ++i)
    contexts.push_back(
        writer.create_write_context("stream_" + std::to_string(i), "shared"));

  std::atomic<int>  failures{0};
  std::vector<int>  frames_written(N_STREAMS, 0);
  std::vector<std::thread> threads;
  threads.reserve(N_STREAMS);
  for (int i = 0; i < N_STREAMS; ++i) {
    threads.emplace_back([&, i]() {
      std::vector<uint8_t> payload(FRAME_SIZE, 0);
      int64_t ts = 1000;
      for (int n = 0; n < N_FRAMES; ++n) {
        _fill_payload_with_ts(payload, ts);
        try {
          writer.write(contexts[i], payload.data(), payload.size(), 0, ts);
          frames_written[i] = n + 1;
        } catch (const nanots_exception&) {
          failures.fetch_add(1, std::memory_order_relaxed);
          break;
        }
        ts += 100;
      }
    });
  }
  for (auto& t : threads) t.join();

  RTF_ASSERT_EQUAL(failures.load(), 0);

  // The ring holds 8 blocks for 3 streams, and reclaim takes the oldest
  // finalized block regardless of stream, so how much history each stream
  // keeps depends on thread timing. What is guaranteed: each stream's open
  // block survives, so its newest frame reads back, and everything that
  // reads back is intact.
  for (int i = 0; i < N_STREAMS; ++i) {
    RTF_ASSERT_EQUAL(frames_written[i], N_FRAMES);
    int64_t hi = 1000 + (int64_t)(N_FRAMES - 1) * 100;
    int64_t lo = hi - 20 * 100;
    nanots_reader reader(EBR_FILE);
    int     got     = 0;
    int64_t last_ts = -1;
    bool    ok      = true;
    reader.read("stream_" + std::to_string(i), lo, NANOTS_SEC_KEY_UNSET, hi,
                INT64_MAX,
                [&](const uint8_t* data, size_t size, uint32_t /*flags*/,
                    int64_t ts, int64_t /*sec_key*/, int64_t /*block_seq*/,
                    const std::string& /*meta*/) {
                  if (!_verify_payload_matches_ts(data, size, ts)) ok = false;
                  if (ts <= last_ts) ok = false;  // must stay ordered
                  last_ts = ts;
                  ++got;
                });
    printf("stream_%d: %d frames read back, last ts %lld (expected %lld)\n",
           i, got, (long long)last_ts, (long long)hi);
    RTF_ASSERT(ok);
    RTF_ASSERT(got >= 1);
    RTF_ASSERT_EQUAL(last_ts, hi);
  }
}

// ---------------------------------------------------------------------------
// Test: a block transition must not stall the writer. Before the persistent
// catalog connection, synchronous=NORMAL, the reused file handle and the
// asynchronous finalize flush, a transition cost ~30 ms on an idle SSD
// (three connection opens, four fsync'd commits, a synchronous whole-block
// msync and a file reopen) and 70+ ms on a disk busy with other streams.
// It now costs a few milliseconds. The bound below is deliberately loose so
// it holds on slow CI disks while still failing if any of those costs come
// back; the median is used so a single OS hiccup can't fail the run.
// ---------------------------------------------------------------------------
void test_nanots_ebr::test_block_transition_latency_bounded() {
  constexpr size_t FRAME_SIZE    = 4096;
  constexpr int    N_TRANSITIONS = 40;
  constexpr double MEDIAN_BOUND_MS = 20.0;

  nanots_writer writer(EBR_FILE, /*auto_reclaim=*/true);
  auto wctx = writer.create_write_context("stream_a", "latency");
  std::vector<uint8_t> payload(FRAME_SIZE, 0);

  // Frames per block for this block size, measured on the first block.
  // The writes that roll over to a new block are the slow ones.
  const size_t frames_per_block =
      (EBR_BLOCK_SIZE - 64) / (FRAME_SIZE + 64);
  const size_t n_frames = frames_per_block * (N_TRANSITIONS + 1);

  std::vector<double> write_ms;
  write_ms.reserve(n_frames);
  int64_t ts = 1000;
  for (size_t n = 0; n < n_frames; ++n) {
    _fill_payload_with_ts(payload, ts);
    int64_t t0 = _now_us_test();
    writer.write(wctx, payload.data(), payload.size(), 0, ts);
    write_ms.push_back((_now_us_test() - t0) / 1000.0);
    ts += 100;
  }

  // A plain write is a memcpy into the mapping (microseconds), so the
  // N_TRANSITIONS slowest writes are the block transitions. Judge their
  // median: one OS hiccup can't fail the run, a systematic regression will.
  std::sort(write_ms.begin(), write_ms.end(), std::greater<double>());
  double median = write_ms[N_TRANSITIONS / 2];
  printf("block transition latency: median=%.3f ms max=%.3f ms "
         "(slowest %d of %zu writes)\n",
         median, write_ms.front(), N_TRANSITIONS, write_ms.size());
  RTF_ASSERT(median < MEDIAN_BOUND_MS);
}

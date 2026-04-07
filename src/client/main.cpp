/**
 * @file main.cpp
 * @brief Scalable UDP echo client.
 *
 * The client creates one or more worker threads per CPU. Each worker affinitizes
 * sockets and threads to a specific logical processor, posts asynchronous
 * receives, and sends UDP packets containing a sequence number and timestamp.
 * Received echoes are used to compute RTT and detect lost packets.
 *
 * @copyright Copyright (c) 2025 WinUDPShardedEcho Contributors
 * SPDX-License-Identifier: MIT
 */

// Scalable UDP Echo Client
// - Opens a socket per CPU core
// - Uses SIO_CPU_AFFINITY to affinitize each socket
// - Uses an IO Completion Port per socket
// - Services each IOCP using an affinitized thread
// - Sends UDP packets with sequence numbers
// - Tracks received packets to detect dropped packets

#include <array>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iomanip>
#include <mutex>
#include <syncstream>
#include <unordered_set>

#include "common/arg_parser.hpp"
#include "common/bbr.hpp"
#include "common/null_cc.hpp"
#include "common/pacer.hpp"
#include "common/reno.hpp"
#include "common/socket_utils.hpp"
#include "common/tdigest.hpp"

// Global flag for shutdown; set to true to request orderly termination.
std::atomic<bool> g_shutdown{false};
// Global verbose flag; when true, additional runtime information is logged.
std::atomic<bool> g_verbose{false};
// Start signal to synchronize when workers begin sending
std::atomic<bool> g_start_sending{false};
// Signal to stop sending but allow processing of outstanding replies
std::atomic<bool> g_stop_sending{false};
// Signal workers to discard and re-create their per-worker TDigests (warmup reset)
std::atomic<bool> g_reset_tdigests{false};

/**
 * @brief Signal handler that requests shutdown.
 *
 * Sets `g_shutdown` to true so worker threads can exit cleanly.
 */
void signal_handler(int) {
    g_shutdown.store(true);
}

/**
 * @brief Per-worker context holding sockets, IOCP and statistics.
 *
 * Each worker owns one IOCP and one or more UDP sockets affinitized to the
 * worker's processor. The struct tracks per-worker counters for sent/recv
 * packets, outstanding sequence numbers, and RTT aggregates.
 */
struct client_worker_context {
    // io_contexts is declared first so it is destroyed LAST (reverse declaration
    // order).  Pending overlapped I/O references these structures, so they must
    // outlive the sockets and IOCP that use them.
    std::vector<std::unique_ptr<io_context>> io_contexts;

    /// Logical processor this worker is affinitized to.
    uint32_t processor_id;
    /// UDP sockets owned by this worker.
    std::vector<unique_socket> sockets;
    /// IO Completion Port used by this worker.
    unique_iocp iocp;
    /// Worker thread instance.
    std::thread worker_thread;
    /// Next sequence number to use for outgoing packets.
    std::atomic<uint64_t> next_sequence{0};
    /// Counters for packets sent/received/dropped.
    std::atomic<uint64_t> packets_sent{0};
    std::atomic<uint64_t> packets_received{0};
    std::atomic<uint64_t> packets_dropped{0};
    /// Counters for bytes sent/received and RTT aggregations.
    std::atomic<uint64_t> bytes_sent{0};
    std::atomic<uint64_t> bytes_received{0};
    std::atomic<uint64_t> total_rtt_ns{0};
    std::atomic<uint64_t> min_rtt_ns{UINT64_MAX};
    std::atomic<uint64_t> max_rtt_ns{0};

    /// Outstanding sequence numbers awaiting echo responses.
    std::unordered_set<uint64_t> outstanding_sequences;

    /// Target server address to send packets to.
    sockaddr_storage server_addr;
    /// Length of `server_addr`.
    int server_addr_len;
    /// Per-worker packet rate (packets per second) assigned from global total.
    uint64_t per_worker_rate{0};
    /// Index used to round-robin across multiple sockets.
    std::atomic<size_t> next_socket_index{0};

    std::unique_ptr<TDigest> curren_rtt_tdigest;
    // Per-worker TDigest to collect inter-packet pacing (ms)
    std::unique_ptr<TDigest> current_pacing_tdigest;
    // Last send timestamp (ns) used to compute inter-packet interval
    uint64_t last_send_timestamp_ns{0};
    std::unique_ptr<client_send_pacer_base> pacer;
};

std::mutex g_worker_contexts_mutex;
std::vector<std::unique_ptr<TDigest>>
    g_worker_rtt_tdigests;  ///< Digest posted by each worker for merging.
// Separate list for per-worker pacing TDigests
std::vector<std::unique_ptr<TDigest>> g_worker_pacing_tdigests;

// Packet rate limit total across all workers (packets per second, 0 = unlimited)
// Each worker will be assigned an equal share (plus remainder distribution).
uint64_t g_rate_limit = 10000;  // default total

TDigest g_overall_rtt_tdigest(100.0);     ///< Global RTT TDigest for percentile estimation
TDigest g_overall_pacing_tdigest(100.0);  ///< Global pacing TDigest (ms)

/**
 * @brief Atomically update a target to the minimum of its current value and `value`.
 */
void update_min(std::atomic<uint64_t>& target, uint64_t value) {
    uint64_t current = target.load();
    while (value < current && !target.compare_exchange_weak(current, value)) {
        // current is updated by compare_exchange_weak
    }
}

/**
 * @brief Atomically update a target to the maximum of its current value and `value`.
 */
void update_max(std::atomic<uint64_t>& target, uint64_t value) {
    uint64_t current = target.load();
    while (value > current && !target.compare_exchange_weak(current, value)) {
        // current is updated by compare_exchange_weak
    }
}
/**
 * @brief Merge per-worker RTT TDigests into the global RTT TDigest.
 */
void merge_tdigest() {
    std::lock_guard<std::mutex> lock(g_worker_contexts_mutex);
    for (auto& worker_tdigest : g_worker_rtt_tdigests) {
        if (worker_tdigest) {
            g_overall_rtt_tdigest.merge(*worker_tdigest);
        }
    }
    g_worker_rtt_tdigests.resize(0);
    g_overall_rtt_tdigest.compress();

    // Merge pacing digests as well
    for (auto& worker_p : g_worker_pacing_tdigests) {
        if (worker_p) {
            g_overall_pacing_tdigest.merge(*worker_p);
        }
    }
    g_worker_pacing_tdigests.resize(0);
    g_overall_pacing_tdigest.compress();
}

/**
 * @brief Thread function that periodically merges per-worker RTT TDigests into the global digest.
 */
void tdigest_merge_thread() {
    while (!g_shutdown.load()) {
        std::this_thread::sleep_for(std::chrono::seconds(1));

        // Merge per-worker RTT TDigests into global
        merge_tdigest();
    }
}

/**
 * @brief Helper function to post RTT sample to per-worker TDigest and handle digest rotation.
 *
 * @param[in,out] current_digest The current per-worker TDigest.
 * @param[in] rtt_ns The RTT sample in nanoseconds.
 */
void post_rtt(std::unique_ptr<TDigest>& current_digest, uint64_t rotate_threshold,
              uint64_t rtt_ns) {
    // Check for warmup reset signal — discard current digest so the worker
    // creates a fresh one. This avoids the main thread touching the digest
    // while we're using it (data race).
    if (g_reset_tdigests.load(std::memory_order_relaxed) && current_digest) {
        current_digest = nullptr;
    }
    if (!current_digest) {
        current_digest = std::make_unique<TDigest>(100.0);
    }
    current_digest->add(static_cast<double>(rtt_ns) / 1'000'000.0);  // convert to ms

    if (current_digest->total_weight() >= static_cast<double>(rotate_threshold)) {
        // Post to global for merging
        {
            std::lock_guard<std::mutex> lock(g_worker_contexts_mutex);
            g_worker_rtt_tdigests.push_back(std::move(current_digest));
        }
        current_digest = nullptr;
    }
}

/**
 * @brief Post a pacing sample (ns) to a per-worker TDigest and rotate when threshold reached.
 */
void post_pacing(std::unique_ptr<TDigest>& current_digest, uint64_t rotate_threshold,
                 uint64_t pacing_ns) {
    if (g_reset_tdigests.load(std::memory_order_relaxed) && current_digest) {
        current_digest = nullptr;
    }
    if (!current_digest) {
        current_digest = std::make_unique<TDigest>(100.0);
    }
    current_digest->add(static_cast<double>(pacing_ns) / 1'000'000.0);  // convert to ms

    if (current_digest->total_weight() >= static_cast<double>(rotate_threshold)) {
        std::lock_guard<std::mutex> lock(g_worker_contexts_mutex);
        g_worker_pacing_tdigests.push_back(std::move(current_digest));
        current_digest = nullptr;
    }
}

/**
 * @brief Worker thread entrypoint.
 *
 * Each worker affinitizes the thread, posts a pool of receive operations,
 * sends packets according to the per-worker rate quota, and processes IOCP
 * completions for sends and receives.
 *
 * @param ctx Pointer to the worker context owned by the main thread.
 * @param payload_size Size in bytes of the application payload (not including header).
 */
void worker_thread_func(client_worker_context* ctx, size_t payload_size) try {
    // Set thread affinity to match socket affinity
    set_thread_affinity(ctx->processor_id);

    // Allocate IO contexts in the worker context so they outlive the worker
    // function.  Pending overlapped I/O references these structures; freeing
    // them before sockets are closed causes a use-after-free crash.
    ctx->io_contexts.clear();
    ctx->io_contexts.reserve(OUTSTANDING_OPS * 2);
    for (size_t i = 0; i < OUTSTANDING_OPS * 2; ++i) {
        ctx->io_contexts.push_back(std::make_unique<io_context>());
    }

    // Split into send and receive pools
    std::vector<io_context*> available_recv_contexts;
    std::vector<io_context*> available_send_contexts;
    for (size_t i = 0; i < OUTSTANDING_OPS; ++i) {
        available_recv_contexts.push_back(ctx->io_contexts[i].get());
    }
    for (size_t i = OUTSTANDING_OPS; i < ctx->io_contexts.size(); ++i) {
        available_send_contexts.push_back(ctx->io_contexts[i].get());
    }

    // Post initial receive operations across this worker's sockets (round-robin)
    if (!ctx->sockets.empty()) {
        size_t sock_idx = 0;
        while (!available_recv_contexts.empty()) {
            auto* recv_ctx = available_recv_contexts.back();
            available_recv_contexts.pop_back();
            post_recv(ctx->sockets[sock_idx % ctx->sockets.size()], recv_ctx);
            ++sock_idx;
        }
    }

    if (g_verbose.load())
        std::osyncstream(std::cout) << std::format("[CPU {}] Worker started\n", ctx->processor_id);

    // Wait for global start signal before sending so measurements align
    while (!g_start_sending.load(std::memory_order_relaxed) &&
           !g_shutdown.load(std::memory_order_relaxed)) {
        std::this_thread::yield();
    }

    // Pre-allocate completion entries outside the hot loop.
    constexpr ULONG max_entries = static_cast<ULONG>(OUTSTANDING_OPS * 2);
    std::array<OVERLAPPED_ENTRY, OUTSTANDING_OPS * 2> entries;

    while (!g_shutdown.load(std::memory_order_relaxed)) {
        uint64_t sent_so_far = ctx->packets_sent.load();
        // When stop_sending is set, skip the send batch but keep processing
        // IOCP completions so in-flight replies are counted (not dropped).
        bool stop_sending = g_stop_sending.load(std::memory_order_relaxed);

        // Limit inner send batch so the outer loop can process IOCP completions
        // and call pacer->poll() periodically. Without this, synchronous send
        // completions (loopback) can recycle contexts so fast the loop never exits.
        constexpr int MAX_SEND_BATCH = 256;
        for (int batch = 0;
             !stop_sending && batch < MAX_SEND_BATCH && !available_send_contexts.empty() &&
             ctx->pacer->can_send();
             ++batch) {
            auto* send_ctx = available_send_contexts.back();
            available_send_contexts.pop_back();

            // Build packet
            packet_header* header = reinterpret_cast<packet_header*>(send_ctx->buffer.data());
            header->sequence_number = ctx->next_sequence.fetch_add(1);
            header->timestamp_ns = get_timestamp_ns();

            // Compute inter-packet pacing interval based on last send timestamp
            uint64_t now_ns = header->timestamp_ns;
            if (ctx->last_send_timestamp_ns != 0) {
                uint64_t pacing_ns = now_ns - ctx->last_send_timestamp_ns;
                // Rotate approximately once a second based on per-worker rate
                post_pacing(ctx->current_pacing_tdigest, ctx->per_worker_rate, pacing_ns);
            }
            ctx->last_send_timestamp_ns = now_ns;

            size_t total_size = HEADER_SIZE + payload_size;

            ctx->outstanding_sequences.insert(header->sequence_number);

            // Round-robin pick a socket from this worker's sockets

            uint64_t seq_number = header->sequence_number;
            bool send_sync_done = post_send_inplace(
                ctx->sockets[ctx->next_socket_index.fetch_add(1) % ctx->sockets.size()],
                send_ctx, total_size,
                reinterpret_cast<sockaddr*>(&ctx->server_addr), ctx->server_addr_len);

            ctx->packets_sent.fetch_add(1, std::memory_order_relaxed);
            ctx->bytes_sent.fetch_add(total_size, std::memory_order_relaxed);
            sent_so_far++;

            // Tell pacer the actual sequence number so congestion controllers
            // that index by sequence (e.g., bandwidth estimators) can match
            // sends to ACKs.
            if (ctx->pacer) ctx->pacer->record_send(seq_number);

            if (send_sync_done) {
                // Send completed inline — no IOCP completion coming.
                // Return the context to the available pool immediately.
                available_send_contexts.push_back(send_ctx);
            }
        }

        // Check for completions
        ULONG num_removed = 0;

        uint64_t wait_ns = ctx->pacer->get_next_send_time_ns();
        // Hybrid waiting strategy:
        // - If wait > BUSY_SPIN_NS, block in kernel with GetQueuedCompletionStatusEx
        //   using a timeout slightly smaller than the requested wait to avoid
        //   oversleep due to scheduler granularity.
        // - If wait <= BUSY_SPIN_NS, poll GQCSEx non-blocking and busy-wait (yield)
        //   until the next send time to achieve sub-ms spacing.
        // thresholds
        constexpr uint64_t TIGHT_SPIN_NS = 200'000ULL;     // 200 us
        constexpr uint64_t SHORT_SLEEP_NS = 2'000'000ULL;  // 2 ms
        DWORD timeout = 0;
        BOOL ex_result = FALSE;

        if (wait_ns == 0) {
            // can send now: non-blocking poll
            timeout = 0;
            ex_result = GetQueuedCompletionStatusEx(ctx->iocp.get(), entries.data(), max_entries,
                                                    &num_removed, timeout, FALSE);
        } else if (wait_ns > SHORT_SLEEP_NS) {
            // longer waits: block in kernel for up to IOCP_TIMEOUT_MS
            uint64_t wait_ms = (wait_ns + 999999ULL) / 1000000ULL;
            timeout =
                static_cast<DWORD>((std::min)(static_cast<uint64_t>(IOCP_TIMEOUT_MS), wait_ms));
            ex_result = GetQueuedCompletionStatusEx(ctx->iocp.get(), entries.data(), max_entries,
                                                    &num_removed, timeout, FALSE);
        } else if (wait_ns > TIGHT_SPIN_NS) {
            // moderate short wait: do a quick non-blocking poll then Sleep(0) until target
            timeout = 0;
            ex_result = GetQueuedCompletionStatusEx(ctx->iocp.get(), entries.data(), max_entries,
                                                    &num_removed, timeout, FALSE);
            if (num_removed == 0) {
                uint64_t now =
                    static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                              std::chrono::steady_clock::now().time_since_epoch())
                                              .count());
                uint64_t target = now + wait_ns;
                while (!g_shutdown.load()) {
                    now = static_cast<uint64_t>(
                        std::chrono::duration_cast<std::chrono::nanoseconds>(
                            std::chrono::steady_clock::now().time_since_epoch())
                            .count());
                    if (now >= target) break;
                    Sleep(0);
                }
            }
        } else {
            // very short wait: non-blocking poll and tight yield-based spin
            timeout = 0;
            ex_result = GetQueuedCompletionStatusEx(ctx->iocp.get(), entries.data(), max_entries,
                                                    &num_removed, timeout, FALSE);
            if (num_removed == 0) {
                uint64_t now =
                    static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                              std::chrono::steady_clock::now().time_since_epoch())
                                              .count());
                uint64_t target = now + wait_ns;
                while (!g_shutdown.load()) {
                    now = static_cast<uint64_t>(
                        std::chrono::duration_cast<std::chrono::nanoseconds>(
                            std::chrono::steady_clock::now().time_since_epoch())
                            .count());
                    if (now >= target) break;
                    std::this_thread::yield();
                }
            }
        }

        if (!ex_result) {
            DWORD error = GetLastError();
            if (error == WAIT_TIMEOUT) {
                ctx->pacer->poll();
                continue;
            }
            if (error == ERROR_INVALID_HANDLE || error == ERROR_ABANDONED_WAIT_0) {
                // IOCP was closed, time to exit
                continue;
            }

            std::osyncstream(std::cerr)
                << std::format("[Worker {}] GetQueuedCompletionStatusEx failed with error: {}\n",
                               ctx->processor_id, error);
            // On other errors just continue the loop
            continue;
        }
        ctx->pacer->poll();

        if (num_removed == 0) {
            continue;
        }

        // Local counters — flushed once per GQCS batch.
        uint64_t local_recv = 0, local_bytes_recv = 0, local_rtt = 0;
        uint64_t local_min_rtt = UINT64_MAX, local_max_rtt = 0;

        // Process a single received echo: compute RTT, update stats, and
        // feed the pacer.  Extracted so it can be called both from IOCP
        // completions and from inline synchronous completions.
        auto process_recv_echo = [&](io_context* io_ctx, DWORD bytes_transferred) {
            local_recv++;
            local_bytes_recv += bytes_transferred;

            if (bytes_transferred >= HEADER_SIZE) {
                packet_header* header = reinterpret_cast<packet_header*>(io_ctx->buffer.data());
                uint64_t recv_time = get_timestamp_ns();
                // Use signed subtraction to guard against timestamp inversion
                // (e.g. packet corruption or residual clock edge cases).
                int64_t rtt_signed =
                    static_cast<int64_t>(recv_time) - static_cast<int64_t>(header->timestamp_ns);
                uint64_t rtt = (rtt_signed > 0) ? static_cast<uint64_t>(rtt_signed) : 0;

                local_rtt += rtt;
                if (rtt < local_min_rtt) local_min_rtt = rtt;
                if (rtt > local_max_rtt) local_max_rtt = rtt;
                post_rtt(ctx->curren_rtt_tdigest, ctx->per_worker_rate, rtt);
                ctx->outstanding_sequences.erase(header->sequence_number);
                if (ctx->pacer) ctx->pacer->on_ack(recv_time, header->sequence_number, rtt);
            }
        };

        for (ULONG ei = 0; ei < num_removed; ++ei) {
            const OVERLAPPED_ENTRY& entry = entries[ei];
            DWORD bytes_transferred = entry.dwNumberOfBytesTransferred;
            ULONG_PTR completion_key = entry.lpCompletionKey;
            LPOVERLAPPED overlapped = entry.lpOverlapped;
            if (overlapped == nullptr) continue;

            auto* io_ctx = static_cast<io_context*>(overlapped);

            if (io_ctx->operation == io_operation_type::recv) {
                process_recv_echo(io_ctx, bytes_transferred);

                // Re-post receive on the socket that completed (completion key = socket index).
                size_t sock_idx = static_cast<size_t>(completion_key);
                if (sock_idx < ctx->sockets.size()) {
                    DWORD sync_bytes = 0;
                    while (post_recv(ctx->sockets[sock_idx], io_ctx, &sync_bytes)) {
                        process_recv_echo(io_ctx, sync_bytes);
                        sync_bytes = 0;
                    }
                }
            } else {
                // Send completed
                available_send_contexts.push_back(io_ctx);
            }
        }

        // Flush batched counters.
        if (local_recv > 0) {
            ctx->packets_received.fetch_add(local_recv, std::memory_order_relaxed);
            ctx->bytes_received.fetch_add(local_bytes_recv, std::memory_order_relaxed);
        }
        if (local_rtt > 0) ctx->total_rtt_ns.fetch_add(local_rtt, std::memory_order_relaxed);
        if (local_min_rtt != UINT64_MAX) update_min(ctx->min_rtt_ns, local_min_rtt);
        if (local_max_rtt > 0) update_max(ctx->max_rtt_ns, local_max_rtt);
    }

    // Post to global for merging
    {
        std::lock_guard<std::mutex> lock(g_worker_contexts_mutex);
        g_worker_rtt_tdigests.push_back(std::move(ctx->curren_rtt_tdigest));
    }
    ctx->curren_rtt_tdigest = nullptr;
    // Also post pacing digest
    {
        std::lock_guard<std::mutex> lock(g_worker_contexts_mutex);
        g_worker_pacing_tdigests.push_back(std::move(ctx->current_pacing_tdigest));
    }
    ctx->current_pacing_tdigest = nullptr;

    if (g_verbose.load()) {
        uint64_t ws = ctx->packets_sent.load();
        uint64_t wr = ctx->packets_received.load();
        std::osyncstream(std::cout) << std::format(
            "[CPU {}] Worker shutting down. Stats: sent={}, recv={}, "
            "dropped={}\n",
            ctx->processor_id, ws, wr, ws > wr ? ws - wr : 0);
    }
} catch (const std::exception& ex) {
    std::osyncstream(std::cerr) << std::format("[CPU {}] Worker thread exception: {}\n",
                                               ctx->processor_id, ex.what());
    // Shutdown on unhandled exception
    g_shutdown.store(true);
} catch (...) {
    std::osyncstream(std::cerr) << std::format("[CPU {}] Worker thread unknown exception\n",
                                               ctx->processor_id);
    // Shutdown on unhandled exception
    g_shutdown.store(true);
}

/**
 * @brief Program entry point.
 *
 * Parses command-line arguments, initializes Winsock, creates worker
 * contexts and threads, runs for the requested duration and prints
 * final statistics.
 */
int main(int argc, char* argv[]) try {
    // Use ArgParser for command-line parsing
    ArgParser parser;
    parser.add_option("verbose", 'v', "0", false, "Enable verbose logging");
    parser.add_option("server", 's', "", true, "Server IP address or hostname");
    parser.add_option("port", 'p', "7", true, "Server UDP port (default: 7)");
    parser.add_option("payload", 'l', "64", true, "Payload size in bytes (default: 64)");
    parser.add_option("cores", 'c', "0", true, "Number of CPU cores to use (default: all)");
    parser.add_option("duration", 'd', "10", true, "Test duration in seconds (default: 10)");
    parser.add_option("rate", 'r', "10000", true,
                      "Total packet rate limit (packets/sec, 0=unlimited)");
    parser.add_option("cc", 'C', "null", true,
                      "Congestion controller to use: null|bbr|reno (default: null)");
    parser.add_option("recvbuf", 'b', "4194304", true,
                      "Socket receive buffer size in bytes (default: 4194304)");
    parser.add_option("sockets", 'k', "16", true, "Number of sockets per worker (default: 16)");
    parser.add_option("ignore-cpus", 'I', "", true,
                      "Comma-separated list of CPU IDs to skip (e.g. 0,41)");
    parser.add_option("cpu-base", 'B', "0", true,
                      "Starting CPU ID; only CPUs >= this value are used (default: 0)");
    parser.add_option("client-ip", 'L', "", true,
                      "Local IP address to bind client sockets to (default: any)");
    parser.add_option("stats-file", 'o', "", true, "Output statistics to specified file");
    parser.add_option("warmup", 'W', "0", true, "Warmup seconds before measurement (default: 0)");
    parser.add_option("help", 'h', "0", false, "Show this help message");

    parser.parse(argc, argv);

    if (parser.is_set("help")) {
        parser.print_help(argv[0]);
        return 0;
    }

    const std::string server_str = parser.get("server");
    const std::string port_arg = parser.get("port");
    const std::string payload_str = parser.get("payload");
    const std::string cores_str = parser.get("cores");
    const std::string duration_str = parser.get("duration");
    const std::string rate_str = parser.get("rate");
    const std::string recvbuf_str = parser.get("recvbuf");
    const std::string sockets_str = parser.get("sockets");
    const std::string cc_choice = parser.get("cc");
    const std::string ignore_cpus_str = parser.get("ignore-cpus");
    const std::string cpu_base_str = parser.get("cpu-base");
    const std::string client_ip_str = parser.get("client-ip");
    const std::string stats_file = parser.get("stats-file");
    const std::string warmup_str = parser.get("warmup");
    int warmup_sec = static_cast<int>(std::strtol(warmup_str.c_str(), nullptr, 10));
    const std::string verbose_str = parser.get("verbose");
    size_t payload_size = 0;
    int duration_sec = 0;
    if (!verbose_str.empty() && verbose_str != "0") {
        g_verbose.store(true);
    }

    if (server_str.empty() || port_arg.empty()) {
        std::cerr << "Server and port are required\n";
        parser.print_help(argv[0]);
        return 1;
    }

    const char* server_ip = server_str.c_str();
    char* endptr = nullptr;
    long port_l = std::strtol(port_arg.c_str(), &endptr, 10);
    if (endptr == port_arg.c_str() || port_l <= 0 || port_l > 65535) {
        throw std::invalid_argument("Invalid port number");
    }
    int port = static_cast<int>(port_l);

    payload_size = static_cast<size_t>(std::strtoul(payload_str.c_str(), nullptr, 10));
    if (payload_size == 0 || payload_size > MAX_PAYLOAD_SIZE) {
        throw std::invalid_argument("Invalid payload size");
    }

    uint32_t num_processors = get_processor_count();
    duration_sec = static_cast<int>(std::strtol(duration_str.c_str(), nullptr, 10));

    // Parse ignored CPUs, cpu-base and build the usable CPU list
    std::set<uint32_t> ignore_cpus = parse_cpu_set(ignore_cpus_str);
    uint32_t cpu_base = 0;
    if (!cpu_base_str.empty()) {
        long v = std::strtol(cpu_base_str.c_str(), nullptr, 10);
        if (v > 0) cpu_base = static_cast<uint32_t>(v);
    }
    uint32_t requested_workers = 0;
    if (!cores_str.empty()) {
        int requested = static_cast<int>(std::strtol(cores_str.c_str(), nullptr, 10));
        if (requested > 0) requested_workers = static_cast<uint32_t>(requested);
    }
    std::vector<uint32_t> cpu_list =
        build_cpu_list(num_processors, requested_workers, ignore_cpus, cpu_base);
    uint32_t num_workers = static_cast<uint32_t>(cpu_list.size());
    if (num_workers == 0) {
        throw std::invalid_argument("No CPUs available after applying --cpu-base/--ignore-cpus filter");
    }

    g_rate_limit = static_cast<uint64_t>(std::strtoull(rate_str.c_str(), nullptr, 10));
    int sockets_per_worker = static_cast<int>(std::strtol(sockets_str.c_str(), nullptr, 10));
    if (sockets_per_worker <= 0) sockets_per_worker = 1;

    // Parse receive buffer size for sockets (default 4MB)
    int recvbuf = 4194304;
    if (!recvbuf_str.empty()) {
        long v = std::strtol(recvbuf_str.c_str(), nullptr, 10);
        if (v > 0) recvbuf = static_cast<int>(v);
    }
    uint64_t per_worker_display = g_rate_limit == 0 ? 0 : (g_rate_limit / num_workers);

    std::cout << std::format("Scalable UDP Echo Client\n");
    if (!client_ip_str.empty()) {
        std::cout << std::format("Client IP: {}\n", client_ip_str);
    }
    std::cout << std::format("Server: {}:{}\n", server_ip, port);
    std::cout << std::format("Payload size: {} bytes\n", payload_size);
    std::cout << std::format("Available processors: {}\n", num_processors);
    if (cpu_base > 0) {
        std::cout << std::format("CPU base: {} (only CPUs >= {})\n", cpu_base, cpu_base);
    }
    if (!ignore_cpus.empty()) {
        std::cout << std::format("Ignored CPUs: {}", ignore_cpus_str);
        std::cout << std::format(" ({} CPUs excluded)\n", ignore_cpus.size());
    }
    std::cout << std::format("Using {} worker(s) on CPUs:", num_workers);
    for (size_t ci = 0; ci < cpu_list.size(); ++ci) {
        std::cout << (ci == 0 ? " " : ", ") << cpu_list[ci];
    }
    std::cout << '\n';
    std::cout << std::format("Duration: {} seconds\n", duration_sec);
    if (warmup_sec > 0)
        std::cout << std::format("Warmup: {} seconds\n", warmup_sec);
    std::cout << std::format("Rate limit: {} packets/sec total ({} per worker)\n", g_rate_limit,
                             per_worker_display);
    std::cout << std::format("Congestion controller: {}\n", cc_choice.empty() ? "null" : cc_choice);

    // Validate congestion controller choice
    const std::vector<std::string> valid_cc = {"null", "bbr", "reno"};
    if (!cc_choice.empty()) {
        bool ok = false;
        if (std::any_of(valid_cc.begin(), valid_cc.end(),
                        [&](const auto& v) { return v == cc_choice; })) {
            ok = true;
        }
        if (!ok) {
            std::cerr << std::format("Unknown congestion controller: {}\n", cc_choice);
            std::cerr << "Valid options: null|bbr|reno\n";
            return 1;
        }
    }

    // Initialize Winsock
    initialize_winsock();

    // Resolve server name (supports hostnames and IP literals)
    sockaddr_storage server_addr_storage = {};
    int server_addr_len = 0;

    addrinfo hints = {};
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_DGRAM;

    addrinfo* res = nullptr;
    std::string service_str = std::to_string(port);
    using unique_addrinfo = std::unique_ptr<addrinfo, decltype(&freeaddrinfo)>;
    int gai_err = getaddrinfo(server_ip, service_str.c_str(), &hints, &res);
    if (gai_err != 0 || res == nullptr) {
        throw std::runtime_error(std::format("getaddrinfo failed for {}:{} with error: {}",
                                             server_ip, port, gai_strerror(gai_err)));
    }
    unique_addrinfo res_guard(res, freeaddrinfo);

    addrinfo* chosen = res;

    if (chosen == nullptr) {
        throw std::runtime_error(
            std::format("No suitable address found for {}:{}", server_ip, port));
    }

    // Copy resolved sockaddr into storage and set length
    std::memcpy(&server_addr_storage, chosen->ai_addr, chosen->ai_addrlen);
    server_addr_len = static_cast<int>(chosen->ai_addrlen);
    int server_family = chosen->ai_family;

    // Set up signal handler
    std::signal(SIGINT, signal_handler);
    std::signal(SIGTERM, signal_handler);

    // Start TDigest merge thread
    std::thread tdigest_thread(tdigest_merge_thread);

    // Create worker contexts
    std::vector<std::unique_ptr<client_worker_context>> workers;

    for (uint32_t wi = 0; wi < num_workers; ++wi) {
        uint32_t cpu_id = cpu_list[wi];
        auto ctx = std::make_unique<client_worker_context>();
        ctx->processor_id = cpu_id;

        // Copy resolved server address into worker context
        std::memcpy(&ctx->server_addr, &server_addr_storage, static_cast<size_t>(server_addr_len));
        ctx->server_addr_len = server_addr_len;

        // Create multiple UDP sockets for this worker, each bound to its own ephemeral port
        for (int sidx = 0; sidx < sockets_per_worker; ++sidx) {
            auto sock = create_udp_socket(server_family);

            // Set socket CPU affinity
            set_socket_cpu_affinity(sock, static_cast<uint16_t>(cpu_id));

            ctx->sockets.emplace_back(std::move(sock));
        }

        // Increase socket buffer sizes and bind each socket to an ephemeral port
        for (auto& sock : ctx->sockets) {
            set_socket_option(sock, SOL_SOCKET, SO_RCVBUF, reinterpret_cast<const char*>(&recvbuf),
                              sizeof(recvbuf));
            int sndbuf = recvbuf;
            set_socket_option(sock, SOL_SOCKET, SO_SNDBUF, reinterpret_cast<const char*>(&sndbuf),
                              sizeof(sndbuf));

            bind_socket(sock, 0, server_family, client_ip_str);
        }

        if (g_verbose.load()) {
            for (const auto& sock : ctx->sockets) {
                auto [addr, len] = get_socket_name(sock);
                if (addr.ss_family == AF_INET) {
                    sockaddr_in* in_addr = reinterpret_cast<sockaddr_in*>(&addr);
                    char ip_str[INET_ADDRSTRLEN] = {};
                    InetNtopA(AF_INET, &in_addr->sin_addr, ip_str,
                              static_cast<ULONG>(sizeof(ip_str)));
                    std::cout << std::format("Socket on CPU {} bound to {}:{}\n", cpu_id, ip_str,
                                             ntohs(in_addr->sin_port));
                } else if (addr.ss_family == AF_INET6) {
                    sockaddr_in6* in6_addr = reinterpret_cast<sockaddr_in6*>(&addr);
                    char ip_str[INET6_ADDRSTRLEN] = {};
                    InetNtopA(AF_INET6, &in6_addr->sin6_addr, ip_str,
                              static_cast<ULONG>(sizeof(ip_str)));
                    std::cout << std::format("Socket on CPU {} bound to [{}]:{}\n", cpu_id, ip_str,
                                             ntohs(in6_addr->sin6_port));
                }
            }
        }

        // Create IOCP for the worker and associate each socket with it
        ctx->iocp = create_iocp();

        for (size_t sidx = 0; sidx < ctx->sockets.size(); ++sidx) {
            associate_socket_with_iocp(ctx->sockets[sidx], ctx->iocp,
                                       static_cast<ULONG_PTR>(sidx));
        }

        std::cout << std::format("Worker {} -> CPU {} ({} sockets)\n", wi, cpu_id,
                                  ctx->sockets.size());
        workers.push_back(std::move(ctx));
    }

    if (workers.empty()) {
        std::cerr << "Failed to create any workers\n";
        cleanup_winsock();
        return 1;
    }

    // Compute per-worker rate: divide global total equally among workers
    uint64_t per_worker_rate = 0;
    if (g_rate_limit == 0) {
        per_worker_rate = 0;  // 0 == unlimited
    } else {
        per_worker_rate = g_rate_limit / static_cast<uint64_t>(workers.size());
    }
    for (const auto& ctx : workers) {
        ctx->per_worker_rate = per_worker_rate;
    }

    // Start worker threads
    for (auto& ctx : workers) {
        // create per-worker pacer now so it doesn't accumulate tokens before start
        if (cc_choice == "bbr") {
            ctx->pacer = std::make_unique<client_send_pacer<bbr_congestion_controller>>(
                static_cast<double>(ctx->per_worker_rate));
        } else if (cc_choice == "reno") {
            ctx->pacer = std::make_unique<client_send_pacer<reno_congestion_controller>>(
                static_cast<double>(ctx->per_worker_rate));
        } else {
            // default: null controller (allow requested rate)
            ctx->pacer =
                std::make_unique<client_send_pacer<>>(static_cast<double>(ctx->per_worker_rate));
        }
        ctx->worker_thread = std::thread(worker_thread_func, ctx.get(), payload_size);
    }

    // All workers are started; signal them to begin sending
    g_start_sending.store(true);
    // Reset pacers so they start refilling at the same epoch (align measurement)
    for (const auto& ctx : workers) {
        if (ctx->pacer) ctx->pacer->reset_to_now();
    }
    // Warmup phase: let congestion controller converge before measurement
    if (warmup_sec > 0 && !g_shutdown.load()) {
        std::cout << std::format("\nWarming up for {} seconds...\n", warmup_sec);
        auto warmup_start = std::chrono::steady_clock::now();
        while (!g_shutdown.load()) {
            std::this_thread::sleep_for(std::chrono::seconds(1));
            auto warmup_elapsed = std::chrono::steady_clock::now() - warmup_start;
            int warmup_elapsed_sec =
                static_cast<int>(std::chrono::duration_cast<std::chrono::seconds>(warmup_elapsed).count());
            if (warmup_elapsed_sec >= warmup_sec) break;

            uint64_t wu_sent = 0, wu_recv = 0;
            double wu_target_pps = 0.0;
            for (const auto& w : workers) {
                wu_sent += w->packets_sent.load();
                wu_recv += w->packets_received.load();
                if (w->pacer) wu_target_pps += w->pacer->get_target_rate_pps();
            }
            std::cout << std::format("Warmup [{}/{}]: sent={}, recv={}, target_rate={:.0f} pps\n",
                                     warmup_elapsed_sec, warmup_sec, wu_sent, wu_recv, wu_target_pps);
        }

        // Reset all per-worker counters so measurement excludes warmup
        for (auto& w : workers) {
            w->packets_sent.store(0);
            w->packets_received.store(0);
            w->packets_dropped.store(0);
            w->bytes_sent.store(0);
            w->bytes_received.store(0);
            w->total_rtt_ns.store(0);
            w->min_rtt_ns.store(UINT64_MAX);
            w->max_rtt_ns.store(0);
        }

        // Reset TDigests — signal workers to discard their per-worker digests.
        // Workers check g_reset_tdigests on the next sample and re-create.
        // This avoids the main thread touching digests that workers are using.
        {
            std::lock_guard<std::mutex> lock(g_worker_contexts_mutex);
            g_worker_rtt_tdigests.clear();
            g_worker_pacing_tdigests.clear();
        }
        g_overall_rtt_tdigest.reset();
        g_overall_pacing_tdigest.reset();
        g_reset_tdigests.store(true, std::memory_order_relaxed);
        // Brief pause to let workers see the flag and discard their digests
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        g_reset_tdigests.store(false, std::memory_order_relaxed);

        std::cout << "Warmup complete, starting measurement.\n";
    }

    // Now mark the measurement start time

    if (g_verbose.load())
        std::cout << std::format("\nClient running for {} seconds. Press Ctrl+C to stop early.\n\n",
                                 duration_sec);

    // Run for specified duration
    auto start_time = std::chrono::steady_clock::now();
    std::chrono::steady_clock::time_point end_time;
    while (!g_shutdown.load()) {
        std::this_thread::sleep_for(std::chrono::seconds(1));

        auto elapsed = std::chrono::steady_clock::now() - start_time;
        if (std::chrono::duration_cast<std::chrono::seconds>(elapsed).count() >= duration_sec) {
            end_time = std::chrono::steady_clock::now();
            break;
        }

        // Print interim stats
        uint64_t total_sent = 0, total_recv = 0;
        double total_target_pps = 0.0;
        for (const auto& w : workers) {
            total_sent += w->packets_sent.load();
            total_recv += w->packets_received.load();
            if (w->pacer) total_target_pps += w->pacer->get_target_rate_pps();
        }
        std::cout << std::format("Progress: sent={}, recv={}, in-flight={}, target_rate={:.0f} pps\n",
                                 total_sent, total_recv, total_sent - total_recv, total_target_pps);
    }

    // Signal workers to stop sending new packets, allow in-flight replies to arrive
    g_stop_sending.store(true);
    // Wait 1 second for in-flight replies to be processed
    std::this_thread::sleep_for(std::chrono::seconds(1));

    // Now request shutdown to terminate worker loops
    g_shutdown.store(true);
    std::cout << "\nStopping workers...\n";

    // Close IOCPs to wake up worker threads
    for (const auto& ctx : workers) {
        if (ctx->iocp != nullptr) {
            ctx->iocp.reset();
        }
    }

    // Wait for worker threads
    for (const auto& ctx : workers) {
        if (ctx->worker_thread.joinable()) {
            ctx->worker_thread.join();
        }
    }

    // Close sockets
    for (const auto& ctx : workers) {
        ctx->sockets.clear();
    }

    tdigest_thread.join();

    merge_tdigest();

    // Calculate and print final stats
    uint64_t total_sent = 0, total_recv = 0;
    uint64_t total_bytes_sent = 0, total_bytes_recv = 0;
    uint64_t total_rtt = 0;
    uint64_t min_rtt = UINT64_MAX, max_rtt = 0;

    for (const auto& ctx : workers) {
        total_sent += ctx->packets_sent.load();
        total_recv += ctx->packets_received.load();
        total_bytes_sent += ctx->bytes_sent.load();
        total_bytes_recv += ctx->bytes_received.load();
        total_rtt += ctx->total_rtt_ns.load();

        uint64_t worker_min = ctx->min_rtt_ns.load();
        uint64_t worker_max = ctx->max_rtt_ns.load();
        if (worker_min < min_rtt) min_rtt = worker_min;
        if (worker_max > max_rtt) max_rtt = worker_max;
    }
    // Derive dropped from sent - received (excludes in-flight-at-shutdown)
    uint64_t total_dropped = total_sent > total_recv ? total_sent - total_recv : 0;

    // Convert RTT aggregates from nanoseconds into milliseconds for display
    double avg_rtt_ms =
        total_recv > 0 ? (static_cast<double>(total_rtt) / total_recv / 1'000'000.0) : 0.0;
    double min_rtt_ms = min_rtt != UINT64_MAX ? static_cast<double>(min_rtt) / 1'000'000.0 : 0.0;
    double max_rtt_ms = static_cast<double>(max_rtt) / 1'000'000.0;

    auto actual_duration = (end_time == std::chrono::steady_clock::time_point())
                               ? (std::chrono::steady_clock::now() - start_time)
                               : (end_time - start_time);
    double duration_s =
        std::chrono::duration_cast<std::chrono::milliseconds>(actual_duration).count() / 1000.0;
    double pps_sent = total_sent / duration_s;
    double pps_recv = total_recv / duration_s;
    double mbps_sent = (total_bytes_sent * 8.0) / (duration_s * 1000000.0);
    double mbps_recv = (total_bytes_recv * 8.0) / (duration_s * 1000000.0);

    std::cout << std::format("\n===== Final Statistics =====\n");
    std::cout << std::format("Duration: {:.2f} seconds\n", duration_s);
    std::cout << std::format("Packets sent: {} ({:.0f} pps)\n", total_sent, pps_sent);
    std::cout << std::format("Packets received: {} ({:.0f} pps)\n", total_recv, pps_recv);
    std::cout << std::format("Packets dropped: {} ({:.2f}%)\n", total_dropped,
                             total_sent > 0 ? (100.0 * total_dropped / total_sent) : 0.0);
    std::cout << std::format("Bytes sent: {} ({:.2f} Mbps)\n", total_bytes_sent, mbps_sent);
    std::cout << std::format("Bytes received: {} ({:.2f} Mbps)\n", total_bytes_recv, mbps_recv);
    std::cout << std::format("RTT (min/avg/max): {:.2f}/{:.2f}/{:.2f} ms\n", min_rtt_ms, avg_rtt_ms,
                             max_rtt_ms);

    // TDigest stores RTT and pacing samples in milliseconds.
    // Print RTT percentiles every 10% and the high percentiles
    std::cout << "RTT Percentiles (ms): ";
    for (int p = 10; p <= 90; p += 10) {
        double q = static_cast<double>(p) / 100.0;
        std::cout << std::format("p{}={:.2f} ", p, g_overall_rtt_tdigest.percentile(q));
    }
    std::cout << std::format("p99={:.2f} p99.9={:.2f}\n", g_overall_rtt_tdigest.percentile(0.99),
                             g_overall_rtt_tdigest.percentile(0.999));

    // Print Pacing percentiles every 10% and the high percentiles
    std::cout << "Pacing Percentiles (ms): ";
    for (int p = 10; p <= 90; p += 10) {
        double q = static_cast<double>(p) / 100.0;
        std::cout << std::format("p{}={:.3f} ", p, g_overall_pacing_tdigest.percentile(q));
    }
    std::cout << std::format("p99={:.3f} p99.9={:.3f}\n", g_overall_pacing_tdigest.percentile(0.99),
                             g_overall_pacing_tdigest.percentile(0.999));

    // Optionally write final statistics to a file as JSON if requested
    if (!stats_file.empty()) {
        std::ofstream ofs(stats_file, std::ios::out | std::ios::trunc);
        if (!ofs) {
            std::cerr << std::format("Failed to open stats file '{}' for writing\n", stats_file);
        } else {
            ofs << std::fixed << std::setprecision(2);
            // Build simple JSON object
            double drop_pct = total_sent > 0 ? (100.0 * total_dropped / total_sent) : 0.0;
            ofs << "{\n";
            ofs << std::format("  \"duration_s\": {:.2f},\n", duration_s);
            ofs << std::format("  \"warmup_s\": {},\n", warmup_sec);
            ofs << std::format("  \"packets_sent\": {},\n", total_sent);
            ofs << std::format("  \"packets_received\": {},\n", total_recv);
            ofs << std::format("  \"packets_dropped\": {},\n", total_dropped);
            ofs << std::format("  \"packets_dropped_pct\": {:.2f},\n", drop_pct);
            ofs << std::format("  \"pps_sent\": {:.2f},\n", pps_sent);
            ofs << std::format("  \"pps_recv\": {:.2f},\n", pps_recv);
            ofs << std::format("  \"bytes_sent\": {},\n", total_bytes_sent);
            ofs << std::format("  \"bytes_received\": {},\n", total_bytes_recv);
            ofs << std::format("  \"mbps_sent\": {:.2f},\n", mbps_sent);
            ofs << std::format("  \"mbps_recv\": {:.2f},\n", mbps_recv);
            ofs << std::format("  \"rtt_min_ms\": {:.2f},\n", min_rtt_ms);
            ofs << std::format("  \"rtt_avg_ms\": {:.2f},\n", avg_rtt_ms);
            ofs << std::format("  \"rtt_max_ms\": {:.2f},\n", max_rtt_ms);
            // Emit RTT percentiles every 10%
            for (int p = 10; p <= 90; p += 10) {
                double q = static_cast<double>(p) / 100.0;
                ofs << std::format("  \"rtt_p{}_ms\": {:.2f},\n", p,
                                   g_overall_rtt_tdigest.percentile(q));
            }
            ofs << std::format("  \"rtt_p99_ms\": {:.2f},\n",
                               g_overall_rtt_tdigest.percentile(0.99));
            ofs << std::format("  \"rtt_p999_ms\": {:.2f},\n",
                               g_overall_rtt_tdigest.percentile(0.999));

            // Emit pacing percentiles every 10%
            for (int p = 10; p <= 90; p += 10) {
                double q = static_cast<double>(p) / 100.0;
                ofs << std::format("  \"pacing_p{}_ms\": {:.3f},\n", p,
                                   g_overall_pacing_tdigest.percentile(q));
            }
            ofs << std::format("  \"pacing_p99_ms\": {:.3f},\n",
                               g_overall_pacing_tdigest.percentile(0.99));
            ofs << std::format("  \"pacing_p999_ms\": {:.3f}\n",
                               g_overall_pacing_tdigest.percentile(0.999));
            ofs << "}\n";
            ofs.close();
            if (g_verbose.load()) std::cout << std::format("Wrote JSON stats to {}\n", stats_file);
        }
    }

    cleanup_winsock();
    return 0;
} catch (const socket_exception& ex) {
    std::cerr << "Socket error: " << ex.what() << "\n";
    return 1;
} catch (const std::exception& ex) {
    std::cerr << "Error: " << ex.what() << "\n";
    return 1;
} catch (...) {
    std::cerr << "Unknown error occurred\n";
    return 1;
}
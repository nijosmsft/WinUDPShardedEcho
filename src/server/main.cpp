/**
 * @file main.cpp
 * @brief Scalable UDP echo server.
 *
 * The server creates one listening UDP socket per CPU (for both IPv4 and
 * IPv6), affinitizes sockets and worker threads to processors, and uses
 * IO Completion Ports to efficiently process incoming datagrams and echo
 * responses back to clients.
 *
 * @copyright Copyright (c) 2025 WinUDPShardedEcho Contributors
 * SPDX-License-Identifier: MIT
 */

// Scalable UDP Echo Server
// - Opens a listening socket per CPU core
// - Uses SIO_CPU_AFFINITY to affinitize each socket
// - Uses an IO Completion Port per listening socket
// - Services each IOCP using an affinitized thread

#include <algorithm>
#include <array>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <format>
#include <iostream>
#include <numeric>
#include <syncstream>
#include <thread>

#include "common/arg_parser.hpp"
#include "common/socket_utils.hpp"
#include "ring_worker.hpp"
#include "rio_worker.hpp"

// Global flag for shutdown; set to true to request orderly termination.
std::atomic<bool> g_shutdown{false};
// Global verbose flag; enable more verbose runtime output when true.
std::atomic<bool> g_verbose{false};
// If true, reply synchronously via `sendto` instead of posting overlapped sends.
std::atomic<bool> g_sync_reply{false};

/**
 * @brief Signal handler that requests shutdown.
 */
void signal_handler(int) {
    g_shutdown.store(true);
}

/**
 * @brief Per-worker context for server-side processing.
 *
 * Holds the listening socket, IOCP handle, a worker thread and basic
 * counters for received/sent packets and bytes.
 */
struct server_worker_context {
    /// Logical processor id this worker is affinitized to.
    uint32_t processor_id;
    /// The UDP socket owned by the worker.
    unique_socket socket;
    /// IO Completion Port associated with the socket.
    unique_iocp iocp;
    /// Worker thread (jthread for cooperative cancellation support).
    std::jthread worker_thread;
    /// Counters and statistics.
    std::atomic<uint64_t> packets_received{0};
    std::atomic<uint64_t> packets_sent{0};
    std::atomic<uint64_t> bytes_received{0};
    std::atomic<uint64_t> bytes_sent{0};
};

/**
 * @brief Worker thread entrypoint for the server.
 *
 * Pins the thread, posts initial receives, and loops processing IOCP
 * completions for receives and sends. Received datagrams are echoed back
 * to the sender in this example.
 */
void worker_thread_func(server_worker_context* ctx) try {
    // Set thread affinity to match socket affinity
    set_thread_affinity(ctx->processor_id);

    // Allocate receive contexts
    std::vector<std::unique_ptr<io_context>> recv_contexts;
    for (size_t i = 0; i < OUTSTANDING_OPS; ++i) {
        recv_contexts.push_back(std::make_unique<io_context>());
    }

    // Post initial receive operations
    for (auto& recv_ctx : recv_contexts) {
        // Sync completions during startup are not expected but handled for correctness.
        post_recv(ctx->socket, recv_ctx.get());
    }

    if (g_verbose.load())
        std::osyncstream(std::cout)
            << std::format("[CPU {}] Worker started, {} outstanding receives\n", ctx->processor_id,
                           OUTSTANDING_OPS);

    // Pre-allocate completion entries outside the hot loop.
    constexpr ULONG max_entries = static_cast<ULONG>(OUTSTANDING_OPS);
    std::array<OVERLAPPED_ENTRY, OUTSTANDING_OPS> entries;

    while (!g_shutdown.load(std::memory_order_relaxed)) {
        ULONG num_removed = 0;

        BOOL ex_result = GetQueuedCompletionStatusEx(ctx->iocp.get(), entries.data(), max_entries,
                                                     &num_removed, IOCP_SHUTDOWN_TIMEOUT_MS, FALSE);

        if (!ex_result) {
            DWORD error = GetLastError();
            if (error == WAIT_TIMEOUT) continue;
            if (error == ERROR_ABANDONED_WAIT_0) continue;
            std::osyncstream(std::cerr)
                << std::format("[CPU {}] GetQueuedCompletionStatusEx failed with error: {}\n",
                               ctx->processor_id, error);
            continue;
        }

        if (num_removed == 0) continue;

        // Local counters — flushed once per GQCS batch to avoid per-packet atomics.
        uint64_t local_recv = 0, local_sent = 0;
        uint64_t local_bytes_recv = 0, local_bytes_sent = 0;
        const bool sync_reply = g_sync_reply.load(std::memory_order_relaxed);

        // Process a single received datagram: echo it back and re-post recv.
        // Returns the io_context* if it needs to go through IOCP (async send
        // pending), or nullptr if the context was fully recycled inline.
        auto process_recv = [&](io_context* io_ctx, DWORD bytes_transferred) {
            local_recv++;
            local_bytes_recv += bytes_transferred;

            if (bytes_transferred > 0) {
                if (sync_reply) {
                    try {
                        int sent =
                            send_sync(ctx->socket, io_ctx->buffer.data(), bytes_transferred,
                                      reinterpret_cast<sockaddr*>(&io_ctx->remote_addr),
                                      io_ctx->remote_addr_len);
                        local_sent++;
                        local_bytes_sent += sent;
                    } catch (const std::exception& ex) {
                        std::osyncstream(std::cerr) << std::format(
                            "[CPU {}] sync send failed: {}\n", ctx->processor_id, ex.what());
                    }
                    // Re-post recv; if it completes synchronously, process inline.
                    DWORD sync_bytes = 0;
                    while (post_recv(ctx->socket, io_ctx, &sync_bytes)) {
                        local_recv++;
                        local_bytes_recv += sync_bytes;
                        if (sync_bytes == 0) break;
                        try {
                            int sent =
                                send_sync(ctx->socket, io_ctx->buffer.data(), sync_bytes,
                                          reinterpret_cast<sockaddr*>(&io_ctx->remote_addr),
                                          io_ctx->remote_addr_len);
                            local_sent++;
                            local_bytes_sent += sent;
                        } catch (const std::exception& ex) {
                            std::osyncstream(std::cerr) << std::format(
                                "[CPU {}] sync send failed: {}\n", ctx->processor_id, ex.what());
                        }
                        sync_bytes = 0;
                    }
                } else {
                    // Zero-copy echo: send directly from the receive buffer.
                    try {
                        bool send_sync_done = post_send_inplace(
                            ctx->socket, io_ctx, bytes_transferred,
                            reinterpret_cast<sockaddr*>(&io_ctx->remote_addr),
                            io_ctx->remote_addr_len);
                        local_sent++;
                        local_bytes_sent += bytes_transferred;
                        if (send_sync_done) {
                            // Send completed inline — recycle to recv immediately.
                            DWORD sync_bytes = 0;
                            while (post_recv(ctx->socket, io_ctx, &sync_bytes)) {
                                local_recv++;
                                local_bytes_recv += sync_bytes;
                                if (sync_bytes == 0) break;
                                bool inner_send_sync = post_send_inplace(
                                    ctx->socket, io_ctx, sync_bytes,
                                    reinterpret_cast<sockaddr*>(&io_ctx->remote_addr),
                                    io_ctx->remote_addr_len);
                                local_sent++;
                                local_bytes_sent += sync_bytes;
                                if (!inner_send_sync) {
                                    // Send went async — context returns via IOCP.
                                    return;
                                }
                                sync_bytes = 0;
                            }
                        }
                        // else: send went async — context returns via IOCP send completion.
                    } catch (...) {
                        // Send failed — re-post the context as recv so it is not lost.
                        post_recv(ctx->socket, io_ctx);
                    }
                }
            } else {
                post_recv(ctx->socket, io_ctx);
            }
        };

        for (ULONG ei = 0; ei < num_removed; ++ei) {
            const OVERLAPPED_ENTRY& entry = entries[ei];
            DWORD bytes_transferred = entry.dwNumberOfBytesTransferred;
            LPOVERLAPPED overlapped = entry.lpOverlapped;
            if (overlapped == nullptr) continue;

            auto* io_ctx = static_cast<io_context*>(overlapped);

            if (io_ctx->operation == io_operation_type::recv) {
                process_recv(io_ctx, bytes_transferred);
            } else {
                // Async echo send completed — recycle context back to recv duty.
                // If recv completes synchronously, process inline.
                DWORD sync_bytes = 0;
                if (post_recv(ctx->socket, io_ctx, &sync_bytes)) {
                    process_recv(io_ctx, sync_bytes);
                }
            }
        }

        // Flush batched counters.
        if (local_recv > 0)
            ctx->packets_received.fetch_add(local_recv, std::memory_order_relaxed);
        if (local_sent > 0) ctx->packets_sent.fetch_add(local_sent, std::memory_order_relaxed);
        if (local_bytes_recv > 0)
            ctx->bytes_received.fetch_add(local_bytes_recv, std::memory_order_relaxed);
        if (local_bytes_sent > 0)
            ctx->bytes_sent.fetch_add(local_bytes_sent, std::memory_order_relaxed);
    }

    if (g_verbose.load())
        std::osyncstream(std::cout) << std::format(
            "[CPU {}] Worker shutting down. Stats: recv={}, sent={}, "
            "bytes_recv={}, bytes_sent={}\n",
            ctx->processor_id, ctx->packets_received.load(), ctx->packets_sent.load(),
            ctx->bytes_received.load(), ctx->bytes_sent.load());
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
 * @brief Common template for RPS printer thread.
 *
 * @tparam WorkerType IOCP worker context type
 */
template <typename WorkerType>
std::thread create_rps_thread(const std::vector<std::unique_ptr<WorkerType>>& workers) {
    return std::thread([&workers]() {
        uint64_t prev_total = 0;
        while (!g_shutdown.load()) {
            std::this_thread::sleep_for(std::chrono::seconds(1));

            uint64_t total_recv = std::accumulate(
                workers.begin(), workers.end(), 0ULL,
                [](uint64_t sum, const std::unique_ptr<WorkerType>& ctx) {
                    return sum + ctx->packets_received.load(std::memory_order_relaxed);
                });

            uint64_t rps = (total_recv >= prev_total) ? (total_recv - prev_total) : 0;
            prev_total = total_recv;

            std::osyncstream(std::cout) << std::format("[RPS] {} req/s\n", rps);
        }
    });
}

/**
 * @brief Common template for printing final stats.
 *
 * @tparam WorkerType IOCP worker context type
 */
template <typename WorkerType>
void print_final_stats(const std::vector<std::unique_ptr<WorkerType>>& workers) {
    uint64_t total_recv = 0, total_sent = 0, total_bytes_recv = 0, total_bytes_sent = 0;
    for (const auto& ctx : workers) {
        total_recv += ctx->packets_received.load();
        total_sent += ctx->packets_sent.load();
        total_bytes_recv += ctx->bytes_received.load();
        total_bytes_sent += ctx->bytes_sent.load();
    }

    std::osyncstream(std::cout) << std::format("\nFinal Statistics:\n");
    std::osyncstream(std::cout) << std::format("  Total packets received: {}\n", total_recv);
    std::osyncstream(std::cout) << std::format("  Total packets sent: {}\n", total_sent);
    std::osyncstream(std::cout) << std::format("  Total bytes received: {}\n", total_bytes_recv);
    std::osyncstream(std::cout) << std::format("  Total bytes sent: {}\n", total_bytes_sent);
}

/**
 * @brief Common template for joining and cleanup of worker threads.
 *
 * @tparam WorkerType IOCP worker context type
 */
template <typename WorkerType>
void cleanup_workers(std::vector<std::unique_ptr<WorkerType>>& workers) {
    for (const auto& ctx : workers) {
        if (ctx->worker_thread.joinable()) ctx->worker_thread.join();
    }
}

/**
 * @brief Close all IOCPs to wake up worker threads.
 * Works for IOCP-based worker contexts only.
 */
template <typename WorkerType>
void close_iocps(std::vector<std::unique_ptr<WorkerType>>& workers) {
    for (const auto& ctx : workers) {
        if constexpr (requires { ctx->iocp; }) {
            ctx->iocp.reset();
        }
    }
}

/**
 * @brief Program entry point for the server.
 *
 * Parses options, initializes Winsock, creates worker contexts for IPv4/IPv6
 * on each CPU, starts threads and prints aggregated statistics on shutdown.
 */
int main(int argc, char* argv[]) try {
    ArgParser parser;
    parser.add_option("verbose", 'v', "0", false, "Enable verbose logging (default: minimal)");
    parser.add_option("port", 'p', "7", true, " UDP port to listen on (default: 7)");
    parser.add_option("duration", 'd', "0", true, "Run for N seconds then exit (0 = unlimited)");
    parser.add_option("cores", 'c', "0", true, "Number of cores to use (default: all available)");
    parser.add_option("recvbuf", 'b', "4194304", true,
                      "Socket receive buffer size in bytes (default: 4194304 = 4MB)");
    parser.add_option("ignore-cpus", 'I', "", true,
                      "Comma-separated list of CPU IDs to skip (e.g. 0,41)");
    parser.add_option("cpu-base", 'B', "0", true,
                      "Starting CPU ID; only CPUs >= this value are used (default: 0)");
    parser.add_option("sync-reply", 's', "0", false,
                      "Reply synchronously using sendto (default: async IO)");
    parser.add_option("mode", 'm', "iocp", true,
                      "I/O mode: iocp (default), rio, ring, or hybrid (cross-NUMA ring)");
    parser.add_option("rio-slots", 'R', "512", true,
                      "RIO slots per socket (default: 512, try 2048-4096 for high PPS)");
    parser.add_option("send-cpu-start", 0, "", true,
                      "Hybrid: first CPU for send helpers (default: auto)");
    parser.add_option("send-cpu-end", 0, "", true,
                      "Hybrid: last CPU for send helpers inclusive (default: auto)");
    parser.add_option("help", 'h', "0", false, "Show this help");
    parser.parse(argc, argv);

    if (parser.is_set("help")) {
        parser.print_help(argv[0]);
        return 0;
    }

    const std::string port_str = parser.get("port");
    const std::string cores_str = parser.get("cores");
    const std::string recvbuf_str = parser.get("recvbuf");
    const std::string ignore_cpus_str = parser.get("ignore-cpus");
    const std::string cpu_base_str = parser.get("cpu-base");
    const std::string duration_str = parser.get("duration");
    const std::string verbose_str = parser.get("verbose");
    const std::string sync_reply_str = parser.get("sync-reply");
    const std::string mode_str = parser.get("mode");
    const bool use_rio = (mode_str == "rio");
    const bool use_ring = (mode_str == "ring");
    const bool use_hybrid = (mode_str == "hybrid");
    const std::string send_cpu_start_str = parser.get("send-cpu-start");
    const std::string send_cpu_end_str = parser.get("send-cpu-end");
    const std::string rio_slots_str = parser.get("rio-slots");
    ULONG rio_slots = static_cast<ULONG>(std::strtoul(rio_slots_str.c_str(), nullptr, 10));
    if (rio_slots == 0) rio_slots = RIO_DEFAULT_SLOTS;
    if (!verbose_str.empty() && verbose_str != "0") {
        g_verbose.store(true);
    }
    if (!sync_reply_str.empty() && sync_reply_str != "0") {
        g_sync_reply.store(true);
    }
    if (port_str.empty()) {
        throw std::invalid_argument("Port number is required");
    }

    char* endptr = nullptr;
    long port_l = std::strtol(port_str.c_str(), &endptr, 10);
    if (endptr == port_str.c_str() || port_l <= 0 || port_l > 65535) {
        throw std::invalid_argument("Invalid port number");
    }
    int port = static_cast<int>(port_l);

    uint32_t num_processors = get_processor_count();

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
    std::vector<uint32_t> cpu_list = build_cpu_list(num_processors, requested_workers, ignore_cpus, cpu_base);
    uint32_t num_workers = static_cast<uint32_t>(cpu_list.size());
    if (num_workers == 0) {
        throw std::invalid_argument("No CPUs available after applying --ignore-cpus filter");
    }

    // Parse receive buffer size
    int recvbuf = 4194304;  // default 4MB
    if (!recvbuf_str.empty()) {
        long v = std::strtol(recvbuf_str.c_str(), nullptr, 10);
        if (v > 0) recvbuf = static_cast<int>(v);
    }

    // Parse optional duration (seconds)
    int duration_sec = 0;
    if (!duration_str.empty()) {
        long d = std::strtol(duration_str.c_str(), nullptr, 10);
        if (d > 0) duration_sec = static_cast<int>(d);
    }

    std::cout << std::format("Scalable UDP Echo Server\n");
    std::cout << std::format("Mode: {}\n", use_hybrid ? "Hybrid (cross-NUMA ring)" : use_ring ? "Ring (Socket Ring)" : use_rio ? "RIO (Registered I/O)" : "IOCP");
    std::cout << std::format("Port: {}\n", port);
    std::cout << std::format("Available processors: {}\n", num_processors);
    if (cpu_base > 0) {
        std::cout << std::format("CPU base: {} (only CPUs >= {})\n", cpu_base, cpu_base);
    }
    if (!ignore_cpus.empty()) {
        std::cout << std::format("Ignored CPUs: {} ({} CPUs excluded)\n", ignore_cpus_str,
                                 ignore_cpus.size());
    }
    std::cout << std::format("Using {} worker(s)\n", num_workers);

    // Initialize Winsock
    initialize_winsock();

    // Set up signal handler
    std::signal(SIGINT, signal_handler);
    std::signal(SIGTERM, signal_handler);

    // ========== RING MODE ==========
    if (use_ring) {
        std::vector<std::unique_ptr<ring_worker_context>> ring_workers;

        for (uint32_t wi = 0; wi < num_workers; ++wi) {
            uint32_t cpu_id = cpu_list[wi];
            for (int af : {AF_INET, AF_INET6}) {
                auto ctx = std::make_unique<ring_worker_context>();
                ctx->processor_id = cpu_id;
                ctx->socket = create_udp_socket(af);

                // Set CPU affinity BEFORE creating the ring so the kernel
                // knows the target processor for NUMA-local allocation.
                set_socket_cpu_affinity(ctx->socket, static_cast<uint16_t>(cpu_id));

                // Temporarily pin this thread to the target CPU so the
                // CreateRing IOCTL runs on the right NUMA node. The kernel's
                // pool allocator defaults to the current processor's node.
                set_thread_affinity(cpu_id);

                UCHAR numaNode = SocketRingGetNumaNode(static_cast<USHORT>(cpu_id));
                HRESULT hr = SocketRingCreate(
                    &ctx->ring, ctx->socket.get(),
                    RING_DEFAULT_SLOTS, RING_DEFAULT_SLOT_SIZE,
                    RING_DEFAULT_SLOTS, RING_DEFAULT_SLOT_SIZE,
                    numaNode);
                // Thread affinity will be re-set on next loop iteration or
                // by the worker thread — no explicit restore needed.

                if (FAILED(hr)) {
                    throw std::runtime_error(
                        std::format("[CPU {}] SocketRingCreate failed: 0x{:08x}",
                                    cpu_id, static_cast<unsigned>(hr)));
                }

                set_socket_option(ctx->socket, SOL_SOCKET, SO_RCVBUF,
                                  reinterpret_cast<const char*>(&recvbuf), sizeof(recvbuf));
                set_socket_option(ctx->socket, SOL_SOCKET, SO_SNDBUF,
                                  reinterpret_cast<const char*>(&recvbuf), sizeof(recvbuf));
                bind_socket(ctx->socket, static_cast<uint16_t>(port), af);
                ring_workers.push_back(std::move(ctx));
            }
        }

        if (ring_workers.empty()) {
            throw std::runtime_error("No Ring worker contexts created");
        }

        std::cout << std::format("Ring slots per socket: {}\n", RING_DEFAULT_SLOTS);

        for (auto& ctx : ring_workers) {
            ctx->worker_thread = std::jthread(
                [ctx_ptr = ctx.get()](std::stop_token) {
                    ring_worker_thread_func(ctx_ptr, g_shutdown, g_verbose.load());
                });
        }

        std::thread duration_thread;
        if (duration_sec > 0) {
            duration_thread = std::thread([duration_sec]() {
                std::this_thread::sleep_for(std::chrono::seconds(duration_sec));
                g_shutdown.store(true);
            });
        }

        std::thread rps_thread = create_rps_thread(ring_workers);

        while (!g_shutdown.load()) {
            std::this_thread::sleep_for(std::chrono::seconds(1));
        }

        if (rps_thread.joinable()) rps_thread.join();
        if (duration_thread.joinable()) duration_thread.join();

        std::osyncstream(std::cout) << "\nShutting down...\n";
        cleanup_workers(ring_workers);
        print_final_stats(ring_workers);
    }

    // ========== HYBRID MODE (cross-NUMA recv/send split) ==========
    else if (use_hybrid) {
        // Recv workers from cpu_list (--cpu-base / --cores).
        // Send helpers from --send-cpu-start to --send-cpu-end inclusive.
        // 1:1 mapping: recv[0]->send[0], recv[1]->send[1], ...
        // If more recv workers than send helpers, extras run as normal ring (recv+send).

        // Parse send CPU range
        if (send_cpu_start_str.empty() || send_cpu_end_str.empty()) {
            throw std::invalid_argument("Hybrid mode requires --send-cpu-start and --send-cpu-end");
        }
        uint32_t send_cpu_start = static_cast<uint32_t>(std::strtol(send_cpu_start_str.c_str(), nullptr, 10));
        uint32_t send_cpu_end = static_cast<uint32_t>(std::strtol(send_cpu_end_str.c_str(), nullptr, 10));
        if (send_cpu_end < send_cpu_start || send_cpu_end >= num_processors) {
            throw std::invalid_argument("Invalid --send-cpu-start/--send-cpu-end range");
        }
        uint32_t num_send = send_cpu_end - send_cpu_start + 1;
        uint32_t num_paired = (num_workers < num_send) ? num_workers : num_send;

        std::vector<std::unique_ptr<ring_worker_context>> recv_workers;
        std::vector<std::unique_ptr<send_helper_context>> send_helpers;
        std::vector<SPSC_QUEUE*> spsc_queues;
        // ring_workers for unpaired recv workers (recv+send on same CPU)
        std::vector<std::unique_ptr<ring_worker_context>> ring_workers;

        // Create paired recv+send workers
        for (uint32_t i = 0; i < num_paired; i++) {
            uint32_t recv_cpu = cpu_list[i];
            uint32_t send_cpu = send_cpu_start + i;

            // --- Recv worker ---
            auto rctx = std::make_unique<ring_worker_context>();
            rctx->processor_id = recv_cpu;
            rctx->socket = create_udp_socket(AF_INET);
            set_socket_cpu_affinity(rctx->socket, static_cast<uint16_t>(recv_cpu));
            set_thread_affinity(recv_cpu);
            UCHAR recv_numa = static_cast<UCHAR>(SocketRingGetNumaNode(recv_cpu));
            HRESULT hr = SocketRingCreate(
                &rctx->ring, rctx->socket.get(),
                RING_DEFAULT_SLOTS, RING_DEFAULT_SLOT_SIZE,
                RING_DEFAULT_SLOTS, RING_DEFAULT_SLOT_SIZE,
                recv_numa);
            if (FAILED(hr)) {
                throw std::runtime_error(std::format(
                    "[CPU {}] Recv ring create failed: 0x{:08x}", recv_cpu, (unsigned)hr));
            }
            set_socket_option(rctx->socket, SOL_SOCKET, SO_RCVBUF,
                              reinterpret_cast<const char*>(&recvbuf), sizeof(recvbuf));
            bind_socket(rctx->socket, static_cast<uint16_t>(port), AF_INET);

            // --- SPSC queue (allocated on send node for consumer-local reads) ---
            ULONG send_numa = SocketRingGetNumaNode(send_cpu);
            SPSC_QUEUE* spsc = SpscCreate(send_numa);
            if (!spsc) {
                throw std::runtime_error(std::format(
                    "[CPU {}] SPSC create failed", send_cpu));
            }
            spsc_queues.push_back(spsc);

            // --- Send helper ---
            auto sctx = std::make_unique<send_helper_context>();
            sctx->processor_id = send_cpu;
            sctx->socket = create_udp_socket(AF_INET);
            set_socket_cpu_affinity(sctx->socket, static_cast<uint16_t>(recv_cpu));
            set_thread_affinity(send_cpu);
            HRESULT hr2 = SocketRingCreate(
                &sctx->ring, sctx->socket.get(),
                RING_DEFAULT_SLOTS, RING_DEFAULT_SLOT_SIZE,
                RING_DEFAULT_SLOTS, RING_DEFAULT_SLOT_SIZE,
                send_numa);
            if (FAILED(hr2)) {
                throw std::runtime_error(std::format(
                    "[CPU {}] Send ring create failed: 0x{:08x}", send_cpu, (unsigned)hr2));
            }
            set_socket_option(sctx->socket, SOL_SOCKET, SO_SNDBUF,
                              reinterpret_cast<const char*>(&recvbuf), sizeof(recvbuf));
            bind_socket(sctx->socket, static_cast<uint16_t>(port), AF_INET);
            sctx->spsc = spsc;

            recv_workers.push_back(std::move(rctx));
            send_helpers.push_back(std::move(sctx));
        }

        // Create unpaired recv workers (no send helper — run as normal ring)
        for (uint32_t i = num_paired; i < num_workers; i++) {
            uint32_t recv_cpu = cpu_list[i];
            auto rctx = std::make_unique<ring_worker_context>();
            rctx->processor_id = recv_cpu;
            rctx->socket = create_udp_socket(AF_INET);
            set_socket_cpu_affinity(rctx->socket, static_cast<uint16_t>(recv_cpu));
            set_thread_affinity(recv_cpu);
            UCHAR recv_numa = static_cast<UCHAR>(SocketRingGetNumaNode(recv_cpu));
            HRESULT hr = SocketRingCreate(
                &rctx->ring, rctx->socket.get(),
                RING_DEFAULT_SLOTS, RING_DEFAULT_SLOT_SIZE,
                RING_DEFAULT_SLOTS, RING_DEFAULT_SLOT_SIZE,
                recv_numa);
            if (FAILED(hr)) {
                throw std::runtime_error(std::format(
                    "[CPU {}] Ring create failed: 0x{:08x}", recv_cpu, (unsigned)hr));
            }
            set_socket_option(rctx->socket, SOL_SOCKET, SO_RCVBUF,
                              reinterpret_cast<const char*>(&recvbuf), sizeof(recvbuf));
            bind_socket(rctx->socket, static_cast<uint16_t>(port), AF_INET);
            ring_workers.push_back(std::move(rctx));
        }

        std::cout << std::format("Hybrid: {} paired (recv {}-{} -> send {}-{})",
                                 num_paired, cpu_list[0], cpu_list[num_paired - 1],
                                 send_cpu_start, send_cpu_start + num_paired - 1);
        if (!ring_workers.empty()) {
            std::cout << std::format(" + {} unpaired ring workers ({}-{})",
                                     ring_workers.size(),
                                     ring_workers.front()->processor_id,
                                     ring_workers.back()->processor_id);
        }
        std::cout << "\n";
        std::cout << std::format("Ring slots per socket: {}\n", RING_DEFAULT_SLOTS);

        // Start send helpers first (consumers)
        for (uint32_t i = 0; i < num_paired; i++) {
            send_helpers[i]->worker_thread = std::jthread(
                [ctx = send_helpers[i].get()](std::stop_token) {
                    send_helper_func(ctx, g_shutdown, g_verbose.load());
                });
        }

        // Start paired recv workers (producers)
        for (uint32_t i = 0; i < num_paired; i++) {
            recv_workers[i]->worker_thread = std::jthread(
                [ctx = recv_workers[i].get(), spsc = spsc_queues[i]](std::stop_token) {
                    recv_only_worker_func(ctx, spsc, g_shutdown, g_verbose.load());
                });
        }

        // Start unpaired ring workers (recv+send on same CPU)
        for (auto& w : ring_workers) {
            w->worker_thread = std::jthread(
                [ctx = w.get()](std::stop_token) {
                    ring_worker_thread_func(ctx, g_shutdown, g_verbose.load());
                });
        }

        std::thread duration_thread;
        if (duration_sec > 0) {
            duration_thread = std::thread([duration_sec]() {
                std::this_thread::sleep_for(std::chrono::seconds(duration_sec));
                g_shutdown.store(true);
            });
        }

        // RPS thread — report combined recv+send stats
        std::thread rps_thread([&recv_workers, &send_helpers, &ring_workers]() {
            uint64_t prev_recv = 0, prev_sent = 0;
            while (!g_shutdown.load()) {
                std::this_thread::sleep_for(std::chrono::seconds(1));
                uint64_t total_recv = 0, total_sent = 0;
                for (auto& w : recv_workers) total_recv += w->packets_received.load();
                for (auto& w : ring_workers) { total_recv += w->packets_received.load(); total_sent += w->packets_sent.load(); }
                for (auto& w : send_helpers) total_sent += w->packets_sent.load();
                std::osyncstream(std::cout) << std::format(
                    "[RPS] recv={} send={}\n", total_recv - prev_recv, total_sent - prev_sent);
                prev_recv = total_recv;
                prev_sent = total_sent;
            }
        });

        while (!g_shutdown.load()) {
            std::this_thread::sleep_for(std::chrono::seconds(1));
        }

        if (rps_thread.joinable()) rps_thread.join();
        if (duration_thread.joinable()) duration_thread.join();

        std::osyncstream(std::cout) << "\nShutting down...\n";
        g_shutdown.store(true);

        // Wait for threads to finish
        for (auto& w : recv_workers) if (w->worker_thread.joinable()) w->worker_thread.join();
        for (auto& w : send_helpers) if (w->worker_thread.joinable()) w->worker_thread.join();
        for (auto& w : ring_workers) if (w->worker_thread.joinable()) w->worker_thread.join();

        // Print stats
        uint64_t total_recv = 0, total_sent = 0, total_br = 0, total_bs = 0;
        for (auto& w : recv_workers) { total_recv += w->packets_received.load(); total_br += w->bytes_received.load(); }
        for (auto& w : ring_workers) { total_recv += w->packets_received.load(); total_br += w->bytes_received.load();
                                       total_sent += w->packets_sent.load(); total_bs += w->bytes_sent.load(); }
        for (auto& w : send_helpers) { total_sent += w->packets_sent.load(); total_bs += w->bytes_sent.load(); }
        std::cout << std::format("\nFinal: recv={} sent={} bytes_recv={} bytes_sent={}\n",
                                 total_recv, total_sent, total_br, total_bs);

        // Cleanup SPSC queues
        for (auto* q : spsc_queues) SpscDestroy(q);
    }

    // ========== RIO MODE ==========
    else if (use_rio) {
        // Create a temporary socket to load the RIO function table.
        unique_socket probe_sock = create_rio_udp_socket(AF_INET);
        RIO_EXTENSION_FUNCTION_TABLE rio = load_rio_function_table(probe_sock.get());
        probe_sock.reset();

        std::vector<std::unique_ptr<rio_worker_context>> rio_workers;

        for (uint32_t wi = 0; wi < num_workers; ++wi) {
            uint32_t cpu_id = cpu_list[wi];
            for (int af : {AF_INET, AF_INET6}) {
                auto ctx = std::make_unique<rio_worker_context>();
                ctx->processor_id = cpu_id;
                ctx->socket = create_rio_udp_socket(af);
                set_socket_cpu_affinity(ctx->socket, static_cast<uint16_t>(cpu_id));
                set_socket_option(ctx->socket, SOL_SOCKET, SO_RCVBUF,
                                  reinterpret_cast<const char*>(&recvbuf), sizeof(recvbuf));
                set_socket_option(ctx->socket, SOL_SOCKET, SO_SNDBUF,
                                  reinterpret_cast<const char*>(&recvbuf), sizeof(recvbuf));
                bind_socket(ctx->socket, static_cast<uint16_t>(port), af);
                if (g_verbose.load())
                    std::osyncstream(std::cout)
                        << std::format("Created RIO socket for CPU {} ({})\n", cpu_id,
                                       af == AF_INET ? "IPv4" : "IPv6");
                rio_workers.push_back(std::move(ctx));
            }
        }

        if (rio_workers.empty()) {
            throw std::runtime_error("No RIO worker contexts created");
        }

        if (g_verbose.load() || rio_slots != RIO_DEFAULT_SLOTS)
            std::cout << std::format("RIO slots per socket: {}\n", rio_slots);

        // Start worker threads
        for (auto& ctx : rio_workers) {
            ctx->worker_thread = std::jthread(
                [&rio, ctx_ptr = ctx.get(), rio_slots](std::stop_token) {
                    rio_worker_thread_func(ctx_ptr, rio, g_shutdown, g_verbose.load(), rio_slots);
                });
        }

        std::osyncstream(std::cout) << std::format(
            "\nServer running on port {} (RIO mode). Press Ctrl+C to stop.\n\n", port);

        std::thread duration_thread;
        if (duration_sec > 0) {
            duration_thread = std::thread([duration_sec]() {
                std::this_thread::sleep_for(std::chrono::seconds(duration_sec));
                g_shutdown.store(true);
            });
        }

        std::thread rps_thread = create_rps_thread(rio_workers);

        while (!g_shutdown.load()) {
            std::this_thread::sleep_for(std::chrono::seconds(1));
        }

        if (rps_thread.joinable()) rps_thread.join();
        if (duration_thread.joinable()) duration_thread.join();

        std::osyncstream(std::cout) << "\nShutting down...\n";
        cleanup_workers(rio_workers);
        print_final_stats(rio_workers);

    } else {

    // ========== IOCP MODE (existing) ==========
    std::vector<std::unique_ptr<server_worker_context>> workers;

    // Helper to create and initialize a single worker context for a given CPU id.
    auto create_worker = [&](uint32_t cpu_id,
                             int address_family) -> std::unique_ptr<server_worker_context> {
        auto ctx = std::make_unique<server_worker_context>();
        ctx->processor_id = cpu_id;

        ctx->socket = create_udp_socket(address_family);

        set_socket_cpu_affinity(ctx->socket, static_cast<uint16_t>(cpu_id));

        // Increase socket buffers.
        set_socket_option(ctx->socket, SOL_SOCKET, SO_RCVBUF,
                          reinterpret_cast<const char*>(&recvbuf), sizeof(recvbuf));
        set_socket_option(ctx->socket, SOL_SOCKET, SO_SNDBUF,
                          reinterpret_cast<const char*>(&recvbuf), sizeof(recvbuf));

        // Bind socket to the requested port
        bind_socket(ctx->socket, static_cast<uint16_t>(port), address_family);

        // Create IOCP and associate socket
        ctx->iocp = create_iocp_and_associate(ctx->socket);

        if (g_verbose.load())
            std::osyncstream(std::cout)
                << std::format("Created socket and IOCP for CPU {}\n", cpu_id);
        return ctx;
    };

    for (uint32_t wi = 0; wi < num_workers; ++wi) {
        uint32_t cpu_id = cpu_list[wi];
        // Start one worker per address family per CPU
        workers.push_back(create_worker(cpu_id, AF_INET));
        workers.push_back(create_worker(cpu_id, AF_INET6));
    }

    if (workers.empty()) {
        throw std::runtime_error("No worker contexts created");
    }

    // Start worker threads
    for (auto& ctx : workers) {
        ctx->worker_thread = std::jthread(worker_thread_func, ctx.get());
    }

    std::osyncstream(std::cout) << std::format(
        "\nServer running on port {}. Press Ctrl+C to stop.\n\n", port);

    // Optional timed shutdown
    std::thread duration_thread;
    if (duration_sec > 0) {
        duration_thread = std::thread([duration_sec]() {
            std::this_thread::sleep_for(std::chrono::seconds(duration_sec));
            g_shutdown.store(true);
        });
    }

    // RPS printer thread
    std::thread rps_thread = create_rps_thread(workers);

    // Wait for shutdown signal (main thread sleeps while RPS thread runs)
    while (!g_shutdown.load()) {
        std::this_thread::sleep_for(std::chrono::seconds(1));
    }

    // Join the RPS thread so it exits cleanly before we teardown workers
    if (rps_thread.joinable()) rps_thread.join();

    // Join duration thread if running
    if (duration_thread.joinable()) duration_thread.join();

    std::osyncstream(std::cout) << "\nShutting down...\n";

    // Close IOCPs to wake up worker threads, then cleanup and print stats
    close_iocps(workers);
    cleanup_workers(workers);
    print_final_stats(workers);

    } // end IOCP mode

    cleanup_winsock();
    return 0;
} catch (const socket_exception& ex) {
    std::osyncstream(std::cerr) << std::format("Socket exception in main: {}\n", ex.what());
    return 1;
} catch (const std::exception& ex) {
    std::osyncstream(std::cerr) << std::format("Exception in main: {}\n", ex.what());
    return 1;
} catch (...) {
    std::osyncstream(std::cerr) << "Unknown exception in main\n";
    return 1;
}
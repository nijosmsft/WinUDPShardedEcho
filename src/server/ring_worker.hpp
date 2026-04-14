/**
 * @file ring_worker.hpp
 * @brief Socket Ring worker for the UDP echo server.
 *
 * Uses the afd.sys lock-free shared-memory ring for recv/send, bypassing
 * both IOCP and RIO overhead. No per-packet kernel transition on the recv
 * path (user polls CQ via atomic load), and sends are batched into a single
 * FlushSend IOCTL.
 *
 * @copyright Copyright (c) 2026 WinUDPShardedEcho Contributors
 * SPDX-License-Identifier: MIT
 */

#pragma once

#include "common/socket_utils.hpp"
#include "common/socket_ring.h"
#include "common/spsc_queue.h"

#include <atomic>
#include <cstdint>
#include <cstring>
#include <format>
#include <immintrin.h>
#include <iostream>
#include <syncstream>
#include <thread>
#include <vector>

/// Default number of ring slots per worker.
constexpr ULONG RING_DEFAULT_SLOTS = 512;

/// Default slot size (must hold largest expected datagram).
constexpr ULONG RING_DEFAULT_SLOT_SIZE = 2048;

/**
 * @brief Per-worker context for ring-based server processing.
 *
 * Same stats interface as server_worker_context / rio_worker_context so the
 * existing RPS printer, final stats, and cleanup templates work unchanged.
 */
struct ring_worker_context {
    uint32_t processor_id;
    unique_socket socket;
    SOCKET_RING ring{};        // Created before bind, used by worker thread
    std::jthread worker_thread;
    std::atomic<uint64_t> packets_received{0};
    std::atomic<uint64_t> packets_sent{0};
    std::atomic<uint64_t> bytes_received{0};
    std::atomic<uint64_t> bytes_sent{0};
    std::atomic<uint64_t> spsc_drops{0};
};

/**
 * @brief Ring worker thread entrypoint for the echo server.
 *
 * Creates a socket ring, then loops:
 *  1. Drain recv CQ (no syscall -- atomic load)
 *  2. For each recv: alloc send slot, copy payload, submit send SQE
 *  3. Return recv slots
 *  4. Flush sends (one IOCTL for entire batch)
 *  5. Arm + wait if CQ empty
 */
inline void ring_worker_thread_func(
    ring_worker_context* ctx,
    const std::atomic<bool>& shutdown_flag,
    bool verbose)
try {
    set_thread_affinity(ctx->processor_id);

    // Ring was already created in main() before bind.
    SOCKET_RING* ring = &ctx->ring;

    if (!SocketRingIsHealthy(ring)) {
        throw socket_exception(
            std::format("[CPU {}] Ring is not healthy at worker start", ctx->processor_id));
    }

    if (verbose) {
        std::osyncstream(std::cout)
            << std::format("[CPU {}] Ring worker started, {} recv slots, {}B each\n",
                           ctx->processor_id, ring->RecvSlotCount, ring->RecvSlotSize);
    }

    constexpr ULONG FLUSH_BATCH = 8;
    constexpr ULONG PAUSE_SPINS = 128;    // ~1us of _mm_pause between DPC batches
    constexpr ULONG MAX_IDLE_ROUNDS = 8;  // pause rounds before arm+wait
    const ULONG sendSlotSize = ring->SendSlotSize;  // cache to avoid hot-path struct read

    ULONG idle_rounds = 0;

    while (!shutdown_flag.load(std::memory_order_relaxed)) {
        uint64_t local_recv = 0, local_sent = 0;
        uint64_t local_bytes_recv = 0, local_bytes_sent = 0;
        ULONG batch_sends = 0;

        // 1. Check ring health first
        if (!SocketRingIsHealthy(ring)) {
            std::osyncstream(std::cerr)
                << std::format("[CPU {}] Ring error flags=0x{:x}, shutting down\n",
                               ctx->processor_id, (ULONG)ring->KernelCtrl->Flags);
            break;
        }

        // 2. Drain recv CQ — no syscall, just atomic loads.
        //    Defer shared-memory updates to end of batch.
        const SOCKET_RING_RECV_CQE* cqe;
        while ((cqe = SocketRingRecvPoll(ring)) != nullptr) {
            ULONG byte_count = cqe->ByteCount;
            local_recv++;
            local_bytes_recv += byte_count;

            if (byte_count > 0) {
                const unsigned char* recv_data = SocketRingRecvSlotPtr(ring, cqe);
                ULONG send_slot = SocketRingAllocSendSlot(ring);
                if (send_slot != SOCKET_RING_NO_SLOT) {
                    unsigned char* send_data = SocketRingSendSlotPtr(ring, send_slot);
                    ULONG copy_len = (byte_count <= sendSlotSize) ? byte_count : sendSlotSize;
                    memcpy(send_data, recv_data, copy_len);
                    SocketRingSubmitSend(ring, send_slot, copy_len, &cqe->SourceAddress);
                    local_sent++;
                    local_bytes_sent += copy_len;
                    batch_sends++;
                }
            }

            SocketRingReturnRecv(ring);

            // Flush sends periodically to keep pipeline flowing
            if (batch_sends >= FLUSH_BATCH) {
                SocketRingFlushSends(ring);
                batch_sends = 0;
                if (!SocketRingIsHealthy(ring)) {
                    std::osyncstream(std::cerr)
                        << std::format("[CPU {}] Ring error after flush, flags=0x{:x}\n",
                                       ctx->processor_id, (ULONG)ring->KernelCtrl->Flags);
                    goto ring_exit;
                }
            }
        }

        // 3. Flush remaining sends
        if (batch_sends > 0) {
            SocketRingFlushSends(ring);
        }

        // 4. Update counters and adaptive polling
        if (local_recv > 0) {
            ctx->packets_received.fetch_add(local_recv, std::memory_order_relaxed);
            ctx->packets_sent.fetch_add(local_sent, std::memory_order_relaxed);
            ctx->bytes_received.fetch_add(local_bytes_recv, std::memory_order_relaxed);
            ctx->bytes_sent.fetch_add(local_bytes_sent, std::memory_order_relaxed);
            idle_rounds = 0;
            // Just got data — loop back immediately, next DPC batch likely imminent
        } else {
            idle_rounds++;
            if (idle_rounds <= MAX_IDLE_ROUNDS) {
                // Short pause burst (~1us) to bridge inter-DPC gap.
                // Much cheaper than 20K YieldProcessor spins — fewer
                // cache-line reads of RecvCqTail, and _mm_pause hints
                // the CPU to save power on the spin.
                for (ULONG p = 0; p < PAUSE_SPINS; p++) {
                    _mm_pause();
                }
            } else {
                // Truly idle — arm notification and wait.
                HRESULT hr = SocketRingArm(ring);
                if (hr == S_FALSE) {
                    idle_rounds = 0;
                    continue;
                }
                if (FAILED(hr)) break;

                WaitForSingleObject(ring->Event, 50);
                idle_rounds = 0;
            }
        }
    }
ring_exit:

    // Dump ring state for debugging
    std::osyncstream(std::cerr) << std::format(
        "[CPU {}] exit: flags=0x{:x} cq_tail={} cq_head={} sq_head={} sq_tail={} free_tail={} free_head={}\n",
        ctx->processor_id,
        (ULONG)ring->KernelCtrl->Flags,
        (ULONG)ring->KernelCtrl->RecvCqTail,
        (ULONG)ring->UserCtrl->RecvCqHead,
        (ULONG)ring->KernelCtrl->SendSqHead,
        (ULONG)ring->UserCtrl->SendSqTail,
        (ULONG)ring->KernelCtrl->SendFreeTail,
        (ULONG)ring->UserCtrl->SendFreeHead);

    SocketRingDestroy(ring);

    if (verbose) {
        std::osyncstream(std::cout) << std::format(
            "[CPU {}] Ring worker shutting down. Stats: recv={}, sent={}, "
            "bytes_recv={}, bytes_sent={}\n",
            ctx->processor_id, ctx->packets_received.load(), ctx->packets_sent.load(),
            ctx->bytes_received.load(), ctx->bytes_sent.load());
    }
} catch (const std::exception& ex) {
    std::osyncstream(std::cerr) << std::format("[CPU {}] Ring worker exception: {}\n",
                                               ctx->processor_id, ex.what());
} catch (...) {
    std::osyncstream(std::cerr) << std::format("[CPU {}] Ring worker unknown exception\n",
                                               ctx->processor_id);
}

// =======================================================================
// Hybrid NUMA mode: recv-only worker + send helper
// =======================================================================

/**
 * @brief Context for a send helper thread on the remote NUMA node.
 */
struct send_helper_context {
    uint32_t processor_id;           // Node 0 CPU
    unique_socket socket;            // Separate socket for sending
    SOCKET_RING ring{};              // Separate ring for send path
    SPSC_QUEUE* spsc{nullptr};       // Shared with recv worker (allocated on this node)
    std::jthread worker_thread;
    std::atomic<uint64_t> packets_sent{0};
    std::atomic<uint64_t> bytes_sent{0};
};

/**
 * @brief Recv-only worker on NIC-local NUMA node.
 *
 * Polls recv CQ, copies payload+metadata into SPSC queue for the paired
 * send helper on the remote node. Does NO send work — frees DPC budget.
 */
inline void recv_only_worker_func(
    ring_worker_context* ctx,
    SPSC_QUEUE* spsc,
    const std::atomic<bool>& shutdown_flag,
    bool verbose)
try {
    set_thread_affinity(ctx->processor_id);
    SOCKET_RING* ring = &ctx->ring;

    if (verbose) {
        std::osyncstream(std::cout) << std::format(
            "[CPU {}] Recv-only worker started\n", ctx->processor_id);
    }

    constexpr ULONG PAUSE_SPINS = 128;
    constexpr ULONG MAX_IDLE_ROUNDS = 8;
    ULONG idle_rounds = 0;

    while (!shutdown_flag.load(std::memory_order_relaxed)) {
        if (!SocketRingIsHealthy(ring)) break;

        uint64_t local_recv = 0, local_bytes = 0, local_drops = 0;
        const SOCKET_RING_RECV_CQE* cqe;

        while ((cqe = SocketRingRecvPoll(ring)) != nullptr) {
            ULONG byte_count = cqe->ByteCount;
            local_recv++;
            local_bytes += byte_count;

            if (byte_count > 0) {
                const unsigned char* data = SocketRingRecvSlotPtr(ring, cqe);
                if (!SpscTryEnqueue(spsc, byte_count, &cqe->SourceAddress, data)) {
                    local_drops++;
                }
            }

            SocketRingReturnRecv(ring);
        }

        if (local_recv > 0) {
            ctx->packets_received.fetch_add(local_recv, std::memory_order_relaxed);
            ctx->bytes_received.fetch_add(local_bytes, std::memory_order_relaxed);
            if (local_drops > 0) {
                ctx->spsc_drops.fetch_add(local_drops, std::memory_order_relaxed);
            }
            idle_rounds = 0;
        } else {
            idle_rounds++;
            if (idle_rounds <= MAX_IDLE_ROUNDS) {
                for (ULONG p = 0; p < PAUSE_SPINS; p++) _mm_pause();
            } else {
                HRESULT hr = SocketRingArm(ring);
                if (hr == S_FALSE) { idle_rounds = 0; continue; }
                if (FAILED(hr)) break;
                WaitForSingleObject(ring->Event, 50);
                idle_rounds = 0;
            }
        }
    }

    SocketRingDestroy(ring);
    if (verbose) {
        std::osyncstream(std::cout) << std::format(
            "[CPU {}] Recv-only worker done, recv={}\n",
            ctx->processor_id, ctx->packets_received.load());
    }
} catch (const std::exception& ex) {
    std::osyncstream(std::cerr) << std::format("[CPU {}] Recv worker exception: {}\n",
                                               ctx->processor_id, ex.what());
}

/**
 * @brief Send helper on remote NUMA node.
 *
 * Polls SPSC queue for packets from the paired recv worker, copies payload
 * to local send slot, submits via its own socket ring, flushes in batches.
 */
inline void send_helper_func(
    send_helper_context* ctx,
    const std::atomic<bool>& shutdown_flag,
    bool verbose)
try {
    set_thread_affinity(ctx->processor_id);
    SOCKET_RING* ring = &ctx->ring;
    SPSC_QUEUE* spsc = ctx->spsc;

    if (verbose) {
        std::osyncstream(std::cout) << std::format(
            "[CPU {}] Send helper started\n", ctx->processor_id);
    }

    constexpr ULONG FLUSH_BATCH = 8;
    constexpr ULONG PAUSE_SPINS = 128;
    constexpr ULONG MAX_IDLE_ROUNDS = 16;
    const ULONG sendSlotSize = ring->SendSlotSize;
    ULONG idle_rounds = 0;

    while (!shutdown_flag.load(std::memory_order_relaxed)) {
        if (!SocketRingIsHealthy(ring)) break;

        uint64_t local_sent = 0, local_bytes = 0;
        ULONG batch_sends = 0;

        const SPSC_ENTRY* entry;
        while ((entry = SpscPeek(spsc)) != nullptr) {
            ULONG send_slot = SocketRingAllocSendSlot(ring);
            if (send_slot == SOCKET_RING_NO_SLOT) {
                // No free send slots — flush and retry
                if (batch_sends > 0) {
                    SocketRingFlushSends(ring);
                    batch_sends = 0;
                }
                send_slot = SocketRingAllocSendSlot(ring);
                if (send_slot == SOCKET_RING_NO_SLOT) break;
            }

            unsigned char* send_data = SocketRingSendSlotPtr(ring, send_slot);
            ULONG copy_len = (entry->ByteCount <= sendSlotSize) ? entry->ByteCount : sendSlotSize;
            memcpy(send_data, entry->Payload, copy_len);
            SocketRingSubmitSend(ring, send_slot, copy_len, &entry->SrcAddr);
            local_sent++;
            local_bytes += copy_len;
            batch_sends++;

            SpscConsume(spsc);

            if (batch_sends >= FLUSH_BATCH) {
                SocketRingFlushSends(ring);
                batch_sends = 0;
            }
        }

        if (batch_sends > 0) {
            SocketRingFlushSends(ring);
        }

        if (local_sent > 0) {
            ctx->packets_sent.fetch_add(local_sent, std::memory_order_relaxed);
            ctx->bytes_sent.fetch_add(local_bytes, std::memory_order_relaxed);
            idle_rounds = 0;
        } else {
            idle_rounds++;
            if (idle_rounds <= MAX_IDLE_ROUNDS) {
                for (ULONG p = 0; p < PAUSE_SPINS; p++) _mm_pause();
            } else {
                // Arm + wait: producer will signal only when armed
                WriteRelease(&spsc->Armed, 1);
                MemoryBarrier();
                // Re-check after arming (avoid lost-wake race)
                if (SpscAvailable(spsc) > 0) {
                    InterlockedExchange(&spsc->Armed, 0);
                } else {
                    WaitForSingleObject(spsc->NotifyEvent, 50);
                }
                idle_rounds = 0;
            }
        }
    }

    SocketRingDestroy(ring);
    if (verbose) {
        std::osyncstream(std::cout) << std::format(
            "[CPU {}] Send helper done, sent={}\n",
            ctx->processor_id, ctx->packets_sent.load());
    }
} catch (const std::exception& ex) {
    std::osyncstream(std::cerr) << std::format("[CPU {}] Send helper exception: {}\n",
                                               ctx->processor_id, ex.what());
}

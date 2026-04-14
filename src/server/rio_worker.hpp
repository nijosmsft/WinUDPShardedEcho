/**
 * @file rio_worker.hpp
 * @brief RIO (Registered I/O) worker for the UDP echo server.
 *
 * Provides a high-performance alternative to the IOCP path by using
 * pre-registered buffers and user-mode completion queues. Eliminates
 * per-packet MmProbeAndLockPages overhead and kernel transitions on
 * the completion path.
 *
 * @copyright Copyright (c) 2025 WinUDPShardedEcho Contributors
 * SPDX-License-Identifier: MIT
 */

#pragma once

#include "common/socket_utils.hpp"

#include <atomic>
#include <cstdint>
#include <cstring>
#include <format>
#include <iostream>
#include <memory>
#include <syncstream>
#include <thread>
#include <vector>

/// Default number of RIO slots (concurrent recv+send operations) per worker.
constexpr ULONG RIO_DEFAULT_SLOTS = 512;

/// Maximum datagram size for RIO buffers.
constexpr ULONG RIO_BUFFER_SIZE = 2048;

/// Size of the address buffer (SOCKADDR_INET = 28 bytes, padded to 32).
constexpr ULONG RIO_ADDR_SIZE = 32;

/// Size of one slot in the registered buffer: payload + address.
constexpr ULONG RIO_SLOT_SIZE = RIO_BUFFER_SIZE + RIO_ADDR_SIZE;

/// Maximum completions to dequeue per poll iteration.
constexpr ULONG RIO_CQ_BATCH = 256;

/**
 * @brief Per-worker context for RIO-based server processing.
 *
 * Same stats interface as server_worker_context (IOCP) so the existing
 * RPS printer, final stats, and cleanup templates work unchanged.
 */
struct rio_worker_context {
    uint32_t processor_id;
    unique_socket socket;
    std::jthread worker_thread;
    std::atomic<uint64_t> packets_received{0};
    std::atomic<uint64_t> packets_sent{0};
    std::atomic<uint64_t> bytes_received{0};
    std::atomic<uint64_t> bytes_sent{0};
};

/**
 * @brief Load the RIO extension function table from a socket.
 *
 * Must be called once per process on any RIO-capable socket. The returned
 * table is valid for the lifetime of the Winsock library.
 */
inline RIO_EXTENSION_FUNCTION_TABLE load_rio_function_table(SOCKET s) {
    RIO_EXTENSION_FUNCTION_TABLE rio{};
    rio.cbSize = sizeof(rio);
    GUID id = WSAID_MULTIPLE_RIO;
    DWORD bytes = 0;
    int rc = WSAIoctl(s, SIO_GET_MULTIPLE_EXTENSION_FUNCTION_POINTER,
                      &id, sizeof(id), &rio, sizeof(rio), &bytes, nullptr, nullptr);
    if (rc == SOCKET_ERROR) {
        throw socket_exception(
            std::format("Failed to load RIO function table: {}", get_last_error_message()));
    }
    return rio;
}

/**
 * @brief Create a UDP socket with WSA_FLAG_REGISTERED_IO.
 */
inline unique_socket create_rio_udp_socket(int family = AF_INET) {
    int af = (family == AF_INET6) ? AF_INET6 : AF_INET;
    DWORD flags = WSA_FLAG_REGISTERED_IO;
    SOCKET raw = WSASocketW(af, SOCK_DGRAM, IPPROTO_UDP, nullptr, 0, flags);
    if (raw == INVALID_SOCKET) {
        throw socket_exception(
            std::format("WSASocket (RIO) failed: {}", get_last_error_message()));
    }
    return unique_socket(raw);
}

/**
 * @brief RIO worker thread entrypoint for the echo server.
 *
 * Creates a RIO request queue with event-based completion, registers a
 * contiguous buffer region, pre-posts receives, and waits for completions
 * via an auto-reset event. Received datagrams are echoed back by posting
 * a send with the same slot (payload + remote address already in place).
 */
inline void rio_worker_thread_func(
    rio_worker_context* ctx,
    const RIO_EXTENSION_FUNCTION_TABLE& rio,
    const std::atomic<bool>& shutdown_flag,
    bool verbose,
    ULONG rio_slots = RIO_DEFAULT_SLOTS)
try {
    set_thread_affinity(ctx->processor_id);

    const ULONG RIO_CQ_SIZE = rio_slots;

    // --- Separate recv and send completion queues ---
    // Recv CQ: event-notified, wakes the worker when packets arrive.
    // Send CQ: no notification, polled inline after processing recvs.
    // Separating them eliminates spinlock contention between the NIC recv
    // DPC and the TX completion DPC in afd.sys (they each have their own lock).
    HANDLE recv_cq_event = CreateEventW(nullptr, FALSE, FALSE, nullptr);  // auto-reset
    if (!recv_cq_event) {
        throw socket_exception(
            std::format("[CPU {}] CreateEvent failed for RIO recv CQ", ctx->processor_id));
    }

    RIO_NOTIFICATION_COMPLETION recv_notify{};
    recv_notify.Type = RIO_EVENT_COMPLETION;
    recv_notify.Event.EventHandle = recv_cq_event;
    recv_notify.Event.NotifyReset = TRUE;

    RIO_CQ recv_cq = rio.RIOCreateCompletionQueue(RIO_CQ_SIZE, &recv_notify);
    if (recv_cq == RIO_INVALID_CQ) {
        CloseHandle(recv_cq_event);
        throw socket_exception(
            std::format("[CPU {}] RIOCreateCompletionQueue (recv) failed: {}",
                        ctx->processor_id, get_last_error_message()));
    }

    // Send CQ: no notification — polled by the worker after processing recvs.
    RIO_CQ send_cq = rio.RIOCreateCompletionQueue(RIO_CQ_SIZE, nullptr);
    if (send_cq == RIO_INVALID_CQ) {
        rio.RIOCloseCompletionQueue(recv_cq);
        CloseHandle(recv_cq_event);
        throw socket_exception(
            std::format("[CPU {}] RIOCreateCompletionQueue (send) failed: {}",
                        ctx->processor_id, get_last_error_message()));
    }

    // --- Request queue ---
    RIO_RQ rq = rio.RIOCreateRequestQueue(
        ctx->socket.get(),
        rio_slots,  // max outstanding receives
        1,          // max recv data buffers per op
        rio_slots,  // max outstanding sends
        1,          // max send data buffers per op
        recv_cq,    // recv CQ (event-notified)
        send_cq,    // send CQ (polled, separate lock)
        nullptr     // socket context (we use RequestContext instead)
    );
    if (rq == RIO_INVALID_RQ) {
        throw socket_exception(
            std::format("[CPU {}] RIOCreateRequestQueue failed: {}",
                        ctx->processor_id, get_last_error_message()));
    }

    // --- Allocate and register buffer ---
    // Layout per slot: [payload: RIO_BUFFER_SIZE][address: RIO_ADDR_SIZE]
    SIZE_T total_size = static_cast<SIZE_T>(rio_slots) * RIO_SLOT_SIZE;
    char* base = static_cast<char*>(
        VirtualAlloc(nullptr, total_size, MEM_COMMIT | MEM_RESERVE, PAGE_READWRITE));
    if (!base) {
        throw socket_exception(
            std::format("[CPU {}] VirtualAlloc failed for RIO buffer", ctx->processor_id));
    }

    RIO_BUFFERID buf_id = rio.RIORegisterBuffer(base, static_cast<DWORD>(total_size));
    if (buf_id == RIO_INVALID_BUFFERID) {
        VirtualFree(base, 0, MEM_RELEASE);
        throw socket_exception(
            std::format("[CPU {}] RIORegisterBuffer failed: {}",
                        ctx->processor_id, get_last_error_message()));
    }

    // --- Build per-slot descriptors ---
    struct rio_slot {
        RIO_BUF data_buf;   // payload region
        RIO_BUF addr_buf;   // remote address region
    };

    std::vector<rio_slot> slots(rio_slots);
    for (ULONG i = 0; i < rio_slots; ++i) {
        ULONG offset = i * RIO_SLOT_SIZE;
        slots[i].data_buf.BufferId = buf_id;
        slots[i].data_buf.Offset = offset;
        slots[i].data_buf.Length = RIO_BUFFER_SIZE;

        slots[i].addr_buf.BufferId = buf_id;
        slots[i].addr_buf.Offset = offset + RIO_BUFFER_SIZE;
        slots[i].addr_buf.Length = RIO_ADDR_SIZE;
    }

    // Track slot state: false = posted as recv, true = posted as send.
    // Slot index is passed as RequestContext.
    enum class slot_state : uint8_t { idle, recv_pending, send_pending };
    std::vector<slot_state> states(rio_slots, slot_state::idle);

    // --- Post initial receives ---
    for (ULONG i = 0; i < rio_slots; ++i) {
        BOOL ok = rio.RIOReceiveEx(
            rq,
            &slots[i].data_buf, 1,
            nullptr,             // local address (not needed)
            &slots[i].addr_buf,  // remote address (filled on completion)
            nullptr, nullptr, 0,
            reinterpret_cast<void*>(static_cast<uintptr_t>(i))  // RequestContext = slot index
        );
        if (!ok) {
            throw socket_exception(
                std::format("[CPU {}] RIOReceiveEx (initial) failed: {}",
                            ctx->processor_id, get_last_error_message()));
        }
        states[i] = slot_state::recv_pending;
    }

    // Arm the recv CQ notification so the event fires on the first recv completion.
    INT notifyResult = rio.RIONotify(recv_cq);
    if (notifyResult != ERROR_SUCCESS) {
        CloseHandle(recv_cq_event);
        throw socket_exception(
            std::format("[CPU {}] RIONotify (initial) failed: {}",
                        ctx->processor_id, notifyResult));
    }

    if (verbose) {
        std::osyncstream(std::cout)
            << std::format("[CPU {}] RIO worker started, {} slots, buffer {}KB\n",
                           ctx->processor_id, rio_slots, total_size / 1024);
    }

    // --- Event-driven completion loop ---
    RIORESULT results[RIO_CQ_BATCH];

    // Helper: drain send CQ and recycle completed send slots back to recv.
    auto drain_send_cq = [&](uint64_t& local_recv, uint64_t& local_bytes_recv) {
        RIORESULT send_results[RIO_CQ_BATCH];
        for (;;) {
            ULONG count = rio.RIODequeueCompletion(send_cq, send_results, RIO_CQ_BATCH);
            if (count == 0) break;
            if (count == RIO_CORRUPT_CQ) return false;

            for (ULONG i = 0; i < count; ++i) {
                ULONG slot_idx = static_cast<ULONG>(
                    reinterpret_cast<uintptr_t>((void*)send_results[i].RequestContext));
                if (slot_idx >= rio_slots) continue;

                // Send completed — recycle slot back to recv
                slots[slot_idx].data_buf.Length = RIO_BUFFER_SIZE;
                rio.RIOReceiveEx(
                    rq, &slots[slot_idx].data_buf, 1,
                    nullptr, &slots[slot_idx].addr_buf,
                    nullptr, nullptr, 0,
                    reinterpret_cast<void*>(static_cast<uintptr_t>(slot_idx)));
                states[slot_idx] = slot_state::recv_pending;
            }
        }
        return true;
    };

    while (!shutdown_flag.load(std::memory_order_relaxed)) {
        // Wait for recv completions (1s timeout for shutdown check)
        DWORD wait = WaitForSingleObject(recv_cq_event, 1000);
        if (wait == WAIT_TIMEOUT) {
            // Even on timeout, drain send CQ to recycle slots
            uint64_t dummy_recv = 0, dummy_bytes = 0;
            drain_send_cq(dummy_recv, dummy_bytes);
            continue;
        }
        if (wait != WAIT_OBJECT_0) break;

        uint64_t local_recv = 0, local_sent = 0;
        uint64_t local_bytes_recv = 0, local_bytes_sent = 0;

        // 1. Drain recv CQ — process incoming packets and post echo sends
        for (;;) {
            ULONG count = rio.RIODequeueCompletion(recv_cq, results, RIO_CQ_BATCH);
            if (count == 0) break;

            if (count == RIO_CORRUPT_CQ) {
                std::osyncstream(std::cerr)
                    << std::format("[CPU {}] RIO_CORRUPT_CQ (recv)!\n", ctx->processor_id);
                goto shutdown;
            }

            for (ULONG i = 0; i < count; ++i) {
                ULONG slot_idx = static_cast<ULONG>(
                    reinterpret_cast<uintptr_t>((void*)results[i].RequestContext));
                ULONG bytes = results[i].BytesTransferred;

                if (slot_idx >= rio_slots) continue;

                local_recv++;
                local_bytes_recv += bytes;

                if (bytes > 0) {
                    slots[slot_idx].data_buf.Length = bytes;
                    BOOL ok = rio.RIOSendEx(
                        rq,
                        &slots[slot_idx].data_buf, 1,
                        nullptr,
                        &slots[slot_idx].addr_buf,
                        nullptr, nullptr, 0,
                        reinterpret_cast<void*>(static_cast<uintptr_t>(slot_idx))
                    );
                    if (ok) {
                        states[slot_idx] = slot_state::send_pending;
                        local_sent++;
                        local_bytes_sent += bytes;
                    } else {
                        // Send failed — re-post as recv
                        slots[slot_idx].data_buf.Length = RIO_BUFFER_SIZE;
                        rio.RIOReceiveEx(
                            rq, &slots[slot_idx].data_buf, 1,
                            nullptr, &slots[slot_idx].addr_buf,
                            nullptr, nullptr, 0,
                            reinterpret_cast<void*>(static_cast<uintptr_t>(slot_idx)));
                        states[slot_idx] = slot_state::recv_pending;
                    }
                } else {
                    // Zero-byte recv — re-post
                    slots[slot_idx].data_buf.Length = RIO_BUFFER_SIZE;
                    rio.RIOReceiveEx(
                        rq, &slots[slot_idx].data_buf, 1,
                        nullptr, &slots[slot_idx].addr_buf,
                        nullptr, nullptr, 0,
                        reinterpret_cast<void*>(static_cast<uintptr_t>(slot_idx)));
                    states[slot_idx] = slot_state::recv_pending;
                }
            }
        }

        // 2. Drain send CQ — recycle completed sends back to recv slots
        if (!drain_send_cq(local_recv, local_bytes_recv)) {
            std::osyncstream(std::cerr)
                << std::format("[CPU {}] RIO_CORRUPT_CQ (send)!\n", ctx->processor_id);
            goto shutdown;
        }

        // Flush batched counters.
        if (local_recv > 0)
            ctx->packets_received.fetch_add(local_recv, std::memory_order_relaxed);
        if (local_sent > 0)
            ctx->packets_sent.fetch_add(local_sent, std::memory_order_relaxed);
        if (local_bytes_recv > 0)
            ctx->bytes_received.fetch_add(local_bytes_recv, std::memory_order_relaxed);
        if (local_bytes_sent > 0)
            ctx->bytes_sent.fetch_add(local_bytes_sent, std::memory_order_relaxed);

        // Re-arm recv CQ notification.
        rio.RIONotify(recv_cq);
    }
shutdown:

    // Cleanup
    rio.RIOCloseCompletionQueue(recv_cq);
    rio.RIOCloseCompletionQueue(send_cq);
    CloseHandle(recv_cq_event);
    rio.RIODeregisterBuffer(buf_id);
    VirtualFree(base, 0, MEM_RELEASE);

    if (verbose) {
        std::osyncstream(std::cout) << std::format(
            "[CPU {}] RIO worker shutting down. Stats: recv={}, sent={}, "
            "bytes_recv={}, bytes_sent={}\n",
            ctx->processor_id, ctx->packets_received.load(), ctx->packets_sent.load(),
            ctx->bytes_received.load(), ctx->bytes_sent.load());
    }
} catch (const std::exception& ex) {
    std::osyncstream(std::cerr) << std::format("[CPU {}] RIO worker exception: {}\n",
                                               ctx->processor_id, ex.what());
} catch (...) {
    std::osyncstream(std::cerr) << std::format("[CPU {}] RIO worker unknown exception\n",
                                               ctx->processor_id);
}

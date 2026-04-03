/**
 * @file socket_utils.hpp
 * @brief Cross-cutting Win32 socket utilities and IOCP helpers used by the demo.
 *
 * This header provides small helpers and types for creating UDP sockets,
 * posting overlapped operations and interacting with IO Completion Ports
 * (IOCP) on Windows. It also defines packet framing constants used by the
 * echo server/client.
 *
 * @copyright Copyright (c) 2025 WinUDPShardedEcho Contributors
 * SPDX-License-Identifier: MIT
 */

#pragma once

#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
// clang-format off -- to keep the include order
#include <winsock2.h>
// clang-format on

#include <mswsock.h>
#include <wil/resource.h>
#include <windows.h>
#include <ws2tcpip.h>

#include <atomic>
#include <cstdint>
#include <format>
#include <functional>
#include <iostream>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

// Packet header for tracking sequence numbers
#pragma pack(push, 1)
/**
 * @brief Packet framing header prepended to each UDP payload.
 *
 * The header includes a 64-bit sequence number and a 64-bit timestamp in
 * nanoseconds. It is packed to avoid padding between fields.
 */
struct packet_header {
    /// Monotonic sequence number assigned by sender.
    uint64_t sequence_number;
    /// Sender timestamp in nanoseconds when the packet was created.
    uint64_t timestamp_ns;
};
#pragma pack(pop)

/// Maximum UDP payload size (practical limit for IPv4/IPv6 datagrams).
constexpr size_t MAX_PACKET_SIZE = 65507;  // Max UDP payload size
/// Size of the packet header defined above.
constexpr size_t HEADER_SIZE = sizeof(packet_header);
/// Maximum application payload size after subtracting the header.
constexpr size_t MAX_PAYLOAD_SIZE = MAX_PACKET_SIZE - HEADER_SIZE;

// Shared configuration constants
/// Number of simultaneous outstanding asynchronous I/O operations per socket.
constexpr size_t OUTSTANDING_OPS = 64;  // Number of outstanding I/O operations per socket
/// Timeout in milliseconds used when polling an IOCP for events.
constexpr DWORD IOCP_TIMEOUT_MS = 10;  // IOCP polling timeout in milliseconds
/// Timeout used specifically during shutdown checks on the IOCP.
constexpr DWORD IOCP_SHUTDOWN_TIMEOUT_MS = 1000;  // IOCP timeout for shutdown check

/**
 * @brief Operation type stored in the per-I/O context to indicate whether
 * the overlapped operation was a receive or a send.
 */
enum class io_operation_type { recv, send };

// Define RAII wrapper for SOCKET
using unique_socket = wil::unique_socket;

using unique_iocp = wil::unique_handle;

using unique_event = wil::unique_handle;

/**
 * @brief Exception type thrown on socket-related failures.
 */
class socket_exception : public std::runtime_error {
   public:
    explicit socket_exception(const std::string& message) : std::runtime_error(message) {}
};

/**
 * @brief Overlapped context extended with additional metadata for IOCP.
 *
 * Instances of `io_context` are allocated per outstanding operation and
 * posted to Winsock APIs. They embed a `WSABUF` and backing buffer, the
 * remote peer address storage and an `io_operation_type` to disambiguate
 * completion handling.
 */
struct io_context : OVERLAPPED {
    /// Operation type (recv or send).
    io_operation_type operation;
    /// WSABUF pointing at the `buffer` storage.
    WSABUF wsa_buf;
    /// Backing storage for the packet (includes header + payload).
    std::vector<char> buffer;
    /// Storage for the remote peer address.
    sockaddr_storage remote_addr;
    /// Length of the remote address in bytes.
    int remote_addr_len;

    io_context()
        : OVERLAPPED{}, operation{io_operation_type::recv}, remote_addr_len{sizeof(remote_addr)} {
        buffer.resize(MAX_PACKET_SIZE);
        wsa_buf.buf = buffer.data();
        wsa_buf.len = static_cast<ULONG>(buffer.size());
        std::memset(&remote_addr, 0, sizeof(remote_addr));
    }
};

/**
 * @name Winsock lifecycle
 * Helper functions to initialize and cleanup the Winsock stack.
 */
//@{
/// Initialize Winsock. Must be called before socket operations.
void initialize_winsock();

/// Cleanup Winsock. Call during shutdown to release resources.
void cleanup_winsock();
//@}

/**
 * @brief Create a UDP socket for the specified address family.
 *
 * @param family Address family (AF_INET or AF_INET6). Defaults to AF_INET.
 * @return A RAII `unique_socket` owning the created SOCKET.
 */
unique_socket create_udp_socket(int family = AF_INET);

/**
 * @brief Set the CPU affinity for a socket (Windows SIO_CPU_AFFINITY).
 *
 * @param sock The socket to configure.
 * @param processor_id Logical processor index to bind the socket to.
 */
void set_socket_cpu_affinity(const unique_socket& sock, uint16_t processor_id);

/**
 * @brief Create an unassociated IO Completion Port (IOCP).
 * @return A `unique_iocp` handle for the created IOCP.
 */
unique_iocp create_iocp();

/**
 * @brief Create an IOCP and associate a socket with it.
 *
 * Convenience helper that creates an IOCP and associates `sock` so the
 * application can begin posting asynchronous operations and receive
 * completions via the IOCP.
 */
unique_iocp create_iocp_and_associate(const unique_socket& sock);

/**
 * @brief Associate an existing socket with an existing IOCP.
 *
 * @param sock Socket to associate.
 * @param iocp IOCP handle to associate with.
 * @param completion_key Completion key (typically used to identify socket/thread).
 */
void associate_socket_with_iocp(const unique_socket& sock, unique_iocp& iocp,
                                ULONG_PTR completion_key);

/**
 * @brief Wrapper around SetFileCompletionNotificationModes that throws on failure.
 *
 * @param handle File handle to set completion notification modes on.
 * @param flags Flags passed to SetFileCompletionNotificationModes (default: skip
 *              completion port on success).
 * @throws socket_exception on failure.
 */
void set_file_completion_notification_modes(
    HANDLE handle,
    UCHAR flags = FILE_SKIP_SET_EVENT_ON_HANDLE | FILE_SKIP_COMPLETION_PORT_ON_SUCCESS);

/**
 * @brief Set the current thread's processor affinity.
 *
 * This is used by worker threads that should be pinned to a specific CPU.
 */
void set_thread_affinity(uint32_t processor_id);

/**
 * @brief Query the number of logical processors available on the system.
 */
uint32_t get_processor_count();

/**
 * @brief Parse a comma-separated string of CPU IDs into a set.
 *
 * Example: "0,5,41" returns {0, 5, 41}.
 * Empty or whitespace-only input returns an empty set.
 */
std::set<uint32_t> parse_cpu_set(const std::string& csv);

/**
 * @brief Build a list of CPU IDs to use, excluding ignored CPUs.
 *
 * @param num_processors Total logical processors on the system.
 * @param num_workers Desired number of workers (0 means all available after filtering).
 * @param ignore_cpus Set of CPU IDs to skip.
 * @param cpu_base Starting CPU ID (only CPUs >= cpu_base are considered). Default 0.
 * @return Vector of CPU IDs to use.
 */
std::vector<uint32_t> build_cpu_list(uint32_t num_processors, uint32_t num_workers,
                                     const std::set<uint32_t>& ignore_cpus,
                                     uint32_t cpu_base = 0);

/**
 * @brief Bind a UDP socket to the given port and address family.
 *
 * When @p local_ip is non-empty the socket is bound to that specific local
 * address instead of INADDR_ANY / in6addr_any.
 *
 * Throws `socket_exception` on failure.
 */
void bind_socket(const unique_socket& sock, uint16_t port, int family = AF_INET,
                const std::string& local_ip = "");

/**
 * @brief Helper around `setsockopt` that throws `socket_exception` on error.
 */
void set_socket_option(const unique_socket& sock, int level, int optname, const char* optval,
                       int optlen);

/**
 * @brief Post an asynchronous receive (WSARecvFrom) using the provided context.
 *
 * @param[out] out_bytes If non-null and the operation completes synchronously,
 *             receives the number of bytes transferred.
 * @return `true` when the operation completed synchronously (no IOCP
 *         completion will be posted), `false` when pending or on error.
 */
bool post_recv(const unique_socket& sock, io_context* ctx, DWORD* out_bytes = nullptr);

/**
 * @brief Post an asynchronous send (WSASendTo) using the provided context.
 *
 * The `data` pointer is copied into the `ctx->buffer` prior to posting.
 *
 * @param[out] out_bytes If non-null and the operation completes synchronously,
 *             receives the number of bytes transferred.
 * @return `true` when the operation completed synchronously, `false` when pending.
 */
bool post_send(const unique_socket& sock, io_context* ctx, const char* data, size_t len,
               const sockaddr* dest_addr, int dest_addr_len, DWORD* out_bytes = nullptr);

/**
 * @brief Post an asynchronous send (WSASendTo) using data already in `ctx->buffer`.
 *
 * Unlike `post_send`, this does not copy data — the buffer is assumed to already
 * contain the payload to send.
 *
 * @param[out] out_bytes If non-null and the operation completes synchronously,
 *             receives the number of bytes transferred.
 * @return `true` when the operation completed synchronously, `false` when pending.
 */
bool post_send_inplace(const unique_socket& sock, io_context* ctx, size_t len,
                       const sockaddr* dest_addr, int dest_addr_len, DWORD* out_bytes = nullptr);

/**
 * @brief Synchronously send a UDP datagram using `sendto`.
 *
 * Returns number of bytes sent on success, or throws socket_exception on error.
 */
int send_sync(const unique_socket& sock, const char* data, size_t len, const sockaddr* dest_addr,
              int dest_addr_len);

/**
 * @brief Return a monotonic timestamp in nanoseconds.
 */
uint64_t get_timestamp_ns();

/**
 * @brief Return the local socket address (sockname) for a socket.
 *
 * @return Pair of `sockaddr_storage` and length; throws on error.
 */
std::pair<sockaddr_storage, int> get_socket_name(const unique_socket& sock);

/**
 * @brief Format the last Win32 socket error into a human-readable string.
 */
std::string get_last_error_message();

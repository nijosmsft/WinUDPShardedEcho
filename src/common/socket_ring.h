/*
 * socket_ring.h — User-mode API for the afd.sys Socket Ring.
 *
 * Lock-free shared-memory ring for high-PPS UDP recv/send.
 * Single header, no dependencies beyond Windows SDK.
 *
 * Usage:
 *   1. Create a UDP socket, bind, set SIO_CPU_AFFINITY
 *   2. SocketRingCreate(&ring, sock, recvSlots, recvSlotSize, sendSlots, sendSlotSize)
 *   3. Loop:
 *      a. Drain recv CQ with SocketRingRecvPoll / SocketRingRecvSlotPtr
 *      b. Return recv slots with SocketRingReturnRecv
 *      c. Allocate send slots, write responses, submit with SocketRingSubmitSend
 *      d. SocketRingFlushSends (one syscall per batch)
 *      e. SocketRingArm + WaitForSingleObject if CQ empty
 *   4. SocketRingDestroy(&ring)
 */

#pragma once

#ifndef SOCKET_RING_H
#define SOCKET_RING_H

#include <winsock2.h>
#include <ws2ipdef.h>
#include <mswsock.h>
#include <windows.h>
#include <winternl.h>
#include <assert.h>
#include <string.h>
#include <intsafe.h>

/* NtDeviceIoControlFile - bypass Winsock to talk directly to afd.sys */
typedef NTSTATUS (NTAPI *PFN_NtDeviceIoControlFile)(
    HANDLE FileHandle,
    HANDLE Event,
    PIO_APC_ROUTINE ApcRoutine,
    PVOID ApcContext,
    PIO_STATUS_BLOCK IoStatusBlock,
    ULONG IoControlCode,
    PVOID InputBuffer,
    ULONG InputBufferLength,
    PVOID OutputBuffer,
    ULONG OutputBufferLength
    );

#ifdef __cplusplus
extern "C" {
#endif

/* =====================================================================
 * Shared memory structures — must match afdring.h exactly.
 * ===================================================================== */

#pragma pack(push, 8)

typedef struct DECLSPEC_ALIGN(64) _SOCKET_RING_KERNEL_CTRL {
    DECLSPEC_ALIGN(64) volatile ULONG RecvCqTail;
    DECLSPEC_ALIGN(64) volatile ULONG SendSqHead;
    DECLSPEC_ALIGN(64) volatile ULONG SendFreeTail;
    DECLSPEC_ALIGN(64) volatile ULONG Armed;

    DECLSPEC_ALIGN(64)
    ULONG RecvCqSize;
    ULONG SendSqSize;
    ULONG RecvSlotSize;
    ULONG RecvSlotCount;
    ULONG SendSlotSize;
    ULONG SendSlotCount;
    ULONG SendFreeSize;
    volatile ULONG Flags;
} SOCKET_RING_KERNEL_CTRL;

typedef struct DECLSPEC_ALIGN(64) _SOCKET_RING_USER_CTRL {
    DECLSPEC_ALIGN(64) volatile ULONG RecvCqHead;
    DECLSPEC_ALIGN(64) volatile ULONG SendSqTail;
    DECLSPEC_ALIGN(64) volatile ULONG SendFreeHead;
} SOCKET_RING_USER_CTRL;

typedef struct _SOCKET_RING_RECV_CQE {
    ULONG RecvSlotIndex;
    ULONG ByteCount;
    LONG  Status;
    ULONG Reserved;
    SOCKADDR_INET SourceAddress;
} SOCKET_RING_RECV_CQE;

typedef struct _SOCKET_RING_SEND_SQE {
    ULONG SendSlotIndex;
    ULONG ByteCount;
    ULONG Flags;
    ULONG Reserved;
    SOCKADDR_INET DestAddress;
} SOCKET_RING_SEND_SQE;

#pragma pack(pop)

#define SOCKET_RING_FLAG_ERROR      0x00000001
#define SOCKET_RING_FLAG_SHUTDOWN   0x00000002
#define SOCKET_RING_NO_SLOT         0xFFFFFFFF

/* =====================================================================
 * IOCTL definitions — must match afd.w
 * ===================================================================== */

/*
 * IOCTL code for AFD socket ring.
 * FILE_DEVICE_NETWORK = 0x12, METHOD_NEITHER = 3, request = 74.
 * _AFD_CONTROL_CODE(74, METHOD_NEITHER) = (0x12 << 12) | (74 << 2) | 3
 */
#define IOCTL_AFD_SOCKET_RING  0x1212B

typedef enum _SOCKET_RING_COMMAND {
    SocketRingCommandCreate     = 0,
    SocketRingCommandDestroy    = 1,
    SocketRingCommandArmNotify  = 2,
    SocketRingCommandFlushSend  = 3,
} SOCKET_RING_COMMAND;

typedef struct _SOCKET_RING_COMMAND_HEADER {
    SOCKET_RING_COMMAND Command;
} SOCKET_RING_COMMAND_HEADER;

typedef struct _SOCKET_RING_CREATE_PARAMS {
    SOCKET_RING_COMMAND_HEADER Header;
    ULONG RecvSlotCount;
    ULONG RecvSlotSize;
    ULONG SendSlotCount;
    ULONG SendSlotSize;
    PVOID UserCtrlVa;
    ULONG UserCtrlSize;
    PVOID SendSqVa;
    ULONG SendSqSize;
    PVOID SendPoolVa;
    ULONG SendPoolSize;
} SOCKET_RING_CREATE_PARAMS;

typedef struct _SOCKET_RING_CREATE_OUTPUT {
    PVOID KernelCtrlUserVa;
    PVOID RecvCqUserVa;
    PVOID RecvPoolUserVa;
    PVOID SendFreeRingUserVa;
    HANDLE EventHandle;
} SOCKET_RING_CREATE_OUTPUT;

/* =====================================================================
 * User-mode ring handle
 * ===================================================================== */

typedef struct _SOCKET_RING {
    SOCKET Socket;
    HANDLE Event;

    /* Kernel-owned, mapped read-only */
    volatile SOCKET_RING_KERNEL_CTRL* KernelCtrl;
    volatile SOCKET_RING_RECV_CQE*   RecvCq;
    const unsigned char*              RecvPool;
    volatile ULONG*                   SendFreeRing;

    /* User-owned */
    volatile SOCKET_RING_USER_CTRL*   UserCtrl;
    SOCKET_RING_SEND_SQE*            SendSq;
    unsigned char*                    SendPool;

    /* Cached locally to avoid volatile reads */
    ULONG LocalRecvHead;
    ULONG LocalSendTail;
    ULONG LocalFreeHead;

    /* Sizes */
    ULONG RecvCqSize;
    ULONG RecvSlotSize;
    ULONG RecvSlotCount;
    ULONG SendSqSize;
    ULONG SendSlotSize;
    ULONG SendSlotCount;
    ULONG SendFreeSize;
} SOCKET_RING;

/* =====================================================================
 * Helper: get the base afd.sys handle from a Winsock socket.
 * ===================================================================== */

static inline HANDLE
SocketRingGetBaseHandle(SOCKET s)
{
    SOCKET base = INVALID_SOCKET;
    DWORD bytes = 0;
    int rc = WSAIoctl(s, SIO_BASE_HANDLE, NULL, 0,
                      &base, sizeof(base), &bytes, NULL, NULL);
    if (rc == SOCKET_ERROR || base == INVALID_SOCKET) {
        return INVALID_HANDLE_VALUE;
    }
    return (HANDLE)base;
}

/* =====================================================================
 * Helper: issue IOCTL directly to afd.sys via NtDeviceIoControlFile.
 * WSAIoctl rejects unknown IOCTL codes, so we bypass Winsock.
 * ===================================================================== */

static inline HRESULT
SocketRingIoctl(
    SOCKET s,
    void* inBuf,
    ULONG inLen,
    void* outBuf,
    ULONG outLen,
    ULONG* bytesReturned
    )
{
    static PFN_NtDeviceIoControlFile pNtDeviceIoControlFile = NULL;
    if (!pNtDeviceIoControlFile) {
        HMODULE ntdll = GetModuleHandleW(L"ntdll.dll");
        if (!ntdll) return E_FAIL;
        pNtDeviceIoControlFile = (PFN_NtDeviceIoControlFile)
            GetProcAddress(ntdll, "NtDeviceIoControlFile");
        if (!pNtDeviceIoControlFile) return E_FAIL;
    }

    HANDLE afdHandle = SocketRingGetBaseHandle(s);
    if (afdHandle == INVALID_HANDLE_VALUE) {
        return HRESULT_FROM_WIN32(WSAGetLastError());
    }

    IO_STATUS_BLOCK iosb = {0};
    NTSTATUS status = pNtDeviceIoControlFile(
        afdHandle,
        NULL,       /* Event */
        NULL,       /* ApcRoutine */
        NULL,       /* ApcContext */
        &iosb,
        IOCTL_AFD_SOCKET_RING,
        inBuf, inLen,
        outBuf, outLen);

    if (bytesReturned) *bytesReturned = (ULONG)iosb.Information;

    if (status < 0) {
        return HRESULT_FROM_NT(status);
    }
    /* Preserve success NTSTATUS codes like STATUS_DATA_AVAILABLE (0x58) */
    if (status != 0) {
        return HRESULT_FROM_NT(status);
    }
    return S_OK;
}

/* =====================================================================
 * API: Create
 * ===================================================================== */

/* Helper: get NUMA node for a given global processor index.
 * Handles multi-group systems (>64 LPs) correctly. */
static inline ULONG
SocketRingGetNumaNode(ULONG processorId)
{
    USHORT nodeNumber = 0;
    PROCESSOR_NUMBER procNum = {0};

    /* Map global index to (group, number) by walking groups. */
    WORD groupCount = GetActiveProcessorGroupCount();
    ULONG remaining = processorId;
    for (WORD g = 0; g < groupCount; g++) {
        DWORD cnt = GetActiveProcessorCount(g);
        if (remaining < cnt) {
            procNum.Group = g;
            procNum.Number = (UCHAR)remaining;
            break;
        }
        remaining -= cnt;
    }

    GetNumaProcessorNodeEx(&procNum, &nodeNumber);
    return (ULONG)nodeNumber;
}

static inline HRESULT
SocketRingCreate(
    SOCKET_RING* ring,
    SOCKET sock,
    ULONG recvSlotCount,
    ULONG recvSlotSize,
    ULONG sendSlotCount,
    ULONG sendSlotSize,
    ULONG numaNode       /* pass -1 (((ULONG)-1)) for default / non-NUMA-aware */
    )
{
    HRESULT hr;
    SOCKET_RING_CREATE_PARAMS params;
    SOCKET_RING_CREATE_OUTPUT output;
    ULONG sendSqSize, sendPoolSize;
    BOOL useNuma = (numaNode != ((ULONG)-1));

    memset(ring, 0, sizeof(*ring));
    ring->Socket = sock;

    /* Allocate user-owned regions — NUMA-local when requested */
    if (useNuma) {
        ring->UserCtrl = (volatile SOCKET_RING_USER_CTRL*)VirtualAllocExNuma(
            GetCurrentProcess(), NULL, 4096,
            MEM_COMMIT | MEM_RESERVE, PAGE_READWRITE, numaNode);
    } else {
        ring->UserCtrl = (volatile SOCKET_RING_USER_CTRL*)VirtualAlloc(
            NULL, 4096, MEM_COMMIT | MEM_RESERVE, PAGE_READWRITE);
    }
    if (!ring->UserCtrl) return E_OUTOFMEMORY;
    memset((void*)ring->UserCtrl, 0, 4096);

    if (FAILED(ULongMult(sendSlotCount, (ULONG)sizeof(SOCKET_RING_SEND_SQE), &sendSqSize))) {
        hr = E_OUTOFMEMORY; goto fail_cleanup;
    }
    if (useNuma) {
        ring->SendSq = (SOCKET_RING_SEND_SQE*)VirtualAllocExNuma(
            GetCurrentProcess(), NULL, sendSqSize,
            MEM_COMMIT | MEM_RESERVE, PAGE_READWRITE, numaNode);
    } else {
        ring->SendSq = (SOCKET_RING_SEND_SQE*)VirtualAlloc(
            NULL, sendSqSize, MEM_COMMIT | MEM_RESERVE, PAGE_READWRITE);
    }
    if (!ring->SendSq) { hr = E_OUTOFMEMORY; goto fail_cleanup; }
    memset(ring->SendSq, 0, sendSqSize);

    if (FAILED(ULongMult(sendSlotCount, sendSlotSize, &sendPoolSize))) {
        hr = E_OUTOFMEMORY; goto fail_cleanup;
    }
    if (useNuma) {
        ring->SendPool = (unsigned char*)VirtualAllocExNuma(
            GetCurrentProcess(), NULL, sendPoolSize,
            MEM_COMMIT | MEM_RESERVE, PAGE_READWRITE, numaNode);
    } else {
        ring->SendPool = (unsigned char*)VirtualAlloc(
            NULL, sendPoolSize, MEM_COMMIT | MEM_RESERVE, PAGE_READWRITE);
    }
    if (!ring->SendPool) { hr = E_OUTOFMEMORY; goto fail_cleanup; }

    /* Build IOCTL params */
    memset(&params, 0, sizeof(params));
    params.Header.Command = SocketRingCommandCreate;
    params.RecvSlotCount  = recvSlotCount;
    params.RecvSlotSize   = recvSlotSize;
    params.SendSlotCount  = sendSlotCount;
    params.SendSlotSize   = sendSlotSize;
    params.UserCtrlVa     = (PVOID)ring->UserCtrl;
    params.UserCtrlSize   = 4096;
    params.SendSqVa       = ring->SendSq;
    params.SendSqSize     = sendSqSize;
    params.SendPoolVa     = ring->SendPool;
    params.SendPoolSize   = sendPoolSize;

    memset(&output, 0, sizeof(output));

    hr = SocketRingIoctl(sock, &params, sizeof(params),
                         &output, sizeof(output), NULL);
    if (FAILED(hr)) { goto fail_cleanup; }

    /* Store kernel-mapped pointers */
    ring->KernelCtrl   = (volatile SOCKET_RING_KERNEL_CTRL*)output.KernelCtrlUserVa;
    ring->RecvCq       = (volatile SOCKET_RING_RECV_CQE*)output.RecvCqUserVa;
    ring->RecvPool     = (const unsigned char*)output.RecvPoolUserVa;
    ring->SendFreeRing = (volatile ULONG*)output.SendFreeRingUserVa;
    ring->Event        = output.EventHandle;

    /* Cache sizes from kernel control block */
    ring->RecvCqSize    = ring->KernelCtrl->RecvCqSize;
    ring->RecvSlotSize  = ring->KernelCtrl->RecvSlotSize;
    ring->RecvSlotCount = ring->KernelCtrl->RecvSlotCount;
    ring->SendSqSize    = ring->KernelCtrl->SendSqSize;
    ring->SendSlotSize  = ring->KernelCtrl->SendSlotSize;
    ring->SendSlotCount = ring->KernelCtrl->SendSlotCount;
    ring->SendFreeSize  = ring->KernelCtrl->SendFreeSize;

    /* Initialize local cursors */
    ring->LocalRecvHead = 0;
    ring->LocalSendTail = 0;
    ring->LocalFreeHead = 0;

    return S_OK;

fail_cleanup:
    if (ring->SendPool) { VirtualFree(ring->SendPool, 0, MEM_RELEASE); ring->SendPool = NULL; }
    if (ring->SendSq)   { VirtualFree(ring->SendSq, 0, MEM_RELEASE);   ring->SendSq = NULL; }
    if (ring->UserCtrl)  { VirtualFree((void*)ring->UserCtrl, 0, MEM_RELEASE); ring->UserCtrl = NULL; }
    return hr;
}

/* =====================================================================
 * API: Destroy
 * ===================================================================== */

static inline HRESULT
SocketRingDestroy(SOCKET_RING* ring)
{
    SOCKET_RING_COMMAND_HEADER cmd;
    cmd.Command = SocketRingCommandDestroy;

    SocketRingIoctl(ring->Socket, &cmd, sizeof(cmd), NULL, 0, NULL);

    if (ring->Event) {
        CloseHandle(ring->Event);
        ring->Event = NULL;
    }

    if (ring->UserCtrl) {
        VirtualFree((void*)ring->UserCtrl, 0, MEM_RELEASE);
        ring->UserCtrl = NULL;
    }
    if (ring->SendSq) {
        VirtualFree(ring->SendSq, 0, MEM_RELEASE);
        ring->SendSq = NULL;
    }
    if (ring->SendPool) {
        VirtualFree(ring->SendPool, 0, MEM_RELEASE);
        ring->SendPool = NULL;
    }

    return S_OK;
}

/* =====================================================================
 * API: Recv — poll the CQ (no syscall)
 * ===================================================================== */

/* Returns pointer to next recv CQE, or NULL if CQ is empty. */
static inline const SOCKET_RING_RECV_CQE*
SocketRingRecvPoll(SOCKET_RING* ring)
{
    ULONG tail = ReadAcquire((volatile LONG*)&ring->KernelCtrl->RecvCqTail);
    if (ring->LocalRecvHead == (ULONG)tail) {
        return NULL;  /* CQ empty */
    }
    return (const SOCKET_RING_RECV_CQE*)&ring->RecvCq[ring->LocalRecvHead & (ring->RecvCqSize - 1)];
}

/* Returns pointer to recv data for the given CQE. */
static inline const unsigned char*
SocketRingRecvSlotPtr(const SOCKET_RING* ring, const SOCKET_RING_RECV_CQE* cqe)
{
    return ring->RecvPool + (size_t)cqe->RecvSlotIndex * ring->RecvSlotSize;
}

/* Advances the recv CQ head — releases the slot for kernel reclamation. */
static inline void
SocketRingReturnRecv(SOCKET_RING* ring)
{
    ring->LocalRecvHead++;
    WriteRelease((volatile LONG*)&ring->UserCtrl->RecvCqHead, (LONG)ring->LocalRecvHead);
}

/* =====================================================================
 * API: Send — allocate slot, fill, submit, flush
 * ===================================================================== */

/* Pop a free send slot index. Returns SOCKET_RING_NO_SLOT if none available. */
static inline ULONG
SocketRingAllocSendSlot(SOCKET_RING* ring)
{
    ULONG freeTail = ReadAcquire((volatile LONG*)&ring->KernelCtrl->SendFreeTail);
    if (ring->LocalFreeHead == (ULONG)freeTail) {
        return SOCKET_RING_NO_SLOT;
    }
    ULONG slot = ring->SendFreeRing[ring->LocalFreeHead & (ring->SendFreeSize - 1)];
    ring->LocalFreeHead++;
    WriteRelease((volatile LONG*)&ring->UserCtrl->SendFreeHead, (LONG)ring->LocalFreeHead);
    return slot;
}

/* Returns pointer to send buffer for the given slot. */
static inline unsigned char*
SocketRingSendSlotPtr(SOCKET_RING* ring, ULONG slotIndex)
{
    return ring->SendPool + (size_t)slotIndex * ring->SendSlotSize;
}

/* Submit a send SQE. Caller must have already written data to the slot. */
static inline void
SocketRingSubmitSend(
    SOCKET_RING* ring,
    ULONG slotIndex,
    ULONG byteCount,
    const SOCKADDR_INET* destAddr
    )
{
    ULONG idx = ring->LocalSendTail & (ring->SendSqSize - 1);
    SOCKET_RING_SEND_SQE* sqe = &ring->SendSq[idx];

    sqe->SendSlotIndex = slotIndex;
    sqe->ByteCount     = byteCount;
    sqe->Flags         = 0;
    sqe->Reserved      = 0;
    memcpy(&sqe->DestAddress, destAddr, sizeof(SOCKADDR_INET));

    ring->LocalSendTail++;
    WriteRelease((volatile LONG*)&ring->UserCtrl->SendSqTail, (LONG)ring->LocalSendTail);
}

/* Flush all pending sends — one IOCTL for the entire batch. */
static inline HRESULT
SocketRingFlushSends(SOCKET_RING* ring)
{
    SOCKET_RING_COMMAND_HEADER cmd;
    cmd.Command = SocketRingCommandFlushSend;
    return SocketRingIoctl(ring->Socket, &cmd, sizeof(cmd), NULL, 0, NULL);
}

/* =====================================================================
 * API: Arm notification (race-free check + arm)
 * ===================================================================== */

/* Arms the event. Returns S_OK if armed, S_FALSE if data already pending. */
static inline HRESULT
SocketRingArm(SOCKET_RING* ring)
{
    SOCKET_RING_COMMAND_HEADER cmd;
    HRESULT hr;

    cmd.Command = SocketRingCommandArmNotify;
    hr = SocketRingIoctl(ring->Socket, &cmd, sizeof(cmd), NULL, 0, NULL);

    /* STATUS_DATA_AVAILABLE (0x00000058) mapped through HRESULT */
    if (hr == HRESULT_FROM_NT(0x00000058L)) {
        return S_FALSE;  /* Data pending, don't wait */
    }
    return hr;
}

/* =====================================================================
 * API: Check ring health
 * ===================================================================== */

static inline BOOL
SocketRingIsHealthy(const SOCKET_RING* ring)
{
    return ring->KernelCtrl->Flags == 0;
}

#ifdef __cplusplus
}
#endif

#endif /* SOCKET_RING_H */

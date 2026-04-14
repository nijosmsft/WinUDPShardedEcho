/**
 * @file spsc_queue.h
 * @brief Lock-free Single-Producer Single-Consumer queue for cross-NUMA packet passing.
 *
 * Cache-line-aligned head/tail with inline payload to avoid cross-NUMA reads.
 * Producer (Node 1 recv worker) writes entries. Consumer (Node 0 send helper) reads.
 * Allocate the queue on the consumer's NUMA node for local reads.
 */

#pragma once

#include <windows.h>
#include <ws2ipdef.h>
#include <string.h>

#define SPSC_CAPACITY 1024   /* power of 2 */
#define SPSC_MAX_PAYLOAD 256 /* max inline payload bytes */

typedef struct _SPSC_ENTRY {
    ULONG ByteCount;
    SOCKADDR_INET SrcAddr;
    UCHAR Payload[SPSC_MAX_PAYLOAD];
} SPSC_ENTRY;

typedef struct DECLSPEC_ALIGN(64) _SPSC_QUEUE {
    DECLSPEC_ALIGN(64) volatile LONG Tail;  /* producer writes */
    DECLSPEC_ALIGN(64) volatile LONG Head;  /* consumer writes */
    DECLSPEC_ALIGN(64) volatile LONG Armed; /* consumer sets when about to sleep */
    HANDLE NotifyEvent;                      /* signaled by producer only when Armed */
    SPSC_ENTRY Entries[SPSC_CAPACITY];
} SPSC_QUEUE;

/* Allocate a SPSC queue on the specified NUMA node. */
static inline SPSC_QUEUE*
SpscCreate(ULONG numaNode)
{
    SPSC_QUEUE* q = (SPSC_QUEUE*)VirtualAllocExNuma(
        GetCurrentProcess(), NULL, sizeof(SPSC_QUEUE),
        MEM_COMMIT | MEM_RESERVE, PAGE_READWRITE, numaNode);
    if (q) {
        memset(q, 0, sizeof(SPSC_QUEUE));
        q->NotifyEvent = CreateEventW(NULL, FALSE, FALSE, NULL); /* auto-reset */
        if (!q->NotifyEvent) {
            VirtualFree(q, 0, MEM_RELEASE);
            return NULL;
        }
    }
    return q;
}

static inline void
SpscDestroy(SPSC_QUEUE* q)
{
    if (q) {
        if (q->NotifyEvent) CloseHandle(q->NotifyEvent);
        VirtualFree(q, 0, MEM_RELEASE);
    }
}

/* Producer: try to enqueue. Returns TRUE on success, FALSE if full. */
static inline BOOL
SpscTryEnqueue(
    SPSC_QUEUE* q,
    ULONG byteCount,
    const SOCKADDR_INET* srcAddr,
    const UCHAR* payload
    )
{
    LONG tail = ReadAcquire(&q->Tail);
    LONG head = ReadAcquire(&q->Head);

    if ((tail - head) >= SPSC_CAPACITY) {
        return FALSE;  /* full */
    }

    SPSC_ENTRY* e = &q->Entries[tail & (SPSC_CAPACITY - 1)];
    e->ByteCount = (byteCount <= SPSC_MAX_PAYLOAD) ? byteCount : SPSC_MAX_PAYLOAD;
    memcpy(&e->SrcAddr, srcAddr, sizeof(SOCKADDR_INET));
    memcpy(e->Payload, payload, e->ByteCount);

    WriteRelease(&q->Tail, tail + 1);
    /* Only signal if consumer is waiting */
    if (ReadAcquire(&q->Armed)) {
        InterlockedExchange(&q->Armed, 0);
        SetEvent(q->NotifyEvent);
    }
    return TRUE;
}

/* Consumer: check if data available. Returns count of pending entries. */
static inline LONG
SpscAvailable(const SPSC_QUEUE* q)
{
    LONG tail = ReadAcquire((volatile LONG*)&q->Tail);
    LONG head = ReadAcquire((volatile LONG*)&q->Head);
    return tail - head;
}

/* Consumer: peek at next entry without consuming. Returns NULL if empty. */
static inline const SPSC_ENTRY*
SpscPeek(SPSC_QUEUE* q)
{
    LONG tail = ReadAcquire(&q->Tail);
    LONG head = ReadAcquire(&q->Head);

    if (head == tail) {
        return NULL;
    }
    return &q->Entries[head & (SPSC_CAPACITY - 1)];
}

/* Consumer: advance head by one (after processing the peeked entry). */
static inline void
SpscConsume(SPSC_QUEUE* q)
{
    LONG head = ReadAcquire(&q->Head);
    WriteRelease(&q->Head, head + 1);
}

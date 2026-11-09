# Valkey backend design

This backend implements the [common cache contract](DESIGN.md) using Valkey as shared storage. Each Cache instance accesses Valkey directly through its own Storage resources. Entries are accessible across threads, processes, and hosts without assigning an owner thread.

## Storage organization

Each logical cache has an explicit key prefix. All entries, indexes, cleanup work, and change channels are scoped to that prefix. Identifiers and tags are encoded unambiguously when used in storage keys; the encoding must not confuse caller data with separators.

| Key within the prefix | Type | Purpose |
| --- | --- | --- |
| `entry:<identifier>:metadata` | String | Identifier, parents, tags, creation time, and freshness timestamps |
| `entry:<identifier>:value` | String | Serialized value, including binary payloads |
| `entries` | Sorted set | Entry enumeration by creation time |
| `expirations` | Sorted set | Expiring entry identifiers scored by final expiration time |
| `children:<parent>` | Sorted set | Direct child identifiers scored by creation time |
| `tag:<tag>` | Sorted set | Tagged entry identifiers scored by creation time |

Metadata and payload are separate so that enumeration and dependency traversal do not require loading values. Serialization belongs to the backend and must preserve the supported value types. Missing payloads are treated as misses while retained metadata can still drive cleanup.

Persistent entries are absent from the expiration index. Parent indexes can exist before the parent entry and remain after a non-recursive parent deletion while children still reference that parent. Duplicate parents and tags do not produce duplicate members.

## Reads, writes, and enumeration

Reads load metadata and payload, enforce the common freshness rules, and return complete entries. Batching and pipelining may reduce round trips; they do not make a multi-step operation transactional.

Replacement reads the previous metadata, preserves creation time, and runs the protected deletion flow before writing the new metadata, value, and index memberships. Omitted tags and parents are removed rather than merged. A first write does not cascade. Partial publication failures must leave enough information for cleanup and be reported through a stable error code.

`list()` reads the prefix entry index. `children()` reads the relevant parent index. `listByTags()` selects the union of outer terms and intersections within nested groups using tag indexes. These operations must not depend on scanning the entire server keyspace or constructing keys for every possible tag combination.

Iterators read bounded batches and apply the common offset and value options. Concurrent changes can cause omissions or duplicates; there is no stable snapshot. Metadata is checked before including results, and missing payloads are skipped when complete entries are requested.

## Deletion and expiration

The initiating Cache owns recursive traversal and shares one visited-identifier set across protected deletion calls. It reads child indexes even when the parent is absent, includes expired dependents, and applies the same multiple-parent and cycle rules as every backend.

Cleanup retains metadata and relationship references until the dependent work they identify has completed. Removing index members must not make unfinished work unreachable. A failed cascade retains its pending reference or equivalent recoverable work state so another cleanup pass can retry.

A cleaner reads due entries from `expirations` in bounded batches, rechecks metadata, and invokes the protected deletion path with reason `expire`. The expiration reference is removed only after its associated cleanup has completed. Periodic scans provide progress independently of notifications and active readers.

Native key expiration must not remove metadata, relationship indexes, or pending work before the protected cascade has run. Payload expiration may release value bytes, but it is not the trigger on which correctness depends. Reads enforce timestamps immediately even when physical cleanup is delayed.

Multiple cleaners may encounter the same entry. Processing is idempotent and best-effort; no distributed lock or revision protocol is required. A renewal racing after a metadata recheck can still be removed, as permitted by the common contract. Staleness alone does not cascade.

## Notifications and local copies

Changes are published through a prefix-scoped Valkey notification channel after the corresponding mutation is applied. Events contain the entry identifier, event type, and lifetime-specific source identity. Receivers notify listeners and invalidate local copies; they do not launch another cascade or republish the event.

Notifications are an optimization for observation and local coherence. They do not replace persistent indexes or cleaner work. Server keyspace notifications are not required, which avoids depending on privileged server configuration or durable expiration-event delivery.

If local read caching is enabled, server-assisted client tracking can supplement change events. A known tracking or subscription interruption clears local copies before they are reused. Local reads still enforce entry expiration. Neither live subscriptions nor tracking provide a durable history of every mutation.

Connections and subscriptions belong to the creating Storage instance. Closing one instance must not close another instance's connections. Initialization attaches invalidation listeners before exposing local copies; closure stops background scheduling and releases owned resources according to the common contract.

## Application to undici-cache-redis version 2

[undici-cache-redis](https://github.com/platformatic/undici-cache-redis) currently provides an Undici response-cache store and a cache manager, including response variants, tag invalidation, and local tracking. Version 2 will use Memoria's Valkey backend for storage, indexing, traversal, expiration cleanup, and change subscriptions.

Response-specific behavior stays in the undici-cache-redis specialization:

- It derives stable entry identifiers from the request identity and the response variant, including the request header values selected by `Vary`.
- It stores response status, headers, body, and matching information in the entry value. Protocol freshness decisions are translated into the common freshness timestamps without moving response policy into Memoria.
- It maps response cache tags to entry tags. Tags remain selectors in the generic cache; any policy that invalidates related tagged responses is implemented through protected overrides in the specialization.
- It represents explicit response dependencies through parent identifiers where needed. A grouping parent can identify variants of one request, allowing deletion through normal dependency traversal.
- It adapts the streaming write interface to publish an entry only after the response has been accepted and its body completed within configured limits. Aborted or oversized writes must not expose a partial response as a valid entry.
- It implements management operations using entry, tag, and child enumeration, and uses common subscriptions for change events. Management deletion and automatic expiration enter the same protected deletion policy.

In particular, expiration must preserve the expired response's tags and relationships long enough for specialization-specific dependent deletion. Cleanup cannot rely on parsing an already-expired metadata key or receiving a server keyspace event. The persistent expiration index and protected cleaner path supply that information even when no cache manager is connected.

The version 2 adapter must preserve Undici's response matching, revalidation, and stream behavior at its boundary. The generic cache does not decide whether a response is cacheable or how a conditional request is performed.

The indexed layout is a new storage schema. Version 2 must use a separate prefix from an incompatible existing deployment unless an explicit migration is provided. Exact public adapter signatures and migration tooling belong to the undici-cache-redis version 2 implementation; this document specifies how its behavior maps to Memoria rather than claiming those interfaces already exist.

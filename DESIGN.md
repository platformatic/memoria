# Memoria design

Memoria is a generic hierarchical cache. Each caller-supplied identifier identifies one value. Entries can have multiple parents and arbitrary tags. The public interface is storage-independent; implementations control persistence, indexing, expiration processing, and notification transport.

This document defines the common contract. Backend designs are described separately in [the in-memory design](DESIGN-IN-MEMORY.md) and [the Valkey design](DESIGN-VALKEY.md).

## Data model

```ts
export interface Entry<T = unknown> {
  id: string
  value: T
  parentIds: string[]
  tags: string[]
  createdAt: number
  staleAt: number | null
  expiresAt: number | null
}
```

- Identifiers are caller-supplied keys identifying individual entries.
- Parent identifiers refer to entries in the same Cache. Parents may be declared before they exist.
- Multiple parents are allowed. Deleting any parent recursively deletes a shared child, even when other parents remain.
- Tags express membership and support queries. They do not create dependencies by themselves.
- Parent identifiers and tags have set semantics: duplicates have no additional meaning.
- Timestamps are Unix milliseconds. Persistent entries have `staleAt` and `expiresAt` set to `null`.

Specialized classes can build additional policies using identifiers, relationships, tags, and protected operations.

## Public interface

The following TypeScript declarations describe the contract. Implementations may add storage-specific options and operations.

```ts
export type TagFilter = readonly (string | readonly string[])[]

export interface CacheOptions {
  ttl?: number
  staleTtl?: number
}

export interface GetOptions {
  allowStale?: boolean
}

export interface DeleteOptions {
  recursive?: boolean
}

export interface SetOptions extends DeleteOptions {
  parentIds?: readonly string[]
  tags?: readonly string[]
  ttl?: number
  staleTtl?: number
}

export interface ListOptions {
  withValues?: boolean
  expired?: boolean
}

export interface ChildrenOptions extends ListOptions {
  recursive?: boolean
}

export interface IteratorOptions extends ListOptions {
  batchSize?: number
  offset?: number
}

export interface ChildrenIteratorOptions extends IteratorOptions {
  recursive?: boolean
}

export type ListItem<T, O extends ListOptions> =
  O extends { withValues: true } ? Entry<T> :
  O extends { withValues?: false } ? string : string | Entry<T>

export interface CacheAPI<T = unknown> {
  readonly initialized: boolean

  initialize(): Promise<void>
  close(): Promise<void>

  get(id: string, options?: GetOptions): Promise<Entry<T> | undefined>
  set(id: string, value: T, options?: SetOptions): Promise<void>
  delete(id: string, options?: DeleteOptions): Promise<void>

  list<O extends ListOptions = {}>(options?: O): Promise<ListItem<T, O>[]>
  listByTags<O extends ListOptions = {}>(
    tags: TagFilter, options?: O
  ): Promise<ListItem<T, O>[]>
  children<O extends ChildrenOptions = {}>(
    id: string, options?: O
  ): Promise<ListItem<T, O>[]>

  listIterator<O extends IteratorOptions = {}>(
    options?: O
  ): AsyncIterableIterator<ListItem<T, O>>
  listByTagsIterator<O extends IteratorOptions = {}>(
    tags: TagFilter, options?: O
  ): AsyncIterableIterator<ListItem<T, O>>
  childrenIterator<O extends ChildrenIteratorOptions = {}>(
    id: string, options?: O
  ): AsyncIterableIterator<ListItem<T, O>>

  subscribe(listener: CacheListener): Unsubscribe
}
```

### Reads and enumeration

`get()` returns the value and metadata, or `undefined` when the entry is missing, expired, or stale without `allowStale: true`.

`list()`, `listByTags()`, and `children()` return identifiers by default. With `withValues: true`, they return complete entries. Enumeration includes fresh and stale entries; `expired: true` also includes expired entries whose references are still available. It does not retain expired data. With values requested, entries whose payload has disappeared are skipped.

`children()` returns direct children by default. `recursive: true` traverses all descendants, deduplicating identifiers and excluding the starting identifier.

Tag filters select the union of outer terms and the intersection within each nested group:

```ts
cache.listByTags(['a', 'b'])     // Entries with a or b.
cache.listByTags([['a', 'b']])   // Entries with both a and b.
```

An empty filter selects nothing; empty inner groups also select nothing.

Iterators default to `batchSize: 10` and `offset: 0`. Offset skips results in the implementation's traversal order. Listing is a debugging-oriented, best-effort operation: there is no snapshot or stable ordering guarantee, and concurrent changes can cause omissions or duplicates. Recursive traversal still tracks visited identifiers to terminate safely.

### Writes

`set()` replaces an entry completely. Omitted tags and parents become empty arrays. Omitted `ttl` uses the Cache default; `staleTtl` uses the configured default, or zero. Without a configured time to live, entries are persistent.

For an existing entry, the default sequence is:

1. Read the previous metadata, retaining its `createdAt`.
2. Invoke the protected deletion path, with `recursive: true` by default.
3. Await deletion and the identified dependent cascade.
4. Write the replacement value, metadata, and indexes.
5. Emit `upsert` after the write completes.

`recursive: false` suppresses dependent deletion. First writes do not delete or cascade. Updates retain `createdAt`; new entries receive the current timestamp.

Replacement is not atomic. Readers may observe a miss between deletion and publication. If publication fails, the previous entry may already be gone. Concurrent operations are best-effort: the last write applied by Storage wins among writes, and concurrent deletion can remove a newly written entry.

### Deletion and dependencies

`delete()` is recursive by default. It deletes the target and all reachable children, cleaning parent and tag references. `recursive: false` deletes only the target. Incoming references from its own parents are removed, but its children index must remain available while children still reference that identifier.

An absent target is not an error. Recursive deletion can still traverse children of an absent parent. Every traversal shares a visited-identifier set, tolerating cycles and multiple paths to the same entry.

There is no separate invalidation operation: deletion is the invalidation path. Explicit deletion, replacement, and expiration use the same overridable operations. A completed deletion awaits the cascade over the dependents it identified, without promising a transactional snapshot.

### Freshness and expiration

Durations are milliseconds:

- `ttl: 0` means no expiration and no stale transition.
- Otherwise, `staleAt` is publication time plus `ttl`.
- `expiresAt` is `staleAt` plus the additional `staleTtl` window.
- `staleTtl: 0` means no stale window.

Entering the stale window does not trigger a cascade. Final expiration does. Reads enforce expiration immediately, independently of physical cleanup. Cascades and index cleanup may run later.

Metadata and pending expiration work must survive until their deletion flow finishes. In particular, expiration must not discard the tags and relationships needed by an overridden deletion policy.

## Protected extension model

Every public method delegates to a symbol-named implementation. Every default helper that participates in policy, traversal, or storage access is also symbol-addressable and overridable. The same convention applies to Storage methods.

Symbols are declared in their owning modules and exported through the package entry points. They act as protected/friend members by convention, rather than using JavaScript private methods or TypeScript access restrictions.

```ts
export const kGet = Symbol('plt.memoria.cache.get')

// Inside Cache:
get(id: string, options?: GetOptions): Promise<Entry<T> | undefined> {
  return this[kGet](id, options)
}
```

Each public method has its corresponding symbol: `kInitialize`, `kClose`, `kGet`, `kSet`, `kDelete`, `kList`, `kListByTags`, `kChildren`, their iterator counterparts, and `kSubscribe`. A public override can call `this[kGet]()`; a symbol override can call `super[kGet]()` to reuse the base implementation.

Deletion additionally carries an internal shared traversal context:

```ts
export interface DeleteContext {
  visited: Set<string>
  reason: 'delete' | 'expire'
}

// Symbol method signature inside Cache:
[kDelete](
  id: string,
  options: DeleteOptions,
  context: DeleteContext
): Promise<void>
```

The context is created once for a deletion flow. Descendant calls share `visited`, use reason `delete`, and dispatch through the overridable deletion method. A specialization can select additional dependents through `listByTags()` and traverse them in the same flow. No complete dependency graph needs to be computed during writes.

## Storage and lifecycle

Storage owns connections and persistence resources. Its common contract covers lifecycle and change signals; data-access primitives remain implementation-specific. Cache implementations can use native storage operations directly instead of translating through a universal key/value adapter.

```ts
export interface Storage {
  readonly initialized: boolean
  initialize(): Promise<void>
  close(): Promise<void>
  subscribe(listener: CacheListener): Unsubscribe
}
```

Callers must await `cache.initialize()` before other operations. During initialization, the Cache initializes Storage only if `storage.initialized` is false. Storage initialization may be a resolved no-op.

Concurrent initialization calls share one promise; successful repeated calls are no-ops. A failed initialization leaves `initialized` false and may be explicitly retried after resource cleanup.

`close()` is idempotent and shares its completion promise. It rejects new operations, stops background scheduling, waits for active work where possible, releases suspended iterator resources, and closes Storage. An instance cannot be reopened. Shutdown coordinates with initialization already in progress so that newly acquired resources are not leaked.

## Notifications

```ts
export interface CacheEvent {
  type: 'upsert' | 'delete' | 'expire'
  id: string
  source: string
}

export type CacheListener = (event: CacheEvent) => void
export type Unsubscribe = () => void
```

- `upsert`: an entry was created or replaced.
- `delete`: an entry was removed explicitly or through a dependent cascade.
- `expire`: the source entry was removed because of final expiration.

A removal emits one event: the expired source emits `expire`, while deleted descendants emit `delete`. Events follow the corresponding applied mutation; an individual event does not imply completion of the entire cascade. A replacement can emit `delete` followed by `upsert`.

Notifications describe changes; receivers do not execute cascades in response. The mutation path owns propagation. `source` identifies the emitting instance and prevents notification loops.

Notification transport is implementation-specific and best-effort. Each instance has a unique source identity for its lifetime. Received notifications are not rebroadcast and do not independently invoke public mutation methods. Implementations with local cached copies must clear them after a known loss of notification continuity; expiration is enforced locally as well.

Listeners are attached during initialization before local cached copies become usable. Closure stops new work before releasing listeners and transport resources. Notification delivery does not provide a transactional snapshot or a shared total order among independent writers. Mutation and expiration paths remain responsible for completing their identified cascades even when no listener is attached.

## Expiration processing

The implementation locates expired entries in bounded batches and rechecks current metadata before processing an entry that may have been renewed. It invokes the protected deletion flow with reason `expire`. Scheduling and lookup structures are implementation-specific.

The pending entry reference and required metadata remain until the cascade has completed. Partial failures leave enough state to retry. Entries discovered through tag or child indexes during deletion must not be excluded merely because they are already expired: they may have their own unprocessed dependents.

Cleanup is idempotent and best-effort. No distributed revision protocol or lock is required; a renewal racing after the recheck may still be deleted. Active readers independently reject expired entries even if the cleaner is delayed.

Implementation must preserve recoverability throughout index removal, not just retain the root identifier. For example, removing a parent-child link before finishing that child's cascade must not make unfinished work unreachable on retry.

## Errors

Application errors have stable codes, defined centrally using the package's error convention. Underlying failures retain their `cause`.

| Code | Meaning |
| --- | --- |
| `MEMORIA_NOT_INITIALIZED` | Operation attempted before initialization completed |
| `MEMORIA_CLOSED` | Operation attempted during or after closure |
| `MEMORIA_INITIALIZATION_FAILED` | Initialization failed |
| `MEMORIA_STORAGE_ERROR` | Persistence or serialization operation failed |
| `MEMORIA_CLOSE_FAILED` | Resource shutdown failed |

Multiple shutdown failures are retained in the error cause. Background cleanup failures must be observable through the implementation's error reporting and leave work retryable. Missing entries, expired reads, and deletions with no matching entries are normal results, not errors.

import { Cluster, Redis, type RedisOptions } from 'iovalkey'
import type { TestContext } from 'node:test'
import msgpack5 from 'msgpack5'
import type { Entry } from '@platformatic/memoria'

export interface MockDriver {
  clients: Redis[]
  clusters: Cluster[]
  subscribers: Redis[]
  nodes: Redis[]
  entries: Map<string, Entry>
  reads: string[]
}

// Mock the driver boundary, not the cache's private implementation.
export function mockDriver (t: TestContext, primaries = 1): MockDriver {
  const codec = msgpack5({ mapExtension: 0x4d })
  const state: MockDriver = { clients: [], clusters: [], subscribers: [], nodes: [], entries: new Map(), reads: [] }
  for (let i = 0; i < primaries; i++) {
    state.nodes.push(new Redis({ lazyConnect: true }))
  }
  t.mock.method(Redis.prototype, 'connect', async function (this: Redis): Promise<void> {
    if (!state.subscribers.includes(this)) {
      state.clients.push(this)
      this.options.retryStrategy = undefined
    }
    this.emit('ready')
  })
  t.mock.method(Cluster.prototype, 'connect', async function (this: Cluster): Promise<void> {
    state.clusters.push(this)
    this.emit('ready')
  })
  t.mock.method(Cluster.prototype, 'nodes', () => state.nodes)
  t.mock.method(Redis.prototype, 'duplicate', function (this: Redis, options?: RedisOptions) {
    const socket = new Redis({ ...options, lazyConnect: true })
    state.subscribers.push(socket)
    return socket
  })
  t.mock.method(Redis.prototype, 'disconnect', function (this: Redis): void {
    this.emit('end')
  })
  t.mock.method(Cluster.prototype, 'disconnect', function (this: Cluster): void {
    this.emit('end')
  })
  t.mock.method(Redis.prototype, 'call', async (command: string): Promise<unknown> =>
    command === 'COMMAND' ? [{}] : 1)
  t.mock.method(Redis.prototype, 'subscribe', async (): Promise<number> => 1)
  t.mock.method(Redis.prototype, 'hmgetBuffer', async (
    key: string,
    ...fields: string[]
  ): Promise<(Buffer | null)[]> => {
    state.reads.push(key)
    const entry = state.entries.get(key)
    return fields.map(field => {
      if (!entry) return null
      if (field === 'value') return codec.encode(entry.value)
      if (field === 'metadata') {
        return entry.metadata === undefined ? null : codec.encode(entry.metadata)
      }
      if (field === 'parentIds' || field === 'tags') return Buffer.from(JSON.stringify(entry[field]))
      const value = entry[field as keyof Entry]
      return value === null ? null : Buffer.from(String(value))
    })
  })
  return state
}

export function storedEntry (id: string, value: unknown): Entry {
  return { id, value, parentIds: [], tags: [], createdAt: 1, updatedAt: 1, staleAt: null, expiresAt: null }
}

import type { Redis } from 'iovalkey'
import type { StorageListener } from '../types.ts'
import { decodeEvent, entryId, entryPrefix } from './protocol.ts'
import { MemoriaError, closeAll } from '../lifecycle.ts'

export type Tracking = 'auto' | 'native' | 'pubsub'

interface Subscription {
  client: Redis
  ready: Promise<void>
  active: boolean
}

/** RESP2 tracking redirects are node-local, even when ordinary pub/sub spans the cluster. */
export class ValkeySubscriptions {
  #nodes: Map<Redis, Subscription>
  #mode: Tracking
  #prefix: string
  #sender: string
  #notify: StorageListener
  #native?: boolean

  constructor (prefix: string, sender: string, mode: Tracking, notify: StorageListener) {
    this.#nodes = new Map()
    this.#prefix = prefix
    this.#sender = sender
    this.#mode = mode
    this.#notify = notify
  }

  async sync (nodes: Redis[]) {
    for (const [node, sub] of this.#nodes) {
      if (!nodes.includes(node)) {
        this.#nodes.delete(node)
        sub.client.disconnect()
        this.#invalidate()
      }
    }

    await Promise.all(
      nodes.map(node => {
        const sub = this.#nodes.get(node)
        return sub ? sub.ready : this.#attach(node)
      })
    )
  }

  async close () {
    const nodes = [...this.#nodes.values()]
    this.#nodes.clear()
    await closeAll(
      ...nodes.map(
        ({ client }) =>
          () =>
            client.disconnect()
      )
    )
  }

  #invalidate () {
    this.#notify({ type: 'invalidate', id: null })
  }

  async #attach (node: Redis) {
    // Cluster command connections rely on the pool for reconnection. Their standalone
    // subscription duplicates must reconnect themselves and obtain a fresh redirect ID.
    const client = node.duplicate({
      lazyConnect: true,
      autoResubscribe: false,
      retryStrategy: node.options.retryStrategy ?? (attempt => Math.min(attempt * 50, 2000))
    })
    const first = Promise.withResolvers<void>()
    const sub: Subscription = { client, ready: first.promise, active: false }
    this.#nodes.set(node, sub)
    client.on('messageBuffer', (channel: Buffer, payload: Buffer | Buffer[] | null) => {
      if (channel.toString() === '__redis__:invalidate') {
        if (!Array.isArray(payload)) {
          this.#invalidate()
          return
        }
        for (const key of payload) {
          const id = entryId(this.#prefix, key.toString())
          if (id !== undefined) {
            this.#notify({ type: 'invalidate', id })
          }
        }
        return
      }

      // Every primary receives the same classic publication. Forward it from just one subscriber.
      if (!Buffer.isBuffer(payload) || [...this.#nodes.values()].find(s => s.active) !== sub) {
        return
      }
      const event = decodeEvent(payload, this.#sender)
      if (event) {
        this.#notify(event)
      }
    })

    client.on('close', () => {
      sub.active = false
      if (this.#nodes.has(node)) {
        this.#invalidate()
      }
    })
    client.once('end', () => first.reject(new MemoriaError('MEMORIA_STORAGE_ERROR', undefined, 'subscription ended')))
    client.on('ready', () => {
      this.#subscribe(client)
        .then(() => {
          if (this.#nodes.get(node) !== sub) {
            return
          }
          sub.active = true
          // Entries may have been read between losing the subscription and restoring it.
          this.#invalidate()
          first.resolve()
        })
        .catch(error => {
          first.reject(error)
          if (this.#nodes.get(node) === sub) {
            client.disconnect(true)
          }
        })
    })
    client.connect().catch(first.reject)
    await first.promise
  }

  async #subscribe (client: Redis) {
    let native = false
    if (this.#mode !== 'pubsub') {
      try {
        // Enable broadcasting on this connection and redirect to its own subscribed RESP2 socket.
        const id = (await client.call('CLIENT', 'ID')) as number
        await client.call('CLIENT', 'TRACKING', 'ON', 'BCAST', 'PREFIX', entryPrefix(this.#prefix), 'REDIRECT', id)
        try {
          await client.subscribe('__redis__:invalidate')
        } catch (cause) {
          // Channel ACLs can reject invalidations even when CLIENT TRACKING is allowed.
          await client.call('CLIENT', 'TRACKING', 'OFF')
          throw cause
        }
        native = true
      } catch (cause) {
        if (this.#mode === 'native' || !(cause instanceof Error) || cause.name !== 'ReplyError') {
          throw cause
        }
      }
    }
    if (this.#native !== undefined && this.#native !== native) {
      throw new MemoriaError('MEMORIA_STORAGE_ERROR', undefined, 'tracking support differs between nodes')
    }
    this.#native = native
    await client.subscribe(`${this.#prefix}events`)
  }
}

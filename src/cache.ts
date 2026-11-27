import { MessageChannel, type MessagePort } from 'node:worker_threads'
import { MemoriaError, closeAll, kClose, kInitialize } from './lifecycle.ts'
import { Protocol, type ConnectRequest } from './protocol.ts'
import type { Request } from './provider.ts'
import { Provider, kDispatch } from './provider.ts'
import { Transport, kDeserialize, type Message as WireMessage } from './transport.ts'
import type {
  CacheListener,
  ChildrenIteratorOptions,
  ChildrenOptions,
  DisconnectListener,
  Entry,
  GetOptions,
  IteratorOptions,
  ListItem,
  ListOptions,
  ProviderOptions,
  SetOptions,
  TagFilter,
  Unsubscribe
} from './types.ts'

export const kRequest = Symbol('plt.memoria.cache.request')
export const kCreateProvider = Symbol('plt.memoria.cache.createProvider')
export const kOnMessage = Symbol('plt.memoria.cache.onMessage')
export const kOnClose = Symbol('plt.memoria.cache.onClose')
export const kIterate = Symbol('plt.memoria.cache.iterate')

export interface CacheOptions<T = unknown> extends ProviderOptions<T> {
  provider?: Provider<T>
  threadId?: number
  messagePort?: MessagePort
  name?: string
  connectTimeout?: number
  requestTimeout?: number
}

interface Pending extends PromiseWithResolvers<unknown> {
  timer?: NodeJS.Timeout
}

type Payload<T> = Omit<Request<T>, 'type'>

export interface CacheConnection {
  port: MessagePort
  ready: PromiseWithResolvers<void>
  connected: boolean
}

function invalidOptions (detail: string) {
  return new MemoriaError('MEMORIA_INVALID_OPTIONS', undefined, detail)
}

export class Cache<T = unknown> extends Transport<T> {
  #options: CacheOptions<T>
  #provider?: Provider<T>
  #port?: MessagePort
  #listeners: Set<CacheListener>
  #disconnect: Set<DisconnectListener>
  #unsubscribe?: Unsubscribe
  #pending: Map<number, Pending>
  #sequence: number

  constructor (options: CacheOptions<T> = {}) {
    super()

    const modes = (['provider', 'threadId', 'messagePort'] as const).filter(key => options[key] !== undefined)
    const remote = options.threadId !== undefined || options.messagePort !== undefined
    if (modes.length > 1) {
      throw invalidOptions(`${modes.join(', ')} cannot be used together`)
    }
    if (modes.length) {
      for (const key of ['ttl', 'staleTtl', 'expirationResolution', 'maxEntries', 'storage'] as const) {
        if (options[key] !== undefined) {
          throw invalidOptions(`${key} cannot be used with ${modes[0]}`)
        }
      }
    }
    if (options.name !== undefined && options.threadId === undefined) {
      throw invalidOptions('name requires threadId')
    }
    for (const key of ['connectTimeout', 'requestTimeout'] as const) {
      if (!remote && options[key] !== undefined) {
        throw invalidOptions(`${key} requires threadId or messagePort`)
      }
    }

    for (const key of ['threadId', 'connectTimeout', 'requestTimeout'] as const) {
      const value = options[key]
      if (value !== undefined && (!Number.isSafeInteger(value) || value < 0)) {
        throw invalidOptions(`${key} must be a non-negative safe integer`)
      }
    }

    this.#options = { ...options }
    this.#listeners = new Set()
    this.#disconnect = new Set()
    this.#pending = new Map()
    this.#sequence = 0
  }

  get (key: string, options?: GetOptions) {
    return this[kRequest]<Entry<T> | undefined>(Protocol.GET, { key, options })
  }

  set (key: string, value: T, options?: SetOptions) {
    return this[kRequest]<void>(Protocol.SET, { key, value, options })
  }

  delete (key: string) {
    return this[kRequest]<void>(Protocol.DELETE, { key })
  }

  updateValidity (key: string, expiresAt: number | null) {
    return this[kRequest]<void>(Protocol.UPDATE_VALIDITY, { key, expiresAt })
  }

  list<O extends ListOptions = {}> (options?: O) {
    return this[kRequest]<ListItem<T, O>[]>(Protocol.LIST, { options })
  }

  listByTags<O extends ListOptions = {}> (tags: TagFilter, options?: O) {
    return this[kRequest]<ListItem<T, O>[]>(Protocol.LIST_BY_TAGS, { tags, options })
  }

  children<O extends ChildrenOptions = {}> (key: string, options?: O) {
    return this[kRequest]<ListItem<T, O>[]>(Protocol.CHILDREN, { key, options })
  }

  listIterator<O extends IteratorOptions = {}> (options?: O) {
    return this[kIterate](Protocol.LIST, {}, options)
  }

  listByTagsIterator<O extends IteratorOptions = {}> (tags: TagFilter, options?: O) {
    return this[kIterate](Protocol.LIST_BY_TAGS, { tags }, options)
  }

  childrenIterator<O extends ChildrenIteratorOptions = {}> (key: string, options?: O) {
    return this[kIterate](Protocol.CHILDREN, { key }, options)
  }

  subscribe (listener: CacheListener): Unsubscribe {
    this.check()

    // All local listeners share one subscription to the provider or server.
    if (!this.#listeners.size) {
      if (this.#port) {
        this.send(this.#port, { type: Protocol.SUBSCRIBE })
      } else {
        this.#unsubscribe = this.#provider!.subscribe(event => {
          for (const listener of this.#listeners) {
            listener(event)
          }
        })
      }
    }

    this.#listeners.add(listener)
    return () => {
      if (this.#listeners.delete(listener) && !this.#listeners.size) {
        this.#unsubscribe?.()
        if (this.#port) {
          this.send(this.#port, { type: Protocol.UNSUBSCRIBE })
        }
      }
    }
  }

  onDisconnect (listener: DisconnectListener): Unsubscribe {
    this.check()
    this.#disconnect.add(listener)
    return () => {
      this.#disconnect.delete(listener)
    }
  }

  [kCreateProvider] (options: ProviderOptions<T>) {
    return new Provider<T>(options)
  }

  async [kInitialize] () {
    const options = this.#options

    // A supplied provider belongs to the caller and must already be initialized.
    if (options.threadId === undefined && !options.messagePort) {
      // Retain the owned provider across attempts. Closing it here would also
      // permanently close the storage that the next attempt needs to reuse.
      this.#provider ??= options.provider ?? this[kCreateProvider](options)
      if (!options.provider) {
        await this.#provider.initialize()
      } else if (!options.provider.initialized) {
        throw new MemoriaError('MEMORIA_NOT_INITIALIZED')
      }
      return
    }

    // Resolve the optional thread transport only when connecting by thread ID.
    const postToThread =
      options.threadId === undefined ? undefined : (await import('node:worker_threads')).postMessageToThread
    const channel = options.messagePort ? undefined : new MessageChannel()
    const port = options.messagePort ?? channel!.port1
    const ready = Promise.withResolvers<void>()
    const connection: CacheConnection = { port, ready, connected: false }
    this.#port = port

    const onMessage = this[kOnMessage].bind(this, connection)
    const onClose = this[kOnClose].bind(this, connection)

    port.on('message', onMessage)
    port.once('close', onClose)

    const timeout = options.connectTimeout ?? 5000
    const timer = setTimeout(() => ready.reject(new MemoriaError('MEMORIA_CONNECT_FAILED')), timeout)
    try {
      if (channel) {
        if (!postToThread) {
          throw new MemoriaError('MEMORIA_CONNECT_FAILED', undefined, 'postMessageToThread is unavailable')
        }
        postToThread(
          options.threadId!,
          {
            type: Protocol.CONNECT,
            name: options.name ?? 'default',
            port: channel.port2
          } satisfies ConnectRequest,
          [channel.port2],
          timeout
        ).catch(ready.reject)
      }

      // Delivery of the port does not mean a server with the requested name accepted it.
      await ready.promise
      connection.connected = true
      port.unref()
    } catch (cause) {
      port.off('message', onMessage)
      port.off('close', onClose)

      // A caller-supplied port can be reused on the next initialization attempt.
      if (channel) {
        port.close()
        channel.port2.close()
      } else {
        port.unref()
      }
      throw new MemoriaError('MEMORIA_CONNECT_FAILED', cause)
    } finally {
      clearTimeout(timer)
    }
  }

  [kOnMessage] ({ ready, port }: CacheConnection, raw: unknown) {
    let message: WireMessage<T>
    try {
      message = this[kDeserialize](raw)
    } catch (cause) {
      const error = new MemoriaError('MEMORIA_SERIALIZATION_FAILED', cause)
      ready.reject(error)
      for (const id of this.#pending.keys()) {
        this.#settle(id, 'reject', error)
      }
      port.close()
      return
    }

    switch (message.type) {
      case Protocol.READY:
        ready.resolve()
        break
      case Protocol.EVENT:
        if (message.event) {
          for (const listener of this.#listeners) {
            listener(message.event)
          }
        }
        break

      // A timed-out request can still receive a reply.
      case Protocol.ERROR:
        this.#settle(
          message.id!,
          'reject',
          Object.assign(message.error ?? new Error(message.code), { code: message.code })
        )
        break
      case Protocol.RESPONSE:
        this.#settle(message.id!, 'resolve', message.result)
        break
    }
  }

  [kOnClose] ({ ready, connected }: CacheConnection) {
    if (!connected) {
      ready.reject(new MemoriaError('MEMORIA_CONNECT_FAILED'))
      return
    }

    const error = new MemoriaError('MEMORIA_DISCONNECTED')
    for (const id of this.#pending.keys()) {
      this.#settle(id, 'reject', error)
    }
    this.close().catch(error => process.emitWarning(error))
    for (const listener of this.#disconnect) {
      listener(error)
    }
  }

  async [kClose] () {
    this.#listeners.clear()
    this.#disconnect.clear()
    await closeAll(
      () => this.#unsubscribe?.(),
      () => this.#port?.close(),
      () => (this.#options.provider ? undefined : this.#provider?.close())
    )
  }

  [kRequest]<R = unknown> (type: string, payload: Payload<T> & Record<string, unknown> = {}): Promise<R> {
    return this.run(async () => {
      if (this.#provider) {
        return (await this.#provider[kDispatch]({ ...payload, type }, this.id)) as R
      }

      // Keep the worker alive until its last outstanding request settles.
      const id = ++this.#sequence
      const pending: Pending = Promise.withResolvers<unknown>()
      const port = this.#port!
      this.#pending.set(id, pending)
      port.ref()

      try {
        if (this.#options.requestTimeout !== undefined) {
          pending.timer = setTimeout(
            () => this.#settle(id, 'reject', new MemoriaError('MEMORIA_TIMEOUT')),
            this.#options.requestTimeout
          )
        }
        this.send(port, { ...payload, type, id, source: this.id })
      } catch (cause) {
        this.#settle(id, 'reject', cause)
      }

      return pending.promise as Promise<R>
    })
  }

  // eslint-disable-next-line @stylistic/generator-star-spacing
  async *[kIterate]<O extends IteratorOptions> (
    type: string,
    payload: Payload<T>,
    options?: O
  ): AsyncIterableIterator<ListItem<T, O>> {
    const batchSize = options?.batchSize ?? 10
    let offset = options?.offset ?? 0
    if (!Number.isSafeInteger(batchSize) || batchSize <= 0 || !Number.isSafeInteger(offset) || offset < 0) {
      throw new MemoriaError('MEMORIA_INVALID_OPTIONS')
    }

    // Each page is a separate request; abandoning an iterator leaves no cursor on the provider.
    while (true) {
      const page = await this[kRequest]<ListItem<T, O>[]>(type, {
        ...payload,
        options: { ...options, batchSize, offset }
      })
      // eslint-disable-next-line @stylistic/yield-star-spacing
      yield* page
      if (page.length < batchSize) {
        return
      }
      offset += page.length
    }
  }

  #settle (id: number, action: 'resolve' | 'reject', value: unknown) {
    const pending = this.#pending.get(id)
    if (!pending) {
      return
    }

    // Retire the request before settling it so a late response or timeout cannot settle it again.
    clearTimeout(pending.timer)
    this.#pending.delete(id)
    if (!this.#pending.size) {
      this.#port!.unref()
    }
    pending[action](value)
  }
}

/* Public operations, without the extension hooks available to subclasses. */
export type CacheAPI<T = unknown> = Pick<Cache<T>, Extract<keyof Cache<T>, string>>

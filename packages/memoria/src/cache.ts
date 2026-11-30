import { randomUUID } from 'node:crypto'
import { MessageChannel, postMessageToThread, type MessagePort } from 'node:worker_threads'
import { Provider } from './provider.ts'
import {
  kDispatch,
  kPortClosingListener,
  kPortMessagingListener,
  MemoriaError,
  Protocol,
  type PortWithListeners,
  type Request,
  type SerializedMessage,
  type Message as WireMessage
} from './shared.ts'
import type {
  CacheEvent,
  CacheListener,
  ChildrenIteratorOptions,
  ChildrenOptions,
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

type Payload<T> = Omit<Request<T>, 'type'>
type CacheStatus = 'initializing' | 'ready' | 'closing' | 'closed'

interface Pending extends PromiseWithResolvers<unknown> {
  timer?: NodeJS.Timeout
}

export interface CacheOptions<T = unknown> extends ProviderOptions {
  provider?: Provider<T>
  threadId?: number
  messagePort?: MessagePort
  name?: string
  connectTimeout?: number
  requestTimeout?: number
}

export interface Connection {
  port: MessagePort
  ready: PromiseWithResolvers<void>
  connected: boolean
}

export type CloseListener = (error: Error | undefined) => void | Promise<void>

export class Cache<T = unknown> {
  #id: string
  #options: CacheOptions<T>
  #remote: boolean
  #provider?: Provider<T>
  #port?: PortWithListeners
  #status: CacheStatus
  #connectionPromise?: Promise<void>
  #closePromise?: Promise<void>
  #closeError?: Error
  #changeSubscribers: Set<CacheListener>
  #closeSubscribers: Set<CloseListener>
  #unsubscribe?: Unsubscribe
  #pending: Map<number, Pending>
  #requests: Set<Promise<unknown>>
  #sequence: number

  constructor (options: CacheOptions<T> = {}) {
    const modes = (['provider', 'threadId', 'messagePort'] as const).filter(
      (key): boolean => options[key] !== undefined
    )
    this.#remote = options.threadId !== undefined || options.messagePort !== undefined

    if (modes.length > 1) {
      throw new MemoriaError(`The options ${modes.join(', ')} cannot be used together.`, 'MEMORIA_INVALID_OPTIONS')
    }

    if (modes.length) {
      for (const key of ['ttl', 'staleTtl', 'expirationResolution', 'maxEntries'] as const) {
        if (options[key] !== undefined) {
          throw new MemoriaError(`The option ${key} cannot be used with ${modes[0]}.`, 'MEMORIA_INVALID_OPTIONS')
        }
      }
    }

    if (options.name !== undefined && options.threadId === undefined) {
      throw new MemoriaError('The name option requires threadId.', 'MEMORIA_INVALID_OPTIONS')
    }

    for (const key of ['connectTimeout', 'requestTimeout'] as const) {
      if (!this.#remote && options[key] !== undefined) {
        throw new MemoriaError(`The option ${key} requires threadId or messagePort.`, 'MEMORIA_INVALID_OPTIONS')
      }
    }

    for (const key of ['threadId', 'connectTimeout', 'requestTimeout'] as const) {
      const value = options[key]
      if (value !== undefined && (!Number.isSafeInteger(value) || value < 0)) {
        throw new MemoriaError(`The value of ${key} must be a non-negative safe integer.`, 'MEMORIA_INVALID_OPTIONS')
      }
    }

    this.#id = randomUUID()
    this.#options = { ...options }
    this.#status = this.#remote ? 'initializing' : 'ready'
    this.#pending = new Map()
    this.#requests = new Set()
    this.#sequence = 0
    this.#changeSubscribers = new Set()
    this.#closeSubscribers = new Set()
    this.#unsubscribe = undefined

    if (!this.#remote) {
      this.#provider = options.provider ?? new Provider<T>(options)
    }
  }

  get id (): string {
    return this.#id
  }

  get status (): CacheStatus {
    return this.#status
  }

  connect (): Promise<void> {
    if (this.#status === 'closing' || this.#status === 'closed') {
      return Promise.reject(new MemoriaError('The cache is closed.', 'MEMORIA_CLOSED'))
    }

    if (!this.#remote) {
      return Promise.reject(new MemoriaError('Connecting requires threadId or messagePort.', 'MEMORIA_INVALID_OPTIONS'))
    }

    // Concurrent callers share the attempt. A failed attempt can be retried.
    this.#connectionPromise ??= this.connectPort().catch((cause): never => {
      if (this.#status === 'ready') {
        this.#status = 'initializing'
      }
      this.#connectionPromise = undefined
      throw cause
    })

    return this.#connectionPromise
  }

  close (): Promise<void> {
    if (!this.#closePromise) {
      this.#status = 'closing'
      this.#closePromise = this.closeResources().finally((): void => {
        this.#status = 'closed'
        for (const listener of this.#closeSubscribers) {
          this.invokeListener(listener, this.#closeError)
        }

        this.#closeSubscribers.clear()
      })
    }

    return this.#closePromise
  }

  get (key: string, options?: GetOptions): Promise<Entry<T> | undefined> {
    return this.request<Entry<T> | undefined>(Protocol.GET, { key, options })
  }

  set (key: string, value: T, options?: SetOptions): Promise<void> {
    return this.request<void>(Protocol.SET, { key, value, options })
  }

  delete (key: string): Promise<void> {
    return this.request<void>(Protocol.DELETE, { key })
  }

  updateValidity (key: string, expiresAt: number | null): Promise<void> {
    return this.request<void>(Protocol.UPDATE_VALIDITY, { key, expiresAt })
  }

  list<O extends ListOptions = {}> (options?: O): Promise<ListItem<T, O>[]> {
    return this.request<ListItem<T, O>[]>(Protocol.LIST, { options })
  }

  listByTags<O extends ListOptions = {}> (tags: TagFilter, options?: O): Promise<ListItem<T, O>[]> {
    return this.request<ListItem<T, O>[]>(Protocol.LIST_BY_TAGS, { tags, options })
  }

  children<O extends ChildrenOptions = {}> (key: string, options?: O): Promise<ListItem<T, O>[]> {
    return this.request<ListItem<T, O>[]>(Protocol.CHILDREN, { key, options })
  }

  listIterator<O extends IteratorOptions = {}> (options?: O): AsyncIterableIterator<ListItem<T, O>> {
    return this.iterate(Protocol.LIST, {}, options)
  }

  listByTagsIterator<O extends IteratorOptions = {}> (
    tags: TagFilter,
    options?: O
  ): AsyncIterableIterator<ListItem<T, O>> {
    return this.iterate(Protocol.LIST_BY_TAGS, { tags }, options)
  }

  childrenIterator<O extends ChildrenIteratorOptions = {}> (
    key: string,
    options?: O
  ): AsyncIterableIterator<ListItem<T, O>> {
    return this.iterate(Protocol.CHILDREN, { key }, options)
  }

  subscribe (listener: CacheListener): Unsubscribe {
    if (this.#status === 'closing' || this.#status === 'closed') {
      throw new MemoriaError('The cache is closed.', 'MEMORIA_CLOSED')
    }

    this.toggleSubscription(true)
    this.#changeSubscribers.add(listener)

    let subscribed = true
    return (): void => {
      if (subscribed) {
        subscribed = false
        this.#changeSubscribers.delete(listener)
        this.toggleSubscription()
      }
    }
  }

  onClose (listener: CloseListener): Unsubscribe {
    if (this.#status === 'closing' || this.#status === 'closed') {
      throw new MemoriaError('The cache is closed.', 'MEMORIA_CLOSED')
    }

    this.#closeSubscribers.add(listener)

    let subscribed = true
    return (): void => {
      if (subscribed) {
        subscribed = false
        this.#closeSubscribers.delete(listener)
      }
    }
  }

  protected async connectPort (): Promise<void> {
    if (!postMessageToThread) {
      throw new MemoriaError('The function postMessageToThread is unavailable.', 'MEMORIA_CONNECT_FAILED')
    }

    const options = this.#options

    // Resolve the optional thread transport only when connecting by thread ID.
    let channel: MessageChannel | undefined

    if (!options.messagePort) {
      channel = new MessageChannel()
      this.#port = channel.port1
    } else {
      this.#port = options.messagePort
    }

    const port = this.#port
    const ready = Promise.withResolvers<void>()
    const connection: Connection = { port, ready, connected: false }

    port[kPortMessagingListener] = this.handleMessage.bind(this, connection)
    port[kPortClosingListener] = this.onPortClose.bind(this, connection)
    port.on('message', port[kPortMessagingListener])
    port.once('close', port[kPortClosingListener])

    const timeout = options.connectTimeout ?? 5000

    const timer = setTimeout(
      (): void => ready.reject(new MemoriaError('The connection timed out.', 'MEMORIA_CONNECT_FAILED')),
      timeout
    )

    try {
      if (channel) {
        postMessageToThread(
          options.threadId!,
          { type: Protocol.CONNECT, name: options.name ?? 'default', port: channel.port2 },
          [channel.port2],
          timeout
        ).catch(ready.reject)
      }

      // Delivery of the port does not mean a server with the requested name accepted it.
      await ready.promise
      if (this.#status === 'initializing') {
        this.#status = 'ready'
        this.toggleSubscription()
      }
      connection.connected = true
      port.unref()
    } catch (cause) {
      this.removePortListeners()

      // A caller-supplied port can be reused on the next connection attempt.
      if (channel) {
        this.#port = undefined
        port.close()
        channel.port2.close()
      } else {
        port.unref()
      }

      throw new MemoriaError('The connection failed.', 'MEMORIA_CONNECT_FAILED', cause)
    } finally {
      clearTimeout(timer)
    }
  }

  protected async closeResources (): Promise<void> {
    // Block new work immediately, but let the handshake and accepted requests settle.
    await this.#connectionPromise?.catch((): void => {})

    await Promise.allSettled(this.#requests)

    try {
      this.#changeSubscribers.clear()
      this.toggleSubscription()

      this.removePortListeners()
      this.#port?.close()

      if (!this.#options.provider) {
        await this.#provider?.close()
      }
    } catch (cause) {
      this.#closeError = new MemoriaError('The cache could not be closed.', 'MEMORIA_CLOSE_FAILED', cause)
      throw this.#closeError
    }
  }

  protected handleMessage ({ ready, port }: Connection, raw: unknown): void {
    let message: WireMessage<T>
    try {
      message = this.deserialize(raw)
    } catch (cause) {
      const error = new MemoriaError('The message could not be deserialized.', 'MEMORIA_SERIALIZATION_FAILED', cause)
      ready.reject(error)
      for (const id of this.#pending.keys()) {
        this.settle(id, 'reject', error)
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
          this.notifySubscribers(message.event)
        }

        break
      // A timed-out request can still receive a reply.
      case Protocol.ERROR:
        this.settle(
          message.id!,
          'reject',
          Object.assign(message.error ?? new Error('The remote cache request failed.'), { code: message.code })
        )
        break
      case Protocol.RESPONSE:
        this.settle(message.id!, 'resolve', message.result)
        break
    }
  }

  protected onPortClose ({ ready, connected }: Connection): void {
    if (!connected) {
      ready.reject(new MemoriaError('The port closed before the peer confirmed readiness.', 'MEMORIA_CONNECT_FAILED'))
      return
    }

    const error = new MemoriaError('The connection was lost.', 'MEMORIA_DISCONNECTED')
    this.#closeError = error
    for (const id of this.#pending.keys()) {
      this.settle(id, 'reject', error)
    }

    this.close().catch((error): void => process.emitWarning(error))
  }

  protected serialize (message: WireMessage<T>): SerializedMessage {
    return { message }
  }

  protected deserialize (message: unknown): WireMessage<T> {
    return message as WireMessage<T>
  }

  protected send (port: MessagePort, payload: WireMessage<T>): void {
    try {
      const { message, transferList } = this.serialize(payload)
      port.postMessage(message, transferList)
    } catch (cause) {
      throw new MemoriaError('The message could not be sent over the port.', 'MEMORIA_SERIALIZATION_FAILED', cause)
    }
  }

  protected async request<R = unknown> (type: string, payload: Payload<T> & Record<string, unknown> = {}): Promise<R> {
    if (this.#status === 'closing' || this.#status === 'closed') {
      throw new MemoriaError('The cache is closed.', 'MEMORIA_CLOSED')
    }

    if (this.#status !== 'ready') {
      throw new MemoriaError('The cache is not connected.', 'MEMORIA_NOT_CONNECTED')
    }

    const request = this.dispatch<R>(type, payload)
    this.#requests.add(request)

    try {
      return await request
    } finally {
      this.#requests.delete(request)
    }
  }

  // eslint-disable-next-line @stylistic/generator-star-spacing
  protected async *iterate<O extends IteratorOptions> (
    type: string,
    payload: Payload<T>,
    options?: O
  ): AsyncIterableIterator<ListItem<T, O>> {
    const batchSize = options?.batchSize ?? 10
    let offset = options?.offset ?? 0
    if (!Number.isSafeInteger(batchSize) || batchSize <= 0 || !Number.isSafeInteger(offset) || offset < 0) {
      throw new MemoriaError(
        'The batchSize must be a positive safe integer, and the offset must be a non-negative safe integer.',
        'MEMORIA_INVALID_OPTIONS'
      )
    }

    // Each page is a separate request; abandoning an iterator leaves no cursor on the provider.
    while (true) {
      const page = await this.request<ListItem<T, O>[]>(type, {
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

  protected async dispatch<R> (type: string, payload: Payload<T> & Record<string, unknown>): Promise<R> {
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
          (): void => this.settle(id, 'reject', new MemoriaError('The request timed out.', 'MEMORIA_TIMEOUT')),
          this.#options.requestTimeout
        )
      }
      this.send(port, { ...payload, type, id, source: this.id })
    } catch (cause) {
      this.settle(id, 'reject', cause)
    }

    return pending.promise as Promise<R>
  }

  protected settle (id: number, action: 'resolve' | 'reject', value: unknown): void {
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

  protected removePortListeners (): void {
    if (!this.#port) {
      return
    }

    this.#port.off('message', this.#port[kPortMessagingListener]!)
    this.#port.off('close', this.#port[kPortClosingListener]!)
  }

  protected toggleSubscription (subscribe: boolean | undefined = undefined): void {
    if (typeof subscribe === 'undefined') {
      subscribe = this.#changeSubscribers.size > 0
    }

    if (subscribe && (this.#status === 'closing' || this.#status === 'closed')) {
      return
    }

    if (!subscribe) {
      // Unsubscribe if there are no subscribers
      this.#unsubscribe?.()
    } else if (!this.#unsubscribe) {
      if (this.#remote) {
        if (this.#status !== 'ready') {
          return
        }

        this.send(this.#port!, { type: Protocol.SUBSCRIBE })

        this.#unsubscribe = this.unsubscribe.bind(this)
      } else {
        const unsubscribe = this.#provider!.subscribe(this.onProviderEvent.bind(this))
        this.#unsubscribe = this.unsubscribe.bind(this, unsubscribe)
      }
    }
  }

  protected onProviderEvent (event: CacheEvent): void {
    this.notifySubscribers(event)
  }

  protected notifySubscribers (event: CacheEvent): void {
    for (const subscriber of this.#changeSubscribers) {
      this.invokeListener(subscriber, event)
    }
  }

  protected unsubscribe (unsubscribe?: Unsubscribe): void {
    this.#unsubscribe = undefined

    if (unsubscribe) {
      unsubscribe()
    } else if (this.#status === 'ready') {
      this.send(this.#port!, { type: Protocol.UNSUBSCRIBE })
    }
  }

  protected async invokeListener<TEvent> (
    subscriber: (event: TEvent) => void | Promise<void>,
    event: TEvent
  ): Promise<void> {
    try {
      await subscriber(event)
    } catch (error) {
      process.emitWarning(error)
    }
  }
}

/* Public operations, without the extension hooks available to subclasses. */
export type CacheAPI<T = unknown> = Pick<Cache<T>, Extract<keyof Cache<T>, string>>

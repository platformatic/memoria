import { randomUUID } from 'node:crypto'
import { EventEmitter } from 'node:events'
import { MessageChannel, MessagePort, postMessageToThread } from 'node:worker_threads'
import { MemoryCache } from './cache.ts'
import { NamespacedCache, tagFor, type TaggedCache } from './namespace.ts'
import { validateSchema, validateValue } from './schema.ts'
import {
  kPortClosingListener,
  kPortMessagingListener,
  MemoriaError,
  Protocol,
  validateName,
  type PortWithListeners
} from './shared.ts'
import type {
  BaseListOptions,
  Cache,
  CacheInfo,
  ChildrenIteratorOptions,
  ChildrenOptions,
  CloseListener,
  ConnectRequest,
  DisconnectListener,
  Entry,
  GetOptions,
  IteratorOptions,
  LifecycleStatus,
  ListItem,
  NamespaceDefaults,
  Operation,
  ReconnectListener,
  Response,
  SerializedMessage,
  Server,
  ServerOptions,
  SetOptions,
  TagFilter,
  Unsubscribe,
  Message as WireMessage,
  WorkerCacheOptions
} from './types.ts'

interface Pending extends PromiseWithResolvers<unknown> {
  timer?: NodeJS.Timeout
}

export class WorkerServer<T = unknown> implements Server {
  #id: string
  #status: LifecycleStatus
  #closePromise?: Promise<void>
  #cache: TaggedCache<T>
  #closeCache: boolean
  #name: string
  #ports: Set<PortWithListeners>
  #requests: Set<Promise<void>>
  #accept: (message: unknown) => void
  #keepAlive?: MessageChannel

  constructor ({ cache, closeCache = false, name = 'default' }: ServerOptions<T> = {}) {
    this.#id = randomUUID()
    this.#status = 'ready'
    this.#cache = cache ?? new MemoryCache<T>()
    this.#closeCache = cache === undefined || closeCache
    this.#name = name
    this.#ports = new Set()
    this.#requests = new Set()

    this.#accept = this.#handleConnection.bind(this)
    this.#startListening()
  }

  get id (): string {
    return this.#id
  }

  get status (): LifecycleStatus {
    return this.#status
  }

  [Symbol.asyncDispose] (): Promise<void> {
    return this.close()
  }

  close (): Promise<void> {
    if (!this.#closePromise) {
      this.#status = 'closing'
      this.#closePromise = this.#closeResources().finally((): void => {
        this.#status = 'closed'
      })
    }

    return this.#closePromise
  }

  #startListening (): void {
    if (this.#cache.status !== 'ready') {
      throw new MemoriaError('The cache is closed.', 'MEMORIA_CLOSED')
    }

    try {
      if (!this.#keepAlive) {
        // A worker hosting only this server must stay alive between client connections.
        this.#keepAlive = new MessageChannel()
        this.#keepAlive.port1.ref()
        process.on('workerMessage', this.#accept)
      }
    } catch (cause) {
      // A failed constructor must not leave a listener or keep-alive ports behind.
      process.off('workerMessage', this.#accept)
      this.#keepAlive?.port1.close()
      this.#keepAlive?.port2.close()
      if (this.#closeCache) {
        this.#cache.close().catch((error): void => process.emitWarning(error))
      }
      throw new MemoriaError('The server could not be started.', 'MEMORIA_INITIALIZATION_FAILED', cause)
    }
  }

  async #closeResources (): Promise<void> {
    // Keep client ports open until requests accepted before closing have finished.
    await Promise.allSettled(this.#requests)

    const ports = [...this.#ports]
    this.#ports.clear()

    try {
      try {
        process.off('workerMessage', this.#accept)
        this.#keepAlive?.port1.close()
        this.#keepAlive?.port2.close()

        for (const port of ports) {
          this.#removePortListeners(port)
          port.close()
        }
      } finally {
        if (this.#closeCache) {
          await this.#cache.close()
        }
      }
    } catch (cause) {
      throw new MemoriaError('The server could not be closed.', 'MEMORIA_CLOSE_FAILED', cause)
    }
  }

  #handleConnection (raw: unknown): void {
    // Multiple named servers can receive the same workerMessage.
    const request = raw as ConnectRequest | null
    if (
      this.#status !== 'ready' ||
      request?.type !== Protocol.CONNECT ||
      request.name !== this.#name ||
      !(request.port instanceof MessagePort)
    ) {
      return
    }

    const port: PortWithListeners = request.port
    this.#ports.add(port)

    port[kPortMessagingListener] = this.#onPortMessage.bind(this, port)
    port[kPortClosingListener] = this.#onPortClose.bind(this, port)
    port.on('message', port[kPortMessagingListener])
    port.once('close', port[kPortClosingListener])

    // The port queues this confirmation even if the client has not received its end yet.
    this.#send(port, { type: Protocol.READY })
  }

  async #handleMessage (port: PortWithListeners, raw: unknown): Promise<void> {
    let id: number | undefined
    try {
      const message = this.#deserialize(raw)
      id = message.id

      if (typeof message.source !== 'string') {
        throw new MemoriaError('The request source must be a string.', 'MEMORIA_INVALID_OPTIONS')
      }

      const operation = message as Operation<T>
      let result: unknown

      // Translate wire requests into cache calls at the transport boundary.
      switch (operation.type) {
        case Protocol.GET:
          result = await this.#cache.get(operation.key, operation.options)
          break
        case Protocol.SET:
          result = await this.#cache.set(operation.key, operation.value, operation.options)
          break
        case Protocol.DELETE:
          result = await this.#cache.delete(operation.key)
          break
        case Protocol.DELETE_BY_TAGS:
          await this.#cache.deleteByTags(operation.tags, operation.internalTag)
          break
        case Protocol.LIST_CACHES:
          if (!this.#cache.listCaches) {
            throw new MemoriaError('The cache does not support discovery.', 'MEMORIA_UNSUPPORTED_OPERATION')
          }
          result = await this.#cache.listCaches()
          break
        case Protocol.PRUNE_EMPTY_CACHES:
          if (!this.#cache.pruneEmptyCaches) {
            throw new MemoriaError('The cache does not support pruning.', 'MEMORIA_UNSUPPORTED_OPERATION')
          }
          result = await this.#cache.pruneEmptyCaches()
          break
        case Protocol.UPDATE_VALIDITY:
          result = await this.#cache.updateValidity(operation.key, operation.expiresAt)
          break
        case Protocol.GET_METADATA:
          result = await this.#cache.getMetadata(operation.key, operation.options)
          break
        case Protocol.UPDATE_METADATA:
          await this.#cache.updateMetadata(operation.key, operation.metadata)
          break
        case Protocol.LIST:
          result = await this.#cache.list(operation.options)
          break
        case Protocol.LIST_BY_TAGS:
          result = await this.#cache.listByTags(operation.tags, operation.options)
          break
        case Protocol.CHILDREN:
          result = await this.#cache.children(operation.key, operation.options)
          break
        default:
          throw new MemoriaError('The cache request type is unknown.', 'MEMORIA_UNKNOWN_MESSAGE')
      }

      this.#send(port, { type: Protocol.RESPONSE, id, result })
    } catch (error) {
      if (id === undefined) {
        port.close()
        return
      }

      try {
        this.#send(port, { type: Protocol.ERROR, id, error, code: error.code })
      } catch {
        // A custom serializer or non-cloneable cause must not strand a request.
        port.close()
      }
    }
  }

  #onPortMessage (port: PortWithListeners, raw: unknown): void {
    if (this.#status !== 'ready') {
      return
    }

    const request = this.#handleMessage(port, raw)
    this.#requests.add(request)
    const forget = (): void => {
      this.#requests.delete(request)
    }
    request.then(forget, (error): void => {
      forget()
      process.emitWarning(error)
    })
  }

  #onPortClose (port: PortWithListeners): void {
    this.#ports.delete(port)
    this.#removePortListeners(port)
  }

  #serialize (message: WireMessage<T>): SerializedMessage {
    return { message }
  }

  #deserialize (message: unknown): WireMessage<T> {
    return message as WireMessage<T>
  }

  #send (port: MessagePort, payload: WireMessage<T>): void {
    try {
      const { message, transferList } = this.#serialize(payload)
      port.postMessage(message, transferList)
    } catch (cause) {
      throw new MemoriaError('The message could not be sent over the port.', 'MEMORIA_SERIALIZATION_FAILED', cause)
    }
  }

  #removePortListeners (port: PortWithListeners): void {
    if (port[kPortMessagingListener]) {
      port.off('message', port[kPortMessagingListener])
      delete port[kPortMessagingListener]
    }

    if (port[kPortClosingListener]) {
      port.off('close', port[kPortClosingListener])
      delete port[kPortClosingListener]
    }
  }
}

function validateInterval (delay: number): void {
  if (!Number.isInteger(delay) || delay < 0 || delay > 2147483647) {
    throw new MemoriaError(
      'The reconnect interval must be an integer between 0 and 2147483647 milliseconds.',
      'MEMORIA_INVALID_OPTIONS'
    )
  }
}

export class WorkerCache<T = unknown> implements Cache<T> {
  #id: string
  #options: WorkerCacheOptions<T>
  #port?: MessagePort
  #channel?: MessageChannel
  #retryTimer?: NodeJS.Timeout
  #status: LifecycleStatus
  #connected: boolean
  #connecting?: Promise<void>
  #ready?: PromiseWithResolvers<void>
  #closePromise?: Promise<void>
  #closeError?: Error
  #events: EventEmitter
  #pending: Map<number, Pending>
  #requests: Set<Promise<void>>
  #sequence: number
  #onMessage: (raw: unknown) => void
  #onClose: () => void

  constructor (options: WorkerCacheOptions<T>) {
    validateSchema(options.schema)
    if ((options.threadId === undefined) === (options.messagePort === undefined)) {
      throw new MemoriaError('Exactly one of threadId or messagePort is required.', 'MEMORIA_INVALID_OPTIONS')
    }
    if (options.name !== undefined && options.threadId === undefined) {
      throw new MemoriaError('The name option requires threadId.', 'MEMORIA_INVALID_OPTIONS')
    }
    for (const key of ['threadId', 'connectTimeout', 'requestTimeout', 'reconnectAttempts'] as const) {
      const value = options[key]
      if ((key === 'threadId' && typeof value === 'function') || (key === 'reconnectAttempts' && value === Infinity)) {
        continue
      }
      if (value !== undefined && (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0)) {
        throw new MemoriaError(`The value of ${key} must be a non-negative safe integer.`, 'MEMORIA_INVALID_OPTIONS')
      }
    }
    if (typeof options.reconnectInterval !== 'function') {
      validateInterval(options.reconnectInterval ?? 1000)
    }

    this.#id = randomUUID()
    this.#options = { ...options }
    this.#status = 'ready'
    this.#connected = false
    this.#events = new EventEmitter({ captureRejections: true })
    this.#pending = new Map()
    this.#requests = new Set()
    this.#sequence = 0
    this.#onMessage = this.#handleMessage.bind(this)
    this.#onClose = this.#handleClose.bind(this)
    if (options.messagePort instanceof MessagePort) {
      this.#port = options.messagePort
    }
  }

  get id (): string {
    return this.#id
  }

  get status (): LifecycleStatus {
    return this.#status
  }

  namespace<V = T> (name: string, defaults?: NamespaceDefaults): Cache<V> {
    return new NamespacedCache<V>(this, name, defaults, this.#options.namespace)
  }

  ref (id: string): string {
    validateName(id, 'id')
    return id
  }

  belongsTo (id: string): boolean {
    validateName(id, 'id')
    return true
  }

  get (key: string, options?: GetOptions): Promise<Entry<T> | undefined> {
    return this.#request({ type: Protocol.GET, key, options })
  }

  async set (key: string, value: T, options: SetOptions = {}): Promise<void> {
    validateName(key, 'id')
    const tagged = { ...options, internalTag: tagFor(key, options, this.#options.namespace?.mapper) }
    return this.#request({ type: Protocol.SET, key, value, options: tagged })
  }

  delete (key: string): Promise<void> {
    return this.#request({ type: Protocol.DELETE, key })
  }

  listCaches (): Promise<CacheInfo[]> {
    return this.#request({ type: Protocol.LIST_CACHES })
  }

  pruneEmptyCaches (): Promise<string[]> {
    return this.#request({ type: Protocol.PRUNE_EMPTY_CACHES })
  }

  deleteByTags (tags: TagFilter, internalTag?: string): Promise<void> {
    return this.#request({ type: Protocol.DELETE_BY_TAGS, tags, internalTag })
  }

  updateValidity (key: string, expiresAt: number | null): Promise<void> {
    return this.#request({ type: Protocol.UPDATE_VALIDITY, key, expiresAt })
  }

  getMetadata (key: string, options?: GetOptions): Promise<unknown> {
    return this.#request({ type: Protocol.GET_METADATA, key, options })
  }

  updateMetadata (key: string, metadata: unknown): Promise<void> {
    return this.#request({ type: Protocol.UPDATE_METADATA, key, metadata })
  }

  list<O extends BaseListOptions = {}> (options?: O): Promise<ListItem<T, O>[]> {
    return this.#request({
      type: Protocol.LIST,
      options: { ...options, offset: options?.offset ?? 0, limit: options?.limit ?? Number.MAX_SAFE_INTEGER }
    }) as Promise<ListItem<T, O>[]>
  }

  listByTags<O extends BaseListOptions = {}> (tags: TagFilter, options?: O): Promise<ListItem<T, O>[]> {
    return this.#request({
      type: Protocol.LIST_BY_TAGS,
      tags,
      options: { ...options, offset: options?.offset ?? 0, limit: options?.limit ?? Number.MAX_SAFE_INTEGER }
    }) as Promise<ListItem<T, O>[]>
  }

  children<O extends ChildrenOptions = {}> (key: string, options?: O): Promise<ListItem<T, O>[]> {
    return this.#request({
      type: Protocol.CHILDREN,
      key,
      options: { ...options, offset: options?.offset ?? 0, limit: options?.limit ?? Number.MAX_SAFE_INTEGER }
    }) as Promise<ListItem<T, O>[]>
  }

  listIterator<O extends IteratorOptions = {}> (options?: O): AsyncIterableIterator<ListItem<T, O>> {
    return this.#iterate(
      (offset, limit): Promise<ListItem<T, O>[]> =>
        this.list({ ...options, offset, limit }) as Promise<ListItem<T, O>[]>,
      options
    )
  }

  listByTagsIterator<O extends IteratorOptions = {}> (
    tags: TagFilter,
    options?: O
  ): AsyncIterableIterator<ListItem<T, O>> {
    return this.#iterate(
      (offset, limit): Promise<ListItem<T, O>[]> =>
        this.listByTags(tags, { ...options, offset, limit }) as Promise<ListItem<T, O>[]>,
      options
    )
  }

  childrenIterator<O extends ChildrenIteratorOptions = {}> (
    key: string,
    options?: O
  ): AsyncIterableIterator<ListItem<T, O>> {
    return this.#iterate(
      (offset, limit): Promise<ListItem<T, O>[]> =>
        this.children(key, { ...options, offset, limit }) as Promise<ListItem<T, O>[]>,
      options
    )
  }

  onDisconnect (listener: DisconnectListener): Unsubscribe {
    return this.#listen('disconnect', listener)
  }

  onReconnect (listener: ReconnectListener): Unsubscribe {
    return this.#listen('reconnect', listener)
  }

  onClose (listener: CloseListener): Unsubscribe {
    return this.#listen('close', listener)
  }

  [Symbol.asyncDispose] (): Promise<void> {
    return this.close()
  }

  close (): Promise<void> {
    if (!this.#closePromise) {
      this.#status = 'closing'
      this.#closePromise = this.#closeResources()
        .catch((cause): never => {
          this.#closeError = new MemoriaError('The worker cache could not be closed.', 'MEMORIA_CLOSE_FAILED', cause)
          throw this.#closeError
        })
        .finally((): void => {
          this.#status = 'closed'
          try {
            this.#events.emit('close', this.#closeError)
          } finally {
            this.#events.removeAllListeners()
          }
        })
    }

    return this.#closePromise
  }

  async connect (): Promise<void> {
    if (this.#status !== 'ready' || this.#connected) {
      this.#assertReady()
      return
    }
    if (this.#options.threadId !== undefined && !postMessageToThread) {
      throw new MemoriaError('The function postMessageToThread is unavailable.', 'MEMORIA_CONNECT_FAILED')
    }

    this.#connecting ??= this.#handshake().finally((): void => {
      this.#connecting = undefined
    })
    return this.#connecting
  }

  // Correlate each wire request with its response and keep the port alive until it settles.
  async #request<O extends Operation<T>> (operation: O): Promise<Response<T, O>> {
    this.#assertReady()

    const id = ++this.#sequence
    const pending: Pending = Promise.withResolvers<unknown>()
    this.#pending.set(id, pending)
    // Disconnection can reject the response while asynchronous input validation is still running.
    pending.promise.catch((): void => {})
    const request = Promise.withResolvers<void>()
    this.#requests.add(request.promise)
    this.#port!.ref()

    try {
      if (operation.type === Protocol.SET && this.#options.schema) {
        operation.value = await validateValue(this.#options.schema, operation.value)
      }
      if (this.#pending.has(id)) {
        if (this.#options.requestTimeout !== undefined) {
          pending.timer = setTimeout(
            (): void => this.#settle(id, 'reject', new MemoriaError('The request timed out.', 'MEMORIA_TIMEOUT')),
            this.#options.requestTimeout
          )
        }
        this.#send({ ...operation, id, source: this.id })
      }
    } catch (cause) {
      this.#settle(id, 'reject', cause)
    }

    try {
      const response = await pending.promise
      // Metadata and discovery results are independent of the value schema.
      if (
        operation.type === Protocol.GET_METADATA ||
        operation.type === Protocol.LIST_CACHES ||
        operation.type === Protocol.PRUNE_EMPTY_CACHES
      ) {
        return response as Response<T, O>
      }
      const result = response as Entry<T> | (string | Entry<T>)[] | undefined
      if (this.#options.schema) {
        if (Array.isArray(result)) {
          for (const entry of result) {
            if (typeof entry !== 'string') {
              entry.value = await validateValue(this.#options.schema, entry.value)
            }
          }
        } else if (result !== undefined) {
          result.value = await validateValue(this.#options.schema, result.value)
        }
      }
      return result as Response<T, O>
    } finally {
      this.#requests.delete(request.promise)
      request.resolve()
    }
  }

  #listen (event: string, listener: CloseListener | DisconnectListener | ReconnectListener): Unsubscribe {
    if (this.#status !== 'reconnecting') {
      this.#assertReady()
    }
    this.#events.on(event, listener)
    return (): void => {
      this.#events.off(event, listener)
    }
  }

  async #handshake (): Promise<void> {
    const ready = Promise.withResolvers<void>()
    this.#ready = ready
    const timeout = this.#options.connectTimeout ?? 5000
    const timer = setTimeout(
      (): void => ready.reject(new MemoriaError('The connection timed out.', 'MEMORIA_CONNECT_FAILED')),
      timeout
    )

    try {
      this.#attach(ready, timeout).catch(ready.reject)
      await ready.promise
      if (this.#closePromise) {
        throw new MemoriaError('The worker cache is closed.', 'MEMORIA_CLOSED')
      }
      this.#connected = true
      this.#port!.unref()
    } catch (cause) {
      this.#releasePort()
      throw new MemoriaError('The connection failed.', 'MEMORIA_CONNECT_FAILED', cause)
    } finally {
      clearTimeout(timer)
      this.#ready = undefined
    }
  }

  async #attach (ready: PromiseWithResolvers<void>, timeout: number): Promise<void> {
    const { messagePort, threadId, name } = this.#options
    const target = threadId ?? messagePort!
    const resolved = typeof target === 'function' ? await target() : target

    // A resolver can finish after close(), a timeout or even a later successful attempt.
    if (this.#ready !== ready || this.#closePromise) {
      if (resolved instanceof MessagePort && resolved !== this.#port) {
        resolved.close()
      }
      return
    }

    if (threadId !== undefined && typeof resolved === 'number' && Number.isSafeInteger(resolved) && resolved >= 0) {
      this.#channel = new MessageChannel()
      this.#port = this.#channel.port1
    } else if (messagePort !== undefined && resolved instanceof MessagePort) {
      this.#port = resolved
    } else {
      throw new MemoriaError('The resolver must return a valid thread ID or message port.', 'MEMORIA_INVALID_OPTIONS')
    }

    this.#port.on('message', this.#onMessage)
    this.#port.once('close', this.#onClose)
    if (this.#channel) {
      // Delivery alone does not mean the named server accepted the connection.
      await postMessageToThread(
        resolved as number,
        { type: Protocol.CONNECT, name: name ?? 'default', port: this.#channel.port2 },
        [this.#channel.port2],
        timeout
      )
    }
  }

  #assertReady (): void {
    if (this.#status === 'reconnecting') {
      throw new MemoriaError('The worker cache is disconnected.', 'MEMORIA_DISCONNECTED')
    }
    if (this.#status !== 'ready') {
      throw new MemoriaError('The worker cache is closed.', 'MEMORIA_CLOSED')
    }
    if (!this.#connected) {
      throw new MemoriaError('The worker cache is not connected.', 'MEMORIA_NOT_CONNECTED')
    }
  }

  async #closeResources (): Promise<void> {
    clearTimeout(this.#retryTimer)
    this.#ready?.reject(new MemoriaError('The worker cache is closed.', 'MEMORIA_CLOSED'))

    // Let accepted requests settle before closing a healthy connection.
    await Promise.allSettled(this.#requests)
    this.#releasePort()
  }

  #releasePort (): void {
    this.#port?.off('message', this.#onMessage)
    this.#port?.off('close', this.#onClose)
    this.#port?.close()
    this.#channel?.port2.close()
    this.#port = undefined
    this.#channel = undefined
    this.#connected = false
  }

  #handleMessage (raw: unknown): void {
    if (!raw || typeof raw !== 'object' || !('type' in raw) || typeof raw.type !== 'string') {
      this.#disconnect(new MemoriaError('The message could not be deserialized.', 'MEMORIA_SERIALIZATION_FAILED'))
      return
    }

    const message = raw as WireMessage<T>
    switch (message.type) {
      case Protocol.READY:
        this.#ready?.resolve()
        break
      case Protocol.RESPONSE:
        this.#settle(message.id!, 'resolve', message.result)
        break
      case Protocol.ERROR: {
        const error =
          message.error ??
          new MemoriaError('The remote cache request failed.', message.code ?? 'MEMORIA_UNKNOWN_MESSAGE')
        if (message.code !== undefined) {
          Object.assign(error, { code: message.code })
        }
        this.#settle(message.id!, 'reject', error)
        break
      }
    }
  }

  #handleClose (): void {
    if (!this.#connected) {
      this.#ready?.reject(
        new MemoriaError('The port closed before the peer confirmed readiness.', 'MEMORIA_CONNECT_FAILED')
      )
      return
    }

    this.#disconnect(new MemoriaError('The connection was lost.', 'MEMORIA_DISCONNECTED'))
  }

  #disconnect (error: Error): void {
    if (!this.#connected) {
      this.#ready?.reject(error)
      return
    }

    for (const id of this.#pending.keys()) {
      this.#settle(id, 'reject', error)
    }
    if (this.#closePromise) {
      this.#closeError = error
      return
    }

    this.#releasePort()
    this.#status = 'reconnecting'
    try {
      this.#events.emit('disconnect', error)
    } finally {
      this.#scheduleReconnect(1, error)
    }
  }

  #scheduleReconnect (attempt: number, error: Error): void {
    if (this.#closePromise) {
      return
    }
    const { reconnectAttempts = Infinity, reconnectInterval = 1000, messagePort } = this.#options
    if (attempt > reconnectAttempts || messagePort instanceof MessagePort) {
      this.#closeError = error
      this.close()
      return
    }

    let delay: number
    try {
      delay = typeof reconnectInterval === 'function' ? reconnectInterval(attempt) : reconnectInterval
      validateInterval(delay)
    } catch (cause) {
      this.#closeError = new MemoriaError('The reconnect interval is invalid.', 'MEMORIA_INVALID_OPTIONS', cause)
      this.close()
      return
    }

    if (this.#closePromise) {
      return
    }
    this.#retryTimer = setTimeout(async (): Promise<void> => {
      try {
        await this.#handshake()
      } catch (cause) {
        this.#scheduleReconnect(attempt + 1, cause as Error)
        return
      }
      if (!this.#closePromise) {
        this.#status = 'ready'
        this.#events.emit('reconnect')
      }
    }, delay)
    this.#retryTimer.unref()
  }

  #settle (id: number, action: 'resolve' | 'reject', value: unknown): void {
    const pending = this.#pending.get(id)
    if (!pending) {
      return
    }

    // Retire the request first so a late reply cannot settle another request.
    clearTimeout(pending.timer)
    this.#pending.delete(id)
    if (!this.#pending.size) {
      this.#port!.unref()
    }
    pending[action](value)
  }

  #send (message: WireMessage<T>): void {
    try {
      this.#port!.postMessage(message)
    } catch (cause) {
      throw new MemoriaError('The message could not be sent over the port.', 'MEMORIA_SERIALIZATION_FAILED', cause)
    }
  }

  // Prettier removes the space after the generator star required by Standard.
  // prettier-ignore
  async * #iterate<O extends IteratorOptions> (
    page: (offset: number, limit: number) => Promise<ListItem<T, O>[]>,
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

    // Fetch pages independently so an abandoned iterator holds no pending request.
    while (true) {
      const items = await page(offset, batchSize)
      yield * items
      if (items.length < batchSize) {
        return
      }
      offset += items.length
    }
  }
}

export async function createWorkerCache<T = unknown> (options: WorkerCacheOptions<T>): Promise<WorkerCache<T>> {
  const cache = new WorkerCache<T>(options)

  try {
    await cache.connect()
  } catch (cause) {
    await cache.close().catch((error): void => process.emitWarning(error))
    throw cause
  }

  return cache
}

export async function createWorkerServer<T = unknown> (options?: ServerOptions<T>): Promise<Server> {
  return new WorkerServer<T>(options)
}

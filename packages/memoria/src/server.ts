import { randomUUID } from 'node:crypto'
import { EventEmitter } from 'node:events'
import { MessageChannel, MessagePort, postMessageToThread } from 'node:worker_threads'
import { MemoryProvider } from './provider.ts'
import {
  kPortClosingListener,
  kPortMessagingListener,
  MemoriaError,
  Protocol,
  type PortWithListeners
} from './shared.ts'
import type {
  CloseListener,
  ConnectRequest,
  LifecycleStatus,
  ProviderAPI,
  ProviderOperation,
  ProviderResult,
  SerializedMessage,
  ServerAPI,
  ServerOptions,
  Message as WireMessage,
  Unsubscribe,
  WorkerProviderOptions
} from './types.ts'

export class Server<T = unknown> implements ServerAPI {
  #id: string
  #status: LifecycleStatus
  #closePromise?: Promise<void>
  #provider: ProviderAPI<T>
  #closeProvider: boolean
  #name: string
  #ports: Set<PortWithListeners>
  #requests: Set<Promise<void>>
  #accept: (message: unknown) => void
  #keepAlive?: MessageChannel

  constructor ({ provider, closeProvider = false, name = 'default' }: ServerOptions<T> = {}) {
    this.#id = randomUUID()
    this.#status = 'ready'
    this.#provider = provider ?? new MemoryProvider<T>()
    this.#closeProvider = provider === undefined || closeProvider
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
    const providerStatus = this.#provider.status
    if (providerStatus !== 'ready') {
      throw new MemoriaError('The provider is closed.', 'MEMORIA_CLOSED')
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
      if (this.#closeProvider) {
        this.#provider.close().catch((error): void => process.emitWarning(error))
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
        if (this.#closeProvider) {
          await this.#provider.close()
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

      const result = await this.#provider.dispatch(message as ProviderOperation<T>, message.source)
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

export async function createWorkerServer<T = unknown> (options?: ServerOptions<T>): Promise<ServerAPI> {
  return new Server<T>(options)
}

interface Pending extends PromiseWithResolvers<unknown> {
  timer?: NodeJS.Timeout
}

export class WorkerProvider<T = unknown> implements ProviderAPI<T> {
  #options: WorkerProviderOptions
  #port: MessagePort
  #channel?: MessageChannel
  #status: LifecycleStatus
  #connected: boolean
  #ready?: PromiseWithResolvers<void>
  #closePromise?: Promise<void>
  #closeError?: Error
  #events: EventEmitter
  #pending: Map<number, Pending>
  #sequence: number
  #onMessage: (raw: unknown) => void
  #onClose: () => void

  constructor (options: WorkerProviderOptions) {
    if ((options.threadId === undefined) === (options.messagePort === undefined)) {
      throw new MemoriaError('Exactly one of threadId or messagePort is required.', 'MEMORIA_INVALID_OPTIONS')
    }
    if (options.name !== undefined && options.threadId === undefined) {
      throw new MemoriaError('The name option requires threadId.', 'MEMORIA_INVALID_OPTIONS')
    }
    for (const key of ['threadId', 'connectTimeout', 'requestTimeout'] as const) {
      const value = options[key]
      if (value !== undefined && (!Number.isSafeInteger(value) || value < 0)) {
        throw new MemoriaError(`The value of ${key} must be a non-negative safe integer.`, 'MEMORIA_INVALID_OPTIONS')
      }
    }

    this.#options = { ...options }
    this.#status = 'ready'
    this.#connected = false
    this.#events = new EventEmitter({ captureRejections: true })
    this.#pending = new Map()
    this.#sequence = 0
    this.#onMessage = this.#handleMessage.bind(this)
    this.#onClose = this.#handleClose.bind(this)
    this.#channel = options.messagePort ? undefined : new MessageChannel()
    this.#port = options.messagePort ?? this.#channel!.port1
  }

  get status (): LifecycleStatus {
    return this.#status
  }

  async dispatch<O extends ProviderOperation<T>> (operation: O, source: string): Promise<ProviderResult<T, O>> {
    this.#assertReady()

    const id = ++this.#sequence
    const pending: Pending = Promise.withResolvers<unknown>()
    this.#pending.set(id, pending)
    this.#port.ref()

    try {
      if (this.#options.requestTimeout !== undefined) {
        pending.timer = setTimeout(
          (): void => this.#settle(id, 'reject', new MemoriaError('The request timed out.', 'MEMORIA_TIMEOUT')),
          this.#options.requestTimeout
        )
      }
      this.#send({ ...operation, id, source })
    } catch (cause) {
      this.#settle(id, 'reject', cause)
    }

    return (await pending.promise) as ProviderResult<T, O>
  }

  onClose (listener: CloseListener): Unsubscribe {
    this.#assertReady()
    this.#events.on('close', listener)
    return (): void => {
      this.#events.off('close', listener)
    }
  }

  close (): Promise<void> {
    if (!this.#closePromise) {
      this.#status = 'closing'
      this.#closePromise = this.#closeResources()
        .catch((cause): never => {
          this.#closeError = new MemoriaError('The worker provider could not be closed.', 'MEMORIA_CLOSE_FAILED', cause)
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
    if (this.#channel && !postMessageToThread) {
      throw new MemoriaError('The function postMessageToThread is unavailable.', 'MEMORIA_CONNECT_FAILED')
    }

    const ready = Promise.withResolvers<void>()
    this.#ready = ready
    const timeout = this.#options.connectTimeout ?? 5000
    const timer = setTimeout(
      (): void => ready.reject(new MemoriaError('The connection timed out.', 'MEMORIA_CONNECT_FAILED')),
      timeout
    )

    try {
      this.#port.on('message', this.#onMessage)
      this.#port.once('close', this.#onClose)
      if (this.#channel) {
        postMessageToThread(
          this.#options.threadId!,
          { type: Protocol.CONNECT, name: this.#options.name ?? 'default', port: this.#channel.port2 },
          [this.#channel.port2],
          timeout
        ).catch(ready.reject)
      }

      // Delivery of a port does not mean the requested server accepted the connection.
      await ready.promise
      if (this.#status !== 'ready') {
        throw this.#closeError ?? new MemoriaError('The worker provider is closed.', 'MEMORIA_CLOSED')
      }
      this.#connected = true
      this.#port.unref()
    } catch (cause) {
      throw new MemoriaError('The connection failed.', 'MEMORIA_CONNECT_FAILED', cause)
    } finally {
      clearTimeout(timer)
      this.#ready = undefined
    }
  }

  #assertReady (): void {
    if (this.#status !== 'ready') {
      throw new MemoriaError('The worker provider is closed.', 'MEMORIA_CLOSED')
    }
    if (!this.#connected) {
      throw new MemoriaError('The worker provider is not connected.', 'MEMORIA_NOT_CONNECTED')
    }
  }

  async #closeResources (): Promise<void> {
    // Let accepted requests settle before closing a healthy connection.
    await Promise.allSettled([...this.#pending.values()].map(pending => pending.promise))

    this.#port.off('message', this.#onMessage)
    this.#port.off('close', this.#onClose)
    this.#port.close()
    this.#channel?.port2.close()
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
      this.#disconnect(
        new MemoriaError('The port closed before the peer confirmed readiness.', 'MEMORIA_CONNECT_FAILED')
      )
      return
    }

    this.#disconnect(new MemoriaError('The connection was lost.', 'MEMORIA_DISCONNECTED'))
  }

  #disconnect (error: Error): void {
    this.#closeError ??= error
    this.#ready?.reject(error)
    for (const id of this.#pending.keys()) {
      this.#settle(id, 'reject', error)
    }
    this.close()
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
      this.#port.unref()
    }
    pending[action](value)
  }

  #send (message: WireMessage<T>): void {
    try {
      this.#port.postMessage(message)
    } catch (cause) {
      throw new MemoriaError('The message could not be sent over the port.', 'MEMORIA_SERIALIZATION_FAILED', cause)
    }
  }
}

export async function createWorkerProvider<T = unknown> (options: WorkerProviderOptions): Promise<ProviderAPI<T>> {
  const provider = new WorkerProvider<T>(options)

  try {
    await provider.connect()
  } catch (cause) {
    await provider.close().catch((error): void => process.emitWarning(error))
    throw cause
  }

  return provider
}

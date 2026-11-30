import { randomUUID } from 'node:crypto'
import { MessageChannel, MessagePort } from 'node:worker_threads'
import { Provider } from './provider.ts'
import {
  kDispatch,
  kPortClosingListener,
  kPortMessagingListener,
  kUnsubscribe,
  MemoriaError,
  Protocol,
  type ConnectRequest,
  type PortWithListeners,
  type SerializedMessage,
  type Message as WireMessage
} from './shared.ts'
import type { CacheEvent, Unsubscribe } from './types.ts'

export interface ServerOptions<T = unknown> {
  provider?: Provider<T>
  name?: string
}

type ServerStatus = 'initializing' | 'ready' | 'closing' | 'closed'

interface ClientPort extends PortWithListeners {
  [kUnsubscribe]?: Unsubscribe
}

export class Server<T = unknown> {
  #id: string
  #status: ServerStatus
  #startPromise?: Promise<void>
  #closePromise?: Promise<void>
  #provider: Provider<T>
  #ownsProvider: boolean
  #name: string
  #ports: Set<ClientPort>
  #requests: Set<Promise<void>>
  #accept: (message: unknown) => void
  #keepAlive?: MessageChannel

  constructor ({ provider, name = 'default' }: ServerOptions<T> = {}) {
    this.#id = randomUUID()
    this.#status = 'initializing'
    this.#provider = provider ?? new Provider<T>()
    this.#ownsProvider = this.#provider !== provider
    this.#name = name
    this.#ports = new Set()
    this.#requests = new Set()

    this.#accept = this.handleConnection.bind(this)
  }

  get id (): string {
    return this.#id
  }

  get status (): ServerStatus {
    return this.#status
  }

  start (): Promise<void> {
    if (this.#status === 'closing' || this.#status === 'closed') {
      return Promise.reject(new MemoriaError('The server is closed.', 'MEMORIA_CLOSED'))
    }

    // Concurrent callers share startup and can retry after a failure.
    this.#startPromise ??= this.startListening().catch((cause): never => {
      if (this.#status === 'ready') {
        this.#status = 'initializing'
      }
      this.#startPromise = undefined
      throw cause
    })

    return this.#startPromise
  }

  close (): Promise<void> {
    if (!this.#closePromise) {
      this.#status = 'closing'
      this.#closePromise = this.closeResources().finally((): void => {
        this.#status = 'closed'
      })
    }

    return this.#closePromise
  }

  protected async startListening (): Promise<void> {
    const providerStatus = this.#provider.status
    if (providerStatus === 'initializing') {
      throw new MemoriaError('The provider is not initialized.', 'MEMORIA_NOT_INITIALIZED')
    }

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

      if (this.#status === 'initializing') {
        this.#status = 'ready'
      }
    } catch (cause) {
      throw new MemoriaError('The server could not be started.', 'MEMORIA_INITIALIZATION_FAILED', cause)
    }
  }

  protected async closeResources (): Promise<void> {
    // Keep client ports open until requests accepted before closing have finished.
    await this.#startPromise?.catch((): void => {})
    await Promise.allSettled(this.#requests)

    const ports = [...this.#ports]
    this.#ports.clear()

    try {
      try {
        process.off('workerMessage', this.#accept)
        this.#keepAlive?.port1.close()
        this.#keepAlive?.port2.close()

        for (const port of ports) {
          this.removePortListeners(port)
          this.unsubscribePort(port)
          port.close()
        }
      } finally {
        if (this.#ownsProvider) {
          await this.#provider.close()
        }
      }
    } catch (cause) {
      throw new MemoriaError('The server could not be closed.', 'MEMORIA_CLOSE_FAILED', cause)
    }
  }

  protected handleConnection (raw: unknown): void {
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

    const port: ClientPort = request.port
    this.#ports.add(port)

    port[kPortMessagingListener] = this.onPortMessage.bind(this, port)
    port[kPortClosingListener] = this.onPortClose.bind(this, port)
    port.on('message', port[kPortMessagingListener])
    port.once('close', port[kPortClosingListener])

    // The port queues this confirmation even if the client has not received its end yet.
    this.send(port, { type: Protocol.READY })
  }

  protected async handleMessage (port: ClientPort, raw: unknown): Promise<void> {
    let id: number | undefined
    try {
      const message = this.deserialize(raw)
      id = message.id

      switch (message.type) {
        case Protocol.SUBSCRIBE:
          port[kUnsubscribe] ??= this.#provider.subscribe(this.forwardEvent.bind(this, port))
          break
        case Protocol.UNSUBSCRIBE:
          this.unsubscribePort(port)
          break
        default: {
          if (typeof message.source !== 'string') {
            throw new MemoriaError('The request source must be a string.', 'MEMORIA_INVALID_OPTIONS')
          }

          const result = await this.#provider[kDispatch](message, message.source)
          this.send(port, { type: Protocol.RESPONSE, id, result })
        }
      }
    } catch (error) {
      if (id === undefined) {
        port.close()
        return
      }

      try {
        this.send(port, { type: Protocol.ERROR, id, error, code: error.code })
      } catch {
        // A custom serializer or non-cloneable cause must not strand a request.
        port.close()
      }
    }
  }

  protected onPortMessage (port: ClientPort, raw: unknown): void {
    if (this.#status !== 'ready') {
      return
    }

    const request = this.handleMessage(port, raw)
    this.#requests.add(request)
    const forget = (): void => {
      this.#requests.delete(request)
    }
    request.then(forget, (error): void => {
      forget()
      process.emitWarning(error)
    })
  }

  protected onPortClose (port: ClientPort): void {
    this.#ports.delete(port)
    this.removePortListeners(port)
    this.unsubscribePort(port)
  }

  protected forwardEvent (port: ClientPort, event: CacheEvent): void {
    this.send(port, { type: Protocol.EVENT, event })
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

  protected removePortListeners (port: ClientPort): void {
    if (port[kPortMessagingListener]) {
      port.off('message', port[kPortMessagingListener])
      delete port[kPortMessagingListener]
    }

    if (port[kPortClosingListener]) {
      port.off('close', port[kPortClosingListener])
      delete port[kPortClosingListener]
    }
  }

  protected unsubscribePort (port: ClientPort): void {
    const unsubscribe = port[kUnsubscribe]
    delete port[kUnsubscribe]
    unsubscribe?.()
  }
}

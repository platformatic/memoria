import { randomUUID } from 'node:crypto'
import { MessageChannel, MessagePort } from 'node:worker_threads'
import { Provider } from './provider.ts'
import {
  kPortClosingListener,
  kPortMessagingListener,
  kPortUnsubscribe,
  MemoriaError,
  Protocol,
  type PortWithListeners
} from './shared.ts'
import type {
  CacheEvent,
  ConnectRequest,
  LifecycleStatus,
  ProviderAPI,
  ProviderOperation,
  SerializedMessage,
  ServerAPI,
  ServerOptions,
  Message as WireMessage
} from './types.ts'

export class Server<T = unknown> implements ServerAPI {
  #id: string
  #status: LifecycleStatus
  #closePromise?: Promise<void>
  #provider: ProviderAPI<T>
  #ownsProvider: boolean
  #name: string
  #ports: Set<PortWithListeners>
  #requests: Set<Promise<void>>
  #accept: (message: unknown) => void
  #keepAlive?: MessageChannel

  constructor ({ provider, ownsProvider = false, name = 'default' }: ServerOptions<T> = {}) {
    this.#id = randomUUID()
    this.#status = 'ready'
    this.#provider = provider ?? new Provider<T>()
    this.#ownsProvider = provider === undefined || ownsProvider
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
      if (this.#ownsProvider) {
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
          this.#unsubscribePort(port)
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

      switch (message.type) {
        case Protocol.SUBSCRIBE:
          port[kPortUnsubscribe] ??= this.#provider.subscribe(this.#forwardEvent.bind(this, port))
          break
        case Protocol.UNSUBSCRIBE:
          this.#unsubscribePort(port)
          break
        default: {
          if (typeof message.source !== 'string') {
            throw new MemoriaError('The request source must be a string.', 'MEMORIA_INVALID_OPTIONS')
          }

          const result = await this.#provider.dispatch(message as ProviderOperation<T>, message.source)
          this.#send(port, { type: Protocol.RESPONSE, id, result })
        }
      }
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
    this.#unsubscribePort(port)
  }

  #forwardEvent (port: PortWithListeners, event: CacheEvent): void {
    this.#send(port, { type: Protocol.EVENT, event })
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

  #unsubscribePort (port: PortWithListeners): void {
    const unsubscribe = port[kPortUnsubscribe]
    delete port[kPortUnsubscribe]
    unsubscribe?.()
  }
}

export async function createWorkerServer<T = unknown> (options?: ServerOptions<T>): Promise<ServerAPI> {
  return new Server<T>(options)
}

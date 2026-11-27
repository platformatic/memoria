import { MessageChannel, MessagePort } from 'node:worker_threads'
import { MemoriaError, closeAll, kClose, kInitialize } from './lifecycle.ts'
import { Protocol, type ConnectRequest } from './protocol.ts'
import { kDispatch, type Provider } from './provider.ts'
import { Transport, kDeserialize } from './transport.ts'
import type { Unsubscribe } from './types.ts'

export interface ServerOptions<T = unknown> {
  provider: Provider<T>
  name?: string
}

const kUnsubscribe = Symbol('plt.memoria.server.unsubscribe')
export const kAttach = Symbol('plt.memoria.server.attach')

interface ClientPort extends MessagePort {
  [kUnsubscribe]?: Unsubscribe
}

export class Server<T = unknown> extends Transport<T> {
  #provider: Provider<T>
  #name: string
  #ports: Set<ClientPort>
  #accept: (message: unknown) => void
  #keepAlive?: MessageChannel

  constructor ({ provider, name = 'default' }: ServerOptions<T>) {
    super()

    this.#provider = provider
    this.#name = name
    this.#ports = new Set()

    this.#accept = this[kAttach].bind(this)
  }

  connect () {
    this.check()
    const { port1, port2 } = new MessageChannel()
    this[kAttach]({ type: Protocol.CONNECT, name: this.#name, port: port1 } satisfies ConnectRequest)
    return port2
  }

  async [kInitialize] () {
    if (!this.#provider.initialized) {
      throw new MemoriaError('MEMORIA_NOT_INITIALIZED')
    }

    process.on('workerMessage', this.#accept)

    // A worker hosting only this server must stay alive between client connections.
    this.#keepAlive = new MessageChannel()
    this.#keepAlive.port1.ref()
  }

  async [kClose] () {
    const ports = [...this.#ports]
    this.#ports.clear()
    await closeAll(
      () => process.off('workerMessage', this.#accept),
      () => this.#keepAlive?.port1.close(),
      () => this.#keepAlive?.port2.close(),
      ...ports.flatMap(port => {
        // Take ownership before closing the port so the close event cannot unsubscribe twice.
        const unsubscribe = port[kUnsubscribe]
        delete port[kUnsubscribe]
        return [() => unsubscribe?.(), () => port.close()]
      })
    )
  }

  [kAttach] (raw: unknown) {
    // Multiple named servers can receive the same workerMessage.
    const request = raw as ConnectRequest | null
    if (
      !this.initialized ||
      request?.type !== Protocol.CONNECT ||
      request.name !== this.#name ||
      !(request.port instanceof MessagePort)
    ) {
      return
    }

    const port: ClientPort = request.port
    this.#ports.add(port)

    port.once('close', () => {
      port[kUnsubscribe]?.()
      delete port[kUnsubscribe]
      this.#ports.delete(port)
    })

    port.on('message', raw => {
      let id: number | undefined
      this.run(async () => {
        const message = this[kDeserialize](raw)
        id = message.id

        switch (message.type) {
          case Protocol.SUBSCRIBE:
            port[kUnsubscribe] ??= this.#provider.subscribe(event => this.send(port, { type: Protocol.EVENT, event }))
            break
          case Protocol.UNSUBSCRIBE:
            port[kUnsubscribe]?.()
            delete port[kUnsubscribe]
            break
          default: {
            if (typeof message.source !== 'string') {
              throw new MemoriaError('MEMORIA_INVALID_OPTIONS')
            }

            const result = await this.#provider[kDispatch](message, message.source)
            this.send(port, { type: Protocol.RESPONSE, id, result })
          }
        }
      }).catch(error => {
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
      })
    })

    // The port queues this confirmation even if the client has not received its end yet.
    this.send(port, { type: Protocol.READY })
  }
}

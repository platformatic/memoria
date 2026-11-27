import { parentPort } from 'node:worker_threads'
import { Provider, Server } from '../src/index.ts'

const provider = new Provider()
await provider.initialize()
const server = new Server({ provider, name: 'worker' })
await server.initialize()
const port = server.connect()
parentPort!.postMessage(port, [port])
parentPort!.once('message', async () => {
  await server.close()
  await provider.close()
})

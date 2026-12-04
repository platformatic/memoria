import { z } from 'zod'
import {
  MemoryCache,
  WorkerCache,
  createCache,
  createMemoryCache,
  createWorkerCache,
  type Cache
} from '../src/index.ts'
import type { MessagePort } from 'node:worker_threads'

interface User {
  name: string
}

// Compile-only checks: schemas infer values and reject incompatible contracts.
export function checkSchemaTypes (port: MessagePort): unknown[] {
  const schema = z.object({ name: z.string() })
  const memory: Cache<User> = createCache({ schema })
  const explicit: Cache<User> = new MemoryCache<User>({ schema })
  const worker: Cache<User> = new WorkerCache({ messagePort: port, schema })
  const factory: Promise<Cache<User>> = createWorkerCache({ messagePort: port, schema })

  // @ts-expect-error The value must match the inferred schema.
  const invalidValue = memory.set('user', { name: 1 })
  // @ts-expect-error Plain JSON Schema does not implement Standard Schema.
  const invalidSchema = createCache({ schema: { type: 'object' } })
  // @ts-expect-error The schema must match the explicitly declared value type.
  const incompatible = new MemoryCache<User>({ schema: z.number() })
  // @ts-expect-error A cache uses the same value type on writes and reads.
  const transform = createCache({ schema: z.string().transform(value => value.length) })
  return [
    memory,
    explicit,
    worker,
    factory,
    createMemoryCache({ schema }),
    invalidValue,
    invalidSchema,
    incompatible,
    transform
  ]
}

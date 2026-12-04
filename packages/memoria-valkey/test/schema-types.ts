import { createValkeyCache, ValkeyCache } from '../src/index.ts'
import type { Cache, CacheOptions } from '@platformatic/memoria'

// Compile-only checks for inference through the Valkey options.
export function checkSchemaTypes (): unknown[] {
  const schema: NonNullable<CacheOptions<number>['schema']> = {
    '~standard': {
      version: 1 as const,
      vendor: 'test',
      validate (value: unknown) {
        return typeof value === 'number' ? { value } : { issues: [{ message: 'A number is required.' }] }
      }
    }
  }
  const inferred: Promise<Cache<number>> = createValkeyCache({ prefix: 'schema', schema })
  const explicit: Cache<number> = new ValkeyCache<number>({ prefix: 'schema', schema })

  // @ts-expect-error Plain JSON Schema does not implement Standard Schema.
  const invalid = new ValkeyCache({ prefix: 'schema', schema: { type: 'number' } })
  // @ts-expect-error The schema must match the declared value type.
  const incompatible = new ValkeyCache<string>({ prefix: 'schema', schema })
  return [inferred, explicit, invalid, incompatible]
}

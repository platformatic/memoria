import type { StandardSchemaV1 } from '@standard-schema/spec'
import { MemoriaError } from './shared.ts'

export function validateSchema<T> (schema: StandardSchemaV1<T, T> | undefined): void {
  const standard = schema?.['~standard']
  if (
    schema !== undefined &&
    (!standard ||
      standard.version !== 1 ||
      typeof standard.vendor !== 'string' ||
      typeof standard.validate !== 'function')
  ) {
    throw new MemoriaError('The schema must implement Standard Schema version 1.', 'MEMORIA_INVALID_OPTIONS')
  }
}

export async function validateValue<T> (schema: StandardSchemaV1<T, T>, value: T): Promise<T> {
  let result: StandardSchemaV1.Result<T>

  try {
    result = await schema['~standard'].validate(value)
  } catch (cause) {
    throw new MemoriaError('The cache entry value could not be validated.', 'MEMORIA_VALIDATION_FAILED', cause)
  }

  if (result.issues) {
    throw new MemoriaError(
      'The cache entry value does not match the schema.',
      'MEMORIA_VALIDATION_FAILED',
      result.issues
    )
  }

  return result.value
}

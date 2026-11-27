import { MemoriaError } from './lifecycle.ts'
import type { SetOptions, TagFilter } from './types.ts'

export function isValidName (value: unknown, allowEmpty = false): value is string {
  return typeof value === 'string' && (allowEmpty || value.length > 0) && value.isWellFormed() && !/[{}]|::/.test(value)
}

export function validateName (value: unknown, kind: 'id' | 'parentId' | 'tag' | 'prefix') {
  if (!isValidName(value, kind === 'tag')) {
    const nonEmpty = kind === 'tag' ? '' : 'non-empty, '
    throw new MemoriaError(
      'MEMORIA_INVALID_OPTIONS',
      undefined,
      `${kind} must be a ${nonEmpty}well-formed string without "{", "}" or "::"`
    )
  }
}

export function validateEntryNames (id: string, options: SetOptions) {
  validateName(id, 'id')
  for (const parent of options.parentIds ?? []) {
    validateName(parent, 'parentId')
  }
  for (const tag of options.tags ?? []) {
    validateName(tag, 'tag')
  }
}

export function validateTagFilter (tags: TagFilter) {
  for (const group of tags) {
    if (typeof group === 'string') {
      validateName(group, 'tag')
    } else {
      for (const tag of group) {
        validateName(tag, 'tag')
      }
    }
  }
}

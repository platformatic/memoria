import neostandard from 'neostandard'

export default [
  ...neostandard({ ts: true }),
  { files: ['**/*.ts'], rules: { '@typescript-eslint/consistent-type-imports': ['error', { fixStyle: 'inline-type-imports' }] } }
]

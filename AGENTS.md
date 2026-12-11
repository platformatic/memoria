# Repository Instructions

- Use named TypeScript `protected` methods for subclass hooks and `protected override` when overriding them. Keep symbols for internal keys and cross-class protocols, not for protected methods.
- Assign awaited results to a variable before accessing their properties, calling methods, or spreading them. Avoid parenthesized `await` expressions in all files.

## Errors

- Use `new MemoriaError(message, code, cause?)` for application errors. Keep the `MEMORIA_*` code separate from the message, and pass the original error as `cause` when wrapping it.
- Write meaningful error messages in English as complete sentences ending with a period. Explain what failed or what input is required; do not use an error code as the message or prefix the message with it.
- Use `error.code` for programmatic checks. Assert the message in tests only when its wording is relevant.

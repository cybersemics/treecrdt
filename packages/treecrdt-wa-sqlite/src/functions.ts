import { isNode } from './platform.js';

// SQLITE_UTF8 | SQLITE_DIRECTONLY keeps application code out of stored triggers and views.
const FUNCTION_FLAGS = 1 | 0x80000;
const SQLITE_TEXT = 3;
const decoder = new TextDecoder('utf-8', { ignoreBOM: true });

/** Install the app module in the runtime owning this connection, before projection setup or replay. */
export async function registerFunctions(sqlite3: any, module: any, handle: number, href: string) {
  const url = new URL(href);
  const allowed = isNode()
    ? url.protocol === 'file:' && !url.host
    : url.origin === location.origin && (url.protocol === 'https:' || url.protocol === 'http:');
  if (!allowed) {
    throw new Error('Expected a same-origin SQLite functions module or a local file in Node');
  }

  const functions = await import(/* @vite-ignore */ url.href);
  const resultError = module.cwrap('sqlite3_result_error', null, ['number', 'string', 'number']);

  const readArgument = (arg: number) => {
    // wa-sqlite's value_text stops at the first NUL. Read the entire UTF-8 byte range.
    if (sqlite3.value_type(arg) === SQLITE_TEXT) return decoder.decode(sqlite3.value_blob(arg));
    const value = sqlite3.value(arg);
    return value instanceof Uint8Array ? value.slice() : value;
  };

  for (const [name, fn] of Object.entries(functions)) {
    if (
      typeof fn !== 'function' ||
      fn.constructor.name !== 'Function' ||
      name === 'default' ||
      !/^[a-z_]\w*$/i.test(name)
    ) {
      throw new Error(`Invalid SQLite scalar function: ${name}`);
    }

    const invoke = (context: number, args: Int32Array) => {
      try {
        const result = fn(...Array.from(args, readArgument));
        if (result instanceof Uint8Array && result.length === 0) {
          module._sqlite3_result_zeroblob(context, 0);
        } else if (
          result === null ||
          result instanceof Uint8Array ||
          (typeof result === 'string' && !result.includes('\0')) ||
          (typeof result === 'number' && Number.isFinite(result)) ||
          (typeof result === 'bigint' && BigInt.asIntN(64, result) === result)
        ) {
          sqlite3.result(context, result);
        } else {
          if (result instanceof Promise) void result.catch(() => undefined);
          resultError(context, `Invalid result from ${name}`, -1);
        }
      } catch {
        // A JS exception through WASM bypasses SQLite's error handling and rollback.
        resultError(context, `SQLite function ${name} failed`, -1);
      }
    };
    sqlite3.create_function(handle, name, fn.length, FUNCTION_FLAGS, 0, invoke, null, null);
  }
}

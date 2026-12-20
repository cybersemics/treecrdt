import createExclusiveConnection from '../connection.js';
import createTreecrdtSession, { type BackendInitConfig, type SessionOpenFn } from '../session.js';
import type { RuntimeConnection, RuntimeStrategy } from './types.js';

export type OpenDbFn = SessionOpenFn;

export const directRuntimeStrategy: RuntimeStrategy = {
  runtime: 'direct',

  async connect(config: BackendInitConfig, openDb: OpenDbFn): Promise<RuntimeConnection> {
    const connection = createExclusiveConnection(createTreecrdtSession(openDb));
    const initResult = await connection.init({
      ...config,
      // Direct OPFS uses any-context so it can run off the dedicated worker origin.
      opfsVfs: config.storage === 'opfs' ? 'any-context' : undefined,
    });

    return {
      connection,
      mode: 'direct',
      runtime: 'direct',
      storage: initResult.storage,
      filename: initResult.filename,
      docId: config.docId,
      local: true,
      dispose: async () => {
        // close/drop on the public client already tear down the session.
      },
    };
  },
};

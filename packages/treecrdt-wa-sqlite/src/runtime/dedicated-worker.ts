import * as Comlink from 'comlink';
import type { BackendInitConfig, BackendInitResult } from '../session.js';
import type { RemoteTreecrdtConnection, RuntimeConnection, RuntimeStrategy } from './types.js';

export const dedicatedWorkerStrategy: RuntimeStrategy = {
  runtime: 'dedicated-worker',

  async connect(config: BackendInitConfig): Promise<RuntimeConnection> {
    const worker = new Worker(new URL('../worker.js', import.meta.url), { type: 'module' });

    const connection = Comlink.wrap(worker) as unknown as RemoteTreecrdtConnection;

    const cleanup = async () => {
      try {
        connection[Comlink.releaseProxy]();
      } catch {
        // Proxy may already be released.
      }
      worker.terminate();
    };

    let initResult: BackendInitResult;
    try {
      initResult = await connection.init(config);
    } catch (error) {
      await cleanup();
      throw error;
    }

    return {
      connection,
      mode: 'worker',
      runtime: 'dedicated-worker',
      storage: initResult.storage,
      filename: initResult.filename,
      docId: config.docId,
      local: false,
      dispose: cleanup,
    };
  },
};

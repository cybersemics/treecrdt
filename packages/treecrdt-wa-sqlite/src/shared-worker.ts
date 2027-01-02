/// <reference lib="webworker" />
import * as Comlink from 'comlink';
import type { MaterializationEvent } from '@treecrdt/interface/engine';
import type { TreecrdtConnection } from './connection.js';
import type {
  BackendInitConfig,
  BackendInitResult,
  MaterializationListener,
  TreecrdtSessionOwner,
} from './session.js';
import createTreecrdtSession from './session.js';
import { openTreecrdtDb } from './open.js';

type SharedWorkerGlobal = typeof globalThis & {
  onconnect: ((ev: MessageEvent) => void) | null;
};

type SharedPortConnection = TreecrdtConnection & {
  detachListener: () => void;
};

type SharedConnectionHost = {
  owner: TreecrdtSessionOwner;
  init: (config: BackendInitConfig) => Promise<BackendInitResult>;
  closePort: (endpoint: SharedPortConnection) => Promise<void>;
  dropPort: (endpoint: SharedPortConnection) => Promise<void>;
};

/**
 * Per-port connection: N tabs share one session via the host.
 * session is Comlink.proxy'd — no runtime Proxy decoration of the wire surface.
 */
const createSharedConnection = (host: SharedConnectionHost): SharedPortConnection => {
  let listener: MaterializationListener | null = null;

  /** Remove this port's materialization listener if subscribed. */
  const detachListener = (): void => {
    if (!listener) return;
    host.owner.unsubscribeMaterialized(listener);
    listener = null;
  };

  const connection: SharedPortConnection = {
    session: Comlink.proxy(host.owner.session),
    init: (config) => host.init(config),
    close: () => host.closePort(connection),
    drop: () => host.dropPort(connection),
    subscribeMaterialized: (next) => {
      detachListener();
      listener = next;
      host.owner.subscribeMaterialized(next);
    },
    unsubscribeMaterialized: (next) => {
      if (listener === next) detachListener();
      else host.owner.unsubscribeMaterialized(next);
    },
    /** Peer notify for client-side local writers (excludes this port's listener). */
    notifyMaterialized: async (event: MaterializationEvent) => {
      host.owner.emitMaterialized(event, listener ?? undefined);
    },
    detachListener,
  };

  return connection;
};

/**
 * One shared DB session with per-port Comlink endpoints.
 * Init lock, last-close, and peer notify live here — not on TreecrdtSession.
 */
const createSharedWorkerHost = () => {
  const owner = createTreecrdtSession(openTreecrdtDb);
  const ports = new Set<SharedPortConnection>();
  let active: { config: BackendInitConfig; result: Promise<BackendInitResult> } | undefined;

  /** Reserve the session before awaiting open so concurrent tabs join the same initialization. */
  const init = async (config: BackendInitConfig): Promise<BackendInitResult> => {
    const requested = {
      ...config,
      baseUrl: config.baseUrl ?? '/',
      filename: config.storage === 'opfs' ? (config.filename ?? '/treecrdt.db') : ':memory:',
    };
    if (active) {
      const current = active.config;
      if (
        current.baseUrl !== requested.baseUrl ||
        current.filename !== requested.filename ||
        current.storage !== requested.storage ||
        current.docId !== requested.docId
      ) {
        throw new Error('shared worker already initialized with a different TreeCRDT database');
      }
      const installed = current.payloadSchema;
      const incoming = requested.payloadSchema;
      if (
        installed?.id !== incoming?.id ||
        installed?.setupSql !== incoming?.setupSql ||
        installed?.functionsModule !== incoming?.functionsModule ||
        installed?.projectionSql !== incoming?.projectionSql
      ) {
        throw new Error('shared worker already initialized with a different payload schema');
      }
      return active.result;
    }

    const result = owner.open({
      ...requested,
      opfsVfs: config.storage === 'opfs' ? 'any-context' : undefined,
    });
    active = { config: requested, result };
    try {
      return await result;
    } catch (error) {
      if (active?.result === result) active = undefined;
      throw error;
    }
  };

  /** Detach a port; close the session when the last port leaves. */
  const closePort = async (endpoint: SharedPortConnection): Promise<void> => {
    ports.delete(endpoint);
    endpoint.detachListener();
    if (ports.size > 0) return;
    active = undefined;
    await owner.closeDb();
  };

  /** Detach a port and drop durable storage for every peer. */
  const dropPort = async (endpoint: SharedPortConnection): Promise<void> => {
    ports.delete(endpoint);
    endpoint.detachListener();
    active = undefined;
    await owner.dropStorage();
  };

  /** Expose a new SharedConnection on this MessagePort. */
  const attach = (port: MessagePort): void => {
    const connection = createSharedConnection({
      owner,
      init,
      closePort,
      dropPort,
    });
    ports.add(connection);
    Comlink.expose(connection, port);
    port.start();
  };

  return { attach };
};

const host = createSharedWorkerHost();

(self as unknown as SharedWorkerGlobal).onconnect = (ev: MessageEvent) => {
  const port = ev.ports[0];
  if (!port) return;
  host.attach(port);
};

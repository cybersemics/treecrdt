import { expect, test, type Page } from '@playwright/test';
import type { ClientOptions } from '@treecrdt/wa-sqlite';

const payloadSchema = {
  id: 'notes',
  setupSql: 'ALTER TABLE tree_nodes ADD COLUMN title TEXT',
  projectionSql: 'UPDATE tree_nodes SET title = CAST(?2 AS TEXT) WHERE node = ?1',
};

function connect(page: Page, options: ClientOptions) {
  return page.evaluateHandle((opts) => window.createTreecrdtClient(opts), options);
}

test('concurrent tabs share one projection and reject conflicting SQL', async ({
  page,
  context,
}) => {
  const peer = await context.newPage();
  await Promise.all([page.goto('/'), peer.goto('/')]);
  const options = { docId: 'shared-notes', persistent: true, crossTab: true, payloadSchema };
  const [a, b] = await Promise.all([connect(page, options), connect(peer, options)]);
  try {
    await expect(
      connect(peer, {
        ...options,
        payloadSchema: {
          ...payloadSchema,
          projectionSql: 'UPDATE tree_nodes SET title = hex(?2) WHERE node = ?1',
        },
      }),
    ).rejects.toThrow('different payload schema');
    await a.evaluate((client) =>
      client.local.payload(
        new Uint8Array(32).fill(1),
        client.tree.root.id,
        new TextEncoder().encode('Apple'),
      ),
    );
    expect(
      await b.evaluate((client) =>
        client.runner.getText('SELECT title FROM tree_nodes WHERE node = zeroblob(16)'),
      ),
    ).toBe('Apple');
  } finally {
    await Promise.all([
      a.evaluate((client) => client.close()),
      b.evaluate((client) => client.close()),
    ]);
  }
});

test('a dedicated worker rebinds the projection after refresh', async ({ page }) => {
  const options = { docId: 'dedicated-notes', persistent: true, payloadSchema };
  await page.goto('/');
  const original = await connect(page, options);
  await original.evaluate((client) => client.close());
  await page.reload();
  const reopened = await connect(page, options);
  try {
    const title = await reopened.evaluate(async (client) => {
      await client.local.payload(
        new Uint8Array(32).fill(1),
        client.tree.root.id,
        new TextEncoder().encode('Pear'),
      );
      return client.runner.getText('SELECT title FROM tree_nodes WHERE node = zeroblob(16)');
    });
    expect(title).toBe('Pear');
  } finally {
    await reopened.evaluate((client) => client.drop());
  }
});

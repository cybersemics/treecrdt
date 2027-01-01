import { expect, test, type Page } from '@playwright/test';
import type { ClientOptions } from '@treecrdt/wa-sqlite';

const notesSchema = (page: Page) => ({
  functionsModule: new URL('sqlite-functions.mjs', page.url()).href,
  id: 'notes',
  setupSql: 'ALTER TABLE tree_nodes ADD COLUMN title TEXT',
  projectionSql: 'UPDATE tree_nodes SET title = app_title(CAST(?2 AS TEXT)) WHERE node = ?1',
});

function connect(page: Page, options: ClientOptions) {
  return page.evaluateHandle((opts) => window.createTreecrdtClient(opts), options);
}

test('concurrent tabs share one projection and reject conflicting SQL or functions', async ({
  page,
  context,
}) => {
  const peer = await context.newPage();
  await Promise.all([page.goto('/'), peer.goto('/')]);
  const payloadSchema = notesSchema(page);
  const options = { docId: 'shared-notes', persistent: true, crossTab: true, payloadSchema };
  const [a, b] = await Promise.all([connect(page, options), connect(peer, options)]);
  try {
    for (const change of [
      { projectionSql: 'UPDATE tree_nodes SET title = hex(?2) WHERE node = ?1' },
      { functionsModule: payloadSchema.functionsModule + '?v=2' },
    ]) {
      await expect(
        connect(peer, { ...options, payloadSchema: { ...payloadSchema, ...change } }),
      ).rejects.toThrow('different payload schema');
    }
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
    ).toBe('APPLE');
  } finally {
    await Promise.all([
      a.evaluate((client) => client.close()),
      b.evaluate((client) => client.close()),
    ]);
  }
});

test('a dedicated worker rebinds the projection after refresh', async ({ page }) => {
  await page.goto('/');
  const options = { docId: 'dedicated-notes', persistent: true, payloadSchema: notesSchema(page) };
  await expect(
    connect(page, {
      ...options,
      payloadSchema: { ...options.payloadSchema, functionsModule: 'https://other.invalid/app.mjs' },
    }),
  ).rejects.toThrow('same-origin');
  const original = await connect(page, options);
  await original.evaluate((client) => client.close());
  await page.reload();
  const reopened = await connect(page, options);
  try {
    const title = await reopened.evaluate(async (client) => {
      await client.local.payload(
        new Uint8Array(32).fill(1),
        client.tree.root.id,
        new TextEncoder().encode('Café'),
      );
      return client.runner.getText('SELECT title FROM tree_nodes WHERE node = zeroblob(16)');
    });
    expect(title).toBe('CAFÉ');
  } finally {
    await reopened.evaluate((client) => client.drop());
  }
});

import { randomUUID } from 'node:crypto';
import assert from 'node:assert/strict';
import { browser, $ } from '@wdio/globals';
import { describe, it } from 'mocha';

async function invoke(command, args = {}) {
  const response = await browser.executeAsync(
    (command, args, done) => {
      window.__TAURI_INTERNALS__.invoke(command, args).then(
        (result) => done({ result }),
        (error) => done({ error: String(error) }),
      );
    },
    command,
    args,
  );
  if (response.error) throw new Error(response.error);
  return response.result;
}

const act = (action) => invoke('act', { action });
describe('Claude Code', () => {
  it('shows CLI plan windows and discovers new model IDs on a saved provider', async () => {
    await $('.status-bar').waitForExist();
    await browser.executeAsync((done) =>
      window.__TAURI__.event.emit('river-pilot-open-settings', null).then(done),
    );
    await $('.settings-window').waitForDisplayed();
    await $('.settings-nav').$('button=Providers').click();
    const row = $('[data-provider="claude-code"]');
    await browser.waitUntil(async () =>
      (await row.$('.provider-status').getText()).includes('Signed out'),
    );
    await row.$('.provider-summary').click();
    await row.$('button=Sign in').click();
    await row.$('.provider-limits-inline').waitForDisplayed();
    assert.match(await row.$('.provider-limits-inline').getText(), /5h 73%.*7d 45%/);
    await browser.waitUntil(async () =>
      (await row.$('.provider-status').getText()).includes('Claude Ultra · 2 models'),
    );
    const limits = row.$('[aria-label="Claude Code usage limits"]');
    await limits.waitForDisplayed();
    assert.match(await limits.getText(), /Fable limit/);
    assert.equal(await limits.$('time').getAttribute('datetime'), '2030-01-01T03:04:00Z');
    await browser.saveScreenshot('test-results/claude-plan.png');
    await row.$('.provider-models button[aria-haspopup="dialog"]').click();
    const dialog = row.$('.provider-models dialog[open]');
    await dialog.waitForDisplayed();
    assert.match(await dialog.getText(), /Fable Preview/);
    assert.match(await dialog.getText(), /claude-fable-example\[1m\]/i);
  });

  it('forwards a decline and an approval and serves a native warp call over the CLI stream', async () => {
    await browser.refresh();
    await $('.status-bar').waitForExist();
    const id = randomUUID();
    await invoke('workflow', {
      threadId: id,
      operation: 'create',
      input: { title: 'CLI bridge', cwd: process.env.RIVER_PILOT_TEST_WORKSPACE },
    });
    await $(`[data-thread="${id}"] .thread-select`).click();
    await act({ action: 'set_model', id, model: 'claude-code/opus', effort: 'high' });
    await act({
      action: 'send',
      id,
      request: randomUUID(),
      prompt: 'Bridge fixture',
      delivery: 'queue',
    });
    await $('button=Decline').waitForDisplayed();
    await $('button=Decline').click();
    await $('button=Allow once').waitForDisplayed();
    await $('button=Allow once').click();
    await browser.waitUntil(async () =>
      (await $('.messages-content').getText()).includes('River returned the workspace list.'),
    );
  });
});

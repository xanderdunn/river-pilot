import assert from 'node:assert/strict';
import { browser, $ } from '@wdio/globals';
import { describe, it } from 'mocha';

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
});

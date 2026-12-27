import assert from 'node:assert/strict';
import { browser, $ } from '@wdio/globals';
import { describe, it } from 'mocha';

describe('Antigravity', () => {
  it('combines the ACP tier with the CLI usage windows in the collapsed row', async () => {
    await $('.status-bar').waitForExist();
    await browser.executeAsync((done) =>
      window.__TAURI__.event.emit('river-pilot-open-settings', null).then(done),
    );
    await $('.settings-window').waitForDisplayed();
    await $('.settings-nav').$('button=Providers').click();
    const row = $('[data-provider="antigravity"]');
    await row.$('.provider-limits-inline').waitForDisplayed();
    assert.match(await row.$('.provider-status').getText(), /Google AI Ultra/);
    assert.match(await row.$('.provider-limits-inline').getText(), /5h 85%.*7d 27%/);
    await row.$('.provider-summary').click();
    const limits = row.$('[aria-label="Antigravity usage limits"]');
    await limits.waitForDisplayed();
    assert.match(await limits.getText(), /Gemini Models · weekly limit/);
  });
});

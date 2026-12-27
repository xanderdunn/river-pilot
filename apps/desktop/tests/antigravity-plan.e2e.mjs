import assert from 'node:assert/strict';
import { browser, $, $$ } from '@wdio/globals';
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

  it('sends the effort selected on the one Neon row to the local CLI', async () => {
    await browser.keys('Escape');
    await $('.settings-window').waitForExist({ reverse: true });
    await browser.keys(['Meta', 'n']);
    const input = $('.composer:not(.new-thread-bar) [aria-label="Message"]');
    await input.waitForDisplayed();
    await $('[aria-label="Model"]').click();
    await $('[aria-label="Model search"]').setValue('neon');
    const neon = $('.quick-model strong[title="antigravity/gemini-4-neon"]');
    await neon.waitForDisplayed();
    assert.equal((await $$('.quick-model strong[title^="antigravity/gemini-4-neon"]')).length, 1);
    await neon.click();
    const model = $('[aria-label="Model"]');
    await browser.waitUntil(async () => (await model.getText()).includes('Gemini 4 Neon'));
    for (const [label, level] of [
      ['low', 'low'],
      ['Extra High', 'xhigh'],
    ]) {
      await $('.quick-summary')
        .$('button=' + label)
        .click();
      await browser.waitUntil(
        async () =>
          (await browser.executeAsync((done) =>
            window.__TAURI__.core.invoke('snapshot').then((s) => done(s.threads[0]?.effort)),
          )) === level,
      );
      await browser.keys('Escape');
      await $('.palette').waitForExist({ reverse: true });
      await input.setValue('Check the selected model');
      await $('[aria-label="Send"]').click();
      await browser.waitUntil(async () =>
        (await $('body').getText()).includes('Selected gemini-4-neon-' + level),
      );
      if (level === 'low') await model.click();
    }
  });
});

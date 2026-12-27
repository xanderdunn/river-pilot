#!/usr/bin/env node
import console from 'node:console';
import { existsSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { createInterface } from 'node:readline';

if (process.argv.includes('--version')) {
  console.log('Claude Code fixture');
  process.exit(0);
}

const session = join(process.env.HOME, 'fixture-session');
if (process.argv.includes('login')) {
  if (
    !process.argv.includes('--claudeai') ||
    (process.platform === 'darwin' && !process.env.BROWSER)
  )
    process.exit(1);
  writeFileSync(session, 'signed in');
  process.exit(0);
}
const signedIn = existsSync(session);
const reports = {
  initialize: {
    account: signedIn ? { subscriptionType: 'Claude Ultra' } : { tokenSource: 'none' },
    models: [
      { value: 'opus' },
      { value: 'claude-fable-example[1m]', displayName: 'Fable Preview' },
    ],
  },
  get_usage: signedIn
    ? {
        subscription_type: 'max',
        rate_limits: {
          five_hour: { utilization: 27, resets_at: '2030-01-01T03:04:00Z' },
          seven_day: { utilization: 55 },
          model_scoped: [{ display_name: 'Fable', utilization: 10 }],
        },
      }
    : { rate_limits: null },
};

for await (const line of createInterface({ input: process.stdin })) {
  const { type, request_id, request } = JSON.parse(line);
  if (type !== 'control_request' || !reports[request.subtype]) process.exit(1);
  console.log(
    JSON.stringify({
      type: 'control_response',
      response: { subtype: 'success', request_id, response: reports[request.subtype] },
    }),
  );
}

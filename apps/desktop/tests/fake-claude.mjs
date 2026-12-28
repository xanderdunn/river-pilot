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

const send = (event) => console.log(JSON.stringify(event));
const ask = (request_id) =>
  send({
    type: 'control_request',
    request_id,
    request: {
      subtype: 'can_use_tool',
      tool_name: 'Read',
      tool_use_id: request_id,
      input: { file_path: 'sample.txt' },
    },
  });
const mcp = (method, params = {}) =>
  send({
    type: 'control_request',
    request_id: method,
    request: {
      subtype: 'mcp_message',
      server_name: 'river',
      message: { jsonrpc: '2.0', id: method, method, params },
    },
  });
let registered = false;
for await (const line of createInterface({ input: process.stdin })) {
  const { type, request_id, request, response } = JSON.parse(line);
  if (request?.sdkMcpServers?.includes('river')) registered = true;
  if (type === 'user' && registered) {
    send({ type: 'system', subtype: 'init' });
    ask('file-one');
    continue;
  }
  if (type === 'control_response') {
    const result = response.response;
    if (response.request_id === 'file-one' && result.behavior === 'deny') ask('file-two');
    else if (
      response.request_id === 'file-two' &&
      result.behavior === 'allow' &&
      result.updatedInput.file_path === 'sample.txt'
    )
      mcp('tools/list');
    else if (
      response.request_id === 'tools/list' &&
      result.mcp_response.result.tools.some((t) => t.name === 'warp')
    )
      mcp('tools/call', { name: 'warp', arguments: { op: 'list' } });
    else if (
      response.request_id === 'tools/call' &&
      !result.mcp_response.result.isError &&
      Array.isArray(JSON.parse(result.mcp_response.result.content[0].text).warps)
    ) {
      send({
        type: 'assistant',
        message: {
          id: 'msg_warp',
          role: 'assistant',
          content: [{ type: 'text', text: 'River returned the workspace list.' }],
        },
      });
      send({ type: 'result', subtype: 'success', result: 'River returned the workspace list.' });
    } else process.exit(2);
    continue;
  }
  if (type !== 'control_request' || !reports[request.subtype]) process.exit(1);
  console.log(
    JSON.stringify({
      type: 'control_response',
      response: { subtype: 'success', request_id, response: reports[request.subtype] },
    }),
  );
}

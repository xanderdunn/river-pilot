#!/usr/bin/env node
import console from 'node:console';
import { createInterface } from 'node:readline';

switch (process.argv[2]) {
  case '--version':
    console.log('Antigravity fixture');
    break;
  case '--no-server': {
    const index = process.argv.indexOf('--model');
    if (index < 0) process.exit(1);
    for await (const line of createInterface({ input: process.stdin })) {
      if (JSON.parse(line).event !== 'user') process.exit(1);
      console.log(
        JSON.stringify({
          event: 'result',
          result: { status: 'SUCCESS', response: 'Selected ' + process.argv[index + 1] },
        }),
      );
    }
    break;
  }
  case 'usage':
    console.log(
      JSON.stringify({
        command: {
          data: {
            groups: [
              {
                name: 'Gemini Models',
                buckets: [
                  { id: 'gemini-weekly', window: 'weekly', remaining_fraction: 0.27 },
                  { id: 'gemini-5h', window: '5h', remaining_fraction: 0.85 },
                ],
              },
            ],
          },
        },
      }),
    );
    break;
  case 'acp':
    for await (const line of createInterface({ input: process.stdin })) {
      const { id, method } = JSON.parse(line);
      if (method === 'initialize') {
        console.log(
          JSON.stringify({
            id,
            result: { agentCapabilities: { _meta: { antigravity: { tier: true } } } },
          }),
        );
      } else if (method === 'session/new') {
        console.log(
          JSON.stringify({
            id,
            result: { _meta: { antigravity: { tier: { name: 'Google AI Ultra' } } } },
          }),
        );
      } else process.exit(1);
    }
    break;
  default:
    process.exit(1);
}

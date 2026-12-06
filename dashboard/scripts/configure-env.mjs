import { writeFileSync } from 'node:fs';
import { resolve } from 'node:path';

const rawApiUrl = (process.env.TASKFORGE_API_URL || '').trim().replace(/\/+$/, '');
const rawWsUrl = (process.env.TASKFORGE_WS_URL || '').trim().replace(/\/+$/, '');

let derivedWsUrl = rawWsUrl;
if (!derivedWsUrl && rawApiUrl) {
  if (rawApiUrl.startsWith('https://')) {
    derivedWsUrl = rawApiUrl.replace(/^https:\/\//, 'wss://');
  } else if (rawApiUrl.startsWith('http://')) {
    derivedWsUrl = rawApiUrl.replace(/^http:\/\//, 'ws://');
  }
}

const content = `export const environment = {
  production: true,
  apiBaseUrl: '${rawApiUrl}',
  wsBaseUrl: '${derivedWsUrl}',
};
`;

const targetPath = resolve(process.cwd(), 'src/environments/environment.ts');
writeFileSync(targetPath, content, { encoding: 'utf-8' });
console.log(
  `Configured production environment (apiBaseUrl=${rawApiUrl || '(same-origin)'}, wsBaseUrl=${derivedWsUrl || '(same-origin)'})`,
);

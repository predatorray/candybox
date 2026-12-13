import assert from 'node:assert/strict';
import { test } from 'node:test';

import {
  KnowledgeBase,
  SearchIndex,
  anchorFor,
  chunkMarkdown,
  cleanMarkdown,
  htmlUrlFor,
  makeLocalizer,
  parseLlmsTxt,
  tokenize,
} from '../../assets/js/chatbot/knowledge.js';

const BASE = 'https://predatorray.github.io/candybox/';
const ORIGIN = 'http://localhost:1313';
const localize = makeLocalizer({ base: BASE, root: '/candybox/', origin: ORIGIN });

const LLMS = `# Candybox

> An object store.

## Overview

- [Home](${BASE}index.md): What Candybox is.
- [Quick start](${BASE}docs/getting-started/quickstart/index.md): Start a cluster.
- [S3 gateway](${BASE}docs/s3-gateway/index.md): The HTTP gateway.
- [Quick start again](${BASE}docs/getting-started/quickstart/index.md): duplicate

## Optional

- [DESIGN.md](https://raw.githubusercontent.com/predatorray/candybox/main/DESIGN.md): The design.
`;

test('tokenize drops stop words and stems plurals', () => {
  assert.deepEqual(tokenize('How do I list the keys in my Boxes?'), ['list', 'key', 'box']);
  assert.deepEqual(tokenize('Configuring ledgers'), ['configur', 'ledger']);
});

test('localizer maps the production baseURL to the serving origin and rejects other sites', () => {
  assert.equal(localize(`${BASE}docs/index.md`), `${ORIGIN}/candybox/docs/index.md`);
  assert.equal(localize('/candybox/llms.txt'), `${ORIGIN}/candybox/llms.txt`);
  assert.equal(localize('https://raw.githubusercontent.com/predatorray/candybox/main/DESIGN.md'), null);
  assert.equal(localize('javascript:alert(1)'), null);
});

test('llms.txt parsing keeps same-origin Markdown pages only, once each', () => {
  const pages = parseLlmsTxt(LLMS, localize);
  assert.deepEqual(
    pages.map((p) => p.title),
    ['Home', 'Quick start', 'S3 gateway'],
  );
  assert.equal(pages[1].url, `${ORIGIN}/candybox/docs/getting-started/quickstart/index.md`);
  assert.equal(pages[1].description, 'Start a cluster.');
});

test('html URL and heading anchors follow Hugo', () => {
  assert.equal(htmlUrlFor('/candybox/docs/x/index.md#a-b'), '/candybox/docs/x/#a-b');
  assert.equal(anchorFor('SigV4 auth & ACLs'), 'sigv4-auth--acls');
  assert.equal(anchorFor('Range GET (single range)'), 'range-get-single-range');
});

test('cleanMarkdown keeps link text and image alt text', () => {
  assert.equal(
    cleanMarkdown('See [the guide](https://x/y/index.md). ![Arch diagram](a.svg)'),
    'See the guide. (Diagram: Arch diagram)',
  );
});

test('chunkMarkdown splits at headings, ignores headings inside code, and links anchors', () => {
  const md = `# S3 gateway

The gateway speaks path-style S3 over HTTP on port 9711 for any SDK.

## Authentication

Enable SigV4 with s3.auth.enabled=true and configure the credentials file.

\`\`\`bash
# not a heading
aws s3 ls --endpoint-url http://localhost:9711
\`\`\`

### Presigned URLs

Presigned GET and PUT requests are verified like signed headers are.
`;
  const chunks = chunkMarkdown(md, { title: 'S3', url: `${ORIGIN}/candybox/docs/s3-gateway/index.md` });
  assert.equal(chunks.length, 3);
  assert.equal(chunks[0].page, 'S3 gateway');
  assert.equal(chunks[0].url, `${ORIGIN}/candybox/docs/s3-gateway/`);
  assert.equal(chunks[1].section, 'Authentication');
  assert.equal(chunks[1].url, `${ORIGIN}/candybox/docs/s3-gateway/#authentication`);
  assert.match(chunks[1].text, /# not a heading/);
  assert.equal(chunks[2].section, 'Authentication › Presigned URLs');
});

test('long sections are split at paragraphs', () => {
  const para = 'Candybox stores objects in Syrups. '.repeat(20);
  const md = `# Page\n\n${para}\n\n${para}\n\n${para}`;
  const chunks = chunkMarkdown(md, { title: 'Page', url: `${ORIGIN}/candybox/p/index.md` });
  assert.ok(chunks.length >= 2);
  for (const c of chunks) assert.ok(c.text.length <= 1400 + para.length);
});

test('search ranks the matching section first and understands Candybox synonyms', () => {
  const chunks = [
    { page: 'Concepts', section: 'Vocabulary', url: 'a', pageUrl: 'a', text: 'A Box is a bucket. A Candy is an object.' },
    { page: 'Install', section: 'Docker', url: 'b', pageUrl: 'b', text: 'Run docker compose up -d to start the stack.' },
    { page: 'Client', section: 'Range scans', url: 'c', pageUrl: 'c', text: 'candybox scan lists candies in a box in key order.' },
  ];
  const index = new SearchIndex(chunks);
  assert.equal(index.search('how do I start it with docker compose')[0].chunk.url, 'b');
  assert.equal(index.search('list objects in key order')[0].chunk.url, 'c');
  assert.equal(index.search('what is a bucket')[0].chunk.url, 'a');
  assert.equal(index.search('poem about the ocean').length, 0);
  assert.equal(index.coverage('poem about the ocean'), 0);
  assert.ok(index.coverage('docker bucket') > 0.9);
  assert.equal(index.search('docker', { boostUrl: 'b' })[0].score > index.search('docker')[0].score, true);
});

test('KnowledgeBase fetches llms.txt and same-origin pages only, and survives a failing page', async () => {
  const fetched = [];
  const files = {
    [`${ORIGIN}/candybox/llms.txt`]: LLMS,
    [`${ORIGIN}/candybox/index.md`]: '# Candybox\n\nCandybox is a distributed, S3-like object store written in Java.',
    [`${ORIGIN}/candybox/docs/s3-gateway/index.md`]: '# S3 gateway\n\nThe gateway serves path-style S3 requests over HTTP on port 9711.',
  };
  const fetchImpl = async (url) => {
    fetched.push(url);
    if (!(url in files)) return { ok: false, status: 404, text: async () => '' };
    return { ok: true, status: 200, text: async () => files[url] };
  };
  const kb = new KnowledgeBase({ llmsUrl: '/candybox/llms.txt', base: BASE, root: '/candybox/', origin: ORIGIN, fetchImpl });
  const index = await kb.load();
  assert.equal(await kb.load(), index, 'loads once');
  assert.ok(fetched.every((u) => u.startsWith(ORIGIN)), `only same-origin fetches: ${fetched}`);
  assert.equal(fetched.length, 4);
  assert.deepEqual([...new Set(index.chunks.map((c) => c.page))], ['Candybox', 'S3 gateway']);
  assert.equal(index.search('S3 gateway port')[0].chunk.page, 'S3 gateway');
});

test('KnowledgeBase load failure can be retried', async () => {
  let fail = true;
  const fetchImpl = async () => {
    if (fail) throw new TypeError('offline');
    return { ok: true, status: 200, text: async () => '- [P](/candybox/p/index.md)\n# P\n\nCandybox page text that is long enough to be kept as a section.' };
  };
  const kb = new KnowledgeBase({ llmsUrl: '/candybox/llms.txt', base: BASE, root: '/candybox/', origin: ORIGIN, fetchImpl });
  await assert.rejects(kb.load(), /offline/);
  fail = false;
  assert.ok(await kb.load());
});

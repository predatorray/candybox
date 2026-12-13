import assert from 'node:assert/strict';
import { test } from 'node:test';

import { citedNumbers, parseInline, parseMarkdown, renderMarkdown, safeHref } from '../../assets/js/chatbot/markdown.js';
import { makeLocalizer } from '../../assets/js/chatbot/knowledge.js';

// A hand-written fake of the few DOM calls the renderer makes, serialised to HTML-like text.
class FakeNode {
  constructor(tag) {
    this.tag = tag;
    this.children = [];
    this.attrs = {};
  }
  append(...nodes) {
    this.children.push(...nodes);
  }
  set textContent(t) {
    this.children = [{ text: String(t) }];
  }
  set href(v) {
    this.attrs.href = v;
  }
  set target(v) {
    this.attrs.target = v;
  }
  set rel(v) {
    this.attrs.rel = v;
  }
  set start(v) {
    this.attrs.start = v;
  }
  set className(v) {
    this.attrs.class = v;
  }
  set title(v) {
    this.attrs.title = v;
  }
  toString() {
    const inner = this.children.map((c) => ('text' in c ? c.text : String(c))).join('');
    if (!this.tag) return inner;
    const attrs = Object.entries(this.attrs).map(([k, v]) => ` ${k}="${v}"`).join('');
    return `<${this.tag}${attrs}>${inner}</${this.tag}>`;
  }
}
const fakeDocument = {
  createElement: (tag) => new FakeNode(tag),
  createTextNode: (text) => ({ text }),
  createDocumentFragment: () => new FakeNode(null),
};
const ORIGIN = 'http://localhost:1313';
const localize = makeLocalizer({ base: 'https://predatorray.github.io/candybox/', root: '/candybox/', origin: ORIGIN });
const render = (md, opts = {}) => String(renderMarkdown(fakeDocument, md, { localize, origin: ORIGIN, ...opts }));

test('inline markup', () => {
  assert.deepEqual(parseInline('a `b` **c** *d* [e](f)'), [
    { type: 'text', text: 'a ' },
    { type: 'code', text: 'b' },
    { type: 'text', text: ' ' },
    { type: 'strong', children: [{ type: 'text', text: 'c' }] },
    { type: 'text', text: ' ' },
    { type: 'em', children: [{ type: 'text', text: 'd' }] },
    { type: 'text', text: ' ' },
    { type: 'link', href: 'f', children: [{ type: 'text', text: 'e' }] },
  ]);
  assert.equal(parseInline('snake_case_name')[0].text, 'snake_case_name');
});

test('blocks: headings, lists, code fences (also unterminated while streaming) and paragraphs', () => {
  const blocks = parseMarkdown('## Steps\n\n1. one\n2. two\n\n- a\n  continued\n\n```bash\ndocker compose up -d\n```\nText\nmore');
  assert.deepEqual(
    blocks.map((b) => b.type),
    ['heading', 'ol', 'ul', 'pre', 'p'],
  );
  assert.equal(blocks[3].text, 'docker compose up -d');
  assert.deepEqual(blocks[2].items[0], [{ type: 'text', text: 'a continued' }]);
  assert.equal(parseMarkdown('```\nopen fence')[0].text, 'open fence');
});

test('rendering never turns model text into markup', () => {
  const html = render('<img src=x onerror=alert(1)> and `<b>`');
  // Tags stay text: the fake serialises text nodes verbatim, and no <img> element was created.
  assert.equal(html, '<p><img src=x onerror=alert(1)> and <code><b></code></p>');
  const frag = renderMarkdown(fakeDocument, '<script>x</script>', {});
  assert.equal(frag.children[0].children[0].text, '<script>x</script>');
});

test('links: unsafe schemes dropped, site Markdown links point at HTML pages, external links open a new tab', () => {
  assert.equal(safeHref('javascript:alert(1)', { localize }), null);
  assert.equal(safeHref('data:text/html,x', { localize }), null);
  assert.equal(safeHref('https://predatorray.github.io/candybox/docs/s3-gateway/index.md#auth', { localize }), `${ORIGIN}/candybox/docs/s3-gateway/#auth`);
  assert.equal(render('[x](javascript:void)'), '<p>x</p>');
  assert.equal(render('[docs](/candybox/docs/)'), `<p><a href="${ORIGIN}/candybox/docs/">docs</a></p>`);
  assert.equal(
    render('[BK](https://bookkeeper.apache.org/)'),
    '<p><a href="https://bookkeeper.apache.org/" target="_blank" rel="noopener noreferrer">BK</a></p>',
  );
});

test('citations are parsed, but Markdown links are not citations', () => {
  assert.deepEqual(parseInline('Port 9711 [1, 3].').slice(0, 2), [
    { type: 'text', text: 'Port 9711' },
    { type: 'cite', numbers: [1, 3], text: ' [1, 3]' },
  ]);
  assert.equal(parseInline('[1](https://x/)')[0].type, 'link');
  assert.equal(parseInline('`a[1]`')[0].type, 'code');
  assert.deepEqual(citedNumbers('A [2]. B [1][2]. C [3, 1]. [link](u) `[9]`'), [2, 1, 3, 9]);
});

test('citations render as footnote markers linking to their source', () => {
  const citations = new Map([
    [1, { n: 1, title: 'S3 gateway', url: `${ORIGIN}/candybox/docs/s3-gateway/` }],
    [2, { n: 2, title: 'Operations › TLS', url: 'https://predatorray.github.io/candybox/docs/operations/index.md#tls' }],
  ]);
  assert.equal(
    render('Port 9711 [1, 2].', { citations }),
    `<p>Port 9711<sup class="cite"><a href="${ORIGIN}/candybox/docs/s3-gateway/" title="S3 gateway">1</a></sup>` +
      `<sup class="cite"><a href="${ORIGIN}/candybox/docs/operations/#tls" title="Operations › TLS">2</a></sup>.</p>`,
  );
  assert.equal(render('Unknown [7].', { citations }), '<p>Unknown [7].</p>', 'a number with no source stays text');
  assert.equal(render('No sources [1].'), '<p>No sources [1].</p>');
});

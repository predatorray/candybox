import assert from 'node:assert/strict';
import { test } from 'node:test';

import { parseInline, parseMarkdown, renderMarkdown, safeHref } from '../../assets/js/chatbot/markdown.js';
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
const render = (md) => String(renderMarkdown(fakeDocument, md, { localize, origin: ORIGIN }));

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

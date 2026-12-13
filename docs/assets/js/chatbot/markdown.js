// A small, safe Markdown renderer for the model's answers. It parses to a tree and builds DOM
// nodes with textContent, never innerHTML, so nothing the model writes can inject markup or
// script. Links are limited to http(s) and site-relative URLs.

/** Parses inline Markdown (code, bold, italic, links) into nodes. */
export function parseInline(text) {
  const out = [];
  const re = /(`+)([\s\S]*?[^`])\1(?!`)|\*\*([^*]+?)\*\*|__([^_]+?)__|\*([^*\s][^*]*?)\*|\b_([^_\s][^_]*?)_\b|\[([^\]]+)\]\(([^)\s]+)(?:\s+"[^"]*")?\)|(https?:\/\/[^\s<>()]+[^\s<>().,;:!?'"])/g;
  let last = 0;
  let m;
  while ((m = re.exec(text))) {
    if (m.index > last) out.push({ type: 'text', text: text.slice(last, m.index) });
    if (m[1]) out.push({ type: 'code', text: m[2].trim() });
    else if (m[3] || m[4]) out.push({ type: 'strong', children: parseInline(m[3] || m[4]) });
    else if (m[5] || m[6]) out.push({ type: 'em', children: parseInline(m[5] || m[6]) });
    else if (m[7]) out.push({ type: 'link', href: m[8], children: parseInline(m[7]) });
    else out.push({ type: 'link', href: m[9], children: [{ type: 'text', text: m[9] }] });
    last = re.lastIndex;
  }
  if (last < text.length) out.push({ type: 'text', text: text.slice(last) });
  return out;
}

/** Parses block Markdown: fenced code, headings, lists, quotes, tables (as text) and paragraphs. */
export function parseMarkdown(src) {
  const lines = String(src).replace(/\r\n?/g, '\n').split('\n');
  const blocks = [];
  let i = 0;
  const isListItem = (l) => /^\s*([-*+]|\d+[.)])\s+/.test(l);
  const startsBlock = (l) => /^\s*(```|~~~|#{1,6}\s|>)/.test(l) || isListItem(l);
  while (i < lines.length) {
    const line = lines[i];
    const fence = /^\s*(```+|~~~+)\s*([\w+-]*)/.exec(line);
    if (fence) {
      const body = [];
      i++;
      while (i < lines.length && !lines[i].trim().startsWith(fence[1])) body.push(lines[i++]);
      i++; // closing fence (or end of a still-streaming answer)
      blocks.push({ type: 'pre', lang: fence[2], text: body.join('\n') });
      continue;
    }
    if (!line.trim()) {
      i++;
      continue;
    }
    const h = /^\s*(#{1,6})\s+(.*?)\s*#*\s*$/.exec(line);
    if (h) {
      blocks.push({ type: 'heading', children: parseInline(h[2]) });
      i++;
      continue;
    }
    if (/^\s*>/.test(line)) {
      const body = [];
      while (i < lines.length && /^\s*>/.test(lines[i])) body.push(lines[i++].replace(/^\s*>\s?/, ''));
      blocks.push({ type: 'quote', children: parseMarkdown(body.join('\n')) });
      continue;
    }
    if (isListItem(line)) {
      const ordered = /^\s*\d+[.)]/.test(line);
      const start = ordered ? parseInt(line, 10) || 1 : 1;
      const items = [];
      while (i < lines.length && (isListItem(lines[i]) || (/^\s{2,}\S/.test(lines[i]) && items.length))) {
        if (isListItem(lines[i])) items.push(lines[i].replace(/^\s*([-*+]|\d+[.)])\s+/, ''));
        else items[items.length - 1] += ` ${lines[i].trim()}`;
        i++;
      }
      blocks.push({ type: ordered ? 'ol' : 'ul', start, items: items.map((t) => parseInline(t)) });
      continue;
    }
    const para = [];
    while (i < lines.length && lines[i].trim() && (!para.length || !startsBlock(lines[i]))) para.push(lines[i++].trim());
    blocks.push({ type: 'p', children: parseInline(para.join(' ')) });
  }
  return blocks;
}

/**
 * Returns a safe href for a link, or null. Site Markdown links (…/index.md) are pointed at the
 * HTML page, and links under the production baseURL at the site the visitor is on.
 */
export function safeHref(href, { localize = (u) => u } = {}) {
  let url;
  try {
    url = new URL(href, 'https://site.invalid/');
  } catch {
    return null;
  }
  if (url.protocol !== 'http:' && url.protocol !== 'https:') return null;
  const local = localize(href);
  const out = local || (url.origin === 'https://site.invalid' ? null : url.href);
  return out ? out.replace(/\/index\.md(?=$|[#?])/, '/') : null;
}

function appendInline(doc, parent, nodes, opts) {
  for (const n of nodes) {
    if (n.type === 'text') parent.append(doc.createTextNode(n.text));
    else if (n.type === 'code') {
      const el = doc.createElement('code');
      el.textContent = n.text;
      parent.append(el);
    } else if (n.type === 'strong' || n.type === 'em') {
      const el = doc.createElement(n.type);
      appendInline(doc, el, n.children, opts);
      parent.append(el);
    } else if (n.type === 'link') {
      const href = safeHref(n.href, opts);
      if (!href) {
        appendInline(doc, parent, n.children, opts);
        continue;
      }
      const a = doc.createElement('a');
      a.href = href;
      if (opts.origin && new URL(href).origin !== opts.origin) {
        a.target = '_blank';
        a.rel = 'noopener noreferrer';
      }
      appendInline(doc, a, n.children, opts);
      parent.append(a);
    }
  }
}

/** Renders Markdown into a DocumentFragment. */
export function renderMarkdown(doc, src, opts = {}) {
  const frag = doc.createDocumentFragment();
  const build = (blocks, parent) => {
    for (const b of blocks) {
      let el;
      if (b.type === 'pre') {
        el = doc.createElement('pre');
        const code = doc.createElement('code');
        code.textContent = b.text;
        el.append(code);
      } else if (b.type === 'heading') {
        el = doc.createElement('p');
        const strong = doc.createElement('strong');
        appendInline(doc, strong, b.children, opts);
        el.append(strong);
      } else if (b.type === 'quote') {
        el = doc.createElement('blockquote');
        build(b.children, el);
      } else if (b.type === 'ul' || b.type === 'ol') {
        el = doc.createElement(b.type);
        if (b.type === 'ol' && b.start !== 1) el.start = b.start;
        for (const item of b.items) {
          const li = doc.createElement('li');
          appendInline(doc, li, item, opts);
          el.append(li);
        }
      } else {
        el = doc.createElement('p');
        appendInline(doc, el, b.children, opts);
      }
      parent.append(el);
    }
  };
  build(parseMarkdown(src), frag);
  return frag;
}

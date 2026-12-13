// The chatbot's knowledge base: the site's own Markdown copies of its pages (the `markdown`
// output format, index.md next to every index.html), discovered through /llms.txt. Only
// same-origin pages are fetched; the "Optional" links in llms.txt that point at GitHub are
// skipped, so answering a question never fetches anything from another site.
//
// Pages are split into heading sections and ranked with BM25, so each prompt carries only
// the few sections that match the question (the on-device model has a small context window).

const STOP_WORDS = new Set(
  `a about above after again all also am an and any are as at be because been before being
  below between both but by can could did do does doing done down during each either else
  etc every few for from further get gets got had has have having he her here hers him his
  how i if in into is it its itself just let lets like me more most much my no nor not now
  of off on once only or other our ours out over own please same she should so some such
  tell than that the their theirs them then there these they this those through to too
  under until up us very via was we were what when where which while who whom why will
  with would you your yours yourself explain show give want need know use using used make
  made way work works page doc docs documentation`.split(/\s+/),
);

// Candybox vocabulary: a question about a "bucket" should find the sections about Boxes.
const SYNONYMS = {
  bucket: ['box'],
  box: ['bucket'],
  object: ['candy'],
  candy: ['object'],
  candykey: ['key'],
  syrup: ['ledger'],
  install: ['installation', 'download'],
  installation: ['install'],
  config: ['configuration', 'property'],
  configuration: ['config', 'property'],
  setting: ['configuration'],
  auth: ['authentication', 'sigv4', 'sasl'],
  authentication: ['auth', 'sasl', 'sigv4'],
  k8: ['kubernete', 'helm'],
  kubernete: ['helm'],
  delete: ['tombstone'],
  copy: ['zero'],
  rename: ['zero'],
};

/** Light English stemmer: enough to match "keys" with "key" and "boxes" with "box". */
export function stem(token) {
  if (token.length > 4 && token.endsWith('ies')) return `${token.slice(0, -3)}y`;
  if (token.length > 4 && /(ss|sh|ch|x)es$/.test(token)) return token.slice(0, -2);
  if (token.length > 3 && token.endsWith('s') && !token.endsWith('ss') && !token.endsWith('us'))
    return token.slice(0, -1);
  if (token.length > 5 && token.endsWith('ing')) return token.slice(0, -3);
  if (token.length > 5 && token.endsWith('ed')) return token.slice(0, -2);
  return token;
}

/** Lower-cased, stemmed search terms of a text, without stop words. */
export function tokenize(text) {
  return String(text)
    .toLowerCase()
    .normalize('NFKD')
    .replace(/[̀-ͯ]/g, '')
    .split(/[^a-z0-9]+/)
    .filter((t) => t.length > 1 && !STOP_WORDS.has(t))
    .map(stem);
}

/** Query terms plus their Candybox synonyms (synonyms are marked so they weigh less). */
export function expandQuery(text) {
  const terms = tokenize(text);
  const out = terms.map((t) => ({ term: t, weight: 1 }));
  for (const t of terms) {
    for (const s of SYNONYMS[t] || []) {
      if (!terms.includes(s)) out.push({ term: s, weight: 0.5 });
    }
  }
  return out;
}

/**
 * Hugo's default ("github") heading anchor for a heading text: an allow-list of letters,
 * digits, spaces, hyphens and underscores, so no markup character can survive.
 */
export function anchorFor(heading) {
  return heading
    .toLowerCase()
    .replace(/[^\p{L}\p{N}\s_-]/gu, '')
    .trim()
    .replace(/\s/g, '-');
}

/**
 * Maps a URL from the site's Markdown or llms.txt (absolute, under the configured baseURL)
 * to the same path on the origin the page is served from. Returns null for other sites.
 */
export function makeLocalizer({ base, root, origin }) {
  const baseHref = base ? new URL(base, origin).href : null;
  const rootHref = new URL(root || '/', origin).href;
  return (url) => {
    let u;
    try {
      u = new URL(url, rootHref);
    } catch {
      return null;
    }
    if (baseHref && u.href.startsWith(baseHref)) return new URL(u.href.slice(baseHref.length), rootHref).href;
    if (u.origin === new URL(origin).origin) return u.href;
    return null;
  };
}

/** The HTML page for a Markdown copy: /docs/x/index.md#a → /docs/x/#a. */
export function htmlUrlFor(mdUrl) {
  return mdUrl.replace(/\/index\.md(?=$|[#?])/, '/');
}

/** Same-origin page entries of an llms.txt file, in order and without duplicates. */
export function parseLlmsTxt(text, localize) {
  const pages = [];
  const seen = new Set();
  for (const line of text.split('\n')) {
    const m = /^\s*-\s+\[([^\]]+)\]\(([^)\s]+)\)(?::\s*(.*))?$/.exec(line);
    if (!m) continue;
    const url = localize(m[2]);
    if (!url || !/\.md(?:$|[#?])/.test(url) || seen.has(url)) continue;
    seen.add(url);
    pages.push({ title: m[1].trim(), url, description: (m[3] || '').trim() });
  }
  return pages;
}

const MAX_CHUNK_CHARS = 1400;

/** Splits a long section at paragraph boundaries (never inside a code block). */
function splitLong(text) {
  if (text.length <= MAX_CHUNK_CHARS) return [text];
  const blocks = [];
  let current = [];
  let inFence = false;
  for (const line of text.split('\n')) {
    if (/^\s*(```|~~~)/.test(line)) inFence = !inFence;
    if (!inFence && line.trim() === '' && current.length) {
      blocks.push(current.join('\n'));
      current = [];
    } else {
      current.push(line);
    }
  }
  if (current.length) blocks.push(current.join('\n'));
  const pieces = [];
  let piece = '';
  for (const b of blocks) {
    if (piece && piece.length + b.length + 2 > MAX_CHUNK_CHARS) {
      pieces.push(piece);
      piece = '';
    }
    piece = piece ? `${piece}\n\n${b}` : b;
  }
  if (piece) pieces.push(piece);
  return pieces;
}

/**
 * Shortens a section for the prompt: images become their alt text and links keep only their
 * text. This is not a sanitizer: the result is plain text that is escaped where it is put into
 * a prompt (guard.js, escapePromptText) and never parsed as HTML.
 */
export function cleanMarkdown(text) {
  return text
    .replace(/!\[([^\]]*)\]\([^)]*\)/g, (_, alt) => (alt ? `(Diagram: ${alt})` : ''))
    .replace(/\[([^\]]+)\]\((?:[^)\s]+)\)/g, '$1')
    .replace(/\n{3,}/g, '\n\n')
    .trim();
}

/**
 * Splits a page's Markdown into sections at its h1–h3 headings. Each chunk carries the
 * page title, the heading trail and the HTML URL (with the heading's anchor) it came from.
 */
export function chunkMarkdown(markdown, page) {
  const chunks = [];
  const trail = [];
  let lines = [];
  let inFence = false;
  let pageTitle = page.title;
  const htmlUrl = htmlUrlFor(page.url);

  const flush = () => {
    const raw = lines.join('\n');
    lines = [];
    const text = cleanMarkdown(raw);
    if (text.replace(/\s/g, '').length < 40) return;
    const heading = trail.filter(Boolean).at(-1) || '';
    const anchor = trail.length > 1 && heading ? `#${anchorFor(heading)}` : '';
    for (const piece of splitLong(text)) {
      chunks.push({
        page: pageTitle,
        section: trail.slice(1).filter(Boolean).join(' › '),
        url: htmlUrl + anchor,
        pageUrl: htmlUrl,
        text: piece,
      });
    }
  };

  for (const line of markdown.split('\n')) {
    if (/^\s*(```|~~~)/.test(line)) inFence = !inFence;
    const h = !inFence && /^(#{1,3})\s+(.+?)\s*#*\s*$/.exec(line);
    if (h) {
      flush();
      const level = h[1].length;
      const title = cleanMarkdown(h[2]);
      if (level === 1) {
        pageTitle = title || pageTitle;
        trail.length = 0;
        trail[0] = pageTitle;
      } else {
        trail.length = Math.max(level - 1, 1);
        trail[level - 1] = title;
      }
      continue;
    }
    lines.push(line);
  }
  flush();
  return chunks;
}

const K1 = 1.2;
const B = 0.75;

/** BM25 index over chunks; titles and headings count twice. */
export class SearchIndex {
  constructor(chunks) {
    this.chunks = chunks;
    this.docs = chunks.map((c) => {
      const terms = [...tokenize(`${c.page} ${c.section}`), ...tokenize(`${c.page} ${c.section}`), ...tokenize(c.text)];
      const tf = new Map();
      for (const t of terms) tf.set(t, (tf.get(t) || 0) + 1);
      return { tf, length: terms.length };
    });
    this.df = new Map();
    for (const d of this.docs) for (const t of d.tf.keys()) this.df.set(t, (this.df.get(t) || 0) + 1);
    this.avgLength = this.docs.reduce((s, d) => s + d.length, 0) / Math.max(this.docs.length, 1);
  }

  idf(term) {
    const n = this.docs.length;
    const df = this.df.get(term) || 0;
    return Math.log(1 + (n - df + 0.5) / (df + 0.5));
  }

  /** Fraction of the question's own terms (not synonyms) that occur anywhere in the docs. */
  coverage(text) {
    const terms = [...new Set(tokenize(text))];
    if (!terms.length) return 0;
    return terms.filter((t) => this.df.has(t)).length / terms.length;
  }

  /** Top chunks for a question, best first, each with its score. */
  search(text, { limit = 6, boostUrl = null } = {}) {
    const query = expandQuery(text);
    if (!query.length) return [];
    const scored = [];
    this.docs.forEach((d, i) => {
      let score = 0;
      for (const { term, weight } of query) {
        const f = d.tf.get(term);
        if (!f) continue;
        score += weight * this.idf(term) * ((f * (K1 + 1)) / (f + K1 * (1 - B + (B * d.length) / this.avgLength)));
      }
      if (score > 0) {
        if (boostUrl && this.chunks[i].pageUrl === boostUrl) score *= 1.25;
        scored.push({ chunk: this.chunks[i], score });
      }
    });
    scored.sort((a, b) => b.score - a.score);
    return scored.slice(0, limit);
  }

  /** All chunks of one page, in document order. */
  pageChunks(pageUrl) {
    return this.chunks.filter((c) => c.pageUrl === pageUrl);
  }
}

/**
 * Loads the knowledge base once: llms.txt, then every same-origin Markdown page it lists
 * (a few at a time). Pages that fail to load are skipped rather than failing the whole load.
 */
export class KnowledgeBase {
  constructor({ llmsUrl, base, root, origin, fetchImpl = globalThis.fetch.bind(globalThis) }) {
    this.llmsUrl = llmsUrl;
    this.localize = makeLocalizer({ base, root, origin });
    this.fetch = fetchImpl;
    this.index = null;
    this.pages = [];
    this.promise = null;
  }

  load() {
    if (!this.promise) {
      this.promise = this.loadOnce().catch((err) => {
        this.promise = null; // allow a retry later
        throw err;
      });
    }
    return this.promise;
  }

  async loadOnce() {
    const llmsUrl = this.localize(this.llmsUrl);
    if (!llmsUrl) throw new Error('llms.txt is not on this site');
    const res = await this.fetch(llmsUrl, { credentials: 'same-origin' });
    if (!res.ok) throw new Error(`llms.txt: HTTP ${res.status}`);
    this.pages = parseLlmsTxt(await res.text(), this.localize);
    const chunks = [];
    const queue = [...this.pages];
    const worker = async () => {
      while (queue.length) {
        const page = queue.shift();
        try {
          const r = await this.fetch(page.url, { credentials: 'same-origin' });
          if (r.ok) chunks.push(...chunkMarkdown(await r.text(), page).map((c) => ({ ...c, order: this.pages.indexOf(page) })));
        } catch {
          // Skip the page; the rest of the docs still answer most questions.
        }
      }
    };
    await Promise.all([worker(), worker(), worker(), worker()]);
    if (!chunks.length) throw new Error('no documentation pages could be loaded');
    chunks.sort((a, b) => a.order - b.order);
    this.index = new SearchIndex(chunks);
    return this.index;
  }
}

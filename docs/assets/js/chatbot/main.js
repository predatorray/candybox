// "Ask about Candybox": a chat assistant in the bottom-right corner of the docs site, answered
// on the visitor's device by the browser's built-in language model (the Prompt API's
// `LanguageModel`). It is added only when that API exists and reports a usable model; the
// check is a runtime feature probe, not a browser check.
//
// Knowledge comes from the site's own Markdown copies of its pages (knowledge.js); the harness
// that keeps answers to Candybox and to the docs is in guard.js; model.js loads an installed
// model in the background. A model that is not on the device yet is downloaded only after the
// visitor allows it in the chat panel; that answer is remembered for the site.

import * as guard from './guard.js';
import { KnowledgeBase, htmlUrlFor, makeLocalizer, tokenize } from './knowledge.js';
import { citedNumbers, renderMarkdown } from './markdown.js';
import { ModelHost, contextWindow, measure, probeAvailability, promptApi, streamText } from './model.js';
import { STYLES } from './styles.js';

const STORE_KEY = 'candybox-chat:v1';
// The visitor's permission to download the model, kept across visits (localStorage).
const CONSENT_KEY = 'candybox-chat:model-download';

function readConsent() {
  try {
    return localStorage.getItem(CONSENT_KEY) === 'allowed';
  } catch {
    return false;
  }
}

function saveConsent() {
  try {
    localStorage.setItem(CONSENT_KEY, 'allowed');
  } catch {
    // storage disabled: ask again on the next page
  }
}
const MAX_STORED_MESSAGES = 30;
const ANSWER_RESERVE_TOKENS = 900;

const SUGGESTIONS = [
  'How do I start a local cluster with Docker Compose?',
  'How do I use Candybox from an AWS S3 SDK?',
  'What is a Syrup, and why do copies not copy bytes?',
  'How does a node take over a partition after a failure?',
];

// Icons as data: each is a list of SVG child elements, built with createElementNS (no markup
// is ever parsed from a string).
const ICONS = {
  chat: { stroke: 2, shapes: [['path', { d: 'M21 12a8 8 0 0 1-11.6 7.1L4 20.5l1.4-4.9A8 8 0 1 1 21 12z' }], ['path', { d: 'M8.5 10.5h7M8.5 14h4.5' }]] },
  close: { stroke: 2, shapes: [['path', { d: 'M6 6l12 12M18 6L6 18' }]] },
  reset: { stroke: 2, shapes: [['path', { d: 'M3 12a9 9 0 1 0 3-6.7' }], ['path', { d: 'M3 4v5h5' }]] },
  send: { stroke: 2.2, shapes: [['path', { d: 'M12 19V5M5 12l7-7 7 7' }]] },
  stop: { fill: true, shapes: [['rect', { x: 6, y: 6, width: 12, height: 12, rx: 2 }]] },
};
const SVG_NS = 'http://www.w3.org/2000/svg';

function svg(tag, attrs) {
  const el = document.createElementNS(SVG_NS, tag);
  for (const [k, v] of Object.entries(attrs)) el.setAttribute(k, String(v));
  return el;
}

/** Tiny element builder. Strings become text nodes; nothing is parsed as HTML. */
function h(tag, attrs = {}, ...children) {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (v == null || v === false) continue;
    if (k.startsWith('on')) el.addEventListener(k.slice(2), v);
    else if (k === 'class') el.className = v;
    else el.setAttribute(k, v === true ? '' : v);
  }
  el.append(...children.flat().filter((c) => c != null && c !== false));
  return el;
}

/** Builds one of the icons above. */
function icon(name) {
  const { stroke, fill, shapes } = ICONS[name];
  const el = svg('svg', { viewBox: '0 0 24 24', 'aria-hidden': 'true' });
  if (name === 'chat') el.setAttribute('class', 'icon');
  if (fill) el.setAttribute('fill', 'currentColor');
  else {
    for (const [k, v] of Object.entries({ fill: 'none', stroke: 'currentColor', 'stroke-width': stroke, 'stroke-linecap': 'round', 'stroke-linejoin': 'round' })) {
      el.setAttribute(k, String(v));
    }
  }
  for (const [tag, attrs] of shapes) el.append(svg(tag, attrs));
  return el;
}

/** Settles with the promise, or rejects as soon as the signal aborts. */
function abortable(promise, signal) {
  if (signal.aborted) return Promise.reject(signal.reason);
  return new Promise((resolve, reject) => {
    const onAbort = () => reject(signal.reason);
    signal.addEventListener('abort', onAbort, { once: true });
    promise.then(resolve, reject).finally(() => signal.removeEventListener('abort', onAbort));
  });
}

function errorText(err) {
  switch (err?.name) {
    case 'QuotaExceededError':
      return 'That needs more context than the on-device model can hold. Try a shorter, more specific question.';
    case 'NotSupportedError':
      return "The browser's on-device model does not support this request.";
    default:
      return `The on-device model could not answer (${err?.name || 'error'}). Please try again.`;
  }
}

class ChatWidget {
  constructor({ cfg, lm, availability }) {
    this.cfg = cfg;
    this.localize = makeLocalizer({ base: cfg.base, root: cfg.root, origin: location.origin });
    this.pageUrl = cfg.page ? htmlUrlFor(this.localize(cfg.page) || '') : null;
    this.kb = new KnowledgeBase({ llmsUrl: cfg.llms, base: cfg.base, root: cfg.root, origin: location.origin });
    this.model = new ModelHost({
      lm,
      availability,
      scope: window,
      consented: readConsent(),
    });
    this.messages = [];
    this.open = false;
    this.busy = false;
    this.abort = null;
    this.restore();
  }

  // ---- persistence: the conversation follows the visitor from page to page in this tab ----

  restore() {
    try {
      const saved = JSON.parse(sessionStorage.getItem(STORE_KEY) || '{}');
      this.messages = (saved.messages || []).filter((m) => m.kind !== 'pending');
    } catch {
      this.messages = [];
    }
  }

  persist() {
    try {
      const messages = this.messages.filter((m) => m.kind !== 'pending').slice(-MAX_STORED_MESSAGES);
      sessionStorage.setItem(STORE_KEY, JSON.stringify({ messages }, (k, v) => (k === 'el' || k === 'progressView' ? undefined : v)));
    } catch {
      // storage full or disabled: the chat still works for this page
    }
  }

  /** Answered question/answer pairs, for follow-up questions. */
  history() {
    const turns = [];
    for (let i = 1; i < this.messages.length; i++) {
      const q = this.messages[i - 1];
      const a = this.messages[i];
      if (q.role === 'user' && a.role === 'bot' && a.kind === 'answer') turns.push({ question: q.text, answer: a.text });
    }
    return turns;
  }

  // ---- DOM ----

  mount() {
    this.host = h('div', { id: 'candybox-chat' });
    if (this.cfg.theme === 'dark' || this.cfg.theme === 'light') this.host.dataset.theme = this.cfg.theme;
    const root = this.host.attachShadow({ mode: 'open' });
    const style = document.createElement('style');
    style.textContent = STYLES;

    this.ring = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
    this.ring.setAttribute('class', 'ring');
    this.ring.setAttribute('viewBox', '0 0 66 66');
    this.ring.setAttribute('aria-hidden', 'true');
    for (const cls of ['track', 'bar']) {
      const c = document.createElementNS('http://www.w3.org/2000/svg', 'circle');
      c.setAttribute('class', cls);
      c.setAttribute('cx', '33');
      c.setAttribute('cy', '33');
      c.setAttribute('r', '31');
      this.ring.append(c);
    }
    this.ringBar = this.ring.lastChild;
    this.ringBar.style.strokeDasharray = `${2 * Math.PI * 31}`;

    this.launcher = h(
      'button',
      {
        class: 'launcher',
        type: 'button',
        'aria-label': 'Ask about Candybox',
        'aria-expanded': 'false',
        'aria-controls': 'cbx-panel',
        onclick: () => this.toggle(),
      },
      icon('chat'),
      this.ring,
    );
    this.tip = h('span', { class: 'tip', 'aria-hidden': 'true' }, 'Ask about Candybox');

    this.statusText = h('div', { class: 'status-text' });
    this.statusBar = h('div', { class: 'bar' }, h('span'));
    this.statusButton = h('button', { class: 'primary', type: 'button', hidden: true, onclick: () => this.onStatusButton() });
    this.declineButton = h('button', { type: 'button', hidden: true, onclick: () => this.toggle(false) }, 'Not now');
    this.status = h(
      'div',
      { class: 'status', role: 'status' },
      this.statusText,
      this.statusBar,
      h('div', { class: 'actions' }, this.statusButton, this.declineButton),
    );

    // Follow new text while the visitor is at the bottom; stop following when they scroll up.
    this.follow = true;
    this.log = h('div', {
      class: 'log',
      onscroll: () => {
        this.follow = this.log.scrollHeight - this.log.scrollTop - this.log.clientHeight < 40;
      },
    });
    this.live = h('div', { class: 'sr', 'aria-live': 'polite' });

    this.input = h('textarea', {
      rows: '1',
      maxlength: String(guard.MAX_QUESTION_CHARS),
      placeholder: 'Ask a question about Candybox…',
      'aria-label': 'Your question about Candybox',
      oninput: () => this.onInput(),
      onkeydown: (e) => {
        if (e.key === 'Enter' && !e.shiftKey && !e.isComposing) {
          e.preventDefault();
          this.submit();
        }
      },
    });
    this.sendButton = h('button', { class: 'send', type: 'submit', 'aria-label': 'Send' }, icon('send'));
    this.counter = h('span', { class: 'count' });
    this.form = h(
      'form',
      { onsubmit: (e) => (e.preventDefault(), this.busy ? this.stop() : this.submit()) },
      h('div', { class: 'row' }, this.input, this.sendButton),
      h(
        'div',
        { class: 'foot' },
        h('span', {}, "Answered on your device by your browser's built-in AI, from this site's docs. It can be wrong."),
        this.counter,
      ),
    );

    this.panel = h(
      'section',
      {
        id: 'cbx-panel',
        class: 'panel',
        role: 'dialog',
        'aria-label': 'Ask about Candybox',
        hidden: true,
        onkeydown: (e) => e.key === 'Escape' && this.toggle(false),
      },
      h(
        'header',
        {},
        h('span', { class: 'title' }, 'Ask about Candybox'),
        h('span', { class: 'badge', title: 'Runs locally with the Prompt API' }, 'On-device AI'),
        h('span', { class: 'spacer' }),
        h('button', { class: 'icon-btn', type: 'button', 'aria-label': 'New chat', title: 'New chat', onclick: () => this.clear() }, icon('reset')),
        h('button', { class: 'icon-btn', type: 'button', 'aria-label': 'Close', title: 'Close', onclick: () => this.toggle(false) }, icon('close')),
      ),
      this.status,
      this.log,
      this.form,
      this.live,
    );

    this.wrap = h('div', { class: 'wrap' }, this.panel, this.launcher, this.tip);
    root.append(style, this.wrap);
    document.body.append(this.host);

    this.model.addEventListener('change', () => this.onModelChange());
    this.onModelChange();
    this.renderLog();

    // Background work, once the page has settled: load the model (or wait for the first
    // gesture to download it) and fetch the docs it answers from.
    const idle = window.requestIdleCallback || ((fn) => setTimeout(fn, 1200));
    idle(() => {
      this.model.start();
      this.kb.load().catch(() => {});
    });
  }

  toggle(force) {
    const open = force ?? !this.open;
    if (open === this.open) return;
    this.open = open;
    this.panel.hidden = !open;
    this.wrap.classList.toggle('open', open);
    this.launcher.setAttribute('aria-expanded', String(open));
    if (open) {
      this.onModelChange();
      this.scrollToEnd(true);
      this.input.focus();
    } else {
      this.launcher.focus();
    }
  }

  onInput() {
    this.input.style.height = 'auto';
    this.input.style.height = `${Math.min(this.input.scrollHeight, 120)}px`;
    const n = this.input.value.length;
    this.counter.textContent = n > guard.MAX_QUESTION_CHARS * 0.8 ? `${n}/${guard.MAX_QUESTION_CHARS}` : '';
    this.updateComposer();
  }

  updateComposer() {
    this.sendButton.replaceChildren(icon(this.busy ? 'stop' : 'send'));
    this.sendButton.classList.toggle('stop', this.busy);
    this.sendButton.setAttribute('aria-label', this.busy ? 'Stop answering' : 'Send');
    this.sendButton.disabled = !this.busy && !this.input.value.trim();
  }

  onModelChange() {
    const { state, progress } = this.model;
    const pct = Math.round(progress * 100);
    // Launcher: a progress ring while the model downloads or loads.
    const showRing = state === 'downloading' || state === 'loading';
    this.ring.style.display = showRing ? '' : 'none';
    this.ringBar.style.strokeDashoffset = `${2 * Math.PI * 31 * (1 - (state === 'loading' ? 1 : progress))}`;
    this.tip.textContent =
      state === 'downloading'
        ? `Ask about Candybox · preparing AI model ${pct}%`
        : state === 'loading'
          ? 'Ask about Candybox · getting the AI model ready'
          : 'Ask about Candybox';

    // Panel: a status line until the model is ready.
    this.statusButton.hidden = true;
    this.declineButton.hidden = true;
    this.status.classList.remove('consent');
    this.statusBar.hidden = false;
    const indeterminate = state === 'loading' || state === 'idle';
    this.statusBar.classList.toggle('indeterminate', indeterminate);
    this.statusBar.firstChild.style.width = indeterminate ? '' : `${pct}%`; // the class sizes a moving segment
    if (state === 'ready') {
      this.status.hidden = true;
    } else if (state === 'error') {
      if (!this.open && !this.messages.length) this.host.hidden = true;
      this.status.hidden = false;
      this.statusBar.hidden = true;
      this.statusText.textContent = `The on-device AI model is not available right now (${this.model.error?.name || 'error'}).`;
      this.statusButton.textContent = 'Try again';
      this.statusButton.hidden = false;
    } else if (this.model.needsConsent) {
      // Ask before downloading anything: the model is several GB.
      this.status.hidden = false;
      this.status.classList.add('consent');
      this.statusBar.hidden = true;
      this.statusText.replaceChildren(
        h('strong', {}, 'Download the AI model to start?'),
        h(
          'p',
          {},
          "Answers come from the AI model built into your browser, which isn't on this device yet. " +
            'It is a one-time download of a few gigabytes that your browser keeps and shares with other sites ' +
            '(it needs about 22 GB of free disk space). The download continues in the background while you read.',
        ),
      );
      this.statusButton.textContent = 'Download the model';
      this.statusButton.hidden = false;
      this.declineButton.hidden = false;
    } else if (state === 'downloading') {
      this.status.hidden = false;
      this.statusText.textContent = `Downloading the on-device AI model… ${pct}%. This happens once and continues in the background: keep reading, or ask now and the answer follows when it is ready.`;
    } else if (state === 'waiting') {
      // Allowed earlier, but the browser needs a click before the download can resume.
      this.status.hidden = false;
      this.statusBar.hidden = true;
      this.statusText.textContent = 'The AI model download is paused.';
      this.statusButton.textContent = 'Resume the download';
      this.statusButton.hidden = false;
    } else {
      this.status.hidden = false;
      this.statusText.textContent = 'Getting the on-device AI model ready…';
    }
    this.host.hidden = this.host.hidden && state === 'error';
    // A question waiting for the model shows the download in its bubble too.
    const pending = this.messages.at(-1);
    if (pending?.kind === 'pending' && pending.waitingForModel) this.updateModelProgress(pending);
  }

  /** What a waiting question's bubble says about the model, and whether its bar is determinate. */
  modelProgressView() {
    const { state, progress } = this.model;
    const pct = Math.round(progress * 100);
    if (this.model.needsConsent) return { key: 'consent', label: 'Download the AI model above to get an answer.' };
    if (state === 'downloading') return { key: 'download', label: `Downloading the AI model… ${pct}%`, pct };
    if (state === 'waiting') return { key: 'paused', label: 'The AI model download is paused. Resume it above to get an answer.' };
    return { key: 'loading', label: 'Getting the AI model ready…' };
  }

  /** The waiting bubble's label and progress bar (a bar only while the model downloads or loads). */
  renderModelProgress(m) {
    const view = this.modelProgressView();
    const label = h('span', {}, view.label);
    const fill = h('span');
    const showBar = view.key === 'download' || view.key === 'loading';
    const bar = h(
      'div',
      {
        class: view.key === 'download' ? 'bar' : 'bar indeterminate',
        role: 'progressbar',
        'aria-label': 'AI model download',
        'aria-valuemin': '0',
        'aria-valuemax': '100',
        hidden: !showBar,
      },
      fill,
    );
    m.progressView = { key: view.key, label, fill, bar };
    this.setProgress(m.progressView, view);
    return h('div', { class: 'model-progress' }, label, bar);
  }

  setProgress(refs, view) {
    refs.label.textContent = view.label;
    if (view.key === 'download') {
      refs.fill.style.width = `${view.pct}%`;
      refs.bar.setAttribute('aria-valuenow', String(view.pct));
    } else {
      refs.bar.removeAttribute('aria-valuenow');
    }
  }

  /** Updates the waiting bubble in place while only the percentage changes; re-renders it otherwise. */
  updateModelProgress(m) {
    const view = this.modelProgressView();
    if (this.model.state === 'ready') return; // ask() moves on to "Reading the docs…"
    if (m.progressView?.key === view.key) this.setProgress(m.progressView, view);
    else this.updateMessage(m);
  }

  onStatusButton() {
    if (this.model.state === 'error') {
      this.host.hidden = false;
      this.model.reset();
    } else if (this.model.needsConsent) {
      saveConsent();
      this.model.consent(); // runs inside this click, which the download requires
      this.input.focus();
    } else {
      this.model.prepare();
    }
  }

  clear() {
    this.stop();
    this.messages = [];
    this.persist();
    this.renderLog();
    this.input.focus();
  }

  stop() {
    this.abort?.abort(new DOMException('Stopped', 'AbortError'));
  }

  // ---- messages ----

  addMessage(message) {
    this.messages.push(message);
    this.log.append(this.renderMessage(message));
    this.scrollToEnd(true);
    return message;
  }

  updateMessage(message) {
    const el = message.el;
    if (!el) return;
    const fresh = this.renderMessage(message);
    el.replaceWith(fresh);
    this.scrollToEnd();
  }

  renderLog() {
    this.log.replaceChildren();
    if (!this.messages.length) this.log.append(this.renderIntro());
    for (const m of this.messages) this.log.append(this.renderMessage(m));
  }

  renderIntro() {
    const chips = SUGGESTIONS.slice();
    if (this.pageUrl && this.cfg.title && !this.cfg.home) chips.unshift(`Summarize the page "${this.cfg.title}"`);
    return h(
      'div',
      { class: 'intro' },
      h('p', {}, h('strong', {}, 'Questions about Candybox?'), ' I answer from this documentation, with the AI model built into your browser. Nothing you type leaves your device.'),
      h('div', { class: 'chips' }, chips.map((text) => h('button', { type: 'button', onclick: () => this.submit(text) }, text))),
    );
  }

  renderMessage(m) {
    let el;
    if (m.role === 'user') {
      el = h('div', { class: 'msg user' }, m.text);
    } else if (m.kind === 'pending' && m.waitingForModel && this.model.state !== 'ready') {
      el = h('div', { class: 'msg bot' }, this.renderModelProgress(m));
    } else if (m.kind === 'pending') {
      el = h('div', { class: 'msg bot' }, h('span', { class: 'thinking' }, h('i'), h('i'), h('i'), m.status || 'Thinking…'));
    } else {
      el = h('div', { class: `msg bot ${m.kind === 'answer' ? '' : m.kind}` });
      const sources = (m.sources || []).map((s, i) => ({ ...s, n: s.n ?? i + 1 }));
      const citations = new Map(sources.map((s) => [s.n, s]));
      el.append(
        renderMarkdown(document, m.text.replaceAll('%root%', this.cfg.root), { localize: this.localize, origin: location.origin, citations }),
      );
      if (m.stopped) el.append(h('div', { class: 'stopped' }, 'Stopped.'));
      if (m.kind === 'answer' && !m.streaming) {
        const copy = h('button', { class: 'copy', type: 'button', title: 'Copy answer' }, 'Copy');
        copy.addEventListener('click', async () => {
          try {
            await navigator.clipboard.writeText(m.text);
            copy.textContent = 'Copied';
            setTimeout(() => (copy.textContent = 'Copy'), 1500);
          } catch {
            copy.textContent = 'Copy failed';
          }
        });
        const links = this.shownSources(m.text, sources).map((s) =>
          h('a', { href: s.url }, h('span', { class: 'num', 'aria-label': `Source ${s.n}:` }, String(s.n)), h('span', {}, s.title)),
        );
        el.append(h('div', { class: 'meta' }, h('div', { class: 'sources' }, links.length ? 'From the docs:' : '', links), copy));
      }
    }
    m.el = el;
    return el;
  }

  scrollToEnd(force = false) {
    if (force) this.follow = true;
    if (this.follow) this.log.scrollTop = this.log.scrollHeight;
  }

  setPending(message, status) {
    message.status = status;
    message.waitingForModel = false;
    delete message.progressView;
    this.updateMessage(message);
  }

  finish(message, fields) {
    Object.assign(message, fields);
    delete message.status;
    this.updateMessage(message);
    this.persist();
  }

  // ---- asking ----

  submit(text = this.input.value) {
    if (this.busy) return;
    const question = text.trim();
    if (!question) return;
    // Resume a download the visitor already allowed (this click or key press is the gesture).
    // Without their permission nothing downloads: the question waits for the button above.
    if (this.model.state === 'waiting' && this.model.consented) this.model.prepare();
    this.input.value = '';
    this.onInput();
    this.ask(question);
  }

  /** Pages the answer drew on, best first, one link per page. */
  /** The excerpts in a prompt, numbered as the prompt numbers them ([1], [2], …). */
  sourcesOf(chunks) {
    return chunks.map((c, i) => ({
      n: i + 1,
      title: c.section ? `${c.page} › ${c.section.split(' › ')[0]}` : c.page,
      url: c.url,
      pageUrl: c.pageUrl,
    }));
  }

  /**
   * The sources listed under an answer: the ones it cites, in order of their numbers. An
   * answer that cites nothing lists its best matches instead, one per page, at most three.
   */
  shownSources(text, sources) {
    const cited = new Set(citedNumbers(text));
    const list = sources.filter((s) => cited.has(s.n));
    if (list.length) return list;
    const pages = new Set();
    return sources.filter((s) => !pages.has(s.pageUrl ?? s.url) && pages.add(s.pageUrl ?? s.url)).slice(0, 3);
  }

  retrieve(question, previousQuestion) {
    const index = this.kb.index;
    const results = [];
    if (this.pageUrl && guard.asksAboutThisPage(question)) results.push(...index.pageChunks(this.pageUrl));
    // Short follow-ups ("and on Kubernetes?") are searched together with the previous question.
    const query = tokenize(question).length < 4 && previousQuestion ? `${question} ${previousQuestion}` : question;
    const hits = index.search(query, { limit: 8, boostUrl: this.pageUrl });
    const top = hits[0]?.score || 0;
    for (const hit of hits) {
      if (hit.score < top * 0.3) break;
      if (!results.includes(hit.chunk)) results.push(hit.chunk);
    }
    return results;
  }

  async ask(question) {
    this.addMessage({ role: 'user', text: question });
    const history = this.history();
    const previousQuestion = history.at(-1)?.question || '';
    const coverage = this.kb.index ? this.kb.index.coverage(question) : 1;
    const pre = guard.prefilter(question, { coverage, hasHistory: history.length > 0 });
    if (pre.action !== 'check') {
      this.addMessage({ role: 'bot', kind: 'notice', text: guard.REPLIES[pre.reason] });
      this.persist();
      return;
    }

    const message = this.addMessage({
      role: 'bot',
      kind: 'pending',
      status: 'Reading the docs…',
      waitingForModel: this.model.state !== 'ready',
    });
    this.busy = true;
    this.abort = new AbortController();
    const { signal } = this.abort;
    this.updateComposer();
    let session = null;
    try {
      await abortable(Promise.all([this.model.ready(), this.kb.load()]), signal);
      this.setPending(message, 'Reading the docs…');

      // Harness, second layer: the on-device gate classifies the question.
      let verdict = null;
      try {
        const input = guard.gateInput(question, { previousQuestion, pageTitle: this.cfg.title });
        verdict = guard.parseGate(await this.model.classify(input, signal));
      } catch (err) {
        if (err?.name === 'AbortError') throw err;
      }
      if (!guard.decide(pre, verdict)) {
        this.finish(message, { kind: 'notice', text: guard.REPLIES['off-topic'] });
        return;
      }

      const chunks = this.retrieve(question, previousQuestion);
      if (!chunks.length) {
        this.finish(message, { kind: 'notice', text: guard.REPLIES['no-docs'] });
        return;
      }

      session = await this.model.answerSession(signal);
      const windowSize = contextWindow(session) || 6144;
      const usedTokens = session.contextUsage ?? session.inputUsage ?? 0;
      const available = Math.max(800, windowSize - usedTokens - ANSWER_RESERVE_TOKENS);
      let maxChars = available * 3;
      let built;
      for (let attempt = 0; attempt < 4; attempt++) {
        built = guard.buildPrompt(question, chunks, { history, pageTitle: this.cfg.title, maxChars });
        const tokens = await measure(session, built.prompt);
        if (tokens <= available) break;
        maxChars = Math.floor((maxChars * available * 0.9) / tokens);
      }

      let full = '';
      let shown = '';
      message.kind = 'answer';
      message.streaming = true;
      message.sources = this.sourcesOf(built.used);
      for await (const text of streamText(session, built.prompt, { signal })) {
        full = text;
        if (guard.mayBeSentinel(full)) continue;
        shown = full.length > guard.MAX_ANSWER_CHARS ? `${full.slice(0, guard.MAX_ANSWER_CHARS)}…` : full;
        message.text = guard.unescapePromptText(shown); // quoted docs may carry &lt; etc.
        this.updateMessage(message);
        if (full.length > guard.MAX_ANSWER_CHARS) break; // harness: bounded output
      }
      if (guard.isSentinel(full) || !shown.trim()) {
        this.finish(message, { kind: 'notice', text: guard.REPLIES['off-topic'], streaming: false, sources: [] });
      } else {
        this.finish(message, { text: message.text, streaming: false });
        this.live.textContent = `Answer: ${message.text}`;
      }
    } catch (err) {
      if (err?.name === 'AbortError') {
        if (message.text) this.finish(message, { kind: 'answer', streaming: false, stopped: true });
        else this.finish(message, { kind: 'notice', text: 'Stopped.' });
      } else {
        if (err?.name === 'InvalidStateError') this.model.reset();
        this.finish(message, { kind: 'error', text: err?.message?.startsWith('llms.txt') || err?.message?.includes('documentation') ? 'The documentation could not be loaded. Check your connection and try again.' : errorText(err), streaming: false });
      }
    } finally {
      session?.destroy();
      this.busy = false;
      this.abort = null;
      this.updateComposer();
    }
  }
}

async function boot() {
  const config = document.getElementById('candybox-chat-config');
  const lm = promptApi(window);
  if (!config || !lm) return;
  const availability = await probeAvailability(lm);
  if (availability !== 'available' && availability !== 'downloadable' && availability !== 'downloading') return;
  new ChatWidget({ cfg: JSON.parse(config.textContent), lm, availability }).mount();
}

boot().catch(() => {
  // The assistant is an extra: never let it break the page.
});

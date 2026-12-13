// A thin wrapper around the browser's built-in Prompt API (the `LanguageModel` global).
//
// Nothing here checks for a particular browser: the chatbot exists only where the API exists
// and reports a usable model. An installed model is loaded in the background, before the
// visitor needs it. A model that is not on the device yet is a download of several GB, so it
// is never fetched without the visitor's permission: the download starts only from consent(),
// which the chat calls when the visitor presses its "Download the model" button. Once they
// have agreed, a download that the browser interrupted resumes on their next click or key
// press (the API only starts a download from a user gesture).

import { ANSWER_SYSTEM_PROMPT, GATE_EXAMPLES, GATE_SCHEMA, GATE_SYSTEM_PROMPT } from './guard.js';

export const LANGUAGE_OPTIONS = {
  expectedInputs: [{ type: 'text', languages: ['en'] }],
  expectedOutputs: [{ type: 'text', languages: ['en'] }],
};

const ACTIVATION_EVENTS = ['pointerdown', 'pointerup', 'keydown', 'touchend', 'click'];

/** The Prompt API entry point, or null when this browser has none. */
export function promptApi(scope = globalThis) {
  const lm = scope.LanguageModel;
  return lm && typeof lm.create === 'function' && typeof lm.availability === 'function' ? lm : null;
}

/** 'available' | 'downloadable' | 'downloading' | 'unavailable' (never throws). */
export async function probeAvailability(lm) {
  try {
    return await lm.availability(LANGUAGE_OPTIONS);
  } catch {
    try {
      return await lm.availability();
    } catch {
      return 'unavailable';
    }
  }
}

/** Context window size and usage; the spec renamed these, so read both spellings. */
export function contextWindow(session) {
  return session.contextWindow ?? session.inputQuota ?? 0;
}

export async function measure(session, text) {
  const fn = session.measureContextUsage || session.measureInputUsage;
  if (fn) {
    try {
      return await fn.call(session, text);
    } catch {
      // fall back to an estimate
    }
  }
  return Math.ceil(text.length / 3.2);
}

/** Download progress as a 0..1 fraction from a `downloadprogress` event (old and new shapes). */
export function progressOf(event) {
  const { loaded = 0, total } = event;
  if (total && total > 1) return Math.min(1, loaded / total);
  return Math.max(0, Math.min(1, loaded));
}

/**
 * Streams a prompt's response, yielding the full text so far. Early implementations streamed
 * the whole response each time instead of the new part; both are handled.
 */
export async function* streamText(session, prompt, options) {
  let text = '';
  const stream = session.promptStreaming(prompt, options);
  for await (const chunk of stream) {
    const s = String(chunk);
    text = text && s.length >= text.length && s.startsWith(text) ? s : text + s;
    yield text;
  }
}

/**
 * Model lifecycle: waiting (for consent, or for a gesture) → downloading → loading → ready.
 * Emits `change` events; `state`, `progress` and `consented` hold the latest values.
 */
export class ModelHost extends EventTarget {
  constructor({ lm, availability, scope = globalThis, consented = false }) {
    super();
    this.lm = lm;
    this.scope = scope;
    this.availability = availability;
    this.consented = consented;
    this.state = availability === 'available' ? 'idle' : 'waiting';
    this.progress = availability === 'available' ? 1 : 0;
    this.error = null;
    this.answerBase = null;
    this.gateBase = null;
    this.readyPromise = null;
    this.waiters = [];
    this.onActivation = this.onActivation.bind(this);
  }

  set(state, extra = {}) {
    Object.assign(this, extra, { state });
    this.dispatchEvent(new Event('change'));
  }

  /** True while the model is not on the device and the visitor has not agreed to download it. */
  get needsConsent() {
    return this.state === 'waiting' && !this.consented;
  }

  /**
   * Starts preparing the model in the background. An installed model is loaded right away.
   * A model that still has to be downloaded waits for consent(); with consent given on an
   * earlier page, the download resumes (now, or on the next gesture if the API needs one).
   */
  start() {
    if (this.availability === 'available') this.prepare();
    else if (this.consented) this.prepare();
  }

  /** The visitor agreed to download the model. Call it from their click on a button. */
  consent() {
    this.consented = true;
    return this.prepare();
  }

  armActivation() {
    for (const type of ACTIVATION_EVENTS) this.scope.addEventListener(type, this.onActivation, { capture: true, passive: true });
  }

  disarmActivation() {
    for (const type of ACTIVATION_EVENTS) this.scope.removeEventListener(type, this.onActivation, { capture: true });
  }

  onActivation(event) {
    // Only a real gesture lets create() start a download. Where the browser exposes
    // navigator.userActivation that is the authority; otherwise trust only trusted events.
    const activation = this.scope.navigator?.userActivation;
    if (activation ? !activation.isActive : event?.isTrusted === false) return;
    this.disarmActivation();
    this.prepare();
  }

  /** Resolves once the model is ready; starts preparing it when nothing has yet. */
  ready() {
    if (this.state === 'ready') return Promise.resolve();
    if (this.state === 'error') return Promise.reject(this.error);
    return new Promise((resolve, reject) => {
      this.waiters.push({ resolve, reject });
    });
  }

  settle(error) {
    const waiters = this.waiters.splice(0);
    for (const w of waiters) (error ? w.reject(error) : w.resolve());
  }

  /** Creates the two base sessions. Must run during a user gesture when a download is needed. */
  prepare() {
    if (this.readyPromise) return this.readyPromise;
    if (this.state !== 'idle') this.set(this.progress >= 1 ? 'loading' : 'downloading');
    const monitor = (m) => {
      m.addEventListener('downloadprogress', (e) => {
        const progress = progressOf(e);
        this.set(progress >= 1 ? 'loading' : 'downloading', { progress });
      });
    };
    // create() is called synchronously, while the gesture's activation is still valid.
    const answer = this.lm.create({ ...LANGUAGE_OPTIONS, monitor, initialPrompts: [{ role: 'system', content: ANSWER_SYSTEM_PROMPT }] });
    this.readyPromise = answer
      .then(async (answerBase) => {
        this.answerBase = answerBase;
        this.gateBase = await this.createGate();
        this.set('ready', { progress: 1, availability: 'available' });
        this.settle();
      })
      .catch((error) => {
        this.readyPromise = null;
        if (error?.name === 'NotAllowedError') {
          // The download needs a user gesture after all: wait for the next one.
          this.set('waiting');
          if (this.consented) this.armActivation();
          return;
        }
        this.set('error', { error });
        this.settle(error);
      });
    return this.readyPromise;
  }

  /**
   * The gate session: with few-shot examples where the context window holds them, else with
   * the instructions alone. Without any gate the harness falls back to its lexical check.
   */
  async createGate() {
    for (const initialPrompts of [
      [{ role: 'system', content: GATE_SYSTEM_PROMPT }, ...GATE_EXAMPLES],
      [{ role: 'system', content: GATE_SYSTEM_PROMPT }],
    ]) {
      try {
        return await this.lm.create({ ...LANGUAGE_OPTIONS, initialPrompts });
      } catch (err) {
        if (err?.name !== 'QuotaExceededError') break;
      }
    }
    return null;
  }

  /** Forgets the base sessions, e.g. after the browser unloaded the model. */
  reset() {
    try {
      this.answerBase?.destroy();
      this.gateBase?.destroy();
    } catch {
      // already gone
    }
    this.answerBase = null;
    this.gateBase = null;
    this.readyPromise = null;
    this.set('loading');
    return this.prepare();
  }

  /** Asks the gate session whether a message is on topic; returns its raw reply. */
  async classify(input, signal) {
    if (!this.gateBase) return null;
    const session = await this.gateBase.clone({ signal });
    try {
      try {
        return await session.prompt(input, { signal, responseConstraint: GATE_SCHEMA, omitResponseConstraintInput: true });
      } catch (err) {
        if (err?.name === 'AbortError') throw err;
        // An implementation without structured output: ask plainly (the examples show the format).
        return await session.prompt(input, { signal });
      }
    } finally {
      session.destroy();
    }
  }

  /** A fresh clone of the answer session, so every question starts from the system prompt. */
  async answerSession(signal) {
    return this.answerBase.clone({ signal });
  }
}

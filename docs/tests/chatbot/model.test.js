import assert from 'node:assert/strict';
import { test } from 'node:test';

import { ModelHost, contextWindow, measure, probeAvailability, progressOf, promptApi, streamText } from '../../assets/js/chatbot/model.js';

/** A hand-written fake of the Prompt API's LanguageModel. */
class FakeLanguageModel {
  constructor({ availability = 'available', needsActivation = false, fail = null, chunks = ['Hel', 'lo'], maxInitialPrompts = Infinity } = {}) {
    this.maxInitialPrompts = maxInitialPrompts;
    this.state = availability;
    this.needsActivation = needsActivation;
    this.fail = fail;
    this.chunks = chunks;
    this.created = [];
    this.activation = { isActive: false };
  }
  async availability() {
    return this.state;
  }
  create(options = {}) {
    if (this.needsActivation && !this.activation.isActive) {
      return Promise.reject(Object.assign(new Error('needs a gesture'), { name: 'NotAllowedError' }));
    }
    if (this.fail) return Promise.reject(this.fail);
    if ((options.initialPrompts?.length || 0) > this.maxInitialPrompts) {
      return Promise.reject(Object.assign(new Error('too long'), { name: 'QuotaExceededError' }));
    }
    this.created.push(options);
    const monitor = new EventTarget();
    options.monitor?.(monitor);
    const chunks = this.chunks;
    return (async () => {
      for (const loaded of [0, 0.5, 1]) monitor.dispatchEvent(Object.assign(new Event('downloadprogress'), { loaded }));
      this.state = 'available';
      const session = {
        contextWindow: 4096,
        contextUsage: 100,
        destroyed: false,
        clone: async () => session,
        destroy() {
          this.destroyed = true;
        },
        prompt: async () => '{"onTopic":true}',
        promptStreaming: () =>
          (async function* stream() {
            for (const c of chunks) yield c;
          })(),
      };
      return session;
    })();
  }
}

/** A fake window: an event target with navigator.userActivation. */
function fakeScope(lm) {
  const scope = new EventTarget();
  scope.navigator = { userActivation: lm.activation };
  return scope;
}

const tick = () => new Promise((r) => setTimeout(r, 0));

test('promptApi is a feature probe, not a browser check', async () => {
  assert.equal(promptApi({}), null);
  assert.equal(promptApi({ LanguageModel: {} }), null);
  const lm = new FakeLanguageModel({ availability: 'downloadable' });
  assert.equal(promptApi({ LanguageModel: lm }), lm);
  assert.equal(await probeAvailability(lm), 'downloadable');
  assert.equal(await probeAvailability({ availability: () => Promise.reject(new Error('x')) }), 'unavailable');
});

test('an installed model is prepared right away, without a gesture', async () => {
  const lm = new FakeLanguageModel({ availability: 'available' });
  const host = new ModelHost({ lm, availability: 'available', scope: fakeScope(lm) });
  host.start();
  await host.ready();
  assert.equal(host.state, 'ready');
  assert.equal(lm.created.length, 2, 'answer and gate sessions');
  assert.equal(lm.created[0].initialPrompts[0].role, 'system');
  assert.deepEqual(lm.created[0].expectedOutputs, [{ type: 'text', languages: ['en'] }]);
});

test('a model to download starts on the first trusted gesture and reports progress', async () => {
  const lm = new FakeLanguageModel({ availability: 'downloadable', needsActivation: true });
  const scope = fakeScope(lm);
  const host = new ModelHost({ lm, availability: 'downloadable', scope });
  const states = [];
  host.addEventListener('change', () => states.push(`${host.state}:${host.progress}`));
  host.start();
  await tick();
  assert.equal(host.state, 'waiting');
  assert.equal(lm.created.length, 0, 'nothing downloads before a gesture');

  const ready = host.ready();
  scope.dispatchEvent(new Event('pointerdown')); // no activation: ignored
  assert.equal(lm.created.length, 0);
  lm.activation.isActive = true;
  scope.dispatchEvent(new Event('pointerdown'));
  await ready;
  assert.deepEqual(states, ['downloading:0', 'downloading:0', 'downloading:0.5', 'loading:1', 'ready:1']);
  scope.dispatchEvent(new Event('keydown'));
  assert.equal(lm.created.length, 2, 'listeners removed after the first gesture');
});

test('with Save-Data the download waits for an explicit prepare()', async () => {
  const lm = new FakeLanguageModel({ availability: 'downloadable' });
  const scope = fakeScope(lm);
  lm.activation.isActive = true;
  const host = new ModelHost({ lm, availability: 'downloadable', scope, saveData: true });
  host.start();
  scope.dispatchEvent(new Event('pointerdown'));
  await tick();
  assert.equal(lm.created.length, 0);
  await host.prepare();
  assert.equal(host.state, 'ready');
});

test('a gesture-less attempt re-arms the gesture listener', async () => {
  const lm = new FakeLanguageModel({ availability: 'downloading', needsActivation: true });
  const scope = fakeScope(lm);
  const host = new ModelHost({ lm, availability: 'downloading', scope });
  host.start();
  await tick();
  assert.equal(host.state, 'waiting');
  lm.activation.isActive = true;
  scope.dispatchEvent(new Event('click'));
  await host.ready();
  assert.equal(host.state, 'ready');
});

test('a failed create rejects waiters and reports the error', async () => {
  const fail = Object.assign(new Error('no space'), { name: 'NotReadableError' });
  const lm = new FakeLanguageModel({ fail });
  const host = new ModelHost({ lm, availability: 'available', scope: fakeScope(lm) });
  const ready = host.ready();
  host.start();
  await assert.rejects(ready, /no space/);
  assert.equal(host.state, 'error');
  await assert.rejects(host.ready(), /no space/);
});

test('streamText accepts both delta and cumulative chunks', async () => {
  const collect = async (chunks) => {
    let last = '';
    for await (const t of streamText({ promptStreaming: () => chunks }, 'p')) last = t;
    return last;
  };
  assert.equal(await collect(['Hel', 'lo ', 'there']), 'Hello there');
  assert.equal(await collect(['Hel', 'Hello', 'Hello there']), 'Hello there');
});

test('progress and quota helpers read old and new API shapes', async () => {
  assert.equal(progressOf({ loaded: 0.25 }), 0.25);
  assert.equal(progressOf({ loaded: 50, total: 200 }), 0.25);
  assert.equal(contextWindow({ inputQuota: 6144 }), 6144);
  assert.equal(contextWindow({ contextWindow: 9216, inputQuota: 1 }), 9216);
  assert.equal(await measure({ measureInputUsage: async () => 42 }, 'x'), 42);
  assert.equal(await measure({}, 'x'.repeat(32)), 10);
});

test('a small context window drops the gate examples, then the gate', async () => {
  const small = new FakeLanguageModel({ maxInitialPrompts: 1 });
  const host = new ModelHost({ lm: small, availability: 'available', scope: fakeScope(small) });
  host.start();
  await host.ready();
  assert.equal(small.created[1].initialPrompts.length, 1, 'gate without examples');
  assert.equal(await host.classify('Message: hi'), '{"onTopic":true}');

  const tiny = new FakeLanguageModel({ maxInitialPrompts: 1 });
  tiny.create = ((create) =>
    function (options) {
      return this.created.length ? Promise.reject(Object.assign(new Error('x'), { name: 'QuotaExceededError' })) : create.call(this, options);
    })(tiny.create);
  const host2 = new ModelHost({ lm: tiny, availability: 'available', scope: fakeScope(tiny) });
  host2.start();
  await host2.ready();
  assert.equal(host2.state, 'ready');
  assert.equal(await host2.classify('Message: hi'), null, 'no gate: the harness falls back to its lexical check');
});

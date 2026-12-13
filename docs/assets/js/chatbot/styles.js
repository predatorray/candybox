// Styles for the chatbot's shadow root. Colours follow the site's brand palette
// (assets/_custom.scss and assets/js/home/theme.js), in light and dark.

export const STYLES = `
:host {
  --cb-violet: #7c6cff;
  --cb-pink: #ff5c8a;
  --cb-yellow: #ffc247;
  --cb-gradient: linear-gradient(100deg, #7c6cff 0%, #ff5c8a 55%, #ffc247 100%);
  --cb-bg: #ffffff;
  --cb-fg: #1b1c26;
  --cb-muted: #5d6275;
  --cb-border: #e6e6ef;
  --cb-bubble: #f4f4f9;
  --cb-user: #5b35d5;
  --cb-user-fg: #ffffff;
  --cb-link: #5b35d5;
  --cb-code-bg: #ececf4;
  --cb-pre-bg: #0f1117;
  --cb-pre-fg: #e8e9f0;
  --cb-shadow: 0 18px 48px rgba(20, 16, 60, 0.22), 0 2px 8px rgba(20, 16, 60, 0.12);
  --cb-warn: #a35f00;
  all: initial;
  position: fixed;
  right: 20px;
  bottom: 20px;
  z-index: 2147483000;
  font-family: "Inter Variable", Inter, ui-sans-serif, system-ui, -apple-system, "Segoe UI", Roboto, "Helvetica Neue", Arial, sans-serif;
  font-size: 14px;
  line-height: 1.5;
  color: var(--cb-fg);
}
:host([data-theme="dark"]) { color-scheme: dark; }
:host([data-theme="dark"]) {
  --cb-bg: #0e1016; --cb-fg: #eef0f6; --cb-muted: #9aa1b2; --cb-border: rgba(255,255,255,0.1);
  --cb-bubble: #171a23; --cb-user: #7c6cff; --cb-link: #b3a4ff; --cb-code-bg: #232733;
  --cb-pre-bg: #07080c; --cb-shadow: 0 18px 48px rgba(0,0,0,0.6), 0 2px 8px rgba(0,0,0,0.4); --cb-warn: #ffc247;
}
@media (prefers-color-scheme: dark) {
  :host(:not([data-theme="light"])) {
    color-scheme: dark;
    --cb-bg: #0e1016; --cb-fg: #eef0f6; --cb-muted: #9aa1b2; --cb-border: rgba(255,255,255,0.1);
    --cb-bubble: #171a23; --cb-user: #7c6cff; --cb-link: #b3a4ff; --cb-code-bg: #232733;
    --cb-pre-bg: #07080c; --cb-shadow: 0 18px 48px rgba(0,0,0,0.6), 0 2px 8px rgba(0,0,0,0.4); --cb-warn: #ffc247;
  }
}
@media print { :host { display: none !important; } }
* { box-sizing: border-box; }
[hidden] { display: none !important; }
button { font: inherit; color: inherit; cursor: pointer; }
button:focus-visible, textarea:focus-visible, a:focus-visible { outline: 2px solid var(--cb-violet); outline-offset: 2px; }

.launcher {
  position: relative; width: 56px; height: 56px; border-radius: 50%; border: 0; padding: 0;
  background: var(--cb-gradient); color: #fff; box-shadow: var(--cb-shadow);
  display: grid; place-items: center; margin-left: auto;
  transition: transform .15s ease;
}
.launcher:hover { transform: translateY(-2px); }
.launcher svg.icon { width: 26px; height: 26px; }
.launcher .ring { position: absolute; inset: -5px; width: 66px; height: 66px; transform: rotate(-90deg); pointer-events: none; }
.launcher .ring circle { fill: none; stroke-width: 3; }
.launcher .ring .track { stroke: rgba(124,108,255,0.18); }
.launcher .ring .bar { stroke: var(--cb-violet); stroke-linecap: round; transition: stroke-dashoffset .3s ease; }
.launcher .dot { position: absolute; top: 2px; right: 2px; width: 12px; height: 12px; border-radius: 50%; background: #2fc28c; border: 2px solid var(--cb-bg); }
.tip {
  position: absolute; right: 66px; bottom: 12px; white-space: nowrap; background: var(--cb-bg); color: var(--cb-fg);
  border: 1px solid var(--cb-border); border-radius: 10px; padding: 6px 10px; font-size: 13px; box-shadow: var(--cb-shadow);
  opacity: 0; transform: translateX(6px); transition: opacity .15s ease, transform .15s ease; pointer-events: none;
}
@media (hover: hover) { .wrap:not(.open):hover .tip { opacity: 1; transform: none; } }
.wrap:not(.open) .launcher:focus-visible + .tip { opacity: 1; transform: none; }

.panel {
  position: absolute; right: 0; bottom: 72px; width: min(400px, calc(100vw - 32px)); height: min(600px, calc(100vh - 110px));
  display: flex; flex-direction: column; background: var(--cb-bg); color: var(--cb-fg);
  border: 1px solid var(--cb-border); border-radius: 16px; box-shadow: var(--cb-shadow); overflow: hidden;
  transform-origin: bottom right; animation: pop .16s ease-out;
}
@keyframes pop { from { opacity: 0; transform: translateY(8px) scale(.98); } }
@media (prefers-reduced-motion: reduce) { .panel { animation: none; } .launcher, .tip { transition: none; } }
@media (max-width: 520px) {
  :host { right: 12px; bottom: 12px; }
  .panel { position: fixed; inset: 8px 8px 80px 8px; width: auto; height: auto; }
}

header {
  display: flex; align-items: center; gap: 8px; padding: 12px 12px 12px 16px; border-bottom: 1px solid var(--cb-border);
}
header .title { font-weight: 700; font-size: 15px; letter-spacing: -0.01em; }
header .badge {
  font-size: 11px; font-weight: 600; padding: 2px 8px; border-radius: 999px; color: var(--cb-muted);
  border: 1px solid var(--cb-border); white-space: nowrap;
}
header .spacer { flex: 1; }
.icon-btn { border: 0; background: transparent; width: 32px; height: 32px; border-radius: 8px; display: grid; place-items: center; color: var(--cb-muted); }
.icon-btn:hover { background: var(--cb-bubble); color: var(--cb-fg); }
.icon-btn svg { width: 18px; height: 18px; }

.status { padding: 10px 16px; border-bottom: 1px solid var(--cb-border); font-size: 12.5px; color: var(--cb-muted); }
.bar { height: 4px; border-radius: 4px; background: var(--cb-bubble); margin-top: 6px; overflow: hidden; }
.bar span { display: block; height: 100%; width: 0; background: var(--cb-gradient); transition: width .3s ease; }
.bar.indeterminate span { width: 35%; animation: slide 1.2s ease-in-out infinite; }
@media (prefers-reduced-motion: reduce) { .bar.indeterminate span { animation: none; width: 100%; opacity: .5; } }
.model-progress { display: block; min-width: min(240px, 60vw); color: var(--cb-muted); font-size: 13px; }
.model-progress .bar { margin-top: 8px; background: var(--cb-bg); }
@keyframes slide { from { transform: translateX(-100%); } to { transform: translateX(300%); } }
.status .actions { display: flex; gap: 8px; }
.status .actions:has(button:not([hidden])) { margin-top: 8px; }
.status button { border: 1px solid var(--cb-border); background: var(--cb-bubble); border-radius: 8px; padding: 5px 12px; font-size: 12.5px; }
.status button.primary { border-color: transparent; background: var(--cb-gradient); color: #fff; font-weight: 600; }
.status.consent { color: var(--cb-fg); font-size: 13px; }
.status.consent p { margin: 4px 0 0; color: var(--cb-muted); }

.log { flex: 1; overflow-y: auto; padding: 16px; display: flex; flex-direction: column; gap: 12px; overscroll-behavior: contain; }
.intro { color: var(--cb-muted); font-size: 13.5px; }
.intro strong { color: var(--cb-fg); }
.chips { display: flex; flex-wrap: wrap; gap: 8px; margin-top: 12px; }
.chips button {
  border: 1px solid var(--cb-border); background: var(--cb-bg); border-radius: 999px; padding: 6px 12px; font-size: 13px; text-align: left;
}
.chips button:hover { border-color: var(--cb-violet); color: var(--cb-link); }

.msg { max-width: 92%; overflow-wrap: anywhere; }
.msg.user { align-self: flex-end; background: var(--cb-user); color: var(--cb-user-fg); padding: 8px 12px; border-radius: 14px 14px 4px 14px; white-space: pre-wrap; }
.msg.bot { align-self: flex-start; background: var(--cb-bubble); padding: 10px 14px; border-radius: 14px 14px 14px 4px; }
.msg.bot.notice { border: 1px dashed var(--cb-border); background: transparent; color: var(--cb-muted); }
.msg.bot.error { color: var(--cb-warn); }
.msg p { margin: 0 0 8px; } .msg p:last-child { margin-bottom: 0; }
.msg ul, .msg ol { margin: 0 0 8px; padding-left: 20px; } .msg li { margin: 2px 0; }
.msg a { color: var(--cb-link); }
.msg code { font-family: "JetBrains Mono Variable", "JetBrains Mono", ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: 12.5px; background: var(--cb-code-bg); padding: 1px 5px; border-radius: 5px; }
.msg pre { margin: 0 0 8px; background: var(--cb-pre-bg); color: var(--cb-pre-fg); padding: 10px 12px; border-radius: 10px; overflow-x: auto; }
.msg pre code { background: none; padding: 0; color: inherit; white-space: pre; }
.msg blockquote { margin: 0 0 8px; padding-left: 10px; border-left: 3px solid var(--cb-border); color: var(--cb-muted); }
.thinking { color: var(--cb-muted); display: inline-flex; align-items: center; gap: 8px; }
.thinking i { width: 6px; height: 6px; border-radius: 50%; background: currentColor; animation: blink 1s infinite ease-in-out; }
.thinking i:nth-child(2) { animation-delay: .15s; } .thinking i:nth-child(3) { animation-delay: .3s; }
@keyframes blink { 0%, 80%, 100% { opacity: .25; } 40% { opacity: 1; } }
.meta { margin-top: 8px; padding-top: 8px; border-top: 1px solid var(--cb-border); font-size: 12px; color: var(--cb-muted); display: flex; gap: 8px; align-items: flex-start; }
.meta .sources { flex: 1; }
.meta .sources a { color: var(--cb-link); text-decoration: none; display: flex; gap: 6px; align-items: baseline; margin-top: 3px; }
.meta .sources a:hover span:last-child { text-decoration: underline; }
.num, .msg sup.cite > * {
  display: inline-block; min-width: 16px; height: 16px; padding: 0 4px; border-radius: 8px; flex: none;
  font-size: 10.5px; font-weight: 600; line-height: 16px; text-align: center; text-decoration: none;
  background: var(--cb-code-bg); color: var(--cb-link);
}
.msg sup.cite { line-height: 0; margin-left: 2px; vertical-align: super; }
.msg sup.cite + sup.cite { margin-left: 1px; }
.msg sup.cite a:hover { background: var(--cb-violet); color: #fff; }
.meta .copy { border: 0; background: transparent; color: var(--cb-muted); padding: 0 2px; font-size: 12px; }
.meta .copy:hover { color: var(--cb-fg); }
.stopped { font-size: 12px; color: var(--cb-muted); margin-top: 6px; font-style: italic; }

form { border-top: 1px solid var(--cb-border); padding: 10px 12px 8px; }
.row { display: flex; gap: 8px; align-items: flex-end; }
textarea {
  flex: 1; resize: none; border: 1px solid var(--cb-border); border-radius: 12px; padding: 9px 12px; max-height: 120px; min-height: 40px;
  font: inherit; color: var(--cb-fg); background: var(--cb-bg); line-height: 1.4;
}
textarea:focus { border-color: var(--cb-violet); outline: none; }
.send { width: 40px; height: 40px; border-radius: 12px; border: 0; background: var(--cb-gradient); color: #fff; display: grid; place-items: center; flex: none; }
.send:disabled { opacity: .45; cursor: not-allowed; }
.send svg { width: 18px; height: 18px; }
.send.stop { background: var(--cb-fg); color: var(--cb-bg); }
.foot { font-size: 11.5px; color: var(--cb-muted); margin-top: 6px; display: flex; justify-content: space-between; gap: 8px; }
.sr { position: absolute; width: 1px; height: 1px; overflow: hidden; clip: rect(0 0 0 0); white-space: nowrap; }
`;

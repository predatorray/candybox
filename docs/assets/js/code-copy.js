// Adds a "Copy" button to every code block in the manual (not used by the home page bundle).
(function () {
  function copyText(text) {
    if (navigator.clipboard && window.isSecureContext) {
      return navigator.clipboard.writeText(text);
    }
    return new Promise(function (resolve, reject) {
      var ta = document.createElement('textarea');
      ta.value = text;
      ta.setAttribute('readonly', '');
      ta.style.position = 'fixed';
      ta.style.opacity = '0';
      document.body.appendChild(ta);
      ta.select();
      try {
        document.execCommand('copy') ? resolve() : reject(new Error('copy failed'));
      } catch (e) {
        reject(e);
      } finally {
        document.body.removeChild(ta);
      }
    });
  }

  function init() {
    var seen = new Set();
    document.querySelectorAll('.markdown pre').forEach(function (pre) {
      var target = pre.closest('.highlight') || pre;
      if (seen.has(target)) return;
      seen.add(target);

      // With line numbers Chroma emits two <pre>s in a table; the code is the last one.
      var pres = target.querySelectorAll('pre');
      var source = pres[pres.length - 1] || pre;

      var wrap = document.createElement('div');
      wrap.className = 'cbx-code';
      target.parentNode.insertBefore(wrap, target);
      wrap.appendChild(target);

      var btn = document.createElement('button');
      btn.type = 'button';
      btn.className = 'cbx-copy';
      btn.textContent = 'Copy';
      btn.setAttribute('aria-label', 'Copy code to clipboard');
      var timer;
      btn.addEventListener('click', function () {
        copyText(source.textContent.replace(/\n$/, '')).then(
          function () { flash('Copied!', 'is-copied'); },
          function () { flash('Failed', 'is-failed'); }
        );
      });
      function flash(label, cls) {
        clearTimeout(timer);
        btn.textContent = label;
        btn.className = 'cbx-copy ' + cls;
        timer = setTimeout(function () {
          btn.textContent = 'Copy';
          btn.className = 'cbx-copy';
        }, 1800);
      }
      wrap.appendChild(btn);
    });
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', init);
  } else {
    init();
  }
})();

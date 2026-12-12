// Renders social-preview.html to ../static/social-preview.png at 1280x640, the size GitHub
// recommends for a repository's social preview. From docs/:
//   npm ci && npm install --no-save playwright && npx playwright install chromium
//   node social-preview/render.cjs
const path = require('node:path');
const { chromium } = require('playwright');

(async () => {
  const browser = await chromium.launch();
  const page = await browser.newPage({ viewport: { width: 1280, height: 640 }, deviceScaleFactor: 1 });
  await page.goto('file://' + path.join(__dirname, 'social-preview.html'));
  await page.evaluate(() => document.fonts.ready);
  await page.screenshot({ path: path.join(__dirname, '..', 'static', 'social-preview.png') });
  await browser.close();
})();

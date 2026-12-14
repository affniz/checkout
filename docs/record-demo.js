// Records the demo video in docs/: the dashboard while simulated traffic runs.
// Needs Playwright (npm i playwright) and ffmpeg.
//
// 1. Start from an empty database:   checkout migrate && checkout seed
// 2. Run the stack with failures:    FAKE_FAILURE_RATE=0.12 RETRY_DELAYS=1,3,10,20 checkout dev
// 3. Record:                         node docs/record-demo.js /tmp/demo   (writes a .webm there)
// 4. Encode:
//    ffmpeg -i /tmp/demo/*.webm -c:v libx264 -preset slow -crf 24 -pix_fmt yuv420p -movflags +faststart docs/demo.mp4
//    ffmpeg -i /tmp/demo/*.webm -vf "fps=6,scale=880:-1:flags=lanczos,split[a][b];[a]palettegen=max_colors=64:stats_mode=diff[p];[b][p]paletteuse=dither=none:diff_mode=rectangle" docs/demo.gif
const { chromium } = require('playwright');
const { spawn } = require('child_process');

const OUT = process.argv[2];
const CHECKOUT = process.env.CHECKOUT ?? 'checkout';
const W = 1280, H = 800;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

(async () => {
  const browser = await chromium.launch();
  const context = await browser.newContext({
    viewport: { width: W, height: H }, deviceScaleFactor: 1,
    recordVideo: { dir: OUT, size: { width: W, height: H } },
  });
  const page = await context.newPage();
  await page.goto('http://localhost:3000/dashboard');
  await page.waitForSelector('#hero .value');

  // A caption bar, so the recording explains itself.
  await page.evaluate(() => {
    const c = document.createElement('div');
    c.id = 'demo-caption';
    Object.assign(c.style, {
      position: 'fixed', left: '50%', bottom: '24px', transform: 'translateX(-50%)', zIndex: 1000,
      background: 'rgba(17,17,17,0.88)', color: '#fff', font: '500 17px/1.4 system-ui, sans-serif',
      padding: '10px 18px', borderRadius: '10px', maxWidth: '900px', textAlign: 'center',
      transition: 'opacity 250ms', opacity: '0', pointerEvents: 'none',
    });
    document.body.append(c);
  });
  const caption = async (text) => {
    await page.evaluate((t) => {
      const c = document.getElementById('demo-caption');
      c.style.opacity = '0';
      setTimeout(() => { c.textContent = t; c.style.opacity = t ? '1' : '0'; }, 250);
    }, text);
    await sleep(300);
  };
  // Smooth scroll so the video can follow it.
  const scrollTo = async (selector, ms = 1200, offset = 16) => {
    await page.evaluate(async ([sel, ms, offset]) => {
      const target = sel ? document.querySelector(sel).closest('section, .card, article') ?? document.querySelector(sel) : null;
      const y0 = window.scrollY;
      const y1 = target ? Math.min(target.getBoundingClientRect().top + y0 - offset, document.documentElement.scrollHeight - innerHeight) : 0;
      const t0 = performance.now();
      await new Promise((done) => {
        const step = (t) => {
          const k = Math.min(1, (t - t0) / ms);
          const e = k < 0.5 ? 2 * k * k : 1 - (-2 * k + 2) ** 2 / 2;
          window.scrollTo(0, y0 + (y1 - y0) * e);
          k < 1 ? requestAnimationFrame(step) : done();
        };
        requestAnimationFrame(step);
      });
    }, [selector, ms, offset]);
  };

  await caption('An empty checkout backend. Every order writes 5 jobs in the same transaction.');
  await sleep(3500);

  const sim = spawn(CHECKOUT, ['simulate', '--rate', '5', '--duration', '32'], { stdio: 'ignore' });
  await caption('Simulated traffic: 5 orders/s, 12% of service calls failing, some cards declined');
  await sleep(7000);
  await caption('Failed calls are retried with the same idempotency key: one charge, one email, one invoice');
  await sleep(5000);

  await scrollTo('#pipeline-legend', 1400);
  await caption('Each job type: done, in flight, waiting, skipped by a cancelled order, or dead');
  await sleep(5000);

  // A permanent failure: the email provider rejects the next request (400).
  await fetch('http://127.0.0.1:4010/_faults', {
    method: 'POST', headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ service: 'email', mode: 'reject' }),
  });
  await scrollTo('#dead', 1200);
  await caption('The email provider rejects a request: a permanent failure, so the job is dead at once');
  const retryButton = page.locator('#dead button', { hasText: 'Retry' }).first();
  await retryButton.waitFor({ timeout: 15000 });
  await sleep(3500);
  await caption('An operator fixes the cause and retries it from the dashboard');
  await retryButton.hover();
  await sleep(900);
  await retryButton.click();
  await sleep(3500);

  // Make sure a declined order is on screen when the caption mentions one.
  await fetch('http://localhost:3000/orders', {
    method: 'POST', headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ customerEmail: 'grace.hopper@example.com', paymentMethod: 'pm_card_declined',
                           items: [{ sku: 'MUG-001', quantity: 1 }] }),
  });
  await sleep(1500);
  await scrollTo('#orders', 1400);
  await caption('Latest orders: a declined card cancels the order, releases its stock and emails the customer');
  await sleep(6000);

  await scrollTo('#stock', 1200);
  await caption('Stock comes off the shelf when the warehouse takes an order, and goes back when one is cancelled');
  await sleep(5000);

  await scrollTo(null, 1600);
  await caption('Traffic over: every order completed or cancelled, nothing left dead');
  await new Promise((r) => (sim.exitCode !== null ? r() : sim.on('exit', r)));
  await sleep(6000);
  await caption('');
  await sleep(1200);

  await context.close(); // finishes the video file
  await browser.close();
  console.log('video:', await page.video().path());
})();

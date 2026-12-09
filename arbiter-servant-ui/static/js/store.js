// App-wide state: the queue set, health, the top loader and toasts.
import { reactive, watch } from '../vendor/vue.esm-browser.prod.js';
import { api } from './api.js';
import { TIMING, NARROW_MQ } from './config.js';
import { route, navigate, listUrl, SYSTEM_VIEWS } from './router.js';

/** @typedef {{ id: number, message: string, type: string, count: number, timer: any, held: boolean }} Toast */

// Storage throws where site data is blocked. State then lasts for the page only.
function stored(use) {
  try {
    return use(localStorage);
  } catch {
    return null;
  }
}

export function load(key, fallback) {
  const raw = stored((s) => s.getItem(key));
  if (raw == null) return fallback;
  try {
    return JSON.parse(raw);
  } catch {
    return fallback;
  }
}

export function save(key, value) {
  stored((s) => s.setItem(key, JSON.stringify(value)));
}

export function forget(key) {
  stored((s) => s.removeItem(key));
}

const narrowQuery = matchMedia(NARROW_MQ);

export const app = reactive({
  queues: /** @type {string[]} */ ([]),
  queuesFailed: false,
  narrow: narrowQuery.matches,
  theme: document.documentElement.getAttribute('data-bs-theme') || 'dark',
  health: /** @type {Awaited<ReturnType<typeof api.health>> | null} */ (null),
  loaders: 0,
  showLoader: false,
  toasts: /** @type {Toast[]} */ ([]),

  // The drilled-into queue, once the queue set confirms it exists.
  get queue() {
    return route.view === 'queues' && this.queues.includes(route.queue) ? route.queue : '';
  },

  get pageTitle() {
    if (this.queue) return this.queue;
    return SYSTEM_VIEWS[route.view] || 'Queues';
  },

  get healthState() {
    return this.health ? this.health.status : 'unknown';
  },

  get healthTitle() {
    if (this.health && 'reachable' in this.health) return 'Cannot reach the server';
    return { ok: 'Server healthy', down: 'Server cannot reach its database', unknown: 'Checking server health' }[this.healthState];
  },
});

narrowQuery.addEventListener('change', (e) => {
  app.narrow = e.matches;
});

// ---- Top loader ----

// Holds the top bar while a first load is out. The release spends once.
export function claimLoader() {
  let held = true;
  app.loaders++;
  return () => {
    if (held) app.loaders--;
    held = false;
  };
}

// The bar shows only once loads outlast a delay, so fast ones never flash it.
let loaderTimer = null;
watch(
  () => app.loaders > 0,
  (busy) => {
    clearTimeout(loaderTimer);
    if (busy)
      loaderTimer = setTimeout(() => {
        app.showLoader = app.loaders > 0;
      }, TIMING.loaderDelayMs);
    else app.showLoader = false;
  },
);

// ---- Toasts ----

let toastSeq = 0;

// A repeat of a toast on screen bumps its count and restarts its timer. It adds no second toast.
export function toast(message, type = 'danger') {
  const same = app.toasts.find((t) => t.type === type && t.message === message);
  if (same) {
    same.count++;
    if (!same.held) holdToast(same, false);
    return;
  }
  while (app.toasts.length >= TIMING.toastMaxVisible) clearTimeout(app.toasts.shift()?.timer);
  const t = { id: ++toastSeq, message, type, count: 1, timer: null, held: false };
  app.toasts.push(t);
  holdToast(t, false);
}

export function dismissToast(t) {
  clearTimeout(t.timer);
  const i = app.toasts.findIndex((x) => x.id === t.id);
  if (i >= 0) app.toasts.splice(i, 1);
}

// A hovered or focused toast stays until the pointer and the focus leave.
export function holdToast(t, held) {
  t.held = held;
  clearTimeout(t.timer);
  if (!held) t.timer = setTimeout(() => dismissToast(t), TIMING.toastDelays[t.type] ?? TIMING.toastDelays.danger);
}

// ---- Theme ----

export function toggleTheme() {
  app.theme = app.theme === 'dark' ? 'light' : 'dark';
  document.documentElement.setAttribute('data-bs-theme', app.theme);
  // Raw, since theme-boot.js reads it before any module runs.
  stored((s) => s.setItem('arb.theme', app.theme));
}

// ---- Boot ----

// Doubles the last delay from base, up to max.
const nextBackoff = (prev, base, max) => Math.min(prev ? prev * 2 : base, max);

// A tick is skipped while a probe is out, so a slow server does not collect them.
let healthReq = null;
function loadHealth() {
  healthReq ??= api
    .health()
    .then((h) => {
      app.health = h;
    })
    .finally(() => {
      healthReq = null;
    });
}

// The registry fixes the queue set, so one good fetch holds until a queue in the URL is missing from it. A failed fetch asks again after a delay.
let queuesReq = null;
let queuesTimer = null;
let queuesRetryMs = 0;
let queuesLanded = false;
function loadQueues() {
  clearTimeout(queuesTimer);
  queuesReq ??= api
    .queues()
    .then((r) => {
      // An unchanged set keeps its array, so the watchers on it stay quiet.
      if (!queuesLanded || r.queues.length !== app.queues.length || r.queues.some((q, i) => q !== app.queues[i])) app.queues = r.queues;
      queuesLanded = true;
      app.queuesFailed = false;
      queuesRetryMs = 0;
      return true;
    })
    .catch((e) => {
      queuesReq = null;
      app.queuesFailed = true;
      queuesRetryMs = nextBackoff(queuesRetryMs, TIMING.queuesRetryMs, TIMING.queuesRetryMaxMs);
      queuesTimer = setTimeout(loadQueues, queuesRetryMs);
      toast('Could not load queues: ' + e.message);
      return false;
    });
  return queuesReq;
}

// A redeploy can add a queue while the page stays open.
function reloadQueues() {
  queuesReq = null;
  return loadQueues();
}

// A queue in the URL mounts only once the queue set confirms it. Each navigation
// and each landed queue set asks again.
async function confirmQueue() {
  const settled = () => !route.queue || app.queues.includes(route.queue);
  if (app.queuesFailed || settled()) return;
  if (!(await loadQueues()) || settled()) return;
  if (!(await reloadQueues()) || settled()) return;
  toast(`Queue "${route.queue}" not found`, 'warning');
  navigate(listUrl(), { replace: true });
}

export async function boot() {
  loadHealth();
  setInterval(() => {
    if (!document.hidden) loadHealth();
  }, TIMING.healthPollMs);
  document.addEventListener('visibilitychange', () => {
    if (!document.hidden) loadHealth();
  });
  watch([() => route.nav, () => app.queues, () => app.queuesFailed], confirmQueue);
  const release = claimLoader();
  try {
    await loadQueues();
  } finally {
    release();
  }
}

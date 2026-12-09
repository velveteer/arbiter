// A job's tree in the drawer: the path down from its root, each level's siblings, and the job's descendants.
import { ref, shallowReactive, computed, watch, nextTick, inject } from '../../vendor/vue.esm-browser.prod.js';
import { api } from '../api.js';
import { TIMING } from '../config.js';
import { childGuides, mapLimit } from '../format.js';
import { toast } from '../store.js';
/** @import { Res } from '../../../types/client' */
/** @typedef {Res<'/api/queues/queue/jobs'>} Page */
/** @typedef {Page['items'][number]} Job */
/** @typedef {{ job: Job, childCount: number, dlqChildCount: number }} TreeNode */

// The levels of indent the drawer draws. A deeper row stays at the cap.
const CAP = 8;
// The ancestors walked up from the open job before the walk stops.
const ANCESTOR_LIMIT = 32;
// The rows a first look at a job opens below it. Deeper levels wait for a click.
const OPEN_BUDGET = 200;

export const JobTree = {
  setup() {
    const { queue, d, t } = inject('jobs');
    const nodes = shallowReactive(/** @type {Record<string, TreeNode>} */ ({}));
    // The loaded children of each parent, in id order.
    const pages = shallowReactive(/** @type {Record<string, { ids: string[], total: number }>} */ ({}));
    const open = shallowReactive(/** @type {Record<string, boolean>} */ ({}));
    const fetching = shallowReactive(/** @type {Record<string, boolean>} */ ({}));
    const rootId = ref(/** @type {string | null} */ (null));
    const lostParent = ref(/** @type {number | null} */ (null));
    const error = ref('');
    const list = ref(/** @type {HTMLElement | null} */ (null));
    let epoch = 0;
    // The job whose first look has opened its path and its descendants.
    let lookedAt = null;

    const childPage = (id) => api.jobs(queue, { parent_id: id, limit: TIMING.childPageLimit, sort_by: 'id', sort_dir: 'asc' });

    // Record a page's jobs with their counts. Returns their ids.
    function keep(/** @type {Page} */ page) {
      for (const j of page.items) {
        const k = String(j.primaryKey);
        nodes[k] = { job: j, childCount: page.childCounts[k] || 0, dlqChildCount: page.dlqChildCounts[k] || 0 };
      }
      return page.items.map((j) => String(j.primaryKey));
    }

    const setPage = (id, /** @type {Page} */ page) => {
      pages[id] = { ids: keep(page), total: page.total };
    };

    function reset() {
      for (const o of [nodes, pages, open]) for (const k of Object.keys(o)) delete o[k];
      lookedAt = null;
    }

    // Fetch the children of each id. A failure throws, and the pages fetched so far stay.
    async function fill(ids, live) {
      const fresh = await mapLimit(ids, TIMING.bulkConcurrency, childPage);
      if (!live()) return false;
      ids.forEach((id, i) => {
        if (fresh[i].status === 'fulfilled') setPage(id, fresh[i].value);
      });
      const failed = fresh.find((r) => r.status === 'rejected');
      if (failed) throw failed.reason;
      return true;
    }

    // The path up from a job, nearest first, and the parent id the walk found gone.
    async function walkUp(job, live) {
      const path = [job];
      for (let up = job.parentId; up != null && path.length < ANCESTOR_LIMIT;) {
        const r = await api.job(queue, up).catch((e) => {
          if (e.status === 404) return null;
          throw e;
        });
        if (!live()) return null;
        if (!r?.job) return { path, lost: up };
        path.push(r.job);
        up = r.job.parentId;
      }
      return { path, lost: null };
    }

    // Open children a level at a time below a job, while the rows they add fit the budget.
    async function openBelow(id, live) {
      let budget = OPEN_BUDGET;
      for (let frontier = [id]; frontier.length;) {
        const want = frontier.filter((f) => {
          const n = Math.min(nodes[f]?.childCount || 0, TIMING.childPageLimit);
          if (!n || n > budget) return false;
          budget -= n;
          return true;
        });
        if (!want.length) return;
        const shut = want.filter((f) => !open[f]);
        if (!(await fill(shut, live))) return;
        want.forEach((f) => (open[f] = true));
        frontier = want.flatMap((f) => pages[f]?.ids || []);
      }
    }

    async function load() {
      const job = d.cur;
      if (!job) return;
      const mine = ++epoch;
      const live = () => mine === epoch;
      const id = String(job.primaryKey);
      try {
        const up = await walkUp(job, live);
        if (!up) return;
        const top = up.path[up.path.length - 1];
        const rootPage = await api.jobs(queue, { job_id: top.primaryKey, limit: 1 });
        if (!live()) return;
        if (String(top.primaryKey) !== rootId.value) reset();
        rootId.value = String(top.primaryKey);
        lostParent.value = up.lost;
        keep(rootPage);
        const first = lookedAt !== id;
        if (first) up.path.slice(1).forEach((a) => (open[String(a.primaryKey)] = true));
        if (!(await fill(Object.keys(open), live))) return;
        // A path child past its parent's cut still shows, after the cut.
        const cut = up.path.slice(0, -1).filter((c, k) => {
          const p = pages[String(up.path[k + 1].primaryKey)];
          return p && !p.ids.includes(String(c.primaryKey));
        });
        const extra = await mapLimit(cut, TIMING.bulkConcurrency, (c) => api.jobs(queue, { job_id: c.primaryKey, limit: 1 }));
        if (!live()) return;
        extra.forEach((r) => {
          if (r.status !== 'fulfilled') return;
          const [k] = keep(r.value);
          const pid = k && String(nodes[k].job.parentId);
          const p = pid && pages[pid];
          if (p && !p.ids.includes(k)) pages[pid] = { ...p, ids: [...p.ids, k] };
        });
        if (first) await openBelow(id, live);
        if (!live()) return;
        error.value = '';
        if (first) {
          lookedAt = id;
          await nextTick();
          list.value?.querySelector('.is-current')?.scrollIntoView({ block: 'nearest' });
        }
      } catch (e) {
        if (live()) error.value = e.message;
      }
    }

    // A poll that resyncs the drawer refreshes the tree.
    watch(() => d.cur, load, { immediate: true });

    async function toggle(id) {
      if (open[id]) {
        delete open[id];
        return;
      }
      open[id] = true;
      fetching[id] = true;
      try {
        const page = await childPage(id);
        if (open[id]) setPage(id, page);
      } catch (e) {
        delete open[id];
        toast('Could not load children: ' + e.message);
      } finally {
        delete fetching[id];
      }
    }

    // The tree flattened to rows, with a "showing N of M" row where a level is cut.
    const rows = computed(() => {
      const out = [];
      const walk = (id, depth, guides, last) => {
        const n = nodes[id];
        if (!n) return;
        const p = open[id] ? pages[id] : null;
        out.push({ id, n, depth, guides, last, open: !!p });
        if (!p) return;
        const more = p.total > p.ids.length;
        const inner = childGuides(depth, guides, last);
        p.ids.forEach((k, i) => walk(k, depth + 1, inner, i === p.ids.length - 1 && !more));
        if (more) out.push({ id: 'more-' + id, more: true, parent: id, depth: depth + 1, guides: inner, last: true, shown: p.ids.length, total: p.total });
      };
      if (rootId.value != null) walk(rootId.value, 0, [], true);
      return out;
    });

    const current = computed(() => (d.cur ? String(d.cur.primaryKey) : null));

    const openJob = (id) => {
      if (id !== current.value) d.view(nodes[id].job);
    };

    // Up and Down walk the rows, Right opens a row or steps into it, Left closes it or steps
    // to its parent, and Enter opens the job in the drawer.
    function onKey(e) {
      const el = e.target instanceof HTMLElement ? e.target : null;
      const id = el?.dataset.node;
      if (!id || !list.value) return;
      const all = /** @type {HTMLElement[]} */ ([...list.value.querySelectorAll('[data-node]')]);
      const i = all.indexOf(el);
      const n = nodes[id];
      if (e.key === 'ArrowDown') all[i + 1]?.focus();
      else if (e.key === 'ArrowUp') all[i - 1]?.focus();
      else if (e.key === 'ArrowRight' && n.childCount && !open[id]) toggle(id);
      else if (e.key === 'ArrowRight') all[i + 1]?.focus();
      else if (e.key === 'ArrowLeft' && open[id]) toggle(id);
      else if (e.key === 'ArrowLeft') /** @type {HTMLElement | null} */ (list.value.querySelector(`[data-node="${n.job.parentId}"]`))?.focus();
      else if (e.key === 'Enter' || e.key === ' ') openJob(id);
      else return;
      e.preventDefault();
    }

    return { queue, t, rows, current, open, fetching, rootId, lostParent, error, list, CAP, load, toggle, openJob, onKey };
  },
  template: /* html */ `
    <div class="job-tree">
      <div v-if="error" class="alert alert-danger py-2 px-3 small d-flex align-items-center gap-2" role="alert">
        <span class="flex-grow-1">Could not load the tree: {{ error }}</span>
        <button type="button" class="btn btn-outline-danger btn-sm" @click="load">Retry</button>
      </div>
      <p v-if="lostParent != null" class="small text-muted mb-2">Parent #{{ lostParent }} is gone from the queue. The tree starts at #{{ rootId }}.</p>
      <p v-if="!rows.length && !error" class="small text-muted">Loading the tree…</p>
      <div ref="list" class="job-tree-list" role="tree" :aria-label="'Tree of job ' + rootId" @keydown="onKey">
        <template v-for="r in rows" :key="r.id">
          <div v-if="r.more" class="tree-cell job-tree-row is-more small text-muted fst-italic" :style="treeStyle(r.depth, CAP)" role="none">
            <tree-guides :guides="r.guides" last :cap="CAP"/>
            <span>Showing {{ r.shown }} of {{ r.total }}. <a href="#" @click.prevent="t.only('parent_id', r.parent)">View all</a></span>
          </div>
          <div v-else class="tree-cell job-tree-row" :class="{ 'is-current': r.id === current }" :style="treeStyle(r.depth, CAP)"
            role="treeitem" :aria-level="r.depth + 1" :aria-expanded="r.n.childCount ? r.open : null" :aria-selected="r.id === current"
            :data-node="r.id" :tabindex="r.id === current ? 0 : -1" :title="r.depth > CAP ? 'Depth ' + r.depth : null"
            @click="isRowClick($event) && openJob(r.id)">
            <tree-guides v-if="r.depth" :guides="r.guides" :last="r.last" :cap="CAP"/>
            <button v-if="r.n.childCount" type="button" class="tree-toggle" :class="{ 'is-open': r.open, 'is-loading': fetching[r.id] }" tabindex="-1"
              :aria-label="(r.open ? 'Hide' : 'Show') + ' the children of job ' + r.id" @click="toggle(r.id)">
              <svg viewBox="0 0 10 10" aria-hidden="true"><path d="M3.5 1.5 7 5 3.5 8.5"/></svg>
            </button>
            <span v-else class="tree-toggle-spacer"></span>
            <span class="job-tree-id">#{{ r.id }}</span>
            <span class="job-tree-kind text-truncate">{{ r.n.job.kind || '' }}</span>
            <span v-if="r.n.childCount && !r.open" class="job-tree-count">{{ r.n.childCount }} {{ pluralize(r.n.childCount, 'child', 'children') }}</span>
            <span class="badge" :class="statusBadgeClass(r.n.job.status)">{{ statusLabel(r.n.job.status) }}</span>
            <a v-if="r.n.dlqChildCount" :class="tone('danger')" class="badge text-decoration-none" v-bind="queueLink(queue, 'dlq', { parent_id: r.id })"
              title="Show these children in the DLQ">{{ r.n.dlqChildCount }} in DLQ</a>
          </div>
        </template>
      </div>
    </div>`,
};

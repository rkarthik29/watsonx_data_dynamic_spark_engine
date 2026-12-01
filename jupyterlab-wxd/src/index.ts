/**
 * watsonx.data sidebar for JupyterLab.
 *
 * Instance (any JupyterLab with the jupyterlab_wxd server extension): connect with an API key + instance
 * CRN, pick a Spark engine and lab and the catalogs, and "Launch Spark" – the notebook then runs on the
 * "watsonx.data Spark (lab)" kernel, an IPython kernel inside the lab with `spark` for those catalogs.
 * IBM Cloud calls go through the server extension (/wxd/api), as the browser can't make them itself.
 *
 * Notebook: for a notebook on a watsonx.data Spark kernel (in a lab, or the lab kernel above), show and
 * change the catalogs its `spark` session is connected to. That runs in the notebook's own kernel,
 * through silent user_expressions, so the key and catalog calls stay there.
 */
import { ILabShell, JupyterFrontEnd, JupyterFrontEndPlugin } from '@jupyterlab/application';
import { URLExt } from '@jupyterlab/coreutils';
import { INotebookTracker, NotebookPanel } from '@jupyterlab/notebook';
import { ServerConnection } from '@jupyterlab/services';
import { LabIcon } from '@jupyterlab/ui-components';
import { Widget } from '@lumino/widgets';

const KERNEL_PREFIX = 'wxd-spark'; // kernels installed inside a Spark lab
const LAB_PREFIX = 'wxd-lab-'; // kernels that run in a Spark lab, one per running lab (server extension)
const NEW_LAB = '__new__';
const NEW_ENGINE = '__new_engine__';

const isLabKernel = (name: string) => name.startsWith(LAB_PREFIX);
const isWxdKernel = (name: string) => name.startsWith(KERNEL_PREFIX) || isLabKernel(name);

const icon = new LabIcon({
  name: 'jupyterlab-wxd:icon',
  svgstr:
    '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24" width="16">' +
    '<g class="jp-icon3" fill="#616161">' +
    '<ellipse cx="12" cy="5" rx="8" ry="3"/>' +
    '<path d="M4 7v4c0 1.66 3.58 3 8 3s8-1.34 8-3V7c0 1.66-3.58 3-8 3S4 8.66 4 7z"/>' +
    '<path d="M4 13v4c0 1.66 3.58 3 8 3s8-1.34 8-3v-4c0 1.66-3.58 3-8 3s-8-1.34-8-3z"/>' +
    '</g></svg>'
});

// ------------------------------------------------------------------ kernel side (wxd helper)
interface PanelState {
  has_key: boolean;
  catalogs: string[];
  user: string | null;
  connected: string[];
  pending: string[];
  executors: number | null;
  error: string | null;
}

class NotWxdKernel extends Error {}

/** Evaluate `expr` silently in the notebook's kernel; it must return an object with _repr_json_. */
async function evalJson(nb: NotebookPanel, expr: string, code = ''): Promise<PanelState> {
  const kernel = nb.sessionContext.session?.kernel;
  if (!kernel) {
    throw new Error('The notebook has no running kernel.');
  }
  const future = kernel.requestExecute({
    code,
    silent: true,
    store_history: false,
    allow_stdin: false,
    user_expressions: { r: expr }
  });
  const reply: any = await future.done;
  if (reply.content.status !== 'ok') {
    throw new Error(`${reply.content.ename}: ${reply.content.evalue}`);
  }
  const r = reply.content.user_expressions?.r;
  if (!r || r.status !== 'ok') {
    if (r?.ename === 'NameError') {
      throw new NotWxdKernel(r.evalue);
    }
    throw new Error(`${r?.ename}: ${r?.evalue}`);
  }
  return r.data['application/json'] as PanelState;
}

// ------------------------------------------------------------------ server side (/wxd/api)
interface Engine {
  id: string;
  name: string;
  status: string;
}

interface Lab {
  id: string;
  name: string;
  state: string;
}

interface LabKernel {
  engine: string;
  engine_name: string;
  id: string;
  name: string;
  root: string | null;
}

interface Instance {
  connected: boolean;
  user: string | null;
  crn: string | null;
  region: string | null;
  catalogs: string[];
  engines: Engine[];
  lab: (LabKernel & { catalogs: string[]; kernel: string }) | null;
  default_catalogs: string[];
  lab_kernels: Record<string, LabKernel>; // kernel name -> lab, for every running lab
}

interface EngineOptions {
  storage: string[];
  node_flavors: Record<string, string>;
  dedicated_flavors: Record<string, number | null>; // flavour -> RUs per node-hour
}

interface Capacity {
  id: string;
  type: string;
  name: string | null;
  flavor: string | null;
  size: string;
  status: string | null;
  default: boolean;
  cores: string | null;
  memory: string | null;
}

interface Size {
  label: string;
  cores: number;
  memory: number;
  type: string;
}

interface CapacityForm {
  type: 'ondemand' | 'dedicated';
  flavor: string;
  cores: number;
  memory: number;
  name: string;
  dflavor: string;
  min: number;
  max: number;
}

/** (vCPU, GB) from a VPC profile name like mx2.16x128 */
function shape(flavor: string): [number, number] | null {
  const m = /^(?:ibm\.)?[a-z]+\d*[a-z]*\.(\d+)x(\d+)/.exec(flavor);
  return m ? [Number(m[1]), Number(m[2])] : null;
}

function dedicatedCost(ru: number | null | undefined, min: number, max: number): string {
  if (ru === null || ru === undefined) {
    return '';
  }
  const lo = ru * min, hi = ru * max;
  const h = lo === hi ? `${lo}` : `${lo}–${hi}`;
  const m = lo === hi ? `${Math.round(lo * 730)}` : `${Math.round(lo * 730)}–${Math.round(hi * 730)}`;
  return `${h} RUs/hour · ${m} RUs/month`;
}

function numInput(value: number, min: number, onChange: (v: number) => void): HTMLInputElement {
  const i = el('input', { type: 'number', min: String(min), value: String(value) });
  i.oninput = () => onChange(Math.max(min, Math.floor(Number(i.value) || min)));
  return i;
}

function textInput(value: string, onChange: (v: string) => void, placeholder = ''): HTMLInputElement {
  const i = el('input', { type: 'text', value, placeholder });
  i.oninput = () => onChange(i.value);
  return i;
}

class ApiError extends Error {
  constructor(public status: number, message: string) {
    super(message);
  }
}

async function api<T>(path: string, body?: unknown): Promise<T> {
  const settings = ServerConnection.makeSettings();
  const init: RequestInit = body === undefined ? { method: 'GET' } : { method: 'POST', body: JSON.stringify(body) };
  const r = await ServerConnection.makeRequest(URLExt.join(settings.baseUrl, 'wxd/api', path), init, settings);
  const text = await r.text();
  let data: any = {};
  try {
    data = text ? JSON.parse(text) : {};
  } catch {
    data = { error: text };
  }
  if (!r.ok) {
    throw new ApiError(r.status, data.error || data.message || r.statusText);
  }
  return data as T;
}

const isRunning = (lab?: Lab) => !!lab && ['running', 'active'].includes(lab.state);

function el<K extends keyof HTMLElementTagNameMap>(tag: K, props: Partial<HTMLElementTagNameMap[K]> = {},
                                                   ...children: (Node | string)[]): HTMLElementTagNameMap[K] {
  const e = document.createElement(tag);
  Object.assign(e, props);
  children.forEach(c => e.append(c));
  return e;
}

type Msg = { cls: string; text: string } | null;

class WxdPanel extends Widget {
  private nb: NotebookPanel | null = null;
  private busy = false;
  private message: Msg = null;

  // instance section (null = no server extension, i.e. JupyterLab inside a Spark lab)
  private inst: Instance | null = null;
  private instMsg: Msg = null;
  private instBusy = '';
  private engine = '';
  private labs: Lab[] | null = null;
  private labsFor = '';
  private lab = '';
  private picked: Set<string> | null = null;
  private chooseLab = false;
  private engOpts: EngineOptions | null = null;
  private engForm: (CapacityForm & { name_: string; version: string; home: string; ok: boolean }) | null = null;
  private capOpen = false;
  private labOpts: { sizes: Size[]; max_executors: number } | null = null;
  private labForm: { name: string; driver: string; executor: string; executors: number; ok: boolean } | null = null;
  private caps: Capacity[] | null = null;
  private capsFor = '';
  private capForm: CapacityForm & { ok: boolean } | null = null;
  private instNode = el('div', { className: 'wxd-inst' });
  private nbNode = el('div');

  constructor(private app: JupyterFrontEnd, tracker: INotebookTracker) {
    super();
    this.id = 'jupyterlab-wxd-panel';
    this.addClass('wxd-panel');
    this.title.icon = icon;
    this.title.caption = 'watsonx.data';
    this.node.append(el('h2', {}, 'watsonx.data'), this.instNode, this.nbNode);
    tracker.currentChanged.connect(() => this.watch(tracker.currentWidget));
    this.watch(tracker.currentWidget);
    void this.loadInstance();
    // labs start and stop: pick up their kernels (the server re-checks every 30 s)
    window.setInterval(() => void this.pollInstance(), 30000);
  }

  private async pollInstance() {
    if (!this.inst?.connected || this.instBusy) {
      return;
    }
    try {
      const before = JSON.stringify(this.inst.lab_kernels);
      this.inst = await api<Instance>('state');
      this.syncSpecs();
      if (JSON.stringify(this.inst.lab_kernels) !== before && this.isVisible) {
        this.paintInstance();
      }
    } catch {
      // try again next time
    }
  }

  private watch(nb: NotebookPanel | null) {
    if (this.nb) {
      this.nb.sessionContext.kernelChanged.disconnect(this.onKernel, this);
      this.nb.sessionContext.statusChanged.disconnect(this.onStatus, this);
    }
    this.nb = nb;
    this.message = null;
    if (nb) {
      nb.sessionContext.kernelChanged.connect(this.onKernel, this);
      nb.sessionContext.statusChanged.connect(this.onStatus, this);
    }
    void this.refresh();
  }

  private onKernel() {
    this.message = null;
    void this.refresh();
  }

  private lastStatus = '';
  private onStatus(_: unknown, status: string) {
    // refresh when a (re)started kernel becomes idle for the first time
    if (status === 'idle' && (this.lastStatus === 'starting' || this.lastStatus === 'restarting')) {
      void this.refresh();
    }
    if (status === 'dead' && isLabKernel(this.kernelName())) {
      this.message = { cls: 'wxd-err', text: 'The lab kernel stopped. Check the Jupyter server log ([wxd-lab] lines), ' +
        'then use Launch Spark again.' };
      this.paintNotebook([]);
    }
    this.lastStatus = status;
  }

  protected onAfterShow(): void {
    void this.loadInstance();
    void this.refresh();
  }

  private kernelName(): string {
    return this.nb?.sessionContext.session?.kernel?.name ?? '';
  }

  // =============================================================== instance section
  private labKernelKeys = '';

  /** The kernel list changes with the running labs – refresh JupyterLab's copy when ours changed. */
  private syncSpecs() {
    const keys = Object.keys(this.inst?.lab_kernels ?? {}).sort().join(',');
    if (keys !== this.labKernelKeys) {
      this.labKernelKeys = keys;
      void this.app.serviceManager.kernelspecs.refreshSpecs();
    }
  }

  private async loadInstance() {
    try {
      this.inst = await api<Instance>('state');
      this.syncSpecs();
    } catch (e) {
      // 404: no server extension (JupyterLab inside a Spark lab) – only the notebook section is shown
      this.inst = null;
      if (!(e instanceof ApiError && e.status === 404)) {
        this.instMsg = { cls: 'wxd-err', text: String((e as Error).message) };
      }
    }
    this.paintInstance();
  }

  private async instCall(label: string, fn: () => Promise<void>) {
    this.instBusy = label;
    this.instMsg = null;
    this.paintInstance();
    try {
      await fn();
    } catch (e) {
      this.instMsg = { cls: 'wxd-err', text: String((e as Error).message) };
    }
    this.instBusy = '';
    this.syncSpecs();
    this.paintInstance();
  }

  private paintInstance() {
    const n = this.instNode;
    const i = this.inst;
    if (!i) {
      n.replaceChildren(...(this.instMsg ? [el('p', { className: this.instMsg.cls }, this.instMsg.text)] : []));
      return;
    }
    const nodes: Node[] = [];
    if (!i.connected) {
      nodes.push(...this.connectForm());
    } else {
      const off = el('button', { className: 'wxd-link', title: 'Forget the API key on this server' }, 'Disconnect');
      off.onclick = () => this.instCall('', async () => {
        this.inst = await api<Instance>('disconnect', {});
        this.saved = null;
        this.labs = null;
        this.picked = null;
      });
      nodes.push(el('div', { className: 'wxd-who' },
        el('span', { className: 'wxd-ok' }, '● '), `${i.user ?? 'connected'} · ${i.region ?? ''}`, off));
      const lk = i.lab_kernels[this.kernelName()];
      nodes.push(...(lk && !this.chooseLab ? this.labSummary(lk) : this.launchForm(i)));
    }
    if (this.instBusy) {
      nodes.push(el('p', { className: 'wxd-sub' }, this.instBusy));
    }
    if (this.instMsg) {
      nodes.push(el('p', { className: this.instMsg.cls }, this.instMsg.text));
    }
    n.replaceChildren(...nodes);
  }

  private saved: { last: string | null; items: { name: string; crn: string }[] } | null = null;

  private async loadSaved() {
    try {
      this.saved = await api('saved');
    } catch {
      this.saved = { last: null, items: [] };
    }
    this.paintInstance();
  }

  private connectForm(): Node[] {
    if (this.saved === null) {
      void this.loadSaved();
    }
    const nodes: Node[] = [];
    const items = this.saved?.items ?? [];
    if (items.length) {
      const sel = el('select', {}, ...items.map(c => el('option', {
        value: c.name, selected: c.name === this.saved!.last, title: c.crn
      }, c.name)));
      const go = el('button', { className: 'wxd-primary', disabled: !!this.instBusy }, 'Connect');
      go.onclick = () => void this.instCall(`Connecting to ${sel.value}…`, async () => {
        this.inst = await api<Instance>('connect', { saved: sel.value });
      });
      const forget = el('button', { title: 'Delete this saved connection (and its key) from this computer' }, 'Forget');
      forget.onclick = async () => {
        this.saved = await api('saved', { forget: sel.value });
        this.paintInstance();
      };
      nodes.push(el('label', { className: 'wxd-field' }, 'Saved connections', sel),
                 el('div', { className: 'wxd-row' }, go, forget));
    }
    const key = el('input', { type: 'password', placeholder: 'IBM Cloud API key', autocomplete: 'off' });
    const crn = el('input', { type: 'text', placeholder: 'crn:v1:bluemix:public:lakehouse:<region>:a/…::' });
    const base = el('input', { type: 'text', placeholder: 'Base URL (optional – from the CRN’s region)' });
    const name = el('input', { type: 'text', placeholder: 'Name (optional – default: your email · region)' });
    const remember = el('input', { type: 'checkbox', checked: true });
    const go = el('button', { className: items.length ? '' : 'wxd-primary', disabled: !!this.instBusy }, 'Connect');
    go.onclick = () => {
      if (!key.value.trim() || !crn.value.trim()) {
        this.instMsg = { cls: 'wxd-warn', text: 'Enter the API key and the instance CRN.' };
        return this.paintInstance();
      }
      void this.instCall('Connecting…', async () => {
        this.inst = await api<Instance>('connect', {
          api_key: key.value.trim(), crn: crn.value.trim(), base_url: base.value.trim(),
          remember: remember.checked, name: name.value.trim()
        });
        this.saved = null; // reload the list next time
      });
    };
    const form = [
      el('label', { className: 'wxd-field' }, 'API key', key),
      el('label', { className: 'wxd-field' }, 'Instance CRN', crn),
      el('label', {}, remember, 'Remember on this computer'),
      el('details', {}, el('summary', {}, 'More'),
        el('label', { className: 'wxd-field' }, 'Name', name),
        el('label', { className: 'wxd-field' }, 'Base URL', base)),
      el('p', { className: 'wxd-sub' }, 'Remembered connections are kept in ~/.wxd/connections.json, ' +
        'readable only by your user; the key never reaches the browser.'),
      el('div', { className: 'wxd-row' }, go)
    ];
    if (items.length) {
      const more = el('details', {}, el('summary', {}, 'Add another connection'), ...form);
      nodes.push(more);
    } else {
      nodes.push(el('p', {}, 'Connect to a watsonx.data instance.'), ...form);
    }
    return nodes;
  }

  private labSummary(lk: LabKernel): Node[] {
    const change = el('button', {}, 'Change lab or catalogs');
    change.onclick = () => {
      this.chooseLab = true;
      this.paintInstance();
    };
    return [
      el('div', { className: 'wxd-box' },
        el('div', {}, 'Spark lab ', el('b', {}, lk.name)),
        el('div', { className: 'wxd-sub' }, `engine ${lk.engine_name}` + (lk.root ? ` · files in ${lk.root}` : ''))),
      el('div', { className: 'wxd-row' }, change)
    ];
  }

  private labTimer: number | null = null;

  /** Load the engine's labs. `quiet`: a background re-check – no "Loading…", and the panel is only
   * repainted when a lab's state changed (so typing in a field isn't interrupted). */
  private async loadLabs(engine: string, select?: string, quiet = false) {
    this.labsFor = engine;
    if (!quiet) {
      this.labs = null;
      this.paintInstance();
    }
    const before = JSON.stringify(this.labs);
    try {
      const r = await api<{ labs: Lab[] }>(`labs?engine=${encodeURIComponent(engine)}`);
      if (this.labsFor !== engine) {
        return;
      }
      this.labs = r.labs;
      const keep = select ?? this.lab;
      this.lab = r.labs.some(l => l.id === keep) || keep === NEW_LAB ? keep
        : (r.labs.find(isRunning) ?? r.labs[0])?.id ?? NEW_LAB;
    } catch (e) {
      if (quiet) {
        return this.scheduleLabCheck(engine); // try again later
      }
      this.labs = [];
      this.instMsg = { cls: 'wxd-err', text: String((e as Error).message) };
    }
    if (!quiet || JSON.stringify(this.labs) !== before) {
      this.paintInstance();
    }
    this.scheduleLabCheck(engine);
  }

  /** While a lab is still starting (deploying, resuming…), check again every 15 s. */
  private scheduleLabCheck(engine: string) {
    if (this.labTimer !== null) {
      window.clearTimeout(this.labTimer);
      this.labTimer = null;
    }
    if (!this.labs?.some(l => !isRunning(l) && !['stopped', 'paused', 'failed', 'deleted'].includes(l.state))) {
      return;
    }
    this.labTimer = window.setTimeout(() => {
      this.labTimer = null;
      if (this.labsFor === engine && this.inst?.connected) {
        if (this.instBusy || !this.isVisible) {
          return this.scheduleLabCheck(engine);
        }
        void this.loadLabs(engine, undefined, true);
      }
    }, 15000);
  }

  private launchForm(i: Instance): Node[] {
    const nodes: Node[] = [];
    if (this.engine !== NEW_ENGINE && (!this.engine || !i.engines.some(e => e.id === this.engine))) {
      this.engine = i.lab?.engine ?? i.engines[0]?.id ?? NEW_ENGINE;
    }
    const eng = el('select', {},
      ...i.engines.map(e => el('option', { value: e.id, selected: e.id === this.engine }, `${e.name} (${e.status})`)),
      el('option', { value: NEW_ENGINE, selected: this.engine === NEW_ENGINE }, '➕ Create a new engine…'));
    eng.onchange = () => {
      this.engine = eng.value;
      this.capOpen = false;
      if (this.engine !== NEW_ENGINE) {
        void this.loadLabs(this.engine);
      }
      this.paintInstance();
    };
    const capBtn = el('button', { title: 'Capacity of this engine', disabled: this.engine === NEW_ENGINE },
                      this.capOpen ? 'Hide capacity' : 'Capacity');
    capBtn.onclick = () => {
      this.capOpen = !this.capOpen;
      if (this.capOpen) {
        void this.loadCaps(this.engine);
      }
      this.paintInstance();
    };
    nodes.push(el('label', { className: 'wxd-field' }, 'Spark engine', el('div', { className: 'wxd-inline' }, eng, capBtn)));
    if (this.engine === NEW_ENGINE) {
      if (!i.engines.length) {
        nodes.push(el('p', { className: 'wxd-sub' }, 'No Spark engines on this instance yet.'));
      }
      nodes.push(...this.createEngineForm());
      return nodes;
    }
    if (this.capOpen) {
      nodes.push(...this.capacityPanel());
    }
    if (this.labsFor !== this.engine) {
      void this.loadLabs(this.engine, i.lab?.id);
    }

    let lab: Lab | undefined;
    if (this.labs === null) {
      nodes.push(el('p', { className: 'wxd-sub' }, 'Loading labs…'));
    } else {
      const sel = el('select', {},
        ...this.labs.map(l => el('option', { value: l.id, selected: l.id === this.lab }, `${l.name} (${l.state})`)),
        el('option', { value: NEW_LAB, selected: this.lab === NEW_LAB }, '➕ Create a new lab…'));
      sel.onchange = () => {
        this.lab = sel.value;
        this.paintInstance();
      };
      const again = el('button', { title: 'Reload labs' }, '⟳');
      again.onclick = () => void this.loadLabs(this.engine);
      nodes.push(el('label', { className: 'wxd-field' }, 'Spark lab', el('div', { className: 'wxd-inline' }, sel, again)));
      lab = this.labs.find(l => l.id === this.lab);
      if (this.lab === NEW_LAB) {
        nodes.push(...this.createLabForm());
        return nodes;
      }
      if (lab && !isRunning(lab)) {
        nodes.push(el('p', { className: 'wxd-warn' }, `This lab is ${lab.state}. It is checked again every 15 s; Launch is enabled once it is running.`));
      }
    }

    if (this.picked === null) {
      this.picked = new Set(i.default_catalogs);
    }
    const picked = this.picked;
    nodes.push(el('div', { className: 'wxd-field' }, 'Catalogs for spark'),
      el('div', { className: 'wxd-cats' }, ...i.catalogs.map(c => {
        const cb = el('input', { type: 'checkbox', checked: picked.has(c) });
        cb.onchange = () => {
          cb.checked ? picked.add(c) : picked.delete(c);
          // also the default for lab kernels picked from the launcher / kernel menu
          void api<Instance>('catalogs', { catalogs: [...picked] }).then(r => (this.inst = r)).catch(() => undefined);
        };
        return el('label', {}, cb, c);
      })));

    const launch = el('button', { className: 'wxd-primary', disabled: !isRunning(lab) || !!this.instBusy },
                      this.nb ? 'Launch Spark for this notebook' : 'Launch Spark in a new notebook');
    launch.onclick = () => void this.instCall('Preparing the lab (the first time takes up to a minute)…', async () => {
      this.inst = await api<Instance>('use', { engine: this.engine, lab: this.lab, catalogs: [...picked] });
      const kernel = this.inst.lab!.kernel;
      await this.app.serviceManager.kernelspecs.refreshSpecs();
      this.chooseLab = false;
      this.instBusy = 'Starting the kernel in the lab…';
      this.paintInstance();
      if (this.nb) {
        await this.nb.sessionContext.changeKernel({ name: kernel });
      } else {
        await this.app.commands.execute('notebook:create-new', { kernelName: kernel });
      }
    });
    const row = el('div', { className: 'wxd-row' }, launch);
    const running = Object.values(i.lab_kernels);
    if (running.length) {
      nodes.push(el('p', { className: 'wxd-sub' },
        `Running labs are also in the kernel list (launcher, Kernel ▸ Change Kernel): ` +
        running.map(l => `watsonx.data Spark · ${l.name}`).join(', ') + '. Unticked catalogs = all catalogs.'));
    }
    if (this.chooseLab) {
      const cancel = el('button', {}, 'Cancel');
      cancel.onclick = () => {
        this.chooseLab = false;
        this.paintInstance();
      };
      row.append(cancel);
    }
    nodes.push(row);
    return nodes;
  }

  // ------------------------------------------------------------ new engine
  private capacityFields(f: CapacityForm, opts: EngineOptions, withOndemandFlavor: boolean): Node[] {
    const nodes: Node[] = [];
    const repaint = () => this.paintInstance();
    const kind = el('div', { className: 'wxd-inline wxd-radio' }, ...(['ondemand', 'dedicated'] as const).map(t => {
      const r = el('input', { type: 'radio', name: 'wxd-cap-type', checked: f.type === t });
      r.onchange = () => {
        f.type = t;
        repaint();
      };
      return el('label', {}, r, t === 'ondemand' ? 'On-demand' : 'Dedicated');
    }));
    nodes.push(el('div', { className: 'wxd-field' }, 'Capacity', kind));
    if (f.type === 'ondemand') {
      if (withOndemandFlavor) {
        const fl = el('select', {}, ...Object.entries(opts.node_flavors).map(([k, label]) =>
          el('option', { value: k, selected: k === f.flavor }, label)));
        fl.onchange = () => {
          f.flavor = fl.value;
          const sh = shape(f.flavor);
          if (sh) {
            f.memory = f.cores * Math.max(1, Math.floor(sh[1] / sh[0]));
          }
          repaint();
        };
        nodes.push(el('label', { className: 'wxd-field' }, 'Node flavour', fl));
      }
      nodes.push(el('div', { className: 'wxd-inline' },
        el('label', { className: 'wxd-field' }, 'Cores (limit)', numInput(f.cores, 1, v => (f.cores = v))),
        el('label', { className: 'wxd-field' }, 'Memory GB', numInput(f.memory, 1, v => (f.memory = v)))));
      nodes.push(el('p', { className: 'wxd-sub' },
        'On-demand: compute is provisioned per application, up to this limit, and used only while it runs.'));
    } else {
      const flavors = Object.keys(opts.dedicated_flavors);
      if (!flavors.includes(f.dflavor)) {
        f.dflavor = flavors[0] ?? '';
      }
      const fl = el('select', {}, ...flavors.map(k => {
        const ru = opts.dedicated_flavors[k];
        return el('option', { value: k, selected: k === f.dflavor }, ru ? `${k} (${ru} RUs/hour)` : k);
      }));
      const cost = el('p', { className: 'wxd-sub' });
      const showCost = () => {
        const c = dedicatedCost(opts.dedicated_flavors[f.dflavor], f.min, f.max);
        const sh = shape(f.dflavor);
        cost.textContent = [sh ? `${f.min * sh[0]}–${f.max * sh[0]} cores` : '', c,
                            'reserved for this engine and billed while it exists'].filter(Boolean).join(' · ');
      };
      fl.onchange = () => {
        f.dflavor = fl.value;
        showCost();
      };
      const min = numInput(f.min, 1, v => {
        f.min = v;
        showCost();
      });
      const max = numInput(f.max, 1, v => {
        f.max = v;
        showCost();
      });
      showCost();
      nodes.push(el('label', { className: 'wxd-field' }, 'Capacity name', textInput(f.name, v => (f.name = v))),
                 el('label', { className: 'wxd-field' }, 'Flavour', fl),
                 el('div', { className: 'wxd-inline' },
                   el('label', { className: 'wxd-field' }, 'Min nodes', min),
                   el('label', { className: 'wxd-field' }, 'Max nodes', max)),
                 cost);
    }
    return nodes;
  }

  private capacityOf(f: CapacityForm, withFlavor = true): Record<string, unknown> {
    return f.type === 'ondemand'
      ? { type: 'ondemand', flavor: withFlavor ? f.flavor : '', cores: f.cores, memory: f.memory }
      : { type: 'dedicated', name: f.name.trim(), flavor: f.dflavor, min_nodes: f.min, max_nodes: f.max };
  }

  private async loadEngineOptions() {
    try {
      this.engOpts = await api<EngineOptions>('engine_options');
    } catch (e) {
      this.engOpts = { storage: [], node_flavors: {}, dedicated_flavors: {} };
      this.instMsg = { cls: 'wxd-err', text: String((e as Error).message) };
    }
    this.paintInstance();
  }

  private createEngineForm(): Node[] {
    const opts = this.engOpts;
    if (!opts) {
      void this.loadEngineOptions();
      return [el('p', { className: 'wxd-sub' }, 'Loading engine options…')];
    }
    const who = (this.inst?.user ?? 'my').split('@')[0].toLowerCase().replace(/[^a-z0-9-]+/g, '-');
    const f = (this.engForm ??= {
      name_: `${who}-spark`.slice(0, 40), version: '3.5', home: opts.storage[0] ?? '', ok: false,
      type: 'ondemand', flavor: 'mx2.16x128', cores: 8, memory: 64,
      name: `${who}-dedicated`.slice(0, 60), dflavor: '', min: 1, max: 2
    });
    const ver = el('select', {}, ...['3.5', '3.4'].map(v => el('option', { value: v, selected: v === f.version }, v)));
    ver.onchange = () => (f.version = ver.value);
    const home = opts.storage.length
      ? (() => {
          const sel = el('select', {}, ...opts.storage.map(n => el('option', { value: n, selected: n === f.home }, n)));
          sel.onchange = () => (f.home = sel.value);
          return sel;
        })()
      : textInput(f.home, v => (f.home = v), 'registered storage name');
    const ok = el('input', { type: 'checkbox', checked: f.ok });
    const go = el('button', { className: 'wxd-primary', disabled: !f.ok || !!this.instBusy }, 'Create engine');
    ok.onchange = () => {
      f.ok = ok.checked;
      go.disabled = !ok.checked;
    };
    go.onclick = () => void this.instCall('Creating the engine…', async () => {
      const r = await api<Instance & { new_engine: string | null; message: string; capacity_error: string | null }>(
        'engines', { name: f.name_.trim(), version: f.version, home: f.home.trim(), capacity: this.capacityOf(f) });
      this.inst = r;
      this.engForm = null;
      if (r.new_engine && r.engines.some(e => e.id === r.new_engine)) {
        this.engine = r.new_engine;
        this.labsFor = '';
      }
      this.instMsg = r.capacity_error ? { cls: 'wxd-err', text: r.capacity_error } : { cls: 'wxd-ok', text: r.message };
    });
    return [
      el('div', { className: 'wxd-box' },
        el('label', { className: 'wxd-field' }, 'Engine name', textInput(f.name_, v => (f.name_ = v))),
        el('div', { className: 'wxd-inline' },
          el('label', { className: 'wxd-field' }, 'Spark version', ver),
          el('label', { className: 'wxd-field' }, 'Home storage', home)),
        ...this.capacityFields(f, opts, true),
        el('p', { className: 'wxd-sub' }, 'No catalogs are associated with the engine – notebooks and jobs get ' +
          'catalog access through their Spark conf. Needs permission to create engines on this instance.'),
        el('label', {}, ok, 'I understand this creates an engine that uses resource units'),
        el('div', { className: 'wxd-row' }, go))
    ];
  }

  // ------------------------------------------------------------ capacity of an engine
  private async loadCaps(engine: string) {
    this.capsFor = engine;
    this.caps = null;
    this.paintInstance();
    try {
      const r = await api<{ capacities: Capacity[] }>(`capacities?engine=${encodeURIComponent(engine)}`);
      if (this.capsFor === engine) {
        this.caps = r.capacities;
        this.capForm = null;
      }
    } catch (e) {
      this.caps = [];
      this.instMsg = { cls: 'wxd-err', text: String((e as Error).message) };
    }
    this.paintInstance();
  }

  private capacityPanel(): Node[] {
    if (!this.engOpts) {
      void this.loadEngineOptions();
    }
    if (this.caps === null || !this.engOpts) {
      return [el('p', { className: 'wxd-sub' }, 'Loading capacity…')];
    }
    const od = this.caps.find(c => c.type === 'ondemand');
    const who = (this.inst?.user ?? 'my').split('@')[0].toLowerCase().replace(/[^a-z0-9-]+/g, '-');
    const f = (this.capForm ??= {
      type: od ? 'ondemand' : 'dedicated', flavor: od?.flavor ?? '', ok: false,
      cores: Math.round(Number(od?.cores) || 8), memory: Math.round(parseFloat(od?.memory ?? '') || 32),
      name: `${who}-dedicated`.slice(0, 60), dflavor: '', min: 1, max: 2
    });
    const list = el('div', { className: 'wxd-caps' }, ...(this.caps.length ? this.caps.map(c =>
      el('div', {}, el('b', {}, c.type === 'ondemand' ? 'On-demand' : `Dedicated${c.name ? ' ' + c.name : ''}`),
         ` · ${c.flavor ?? ''} · ${c.size}${c.status ? ' · ' + c.status : ''}`))
      : [el('div', { className: 'wxd-sub' }, 'No capacity yet.')]));
    const ok = el('input', { type: 'checkbox', checked: f.ok });
    const go = el('button', { className: 'wxd-primary', disabled: !f.ok || !!this.instBusy },
                  f.type === 'ondemand' ? 'Update on-demand limit' : 'Add dedicated capacity');
    ok.onchange = () => {
      f.ok = ok.checked;
      go.disabled = !ok.checked;
    };
    const engine = this.engine;
    go.onclick = () => void this.instCall('Updating capacity…', async () => {
      const r = await api<{ message: string; capacities: Capacity[] }>(
        'capacities', { engine, capacity: this.capacityOf(f, false) });
      this.caps = r.capacities;
      this.capForm = null;
      this.instMsg = { cls: 'wxd-ok', text: r.message };
    });
    if (f.type === 'ondemand' && !od) {
      go.disabled = true;
    }
    return [
      el('div', { className: 'wxd-box' },
        list,
        ...this.capacityFields(f, this.engOpts, false),
        ...(f.type === 'ondemand' && !od ? [el('p', { className: 'wxd-warn' }, 'This engine has no on-demand capacity.')] : []),
        el('p', { className: 'wxd-sub' }, 'Needs permission to manage this engine.'),
        el('label', {}, ok, f.type === 'ondemand' ? 'Change the limit' : 'I understand dedicated capacity is billed while it exists'),
        el('div', { className: 'wxd-row' }, go))
    ];
  }

  private async loadLabOptions() {
    try {
      this.labOpts = await api<{ sizes: Size[]; max_executors: number }>('lab_options');
    } catch (e) {
      this.labOpts = { sizes: [{ label: 'b-2-4', cores: 1, memory: 4, type: 'balanced' }], max_executors: 20 };
      this.instMsg = { cls: 'wxd-err', text: String((e as Error).message) };
    }
    this.paintInstance();
  }

  private sizeSelect(sizes: Size[], current: string, onChange: (k: string) => void): HTMLSelectElement {
    const types = [...new Set(sizes.map(t => t.type))];
    const names: Record<string, string> = { cpu_optimized: 'CPU optimised', balanced: 'Balanced', memory_optimized: 'Memory optimised' };
    const sel = el('select', {}, ...types.map(ty => {
      const g = el('optgroup', { label: names[ty] ?? ty });
      sizes.filter(t => t.type === ty).forEach(t => {
        const k = `${t.cores}/${t.memory}`;
        g.append(el('option', { value: k, selected: k === current }, `${t.cores} core${t.cores > 1 ? 's' : ''} / ${t.memory} GB`));
      });
      return g;
    }));
    sel.onchange = () => onChange(sel.value);
    return sel;
  }

  private createLabForm(): Node[] {
    const opts = this.labOpts;
    if (!opts) {
      void this.loadLabOptions();
      return [el('p', { className: 'wxd-sub' }, 'Loading lab sizes…')];
    }
    const engine = this.inst!.engines.find(e => e.id === this.engine);
    const f = (this.labForm ??= {
      name: `${(this.inst!.user ?? 'my').split('@')[0].toLowerCase()}-lab`.slice(0, 32),
      driver: '1/4', executor: '1/4', executors: 1, ok: false
    });
    const total = el('p', { className: 'wxd-sub' });
    const showTotal = () => {
      const [dc, dm] = f.driver.split('/').map(Number);
      const [ec, em] = f.executor.split('/').map(Number);
      total.textContent = `Total ${dc + ec * f.executors} cores / ${dm + em * f.executors} GB from ` +
        `${engine?.name ?? 'the engine'}’s capacity while the lab exists. It keeps running until you delete it ` +
        'in watsonx.data.';
    };
    showTotal();
    const ok = el('input', { type: 'checkbox', checked: f.ok });
    const go = el('button', { className: 'wxd-primary', disabled: !f.ok || !!this.instBusy }, 'Create lab');
    ok.onchange = () => {
      f.ok = ok.checked;
      go.disabled = !ok.checked;
    };
    const size = (k: string) => {
      const [cores, memory] = k.split('/').map(Number);
      return { cores, memory };
    };
    go.onclick = () => void this.instCall('Creating the lab…', async () => {
      const r = await api<{ id: string }>('labs', {
        engine: this.engine, name: f.name.trim(), driver: size(f.driver), executor: size(f.executor),
        executors: f.executors
      });
      this.labForm = null;
      this.instMsg = { cls: 'wxd-ok', text: 'Lab requested – it takes a few minutes to start (⟳ to check).' };
      await this.loadLabs(this.engine, r.id);
    });
    return [
      el('div', { className: 'wxd-box' },
        el('label', { className: 'wxd-field' }, 'Lab name', textInput(f.name, v => (f.name = v))),
        el('label', { className: 'wxd-field' }, 'Driver size', this.sizeSelect(opts.sizes, f.driver, k => {
          f.driver = k;
          showTotal();
        })),
        el('label', { className: 'wxd-field' }, 'Executor size', this.sizeSelect(opts.sizes, f.executor, k => {
          f.executor = k;
          showTotal();
        })),
        el('label', { className: 'wxd-field' }, 'Executors',
          numInput(f.executors, 1, v => {
            f.executors = Math.min(v, opts.max_executors);
            showTotal();
          })),
        total,
        el('label', {}, ok, 'I understand this creates a lab that keeps running'),
        el('div', { className: 'wxd-row' }, go))
    ];
  }

  // =============================================================== notebook section
  private paintNotebook(nodes: Node[]) {
    const head = this.nb ? [el('h3', {}, 'Notebook'), el('div', { className: 'wxd-sub' }, this.nb.title.label)] : [];
    const msg = this.message ? [el('p', { className: this.message.cls }, this.message.text)] : [];
    this.nbNode.replaceChildren(...head, ...nodes, ...msg);
  }

  async refresh(): Promise<void> {
    if (!this.isVisible || this.busy) {
      return;
    }
    this.paintInstance(); // the instance section depends on the active notebook's kernel
    const nb = this.nb;
    if (!nb) {
      return this.paintNotebook(this.inst ? [] : [el('p', {}, 'Open a notebook to choose its watsonx.data catalogs.')]);
    }
    await nb.sessionContext.ready;
    if (!isWxdKernel(this.kernelName())) {
      return this.renderSwitch();
    }
    this.paintNotebook([el('p', { className: 'wxd-sub' },
      isLabKernel(this.kernelName()) ? 'Waiting for the kernel in the Spark lab…' : 'Loading catalogs…')]);
    try {
      this.draw(await evalJson(nb, 'wxd._panel_state()'));
    } catch (e) {
      if (e instanceof NotWxdKernel) {
        return this.renderSwitch();
      }
      this.paintNotebook([el('p', { className: 'wxd-err' }, String((e as Error).message)), this.refreshButton()]);
    }
  }

  private refreshButton(): HTMLButtonElement {
    return el('button', { onclick: () => void this.refresh(), title: 'Refresh' }, '⟳ Refresh');
  }

  private renderSwitch() {
    if (this.inst) {
      // the instance section above has "Launch Spark for this notebook"
      return this.paintNotebook([el('p', { className: 'wxd-sub' },
        `On the ${this.kernelName() || 'no'} kernel. Launch Spark above to run it in a Spark lab.`)]);
    }
    const nb = this.nb!;
    const go = el('button', { className: 'wxd-primary' }, 'Switch to watsonx.data Spark');
    go.onclick = async () => {
      go.disabled = true;
      await nb.sessionContext.changeKernel({ name: KERNEL_PREFIX });
    };
    this.paintNotebook([
      el('p', {}, 'This notebook is not on a ', el('b', {}, 'watsonx.data Spark'), ' kernel.'),
      el('div', { className: 'wxd-row' }, go)
    ]);
  }

  private draw(s: PanelState) {
    const nodes: Node[] = [];
    if (!s.has_key) {
      const key = el('input', { type: 'password', placeholder: 'IBM Cloud API key' });
      const use = el('button', { className: 'wxd-primary' }, 'Use key');
      use.onclick = async () => {
        if (!key.value.trim()) {
          return;
        }
        use.disabled = true;
        try {
          // the key goes to this kernel's memory only (silent: not stored in history)
          this.draw(await evalJson(this.nb!, 'wxd._panel_state()',
                                   `wxd.set_api_key(${JSON.stringify(key.value.trim())})`));
        } catch (e) {
          this.message = { cls: 'wxd-err', text: String((e as Error).message) };
          void this.refresh();
        }
      };
      nodes.push(el('p', {}, 'Enter your IBM Cloud API key for this kernel. It stays in the kernel\'s memory.'),
                 key, el('div', { className: 'wxd-row' }, use));
      return this.paintNotebook(nodes);
    }
    if (s.error) {
      nodes.push(el('p', { className: 'wxd-err' }, s.error));
    }
    const wanted = new Set([...s.connected, ...(s.pending.includes('*') ? s.catalogs : s.pending)]);
    const boxes = s.catalogs.map(c => {
      const cb = el('input', { type: 'checkbox', checked: wanted.has(c), value: c });
      const locked = s.connected.includes(c);  // Spark can't drop a loaded catalog without a restart
      cb.disabled = locked;
      return { c, cb, row: el('label', { title: locked ? 'Connected – restart the kernel to remove it' : '' }, cb, c) };
    });
    nodes.push(el('div', { className: 'wxd-cats' }, ...boxes.map(b => b.row)));

    const connect = el('button', { className: 'wxd-primary' }, s.connected.length ? 'Update connection' : 'Connect');
    connect.onclick = async () => {
      const names = boxes.filter(b => b.cb.checked).map(b => b.c);
      if (!names.length) {
        this.message = { cls: 'wxd-warn', text: 'Tick at least one catalog.' };
        return this.draw(s);
      }
      this.busy = true;
      connect.disabled = true;
      connect.textContent = 'Starting Spark…';
      try {
        const st = await evalJson(this.nb!, `wxd._panel_connect(${JSON.stringify(names)})`);
        this.message = { cls: 'wxd-ok', text: 'Connected. Use `spark` in the notebook.' };
        this.busy = false;
        this.draw(st);
      } catch (e) {
        this.busy = false;
        this.message = { cls: 'wxd-err', text: String((e as Error).message) };
        this.draw(s);
      }
    };
    nodes.push(el('div', { className: 'wxd-row' }, connect, this.refreshButton()));

    const status = el('div', { className: 'wxd-status' });
    if (s.connected.length) {
      status.append(el('div', { className: 'wxd-ok' }, '● spark connected: ' + s.connected.join(', ')));
      if (s.executors === 0) {
        status.append(el('div', { className: 'wxd-warn' },
          'No executors yet – another notebook\'s Spark session may be holding the lab\'s executors. ' +
          'Shut that kernel down and queries here will start.'));
      } else if (s.executors !== null) {
        status.append(el('div', {}, `executors: ${s.executors}`));
      }
    } else if (s.pending.length) {
      const what = s.pending.includes('*') ? 'all catalogs' : s.pending.join(', ');
      status.append(el('div', {}, `○ spark is ready for ${what} – it starts on first use (or click Connect).`));
    } else {
      status.append(el('div', {}, '○ not connected – tick catalogs and click Connect.'));
    }
    if (s.user) {
      status.append(el('div', { className: 'wxd-sub' }, s.user));
    }
    nodes.push(status);
    this.paintNotebook(nodes);
  }
}

const plugin: JupyterFrontEndPlugin<void> = {
  id: 'jupyterlab-wxd:plugin',
  description: 'watsonx.data sidebar: instance, Spark lab and catalogs',
  autoStart: true,
  requires: [INotebookTracker, ILabShell],
  activate: (app: JupyterFrontEnd, tracker: INotebookTracker, shell: ILabShell) => {
    const panel = new WxdPanel(app, tracker);
    shell.add(panel, 'left', { rank: 600 });
  }
};

export default plugin;

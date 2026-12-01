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
const LAB_KERNEL = 'wxd-lab'; // local kernel that runs in a Spark lab (server extension)
const NEW_LAB = '__new__';

const isWxdKernel = (name: string) => name.startsWith(KERNEL_PREFIX) || name === LAB_KERNEL;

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

interface Instance {
  connected: boolean;
  user: string | null;
  crn: string | null;
  region: string | null;
  catalogs: string[];
  engines: Engine[];
  lab: { engine: string; engine_name: string; id: string; name: string; catalogs: string[]; root: string } | null;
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
    if (status === 'dead' && this.kernelName() === LAB_KERNEL) {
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
  private async loadInstance() {
    try {
      this.inst = await api<Instance>('state');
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
        this.labs = null;
        this.picked = null;
      });
      nodes.push(el('div', { className: 'wxd-who' },
        el('span', { className: 'wxd-ok' }, '● '), `${i.user ?? 'connected'} · ${i.region ?? ''}`, off));
      const onLab = this.kernelName() === LAB_KERNEL && i.lab && !this.chooseLab;
      nodes.push(...(onLab ? this.labSummary(i) : this.launchForm(i)));
    }
    if (this.instBusy) {
      nodes.push(el('p', { className: 'wxd-sub' }, this.instBusy));
    }
    if (this.instMsg) {
      nodes.push(el('p', { className: this.instMsg.cls }, this.instMsg.text));
    }
    n.replaceChildren(...nodes);
  }

  private connectForm(): Node[] {
    const key = el('input', { type: 'password', placeholder: 'IBM Cloud API key', autocomplete: 'off' });
    const crn = el('input', { type: 'text', placeholder: 'crn:v1:bluemix:public:lakehouse:<region>:a/…::' });
    const base = el('input', { type: 'text', placeholder: 'Base URL (optional – from the CRN’s region)' });
    const go = el('button', { className: 'wxd-primary', disabled: !!this.instBusy }, 'Connect');
    go.onclick = () => {
      if (!key.value.trim() || !crn.value.trim()) {
        this.instMsg = { cls: 'wxd-warn', text: 'Enter the API key and the instance CRN.' };
        return this.paintInstance();
      }
      void this.instCall('Connecting…', async () => {
        this.inst = await api<Instance>('connect', { api_key: key.value.trim(), crn: crn.value.trim(),
                                                    base_url: base.value.trim() });
      });
    };
    return [
      el('p', {}, 'Connect to a watsonx.data instance. The key stays in this Jupyter server’s memory.'),
      el('label', { className: 'wxd-field' }, 'API key', key),
      el('label', { className: 'wxd-field' }, 'Instance CRN', crn),
      el('details', {}, el('summary', {}, 'More'), el('label', { className: 'wxd-field' }, 'Base URL', base)),
      el('div', { className: 'wxd-row' }, go)
    ];
  }

  private labSummary(i: Instance): Node[] {
    const change = el('button', {}, 'Change lab or catalogs');
    change.onclick = () => {
      this.chooseLab = true;
      this.paintInstance();
    };
    return [
      el('div', { className: 'wxd-box' },
        el('div', {}, 'Spark lab ', el('b', {}, i.lab!.name)),
        el('div', { className: 'wxd-sub' }, `engine ${i.lab!.engine_name} · files in ${i.lab!.root}`)),
      el('div', { className: 'wxd-row' }, change)
    ];
  }

  private async loadLabs(engine: string, select?: string) {
    this.labsFor = engine;
    this.labs = null;
    this.paintInstance();
    try {
      const r = await api<{ labs: Lab[] }>(`labs?engine=${encodeURIComponent(engine)}`);
      if (this.labsFor !== engine) {
        return;
      }
      this.labs = r.labs;
      const keep = select ?? this.lab;
      this.lab = r.labs.some(l => l.id === keep) ? keep
        : (r.labs.find(isRunning) ?? r.labs[0])?.id ?? NEW_LAB;
    } catch (e) {
      this.labs = [];
      this.instMsg = { cls: 'wxd-err', text: String((e as Error).message) };
    }
    this.paintInstance();
  }

  private launchForm(i: Instance): Node[] {
    const nodes: Node[] = [];
    if (!i.engines.length) {
      return [el('p', { className: 'wxd-warn' }, 'No Spark engines on this instance – create one first.')];
    }
    if (!this.engine || !i.engines.some(e => e.id === this.engine)) {
      this.engine = i.lab?.engine ?? i.engines[0].id;
    }
    if (this.labsFor !== this.engine) {
      void this.loadLabs(this.engine, i.lab?.id);
    }
    const eng = el('select', {}, ...i.engines.map(e =>
      el('option', { value: e.id, selected: e.id === this.engine }, `${e.name} (${e.status})`)));
    eng.onchange = () => {
      this.engine = eng.value;
      void this.loadLabs(this.engine);
    };
    nodes.push(el('label', { className: 'wxd-field' }, 'Spark engine', eng));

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
        nodes.push(el('p', { className: 'wxd-warn' }, `This lab is ${lab.state}. Wait until it is running (⟳).`));
      }
    }

    if (this.picked === null) {
      this.picked = new Set(i.lab?.catalogs ?? []);
    }
    const picked = this.picked;
    nodes.push(el('div', { className: 'wxd-field' }, 'Catalogs for spark'),
      el('div', { className: 'wxd-cats' }, ...i.catalogs.map(c => {
        const cb = el('input', { type: 'checkbox', checked: picked.has(c) });
        cb.onchange = () => (cb.checked ? picked.add(c) : picked.delete(c));
        return el('label', {}, cb, c);
      })));

    const launch = el('button', { className: 'wxd-primary', disabled: !isRunning(lab) || !!this.instBusy },
                      this.nb ? 'Launch Spark for this notebook' : 'Launch Spark in a new notebook');
    launch.onclick = () => void this.instCall('Preparing the lab (the first time takes up to a minute)…', async () => {
      this.inst = await api<Instance>('use', { engine: this.engine, lab: this.lab, catalogs: [...picked] });
      this.chooseLab = false;
      this.instBusy = 'Starting the kernel in the lab…';
      this.paintInstance();
      if (this.nb) {
        await this.nb.sessionContext.changeKernel({ name: LAB_KERNEL });
      } else {
        await this.app.commands.execute('notebook:create-new', { kernelName: LAB_KERNEL });
      }
    });
    const row = el('div', { className: 'wxd-row' }, launch);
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

  private createLabForm(): Node[] {
    const engine = this.inst!.engines.find(e => e.id === this.engine);
    const name = el('input', { type: 'text', value: `${(this.inst!.user ?? 'my').split('@')[0]}-lab`.slice(0, 32) });
    const ok = el('input', { type: 'checkbox' });
    const go = el('button', { className: 'wxd-primary', disabled: true }, 'Create lab');
    ok.onchange = () => (go.disabled = !ok.checked);
    go.onclick = () => void this.instCall('Creating the lab…', async () => {
      const r = await api<{ id: string }>('labs', { engine: this.engine, name: name.value.trim() });
      this.instMsg = { cls: 'wxd-ok', text: 'Lab requested – it takes a few minutes to start (⟳ to check).' };
      await this.loadLabs(this.engine, r.id);
    });
    return [
      el('label', { className: 'wxd-field' }, 'Lab name', name),
      el('p', { className: 'wxd-sub' },
        `A Spark lab is a long-running Spark cluster on ${engine?.name ?? 'the engine'} (1 driver + 1 executor, ` +
        '1 core / 4 GB each). It uses the engine’s capacity until you delete it in watsonx.data.'),
      el('label', {}, ok, 'I understand this creates a lab that keeps running'),
      el('div', { className: 'wxd-row' }, go)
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
      this.kernelName() === LAB_KERNEL ? 'Waiting for the kernel in the Spark lab…' : 'Loading catalogs…')]);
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

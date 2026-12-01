/**
 * watsonx.data sidebar for JupyterLab.
 *
 * Shows the watsonx.data catalogs for the active notebook and connects its `spark` session to the
 * ticked ones. Everything runs in the notebook's own kernel (the "watsonx.data Spark" kernel, which
 * preloads `wxd`), through silent user_expressions, so the API key and the catalog calls stay in the lab.
 */
import { ILabShell, JupyterFrontEnd, JupyterFrontEndPlugin } from '@jupyterlab/application';
import { INotebookTracker, NotebookPanel } from '@jupyterlab/notebook';
import { LabIcon } from '@jupyterlab/ui-components';
import { Widget } from '@lumino/widgets';

const KERNEL_PREFIX = 'wxd-spark';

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

function el<K extends keyof HTMLElementTagNameMap>(tag: K, props: Partial<HTMLElementTagNameMap[K]> = {},
                                                   ...children: (Node | string)[]): HTMLElementTagNameMap[K] {
  const e = document.createElement(tag);
  Object.assign(e, props);
  children.forEach(c => e.append(c));
  return e;
}

class WxdPanel extends Widget {
  private nb: NotebookPanel | null = null;
  private busy = false;
  private message: { cls: string; text: string } | null = null;

  constructor(private tracker: INotebookTracker) {
    super();
    this.id = 'jupyterlab-wxd-panel';
    this.addClass('wxd-panel');
    this.title.icon = icon;
    this.title.caption = 'watsonx.data catalogs';
    tracker.currentChanged.connect(() => this.watch(tracker.currentWidget));
    this.watch(tracker.currentWidget);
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
    this.lastStatus = status;
  }

  protected onAfterShow(): void {
    void this.refresh();
  }

  private kernelName(): string {
    return this.nb?.sessionContext.session?.kernel?.name ?? '';
  }

  async refresh(): Promise<void> {
    if (!this.isVisible || this.busy) {
      return;
    }
    const nb = this.nb;
    if (!nb) {
      return this.render(el('p', {}, 'Open a notebook to choose its watsonx.data catalogs.'));
    }
    await nb.sessionContext.ready;
    if (!this.kernelName().startsWith(KERNEL_PREFIX)) {
      return this.renderSwitch();
    }
    this.render(el('p', {}, 'Loading catalogs…'));
    try {
      this.draw(await evalJson(nb, 'wxd._panel_state()'));
    } catch (e) {
      if (e instanceof NotWxdKernel) {
        return this.renderSwitch();
      }
      this.render(el('p', { className: 'wxd-err' }, String((e as Error).message)), this.refreshButton());
    }
  }

  private render(...nodes: Node[]) {
    const head = el('div', {}, el('h2', {}, 'watsonx.data'),
                    el('div', { className: 'wxd-sub' }, this.nb ? this.nb.title.label : ''));
    this.node.replaceChildren(head, ...nodes);
  }

  private refreshButton(): HTMLButtonElement {
    return el('button', { onclick: () => void this.refresh(), title: 'Refresh' }, '⟳ Refresh');
  }

  private renderSwitch() {
    const nb = this.nb!;
    const go = el('button', { className: 'wxd-primary' }, 'Switch to watsonx.data Spark');
    go.onclick = async () => {
      go.disabled = true;
      await nb.sessionContext.changeKernel({ name: KERNEL_PREFIX });
    };
    this.render(
      el('p', {}, 'This notebook is not on a ', el('b', {}, 'watsonx.data Spark'), ' kernel.'),
      el('div', { className: 'wxd-row' }, go)
    );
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
      return this.render(...nodes);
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
    if (this.message) {
      nodes.push(el('p', { className: this.message.cls }, this.message.text));
    }
    this.render(...nodes);
  }
}

const plugin: JupyterFrontEndPlugin<void> = {
  id: 'jupyterlab-wxd:plugin',
  description: 'watsonx.data catalogs sidebar',
  autoStart: true,
  requires: [INotebookTracker, ILabShell],
  activate: (app: JupyterFrontEnd, tracker: INotebookTracker, shell: ILabShell) => {
    const panel = new WxdPanel(tracker);
    shell.add(panel, 'left', { rank: 600 });
  }
};

export default plugin;

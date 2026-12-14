(() => {
  const form = document.querySelector('#traffic-form');
  const fields = form.querySelector('fieldset');
  const start = document.querySelector('#traffic-start');
  const stop = document.querySelector('#traffic-stop');
  const status = document.querySelector('#traffic-status');
  const phases = {running:'Идёт прогон', stopping:'Остановка', stopped:'Остановлен', done:'Завершён'};
  let revision = 0;
  let busy = false;

  function render(run) {
    const active = ['running', 'stopping'].includes(run.phase);
    fields.disabled = active;
    start.disabled = active;
    stop.disabled = run.phase !== 'running';
    if (active) {
      for (const [field, value] of Object.entries(run.settings)) form.elements[field].value = value;
    }
    status.textContent = run.phase === 'idle' ? '' :
      phases[run.phase] + ' · отправлено ' + run.sent + ' · принято API ' + run.accepted +
      ' · ошибок ' + run.failed + (run.skipped ? ' · пропущено ' + run.skipped : '');
  }

  async function update(path, options) {
    const version = ++revision;
    try {
      const response = await fetch(path, {...options, cache:'no-store'});
      if (!response.ok) throw new Error('HTTP ' + response.status);
      const run = await response.json();
      if (version === revision) render(run);
    } catch (error) {
      if (version === revision) status.textContent = 'Не удалось обновить прогон · ' + error.message;
    }
  }

  async function command(path, body) {
    busy = true;
    start.disabled = stop.disabled = true;
    await update(path, {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(body)});
    busy = false;
  }

  form.onsubmit = event => {
    event.preventDefault();
    const settings = Object.fromEntries([...new FormData(form)].map(([key, value]) => [key, Number(value)]));
    command('/traffic', settings);
  };
  stop.onclick = () => command('/traffic/stop');
  async function refresh() {
    if (!busy) await update('/traffic');
    setTimeout(refresh, 1000);
  }
  refresh();
})();

(() => {
  const toggle = document.querySelector('#redis-delay');
  const status = document.querySelector('#delay-status');
  let timer;
  async function sync(change = false) {
    clearTimeout(timer);
    toggle.disabled = true;
    try {
      const options = change ? {method:'PUT', headers:{'Content-Type':'application/json'},
        body:JSON.stringify({enabled:toggle.checked})} : {};
      const response = await fetch('/redis/delay', {...options, cache:'no-store'});
      if (!response.ok) throw new Error();
      toggle.checked = (await response.json()).enabled;
      toggle.indeterminate = false;
      toggle.disabled = false;
      status.textContent = '';
    } catch {
      toggle.indeterminate = true;
      status.textContent = 'Не удалось проверить задержку.';
    }
    timer = setTimeout(sync, 5000);
  }
  toggle.onchange = () => sync(true);
  sync();
})();

(() => {
  const panel = document.querySelector('#broker-links');
  const inputs = [...panel.querySelectorAll('[data-link]')];
  let timer;
  async function refresh(change) {
    clearTimeout(timer);
    inputs.forEach(input => input.disabled = true);
    try {
      if (change) {
        const saved = await fetch('/broker-links/'+change.dataset.link, {method:'PUT',
          headers:{'Content-Type':'application/json'}, body:JSON.stringify({enabled:change.checked})});
        if (!saved.ok) throw new Error();
      }
      const response = await fetch('/broker-links', {cache:'no-store'});
      if (!response.ok) throw new Error();
      const state = await response.json();
      for (const input of inputs) {
        input.checked = state[input.dataset.link];
        input.disabled = false;
        input.indeterminate = false;
      }
      panel.querySelector('small').textContent = '';
    } catch {
      inputs.forEach(input => input.indeterminate = true);
      panel.querySelector('small').textContent = 'Не удалось проверить соединения.';
    }
    timer = setTimeout(refresh, 2000);
  }
  inputs.forEach(input => input.onchange = () => refresh(input));
  refresh();
})();

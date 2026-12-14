(() => {
  const form = document.querySelector('#traffic-form');
  const fields = form.querySelector('fieldset');
  const start = document.querySelector('#traffic-start');
  const stop = document.querySelector('#traffic-stop');
  const status = document.querySelector('#traffic-status');
  const commandError = document.querySelector('#traffic-error');
  const phases = {fault_failed:'Не удалось включить сбой', restore_failed:'Проверьте переключатели: восстановление сбоя не удалось', running:'Идёт прогон', stopping:'Остановка', stopped:'Остановлен', done:'Завершён'};
  const windowNames = {baseline:'До сбоя', fault:'Во время сбоя', recovery:'После восстановления'};
  let revision = 0;
  let busy = false;

  const faultHelp = {
    none: 'Сравните принятые заказы и сохранённые решения. После обработки очереди на каждый новый заказ должно появиться одно решение.',
    relay: 'API продолжает принимать заказы. В outbox растёт число неопубликованных событий. Новые заказы попадут в RabbitMQ и дойдут до scoring после восстановления связи relay.',
    'cache-delay': 'Ответ DB 0 задержан на 150 мс. Через 30 мс scoring обходит кеш и читает историю продавца из DB 1. Проверьте падение доли попаданий, рост очереди и возврат попаданий после снятия задержки.',
    'scoring-delay': 'Worker ждёт scoring 3 с, а ответ задержан на 4 с. API продолжает принимать заказы, сообщения возвращаются в очередь. После снятия задержки и истечения lease проверьте, что решения сохранились.',
  };
  function showFault(){
    const fault=form.elements.fault.value;
    let hint=faultHelp[fault];
    if(fault==='worker-a' || fault==='worker-b'){
      const [offline, online]=fault==='worker-a' ? ['A','B'] : ['B','A'];
      hint='Worker '+offline+' теряет связь с RabbitMQ. Worker '+online+' продолжает обработку и получает неподтверждённые сообщения. В очереди проверьте число потребителей и Ready: при нехватке одной реплики Ready растёт. На заказ должно сохраниться одно решение.';
    }
    document.querySelector('#traffic-fault-help').textContent=hint;
    const seconds=form.elements.seconds.valueAsNumber;
    document.querySelector('#traffic-schedule').textContent=fault==='none' || !Number.isFinite(seconds) ? '' :
      'Сбой с '+(seconds/4).toLocaleString('ru-RU')+' до '+(3*seconds/4).toLocaleString('ru-RU')+
      ' с. После восстановления отправка заказов продолжается до '+seconds+' с.';
  }
  form.elements.fault.onchange=showFault;
  form.elements.seconds.oninput=showFault;
  showFault();

  function renderWindows(run){
    const panel=document.querySelector('#traffic-phases');
    const rows=(run.windows || []).map(w=>{
      const row=document.createElement('tr');
      const backlog=key=>(w.peak[key] ?? '—')+' / '+(w.last[key] ?? '—');
      for(const value of [run.settings?.fault==='none' ? 'Без сбоя' : windowNames[w.name],w.accepted,w.p99_ms ?? '—',backlog('ready'),backlog('outbox')]){
        row.insertCell().textContent=value;
      }
      return row;
    });
    panel.hidden=!rows.length;
    panel.querySelector('tbody').replaceChildren(...rows);
  }

  function render(run) {
    const active = ['running', 'stopping'].includes(run.phase);
    fields.disabled = active;
    start.disabled = active;
    stop.disabled = run.phase !== 'running';
    if (active) {
      for (const [field, value] of Object.entries(run.settings)) {
        if (form.elements[field]) form.elements[field].value = value;
      }
    }
    if(active) showFault();
    renderWindows(run);
    status.textContent = run.phase === 'idle' ? '' :
      (active && run.settings?.fault!=='none' && run.windows?.length ? windowNames[run.windows.at(-1).name] : phases[run.phase]) + ' · отправлено ' + run.sent + ' · принято API ' + run.accepted +
      ' · ошибок ' + run.failed + (run.skipped ? ' · пропущено ' + run.skipped : '');
  }

  async function update(path, options) {
    const version = ++revision;
    try {
      const response = await fetch(path, {...options, cache:'no-store'});
      const run = await response.json();
      if (!response.ok) {
        const detail = Array.isArray(run.detail) ? run.detail.map(issue => {
          const field = form.elements.namedItem(issue.loc.at(-1));
          const label = field?.labels?.[0]?.firstChild?.textContent?.trim() || issue.loc.join('.');
          return label + ' — ' + issue.msg;
        }).join('. ') : run.detail;
        throw new Error(detail || 'HTTP ' + response.status);
      }
      if (version === revision) render(run);
    } catch (error) {
      if (version !== revision) return;
      if (options?.method === 'POST') {
        commandError.textContent = (path === '/traffic' ? 'Прогон не запущен. ' : 'Не удалось остановить прогон. ') + error.message;
      } else {
        status.textContent = 'Не удалось обновить прогон · ' + error.message;
      }
    }
  }

  async function command(path, body) {
    commandError.textContent = '';
    busy = true;
    start.disabled = stop.disabled = true;
    await update(path, {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(body)});
    busy = false;
  }

  form.onsubmit = event => {
    event.preventDefault();
    const settings = Object.fromEntries([...new FormData(form)].map(([key, value]) => [key, form.elements[key].type==="number" ? Number(value) : value]));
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

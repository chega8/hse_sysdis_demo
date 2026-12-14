const el = id => document.getElementById(id);
function tag(name, text) {
  const node = document.createElement(name);
  if (text !== undefined) node.textContent = text;
  return node;
}
const names = {
  seller_history:'Scoring → Redis · история продавца',
  status_read:'GET · Проверить статус',
  sender_failed:'Доставка не удалась', sender_dlq:'Публикация в DLQ',
  sender_post:'Отправка уведомления', sender_retry:'Ответ не получен', sender_delivered:'Уведомление доставлено',
  worker_timeout:'Таймаут scoring',worker_pause:'Пауза перед ack',worker_cut:'Обрыв связи с RabbitMQ',worker_requeue:'Возврат события', worker_receive:'RabbitMQ → Worker', worker_claim:'Worker берёт заказ', worker_score:'Worker → Scoring service',
  worker_commit:'Сохранение решения', worker_ack:'Worker → ack', worker_duplicate:'Проверка повтора',
  client:'Клиент → Orders API', transaction:'Транзакция PostgreSQL', validate:'Проверка запроса', response:'Orders API → Клиент',
  relay_publish:'Relay → RabbitMQ', relay_mark:'Запись published_at', send:'Подготовка сообщения', publish:'Публикация', receive:'Получение', requeue:'Возврат в очередь',
  redelivery:'Повторная доставка', ack:'Подтверждение'
};
const queueNotes = {
  sender_failed:'Отправщик сохранил failed и причину остановки попыток.',
  sender_dlq:'RabbitMQ подтвердил публикацию сообщения в notifications.dlq. Открой данные, чтобы увидеть ошибку и число попыток.',
  sender_post:'Отправщик зарезервировал попытку и отправляет POST /notifications с сохранённым notification_id.',
  sender_retry:'Отправщик не получил подтверждения. Статус остался pending, при повторе используется тот же notification_id.',
  sender_delivered:'Получатель сохранил сообщение и вернул квитанцию. Отправщик сохранил delivered в notifications.',
  worker_timeout:'Scoring не ответил за 3 секунды. Worker закрывает соединение без ack. После истечения lease событие можно взять повторно.',
  worker_pause:'Решение сохранено. В течение 20 секунд можно отключить связь этой реплики до ack.',
  worker_cut:'Соединение этой реплики с RabbitMQ оборвано. Брокер вернёт неподтверждённое событие в очередь.',
  worker_requeue:'Worker вернул событие в очередь. Право обработки принадлежит другой попытке.',
  worker_receive:'Worker получил событие. RabbitMQ ждёт подтверждения.',
  worker_claim:'В одной транзакции worker занял event_id до lease_until и перевёл заказ в scoring.',
  worker_score:'Worker отправил данные доставки в POST /score и получил риск опоздания.',
  worker_commit:'Одна транзакция сохранила решение в orders, прогноз в prediction_log, задание в notifications и отметку done.',
  worker_duplicate:'У event_id уже стоит done. Повтор завершён без нового прогноза и уведомления.',
  worker_ack:'После сохранения результата worker отправил ack в RabbitMQ.',
  relay_publish:'RabbitMQ подтвердил публикацию события. message_id совпадает с outbox.id.',
  relay_mark:'После подтверждения relay записал время публикации в outbox.published_at.',
  send:'Отправитель подготовил сообщение.',
  publish:'RabbitMQ принял сообщение. Теперь его можно получить.',
  receive:'Получатель забрал сообщение. RabbitMQ ждёт ack.',
  requeue:'Канал закрылся до ack. Сообщение снова доступно в очереди.',
  redelivery:'Новый канал получил то же сообщение с признаком redelivered.',
  ack:'RabbitMQ принял ack. Доставка завершена.'
};
const columns = {orders:['id','user_id','payload','status','created_at','score','model_version','feature_version'],
 idempotency_keys:['key','status','order_id','response','expires_at','request_hash'],
 outbox:['id','order_id','event_type','published_at','created_at','payload'],
 processed_events:['event_id','status','lease_until'],notifications:['notification_id','order_id','status','attempts','next_attempt_at','last_error','dlq_published_at'],
 prediction_log:['id','order_id','model_version','feature_version','features','score','latency_ms','fallback_used','ts']};
const purpose={orders:'Что заказал покупатель и в каком состоянии заказ.',idempotency_keys:'Какой ответ вернуть клиенту при повторной отправке.',
 outbox:'Что нужно передать в очередь после сохранения заказа.',processed_events:'Какие события забрал или уже обработал воркер.',
 prediction_log:'По каким данным модель рассчитала риск для заказа.'};
const dictionary={id:'Уникальный номер этой записи.',order_id:'Ссылка на запись в таблице заказов.',key:'Ключ, который клиент прислал в заголовке Idempotency-Key.',
 user_id:'Кто оформил заказ.',payload:'Данные, сохранённые вместе с заказом или событием.',request_hash:'Отпечаток тела запроса для проверки повторов.',
 status:'Текущий этап обработки записи.',created_at:'Когда появилась запись.',response:'Ответ, который API вернёт при повторе.',
 expires_at:'До какого времени действует ключ.',published_at:'Когда событие передали в очередь. Пустое значение означает, что оно ждёт отправки.',
 event_type:'Что произошло с заказом.',score:'Вероятность события, которое предсказывает модель.',model_version:'Какая модель выполнила расчёт.',feature_version:'Какая версия признаков использовалась.',
 attempts:'Сколько попыток начато.',next_attempt_at:'Когда задачу можно снова взять в работу.',last_error:'Последняя ошибка отправки.',dlq_published_at:'Когда RabbitMQ подтвердил публикацию в DLQ.',
 event_id:'Какое событие обрабатывает воркер.',lease_until:'Когда другой воркер сможет подхватить задачу.',notification_id:'Ключ доставки уведомления без дублей.',
 features:'Значения признаков в момент прогноза.',latency_ms:'Сколько миллисекунд занял расчёт.',fallback_used:'Пришлось ли применить запасной способ расчёта.',ts:'Когда записали прогноз.'};
const runs = [];
let run, index;

function fieldValue(value) {
  if(value === undefined) return '—';
  if(value === null) return 'NULL';
  return typeof value === 'object' ? JSON.stringify(value) : String(value);
}
function displayField(table, column, value) {
  const full = fieldValue(value);
  const node = tag('span', full);
  if (column === 'id' || column.endsWith('_id') || (table === 'idempotency_keys' && column === 'key')) {
    const characters = Array.from(full);
    if (characters.length > 10) {
      node.textContent = characters.slice(0, 10).join('') + '…';
      node.title = full;
    }
  }
  return node;
}
function grid(name,rows,previous) {
  const wrap=tag('div');wrap.className='table-scroll';
  const table=tag('table'),head=table.createTHead().insertRow(),body=table.createTBody();
  columns[name].forEach(col=>{const th=tag('th',col);th.title=dictionary[col];head.append(th)});
  const pk=columns[name][0], before=new Map(previous?.map(row=>[row[pk],row]));
  for(const row of rows){
    const tr=body.insertRow(), old=before.get(row[pk]);
    for(const col of columns[name]){
      const cell=tr.insertCell();
      cell.append(displayField(name,col,row[col]));
      if(previous && (!old || JSON.stringify(old[col])!==JSON.stringify(row[col]))){
        cell.className='changed';
        if(old){
          const previousValue=tag('small','Было: ');
          previousValue.append(displayField(name,col,old[col]));
          cell.append(previousValue);
        }
      }
    }
  }
  wrap.append(table);return wrap;
}
function makeFrames(result,request){
  const frames=[{step:'client',data:request,tables:result.initial}];
  if(result.status===202 || result.status===409) frames.push({step:'transaction',tables:result.final});
  else frames.push({step:'validate',data:result.response,tables:result.initial});
  frames.push({step:'response',tables:result.final,data:{HTTP:result.status,body:result.response}});
  return frames;
}
function selectFrame(i){
  setLiveDb(false);
  index=i;el('frames').selectedIndex=i;
  el('prev').disabled=i===0;el('next').disabled=i===run.frames.length-1;
  const frame=run.frames[i], prior=run.frames[i-1]?.tables;
  renderGraph(run, i);
  try { sessionStorage.setItem(positionKey, JSON.stringify([runs.indexOf(run), i])); } catch {}
  const notes={
    client:'Браузер отправляет заказ и Idempotency-Key.',
    transaction:run.outcome==='Создание'?'PostgreSQL вместе сохранил заказ, ключ и событие в outbox. Справа выделены изменения.':
      run.outcome==='Повтор'?'API прочитал сохранённый ответ по ключу. Таблицы остались прежними.':'Ключ связан с другим заказом. Транзакция откачена.',
    validate:'API отклонил запрос при проверке данных.',
    response:'Клиент получил ответ HTTP '+frame.data?.HTTP+'.'
  };
  el('description').textContent=queueNotes[frame.step] || notes[frame.step];
  if(frame.data?.worker) el('description').textContent='Worker '+frame.data.worker+' · '+el('description').textContent;
  if(frame.data?.redelivered) el('description').textContent+=' Повторная доставка.';
  el('read-comparison').hidden=frame.step!=='status_read';
  if(frame.step==='status_read'){
    const d=frame.data;
    el('description').textContent='Orders API прочитал статус из PostgreSQL '+d.source+'.';
    el('primary-status').textContent=d.primary ?? '—';
    el('replica-status').textContent=d.replica ?? '—';
    el('client-status').textContent=d.HTTP+' · '+(d.body.status ?? d.body.detail);
  }
  if(frame.step==='seller_history'){
    el('description').textContent=frame.data.value
      ? (frame.data.cache==='hit'?'Кеш scoring (DB 0)':'Feature store (DB 1)')+' вернул историю до дня покупки: доставок '+frame.data.value.delivered_count+', с опозданием '+frame.data.value.late_count+'.'
      : 'Срез на дату покупки отсутствует. В два исторических признака подставлены нули.';
  }
  if(frame.step==='worker_score' && frame.data?.decision){
    const d=frame.data, percent=n=>(100*n).toLocaleString('ru-RU',{maximumFractionDigits:2})+'%';
    el('description').textContent='MLServer вернул риск '+percent(d.score)+'. Scoring применил порог '+percent(d.decision_threshold)+
      (d.decision==='approved'?' — обычная обработка.':' — проверить отгрузку.');
  }
  if(frame.step==='worker_commit' && frame.data?.notification_created===false)
    el('description').textContent='В одной транзакции worker сохранил approved, прогноз и отметку done. Уведомление не требуется.';
  if(frame.step==='sender_retry'  && frame.data?.delay_s) el('description').textContent += ' Пауза: '+frame.data.delay_s+' с.';
  el('packet').querySelector('summary').textContent=frame.step==='seller_history'?'Ключ, значение и признаки':frame.step==='sender_dlq'?'Сообщение DLQ':'Данные HTTP';
  el('packet').hidden=!frame.data;
  el('data').textContent=frame.data?JSON.stringify(frame.data,null,2):'';
  el('context').textContent='Снимок '+(i+1)+' из '+run.frames.length;
  renderRelayEvents(frame.tables, frame.publication);
  renderPending(run, i);
  renderTables(frame.tables,prior);
}
// Show confirmed publications. Current broker depth is reported separately.
function renderRelayEvents(tables, publication){
  const events=tables.outbox.filter(row=>row.published_at).map(row=>({
    event_id:row.id,event_type:row.event_type,order_id:row.order_id,payload:row.payload
  }));
  if(publication) events.unshift(publication);
  const panel=el('relay-events');
  panel.replaceChildren();
  if(!events.length) panel.append(tag('p','В этом снимке ещё нет подтверждённых публикаций.'));
  for(const event of events){
    panel.append(tag('pre',JSON.stringify(event,null,2)));
  }
}
function renderPending(history, selected){
  const delivery = history?.frames.slice(0, selected + 1).findLast(frame =>
    ['worker_receive','worker_ack','worker_requeue'].includes(frame.step));
  const event = delivery?.step === 'worker_receive'
    ? history.frames.find(frame => frame.publication?.event_id === history.workerEvent)?.publication
    : null;
  el('pending').textContent = event ? '1' : '0';
  el('delivered').replaceChildren();
  if(event) el('delivered').append(tag('pre', JSON.stringify(event, null, 2)));
}
function renderTables(tables,previous,panel=el('tables'),totals={}){
  panel.replaceChildren();
  for(const name of Object.keys(columns)){
    const section=tag('section'), rows=tables[name] || [], heading=tag('h3',name);
    const count=tag('span',String(totals[name] ?? rows.length));count.className='count';heading.append(count);
    section.append(heading);
    if(rows.length) section.append(grid(name,rows.slice(0,5),previous?.[name]));
    panel.append(section);
  }
}
const liveDb=el('live-db'), liveTables=el('live-tables');
let liveGeneration=0, liveTimer;
function setLiveDb(enabled){
  liveDb.checked=enabled;
  liveTables.hidden=!enabled;
  el('tables').hidden=enabled;
  el('context').hidden=enabled;
  clearTimeout(liveTimer);
  const generation=++liveGeneration;
  async function refresh(){
    try {
      const {ok,body}=await viewerRequest('/state/preview');
      if(generation!==liveGeneration) return;
      if(!ok) throw new Error();
      const rows={}, totals={};
      for(const [name,table] of Object.entries(body)){
        rows[name]=table.rows;
        totals[name]=table.total;
      }
      renderTables(rows,undefined,liveTables,totals);
    } catch {
      if(generation!==liveGeneration) return;
      liveTables.textContent='Не удалось загрузить таблицы.';
    }
    liveTimer=setTimeout(refresh,5000);
  }
  if(enabled) refresh();
}
liveDb.onchange=()=>setLiveDb(liveDb.checked);
const glossary=el('glossary');
for(const [name,fields] of Object.entries(columns)){
  const group=tag('details'),dl=tag('dl');
  for(const field of fields) dl.append(tag('dt',field),tag('dd',dictionary[field]));
  group.append(tag('summary',name),tag('p',purpose[name]),dl);
  glossary.append(group);
}
function selectRun(n, frameIndex=0){
  run=runs[n];el('runs').selectedIndex=n;
  el('frames').replaceChildren(...run.frames.map((f,i)=>tag('option',(i+1)+' / '+run.frames.length+' · '+(f.step==='worker_score' && f.data?.decision?'MLServer → Scoring · решение':names[f.step])+(f.data?.worker?' · '+f.data.worker:''))));
  el('status').textContent='';
  selectFrame(frameIndex);
  el('relay-status').textContent='';
  watchPublication(run);
  watchWorker(run);
  updateRepeat();
}
const watching=new Set();
async function watchPublication(history){
  if(!history.pendingEvent || watching.has(history)) return;
  watching.add(history);
  try{
    while(run===history && history.pendingEvent){
      el('relay-status').textContent='Событие в outbox ждёт подтверждения RabbitMQ.';
      const response=await viewerRequest('/relay/'+history.pendingEvent);
      if(!response.ok){
        if(run===history) el('relay-status').textContent='Не удалось прочитать состояние события.';
        return;
      }
      if(!runs.includes(history)) return;
      if(response.body.published){
        const responseIndex=history.frames.findIndex(f=>f.step==='response');
        const publishedAt=response.body.tables.outbox.find(r=>r.id===history.pendingEvent).published_at;
        const markedAt=Date.parse(publishedAt)/1000;
        let orderFrames=responseIndex+1;
        while(history.frames[orderFrames]?.step==='status_read' && history.frames[orderFrames].at<markedAt) orderFrames++;
        const before=history.frames[orderFrames-1].tables;
        history.frames.splice(orderFrames,0,
          {step:'relay_publish',publication:response.body.event,tables:before},
          {step:'relay_mark',tables:{...before,outbox:before.outbox.map(row=>row.id===history.pendingEvent
            ? {...row,published_at:response.body.tables.outbox.find(r=>r.id===row.id).published_at}:row)}});
        history.workerEvent=history.pendingEvent;
        history.waitWorker=true;
        delete history.pendingEvent;
        if(run===history){
          selectRun(runs.indexOf(history),index>=orderFrames?index+2:index);
        }
        saveHistory();
        return;
      }
      await new Promise(resolve=>setTimeout(resolve,750));
    }
  }catch(error){
    if(run===history) el('relay-status').textContent=error.message;
  }finally{watching.delete(history)}
}
const workerWatchers=new Set();
function updateRepeat(){
  el('read-status').hidden=!run?.orderId;
  el('repeat-event').hidden=!run?.workerEvent || !run.frames.some(f=>f.step==='worker_ack');
  el('repeat-event').disabled=!!run?.waitWorker;
}
async function watchWorker(history){
  if(!history.waitWorker || workerWatchers.has(history)) return;
  workerWatchers.add(history);
  try{
    while(run===history && history.waitWorker){
      const res=await viewerRequest('/worker/'+history.workerEvent);
      if(!res.ok) throw Error('Не удалось загрузить снимки worker.');
      if(!runs.includes(history)) return;
      const frames=res.body.frames.slice(history.workerCount || 0);
      const selected=history.frames[index];
      for(const frame of frames){
        const later=history.frames.findIndex(f=>f.step==='status_read' && f.at>frame.at);
        if(later<0) history.frames.push(frame);
        else history.frames.splice(later,0,frame);
      }
      history.workerCount=res.body.frames.length;
      const acks = history.frames.filter(frame=>frame.step==='worker_ack').length;
      if(!res.body.tracked || (acks >= (history.expectedAcks || 1) &&
          history.frames.some(frame=>['sender_delivered','sender_dlq'].includes(frame.step) || (frame.step==='worker_commit' && frame.data?.notification_created===false)))) history.waitWorker=false;
      if(frames.length && run===history) selectRun(runs.indexOf(history),history.frames.indexOf(selected));
      saveHistory();
      if(!history.waitWorker) break;
      await new Promise(resolve=>setTimeout(resolve,600));
    }
  }catch(error){if(run===history) el('relay-status').textContent=error.message}
  finally{workerWatchers.delete(history);updateRepeat()}
}
el('read-status').onclick=async()=>{
  const history=run, button=el('read-status');
  button.disabled=true;
  try{
    const res=await viewerRequest('/status-read/'+history.orderId);
    if(!res.ok) throw Error('Не удалось прочитать статус.');
    if(!runs.includes(history)) return;
    history.frames.push(res.body);
    if(run===history) selectRun(runs.indexOf(history),history.frames.length-1);
    saveHistory();
  }catch(error){el('status').textContent=error.message}
  finally{button.disabled=false}
};
async function syncReplay(change=false){
  const input=el('pause-replay');
  input.disabled=true;
  if(change) el('send').disabled=true;
  try{
    const options=change ? {method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({paused:input.checked})} : {};
    const res=await viewerRequest('/replication',options);
    if(!res.ok) throw Error('Не удалось проверить состояние реплики.');
    input.checked=res.body.paused;
    input.disabled=false;
  }catch(error){el('status').textContent=error.message;setTimeout(()=>syncReplay(),3000)}
  finally{if(change) el('send').disabled=false}
}
el('pause-replay').onchange=()=>syncReplay(true);
syncReplay();
el('repeat-event').onclick=async()=>{
  const history=run;
  history.expectedAcks=history.frames.filter(frame=>frame.step==='worker_ack').length + 1;
  history.waitWorker=true;
  updateRepeat();
  try{
    const res=await viewerRequest('/worker/'+history.workerEvent+'/repeat',{method:'POST'});
    if(!res.ok) throw Error('Не удалось повторить событие.');
    saveHistory();
    watchWorker(history);
  }catch(error){history.waitWorker=false;updateRepeat();el('relay-status').textContent=error.message}
};
el('prev').onclick=()=>selectFrame(index-1);el('next').onclick=()=>selectFrame(index+1);
el('frames').onchange=e=>{if(run) selectFrame(e.target.selectedIndex)};el('runs').onchange=e=>{if(runs.length) selectRun(e.target.selectedIndex)};
function busy(value){
  el('send').disabled=value;el('reset').disabled=value;el('erase').disabled=value;
}
const historyKey='orders-viewer.history.v1', positionKey='orders-viewer.position.v1';
const graph = el('order-flow');
const graphPane = graph.closest('.graph-scroll');
const layout = [
  ['client','Клиент',10,55], ['api','Orders API',195,55],
  ['primary','PostgreSQL primary',195,125], ['replica','PostgreSQL replica',195,195],
  ['key','idempotency_keys',410,55], ['order','orders',410,125],
  ['event','outbox',410,195], ['response','Ответ API',605,55],
  ['sender','Outbox relay',410,286], ['broker','RabbitMQ',205,286],
  ['receiver','Получатель',10,286], ['scoring','Scoring service',10,395],
  ['mlserver','MLServer',10,480], ['cache','Redis',205,395], ['processed','processed_events',410,400], ['decision','orders',600,400],
  ['prediction','prediction_log',600,480], ['notification','notifications',410,480],
  ['dispatcher','Отправщик',410,600], ['provider','Ящик уведомлений',600,600], ['dlq','notifications.dlq',205,600]
];
function graphStep(step, outcome, data){
  switch(step){
    case 'status_read': return {nodes:['api',data.source],edges:['api-'+data.source]};
    case 'sender_failed': return {nodes:['dispatcher','notification'],edges:['send-notification']};
    case 'sender_dlq': return {nodes:['dispatcher','dlq'],edges:['send-dlq']};
    case 'sender_post': return {nodes:['dispatcher','provider'],edges:['notification-send','send-provider']};
    case 'sender_retry': return {nodes:['dispatcher'],edges:[]};
    case 'sender_delivered': return {nodes:['provider','dispatcher','notification'],edges:['provider-send','send-notification']};
    case 'worker_receive': return {nodes:['receiver'], edges:['deliver']};
    case 'worker_timeout': return {nodes:['receiver','scoring'], edges:['worker-score']};
    case 'seller_history': return {nodes:['receiver','scoring','cache'],edges:['worker-score','score-cache']};
    case 'worker_score':
      if(data?.decision) return {nodes:['receiver','scoring','mlserver'],edges:['worker-score','score-model']};
      return {nodes:['receiver','scoring'], edges:['worker-score']};
    case 'worker_duplicate': return {nodes:['receiver','processed'], edges:['worker-processed'], group:'worker-tx'};
    case 'worker_claim': return {nodes:['receiver','processed','decision'], edges:['worker-processed','processed-order'], group:'worker-tx'};
    case 'worker_commit':
      if(data?.notification_created===false) return {nodes:['receiver','processed','decision','prediction'], edges:['worker-processed','processed-order','order-prediction'],group:'worker-tx'};
      return {
      nodes:['receiver','processed','decision','prediction','notification'],
      edges:['worker-processed','processed-order','order-prediction','prediction-notification'], group:'worker-tx'
    };
    case 'worker_pause': case 'worker_cut': case 'worker_requeue': case 'worker_ack': return {nodes:['receiver','broker'],edges:['return']};
    case 'client': return {nodes:['client','api'], edges:['client-api']};
    case 'validate': return {nodes:['api'], edges:[]};
    case 'transaction':
      return outcome==='Создание'
        ? {nodes:['key','order','event'], edges:['api-key','key-order','order-event','event-key'], group:'api-tx'}
        : {nodes:['key'], edges:['api-key'], group:'api-tx'};
    case 'response': return {nodes:['response'], edges:[outcome==='Запрос отклонён'?'api-response':'key-response']};
    case 'relay_publish': return {nodes:['sender','broker'],edges:['outbox-relay','publish']};
    case 'relay_mark': return {nodes:['event'],edges:[]};
    case 'send': return {nodes:['sender'], edges:[]};
    case 'publish': return {nodes:['broker'], edges:['publish']};
    case 'receive': case 'redelivery': return {nodes:['receiver'], edges:['deliver']};
    case 'requeue': case 'ack': return {nodes:['broker'], edges:['return']};
  }
}
function renderGraph(history, selected){
  const frames=history?.frames || [];
  const steps=frames.map(frame=>graphStep(frame.step,history.outcome,frame.data));
  graph.querySelector('[data-node=sender]').textContent=frames[selected]?.queue?'Отправитель':'Outbox relay';
  graph.querySelector('[data-node=receiver]').textContent=frames[selected]?.queue?'Получатель':'Worker';
  const visited=new Set(steps.slice(0,selected+1).flatMap(step=>step.edges));
  const active = steps[selected];
  for(const group of graph.querySelectorAll('.db-group')){
    group.classList.toggle('inside',group.id === active?.group);
  }
  if(active){
    const target = active.group ? el(active.group) : graph.querySelector('[data-node="'+active.nodes.at(-1)+'"]');
    const pane = graphPane;
    const scale = graph.getBoundingClientRect().width / graph.offsetWidth;
    const left = graph.getBoundingClientRect().left - pane.getBoundingClientRect().left - pane.clientLeft + pane.scrollLeft + target.offsetLeft * scale, right = left + target.offsetWidth * scale;
    if(left < pane.scrollLeft) pane.scrollLeft = Math.max(0,left - 12);
    else if(right > pane.scrollLeft + pane.clientWidth) pane.scrollLeft = right - pane.clientWidth + 12;
  }
  for(const edge of graph.querySelectorAll('[data-path]')){
    const route=edge.dataset.path;
    const highlight=route==='api-primary' || route==='api-replica' ? active?.edges.includes(route) : visited.has(route);
    edge.classList.toggle('on',!!highlight);
  }
  for(const button of graph.querySelectorAll('button')){
    const matches=steps.map((step,i)=>step.nodes.includes(button.dataset.node)?i:-1).filter(i=>i>=0);
    button.disabled=!matches.length;
    button.setAttribute('aria-pressed',String(matches.includes(selected)));
    const target=matches.find(i=>i>selected) ?? matches[0];
    button.onclick=()=>selectFrame(target);
  }
}
for(const [id,title,x,y] of layout){
  const button=tag('button',title);
  button.type='button';button.dataset.node=id;button.disabled=true;
  button.style.left=x+'px';button.style.top=y+'px';
  graph.append(button);
}
new ResizeObserver(([entry])=>{
  if(!entry.contentRect.width)return;
  const maxZoom=graph.closest('dialog') ? 1.6 : 1.15;
  const scale=Math.min(maxZoom,Math.max(0.85,entry.contentRect.width/graph.offsetWidth));
  graph.style.transform='scale('+scale+')';
  graph.parentElement.style.width=graph.offsetWidth*scale+'px';
  graph.parentElement.style.height=graph.offsetHeight*scale+'px';
}).observe(graphPane);
function saveHistory(){
  try {
    sessionStorage.setItem(historyKey, JSON.stringify(runs));
  } catch {
    el('status').textContent='История этой вкладки слишком велика для сохранения в браузере.';
  }
}
function restoreHistory(){
  let saved, position;
  try {
    saved=JSON.parse(sessionStorage.getItem(historyKey));
    position=JSON.parse(sessionStorage.getItem(positionKey));
  } catch { return false; }
  if(!Array.isArray(saved) || !saved.length) return false;
  runs.push(...saved);
  el('runs').replaceChildren(...runs.map(r=>tag('option',r.title)));
  const [n,i]=position || [];
  if(runs[n]?.frames[i]) selectRun(n,i);
  else selectRun(runs.length-1);
  return true;
}
function showState(state,title){
  setLiveDb(true);
  updateRepeat();
  el('read-comparison').hidden=true;
  renderGraph(null,-1);
  el('runs').replaceChildren(tag('option','Текущее состояние'));
  el('frames').replaceChildren(tag('option','0 · До запроса'));
  el('prev').disabled=true;el('next').disabled=true;el('packet').hidden=true;
  el('description').textContent='Отправь заказ, чтобы пройти по шагам.';
  el('relay-status').textContent='';renderRelayEvents(state);renderPending();renderTables(state);el('context').textContent=title;
}
async function viewerRequest(path, options = {}) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 20000);
  try {
    const response = await fetch(path, {...options, signal: controller.signal});
    const body = await response.json();
    return {ok: response.ok, status: response.status, body};
  } catch (error) {
    if (error.name === 'AbortError') throw new Error('Вьюер не получил ответ за 20 секунд.');
    throw error;
  } finally {
    clearTimeout(timer);
  }
}
async function initialize(){
  busy(true);
  try{
    const orderId=new URLSearchParams(location.search).get('order');
    if(orderId){
      const response=await viewerRequest('/operator/orders/'+encodeURIComponent(orderId)+'/trace');
      if(!response.ok) throw Error(response.body.detail || 'Снимки недоступны');
      const {request,result}=response.body;
      const event=result.final.outbox.find(row=>row.order_id===orderId);
      runs.push({title:'Заказ '+orderId,orderId,outcome:'Создание',pendingEvent:event.id,frames:makeFrames(result,request)});
      el('runs').replaceChildren(tag('option',runs[0].title));
      selectRun(0);
      return;
    }
    if(restoreHistory()) return;
    const response=await viewerRequest('/state');
    if(!response.ok) throw new Error('Не удалось загрузить базу');
    showState(response.body,'');
  }catch(error){el('context').textContent=error.message}
  finally{busy(false)}
}
el('reset').onclick=()=>el('confirm').showModal();
el('cancel').onclick=()=>el('confirm').close();
el('erase').onclick=async()=>{
  busy(true);el('confirm').close();
  try{
    const res=await viewerRequest('/reset',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({confirm:true})});
    if(!res.ok) throw new Error('Сброс не выполнен. Проверь подключение к базе.');
    const state=res.body;
    runs.length=0;run=null;el('runs').replaceChildren();el('frames').replaceChildren();saveHistory();
    el('order-form').reset();newKey();showState(state,'');
    el('status').textContent='База очищена.';
  }catch(error){el('status').textContent=error.message}
  finally{busy(false)}
};
initialize();
function newKey(){
  el('key').value = typeof crypto.randomUUID === 'function'
    ? crypto.randomUUID()
    : Array.from(crypto.getRandomValues(new Uint8Array(16)), b => b.toString(16).padStart(2,'0')).join('');
}
newKey();el('fresh').onclick=newKey;
el('order-form').onsubmit=async event=>{
  event.preventDefault();busy(true);el('status').textContent='Отправляем…';
  try{
    const request={key:el('key').value,body:JSON.parse(el('body').value),cut:el('worker-cut').value};
    const scenario = el('provider-scenario').value;
    if(scenario && request.body?.payload && typeof request.body.payload==='object') request.body.payload.demo_provider=scenario;
    const res=await viewerRequest('/run',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(request)});
    if(!res.ok) throw new Error('Вьюер вернул HTTP '+res.status);
    const result=res.body;
    const outcome=result.status===202?(result.replayed?'Повтор':'Создание'):result.status===409?'Конфликт':'Запрос отклонён';
    const title='Запрос '+(runs.length+1)+' · '+outcome+' · HTTP '+result.status;
    const pendingEvent=outcome==='Создание'
      ? result.final.outbox.find(row=>row.order_id===result.response.order_id)?.id : null;
    runs.push({title,outcome,pendingEvent,orderId:result.response.order_id,frames:makeFrames(result,request)});
    el('runs').replaceChildren(...runs.map(r=>tag('option',r.title)));el('result').hidden=false;selectRun(runs.length-1);saveHistory();
    el('frames').focus();
    el('result').scrollIntoView({block:'nearest'});
  }catch(error){el('status').textContent=error instanceof SyntaxError?'Проверь синтаксис JSON.':error.message}
  finally{busy(false)}
};

async function refreshBrokerMetrics(){
  let metrics;
  try {
    const response=await viewerRequest('/queue/metrics');
    if(response.ok) metrics=response.body;
  } catch {}
  const number=new Intl.NumberFormat('ru-RU',{maximumFractionDigits:2});
  for(const cell of document.querySelectorAll('[data-metric]')){
    const value=metrics?.[cell.dataset.metric];
    cell.textContent=value==null?'—':number.format(value);
  }
  el('metrics-status').textContent=metrics?'':'Нет данных мониторинга RabbitMQ';
  setTimeout(refreshBrokerMetrics,5000);
}
refreshBrokerMetrics();

function watchRedis(store, prefix){
  let previous;
  async function refresh(){
    const rows=el(prefix+'-keys'), status=el(prefix+'-status');
    try{
      const response=await viewerRequest('/redis/overview/'+store);
      if(!response.ok) throw new Error();
      const data=response.body;
      if(!data.configured) return;
      const now=performance.now();
      const rate=previous && data.get_calls>=previous.calls
        ? ((data.get_calls-previous.calls)*1000/(now-previous.time)).toLocaleString('ru-RU',{maximumFractionDigits:1})
        : '…';
      previous={calls:data.get_calls,time:now};
      status.textContent='Ключей: '+data.size;
      if(store==='olist') status.textContent+=' · GET/с всего Redis: '+rate+' · Всего GET: '+data.get_calls;
      rows.replaceChildren(...data.keys.map(({key,ttl})=>{
        const row=tag('tr');
        row.append(tag('td',key),tag('td',ttl===-1?'Без срока':String(ttl)));
        return row;
      }));
    }catch{
      previous=null;
      rows.replaceChildren();
      status.textContent='Redis недоступен';
    }
    setTimeout(refresh,2000);
  }
  refresh();
}
watchRedis('cache','cache');
watchRedis('olist','olist');

el('expand-graph').onclick=()=>el('graph-dialog').showModal();
el('graph-dialog').addEventListener('close',()=>el('graph-home').append(graphPane));
el('expand-graph').addEventListener('click',()=>el('graph-dialog').append(graphPane));
el('close-graph').onclick=()=>el('graph-dialog').close();

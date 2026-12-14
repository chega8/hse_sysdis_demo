const byId=id=>document.getElementById(id);
const node=(tag,text)=>Object.assign(document.createElement(tag),{textContent:text});
const labels={created:'В очереди',scoring:'На оценке',approved:'Обычная обработка',check_shipment:'Проверить отгрузку',failed:'Ошибка'};
const delivered={pending:'Ожидает отправки',delivered:'Доставлен в ящик',failed:'Ошибка доставки'};
const percent=value=>value==null?'—':(100*value).toLocaleString('ru-RU',{maximumFractionDigits:2})+'%';
const date=value=>value.slice(0,10).split('-').reverse().join('.');
let review=false, selected=null, rows=[], generation=0, key;
function details(values){
  const dl=document.createElement('dl');
  for(const [name,value] of values) dl.append(node('dt',name),node('dd',value));
  return dl;
}
function showCard(order){
  const card=byId('card'); card.replaceChildren();
  if(!order){card.append(node('p','Выберите заказ в списке.'));return;}
  const d=order.delivery;
  card.append(node('h2','Заказ '+order.id.slice(-8)),node('span',labels[order.status]));
  card.lastChild.className='decision'+(order.status==='check_shipment'?' review':'');
  card.append(details([['Риск опоздания',percent(order.score)],['Порог проверки',percent(order.decision_threshold)],
    ['Продавец',d.seller_id],['Маршрут',d.seller_state+' → '+d.customer_state],
    ['Срок доставки',date(d.estimated_delivery_date)],['Позиций',d.items.length],
    ['Запрос продавцу',delivered[order.notification_status] || (order.status==='approved'?'Не требуется':'—')]]));
  if(order.features){
    const more=document.createElement('details');more.append(node('summary','Модель и признаки'),
      details([['model_version',order.model_version],...Object.entries(order.features),['fallback_used',String(order.fallback_used)]]));
    card.append(more);
  }
  if(order.notification_status==='delivered'){
    const line=node('p',''), link=node('a','Открыть уведомление →');
    link.href='/inbox?id='+encodeURIComponent(order.notification_id);
    line.append(link);card.append(line);
  }
  if(order.tracked){
    const link=node('a','Как обработан заказ →');link.href='/snapshots?order='+order.id;card.append(link);
  }
}
function render(){
  const tbody=document.querySelector('#list tbody');tbody.replaceChildren();
  for(const order of rows){
    const tr=tbody.insertRow();tr.classList.toggle('selected',order.id===selected);
    const button=node('button',order.id.slice(-8));button.title=order.id;tr.insertCell().append(button);
    tr.onclick=()=>{selected=order.id;render();};
    for(const text of [date(order.delivery.purchased_at), order.delivery.seller_id.slice(0,10), date(order.delivery.estimated_delivery_date),percent(order.score),labels[order.status]]) tr.insertCell().textContent=text;
  }
  byId('empty').textContent=rows.length?'':review?'Заказов для проверки нет.':'Заказов пока нет.';
  showCard(rows.find(o=>o.id===selected));
}
let previous='';
async function refresh(){
  const current=++generation;
  try{
    const response=await fetch('/operator/orders?review='+review);
    if(!response.ok) throw Error('Не удалось загрузить заказы.');
    const data=await response.json();
    if(current!==generation)return;
    const value=JSON.stringify(data);
    if(value!==previous){
      previous=value;rows=data;
      if(!rows.some(o=>o.id===selected))selected=rows[0]?.id;
      render();
    }
    byId('error').textContent='';
  }catch(error){if(current===generation)byId('error').textContent=error.message;}
}
function filter(value){
  review=value;previous='';
  byId('all').setAttribute('aria-pressed',String(!value));
  byId('review').setAttribute('aria-pressed',String(value));refresh();
}
byId('review').onclick=()=>filter(true);byId('all').onclick=()=>filter(false);
byId('create').onclick=()=>{
  byId('form').reset();key=crypto.randomUUID();byId('form-error').textContent='';byId('dialog').showModal();
};
byId('cancel').onclick=()=>byId('dialog').close();
byId('example').onchange=e=>{
  const long=e.target.value==='long';
  byId('promise').value=long?'2018-04-23':'2018-02-25';byId('destination').value=long?'SP':'RJ';
};
byId('randomize').onclick=async()=>{
  byId('randomize').disabled=true;
  try{
    const response=await fetch('/operator/example',{cache:'no-store'});
    if(!response.ok)throw Error('Не удалось получить пример.');
    const d=await response.json();
    const values={example:'random',seller:d.seller_id,purchase:d.purchased_at.slice(0,10),promise:d.estimated_delivery_date,
      origin:d.seller_state,destination:d.customer_state,count:d.items.length,price:d.items[0].price,freight:d.items[0].freight_value};
    for(const [id,value] of Object.entries(values))byId(id).value=value;
    byId('form-error').textContent='';
  }catch(error){byId('form-error').textContent=error.message;}
  finally{byId('randomize').disabled=false;}
};
byId('form').onsubmit=async e=>{
  e.preventDefault();byId('submit').disabled=true;
  const delivery={seller_id:byId('seller').value,purchased_at:byId('purchase').value+'T12:00:00',
    estimated_delivery_date:byId('promise').value,seller_state:byId('origin').value,customer_state:byId('destination').value,
    items:Array.from({length:Number(byId('count').value)},()=>({price:byId('price').value,freight_value:byId('freight').value}))};
  try{
    const response=await fetch('/run',{method:'POST',headers:{'Content-Type':'application/json'},
      body:JSON.stringify({key,body:{user_id:'olist-demo',payload:{delivery}}})});
    const result=await response.json();
    if(result.status!==202)throw Error('Заказ не принят: '+JSON.stringify(result.response?.detail || result.detail || response.status));
    selected=result.response.order_id;byId('dialog').close();filter(false);
  }catch(error){byId('form-error').textContent=error.message;}
  finally{byId('submit').disabled=false;}
};
if(['#queue','#traffic','#redis'].includes(location.hash))location.replace('/snapshots'+location.hash);
else {refresh();setInterval(refresh,2000);}

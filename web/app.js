let token=localStorage.getItem('orq_token')||'';
const esc=s=>String(s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
async function api(path,opts={}){const r=await fetch(path,{...opts,headers:{'Content-Type':'application/json',Authorization:'Bearer '+token}});
 const d=await r.json(); if(!r.ok) throw new Error(d.error||r.status); return d;}
async function login(){try{const d=await api('/api/login',{method:'POST',body:JSON.stringify({username:u.value,password:p.value})});
 token=d.token;localStorage.setItem('orq_token',token);load();}catch(e){loginmsg.textContent=e.message;}}
async function load(){const o=await api('/api/overview');document.getElementById('app').hidden=false;
 const k=o.kpis;cards.innerHTML=[['Casos',k.cases],['Eventos',k.events],['Mediana (h)',k.median_hours],['Custo/caso R$',k.mean_cost_per_case],
 ['First-pass yield',(k.first_pass_yield*100).toFixed(1)+'%'],['Qualidade dados',o.quality.score],['Tarefas abertas',o.tasks_open]]
 .map(([t,v])=>`<div class="card"><span>${esc(t)}</span><b>${esc(v)}</b></div>`).join('');
 bottlenecks.innerHTML='<table><tr><th>De</th><th>Para</th><th>Vezes</th><th>Mediana h</th></tr>'+
 o.discovery.bottlenecks.map(b=>`<tr><td>${esc(b.from)}</td><td>${esc(b.to)}</td><td>${b.count}</td><td>${b.median_hours}</td></tr>`).join('')+'</table>';
 draw(o.discovery.bottlenecks);
 quality.textContent=JSON.stringify({qualidade:o.quality,conformidade:{fitness:o.conformance.fitness,violacoes:o.conformance.violation_count}},null,2);
 actions.innerHTML=o.actions.length?o.actions.map(a=>`<p>#${a.id} ${esc(a.title)} — <b>${esc(a.status)}</b>
 ${a.status==='proposed'?`<button onclick="act(${a.id},'approve')">Aprovar</button><button onclick="act(${a.id},'reject')">Rejeitar</button>`:''}
 ${a.status==='approved'?`<button onclick="act(${a.id},'apply')">Aplicar (simulado)</button>`:''}</p>`).join(''):'Nenhuma ação ainda.';
 audit.textContent=JSON.stringify(o.audit,null,2);}
function draw(bs){const c=chart.getContext('2d');c.clearRect(0,0,900,220);const m=Math.max(...bs.map(b=>b.median_hours),1);
 bs.slice(0,6).forEach((b,i)=>{c.fillStyle='#2f7cf6';c.fillRect(10,10+i*34,700*b.median_hours/m,22);
 c.fillStyle='#fff';c.fillText(`${b.from} → ${b.to} (${b.median_hours}h)`,16,26+i*34);});}
async function rag(){ragout.textContent=JSON.stringify(await api('/api/rag',{method:'POST',body:JSON.stringify({query:q.value})}),null,2);}
async function agent(){agentout.textContent=JSON.stringify(await api('/api/agent/propose',{method:'POST',body:'{}'}),null,2);load();}
async function act(id,verb){await api(`/api/actions/${id}/${verb}`,{method:'POST',body:'{}'});load();}
async function sim(){simout.textContent=JSON.stringify(await api('/api/simulate',{method:'POST',body:JSON.stringify({reduction:.3})}),null,2);}
if(token) load().catch(()=>{});

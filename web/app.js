{
const $ = s => document.querySelector(s);
const esc = s => String(s).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const J = v => JSON.stringify(v, null, 2);
const TYPES = ['S','N','B','BOOL','NULL','M','L','SS','NS','BS'];
const isAV = v => v && typeof v === 'object' && !Array.isArray(v) && Object.keys(v).length === 1 && TYPES.includes(Object.keys(v)[0]);
const marshal = v => {
  if (v === null) return {NULL: true};
  if (typeof v === 'string') return {S: v};
  if (typeof v === 'number') return {N: String(v)};
  if (typeof v === 'boolean') return {BOOL: v};
  if (Array.isArray(v)) return {L: v.map(marshal)};
  if (typeof v === 'object') return {M: mapObj(v, marshal)};
  throw new Error('Unsupported value: ' + v);
};
const unmarshal = av => {
  const [t, x] = Object.entries(av)[0];
  if (t === 'N') return String(Number(x)) === x ? Number(x) : x;
  if (t === 'NS') return x.map(n => String(Number(n)) === n ? Number(n) : n);
  if (t === 'NULL') return null;
  if (t === 'L') return x.map(unmarshal);
  if (t === 'M') return mapObj(x, unmarshal);
  return x;
};
const mapObj = (o, f) => Object.fromEntries(Object.entries(o).map(([k, v]) => [k, f(v)]));
const valuesIn = o => mapObj(o, v => isAV(v) ? v : marshal(v));
const KEY = 'minidyn-playground-v1';

/* ---------- engine ---------- */
const MUT = new Set(['CreateTable','DeleteTable','UpdateTable','PutItem','DeleteItem','UpdateItem','BatchWriteItem','TransactWriteItems']);
const OPS = ['CreateTable','DescribeTable','ListTables','UpdateTable','DeleteTable','PutItem','GetItem','UpdateItem','DeleteItem','Query','Scan','BatchGetItem','BatchWriteItem','TransactGetItems','TransactWriteItems'];
const log = [];
let lastMs = null, saveTimer = null, engineInfo = '';
function call(op, body, quiet) {
  const t0 = performance.now();
  let r;
  try { r = globalThis.minidynHandle('DynamoDB_20120810.' + op, JSON.stringify(body)); }
  catch (e) { r = {status: 500, body: JSON.stringify({__type: 'EngineError', message: 'The WebAssembly engine stopped (' + e.message + '). Reload the page.'})}; }
  const ms = performance.now() - t0;
  let out;
  try { out = JSON.parse(r.body || '{}'); } catch { out = {__type: 'BadResponse', message: String(r.body)}; }
  const status = r.status;
  if (!quiet) {
    lastMs = ms;
    log.unshift({op, body, status, out, ms, at: new Date()});
    if (log.length > 200) log.pop();
    if (st.view === 'table' && st.tab === 'log') renderPane();
    renderTabs(); renderStats();
  }
  if (status !== 200) {
    const e = new Error(out.message || out.Message || 'HTTP ' + status);
    e.type = String(out.__type || 'Error').split('#').pop();
    e.status = status; e.out = out;
    throw e;
  }
  if (MUT.has(op)) scheduleSave();
  return out;
}

function listTables() {
  const names = []; let start;
  do {
    const o = call('ListTables', start ? {ExclusiveStartTableName: start} : {}, true);
    names.push(...(o.TableNames || []));
    start = o.LastEvaluatedTableName;
  } while (start);
  return names;
}
function scanAll(t) {
  const items = []; let k;
  do {
    const o = call('Scan', k ? {TableName: t, ExclusiveStartKey: k} : {TableName: t}, true);
    items.push(...(o.Items || []));
    k = o.LastEvaluatedKey;
  } while (k);
  return items;
}
function toCreate(d) {
  const prov = d.BillingModeSummary?.BillingMode !== 'PAY_PER_REQUEST';
  const pt = x => ({ReadCapacityUnits: x?.ReadCapacityUnits || 1, WriteCapacityUnits: x?.WriteCapacityUnits || 1});
  const c = {TableName: d.TableName, AttributeDefinitions: d.AttributeDefinitions, KeySchema: d.KeySchema, BillingMode: prov ? 'PROVISIONED' : 'PAY_PER_REQUEST'};
  if (prov) c.ProvisionedThroughput = pt(d.ProvisionedThroughput);
  if (d.GlobalSecondaryIndexes?.length) c.GlobalSecondaryIndexes = d.GlobalSecondaryIndexes.map(g => ({IndexName: g.IndexName, KeySchema: g.KeySchema, Projection: g.Projection, ...(prov ? {ProvisionedThroughput: pt(g.ProvisionedThroughput)} : {})}));
  if (d.LocalSecondaryIndexes?.length) c.LocalSecondaryIndexes = d.LocalSecondaryIndexes.map(l => ({IndexName: l.IndexName, KeySchema: l.KeySchema, Projection: l.Projection}));
  if (d.DeletionProtectionEnabled) c.DeletionProtectionEnabled = true;
  return c;
}
function snapshot() {
  return {format: 'minidyn-playground', version: 1, tables: listTables().map(n => ({create: toCreate(call('DescribeTable', {TableName: n}, true).Table), items: scanAll(n)}))};
}
// restore replaces every table with those of snap, all or nothing: when a table or an item of
// snap fails, the tables as they were come back and the error is thrown.
function restore(snap) {
  if (!snap || !Array.isArray(snap.tables)) throw new Error('Expected {"tables": [{"create": {...}, "items": [...]}]}');
  const prev = snapshot();
  try { load(snap); } catch (e) { load(prev); throw e; }
}
function load(snap) {
  for (const n of listTables()) {
    if (call('DescribeTable', {TableName: n}, true).Table.DeletionProtectionEnabled) call('UpdateTable', {TableName: n, DeletionProtectionEnabled: false}, true);
    call('DeleteTable', {TableName: n}, true);
  }
  for (const t of snap.tables) {
    call('CreateTable', t.create, true);
    const items = t.items || [];
    for (let i = 0; i < items.length; i += 25)
      call('BatchWriteItem', {RequestItems: {[t.create.TableName]: items.slice(i, i + 25).map(Item => ({PutRequest: {Item}}))}}, true);
  }
}
function scheduleSave() {
  clearTimeout(saveTimer);
  saveTimer = setTimeout(() => { try { localStorage.setItem(KEY, JSON.stringify(snapshot())); } catch {} }, 300);
}

/* ---------- sample data ---------- */
const S = (o, sets) => { const it = mapObj(o, marshal); for (const [k, v] of Object.entries(sets || {})) it[k] = v; return it; };
const line = (sku, qty) => ({Sku: sku, Qty: qty});
const orders = [
  ['C-1001','2025-12-18T10:04Z','O-5120','DELIVERED',64.9,'Bogotá',[line('SKU-CB-05',2),line('SKU-HD-03',1)]],
  ['C-1001','2026-03-02T16:40Z','O-5288','DELIVERED',129,'Bogotá',[line('SKU-KB-01',1),line('SKU-MS-02',1)],['gift']],
  ['C-1001','2026-11-28T09:12Z','O-5731','SHIPPED',42.5,'Bogotá',[line('SKU-HD-03',1)]],
  ['C-1002','2026-02-14T19:55Z','O-5240','DELIVERED',210.75,'Medellín',[line('SKU-MN-04',1)],['gift','priority'],true],
  ['C-1002','2026-08-09T12:30Z','O-5502','CANCELLED',18,'Medellín',[line('SKU-CB-05',2)]],
  ['C-1002','2026-11-30T08:05Z','O-5744','PENDING',156.2,'Medellín',[line('SKU-KB-01',1),line('SKU-LS-06',2)],['priority']],
  ['C-1003','2026-05-21T14:10Z','O-5390','DELIVERED',89.99,'Lima',[line('SKU-KB-01',1)]],
  ['C-1003','2026-11-25T21:47Z','O-5702','SHIPPED',315,'Lima',[line('SKU-MN-04',1)],['gift']],
  ['C-1004','2026-07-04T11:00Z','O-5466','DELIVERED',23.4,'Mexico City',[line('SKU-MS-02',1)]],
  ['C-1004','2026-10-31T18:22Z','O-5650','SHIPPED',77.1,'Mexico City',[line('SKU-LS-06',1),line('SKU-CB-05',5)]],
  ['C-1004','2026-12-01T07:58Z','O-5760','PENDING',49,'Mexico City',[line('SKU-MS-02',2)]],
  ['C-1005','2026-09-15T13:13Z','O-5588','DELIVERED',132.6,'Santiago',[line('SKU-HD-03',1),line('SKU-KB-01',1)]],
].map(([c,d,id,s,t,city,items,tags,gift]) => S({CustomerId:c, OrderDate:d, OrderId:id, Status:s, Total:t, ShipCity:city, Items:items, ...(gift ? {GiftWrap:true} : {})}, tags ? {Tags:{SS:tags}} : null));
const products = [
  ['SKU-KB-01','Mechanical keyboard','Peripherals',89.99,14,['Black','White']],
  ['SKU-MS-02','Wireless mouse','Peripherals',24.5,3,['Black']],
  ['SKU-HD-03','USB-C hub, 7 ports','Accessories',42.5,0],
  ['SKU-MN-04','27-inch monitor','Displays',315,6],
  ['SKU-CB-05','Braided USB-C cable, 2 m','Accessories',9,120,['Black','Red','Blue']],
  ['SKU-LS-06','Aluminium laptop stand','Accessories',32.1,8,['Silver','Space gray']],
].map(([sku,name,cat,price,stock,colors]) => S({Sku:sku, Name:name, Category:cat, Price:price, Stock:stock}, colors ? {Colors:{SS:colors}} : null));
const attr = (n, t) => ({AttributeName: n, AttributeType: t});
const ks = (h, r) => [{AttributeName: h, KeyType: 'HASH'}, ...(r ? [{AttributeName: r, KeyType: 'RANGE'}] : [])];
const SAMPLE = {tables: [
  {create: {TableName: 'Orders', BillingMode: 'PAY_PER_REQUEST', AttributeDefinitions: [attr('CustomerId','S'), attr('OrderDate','S'), attr('Status','S')], KeySchema: ks('CustomerId','OrderDate'),
    GlobalSecondaryIndexes: [{IndexName: 'StatusIndex', KeySchema: ks('Status','OrderDate'), Projection: {ProjectionType: 'ALL'}}]}, items: orders},
  {create: {TableName: 'Products', BillingMode: 'PAY_PER_REQUEST', AttributeDefinitions: [attr('Sku','S')], KeySchema: ks('Sku')}, items: products},
]};
const PRESETS = {
  Orders: [
    {label: 'One customer, 2026', mode: 'Query', kce: 'CustomerId = :c AND begins_with(OrderDate, :y)', vals: {':c': 'C-1001', ':y': '2026-'}},
    {label: 'Orders over 100', mode: 'Query', kce: 'CustomerId = :c', filter: '#t > :min', names: {'#t': 'Total'}, vals: {':c': 'C-1002', ':min': 100}},
    {label: 'Shipped, newest first', mode: 'Query', index: 'StatusIndex', kce: '#s = :s', names: {'#s': 'Status'}, vals: {':s': 'SHIPPED'}, fwd: false},
    {label: 'Gift orders (Scan)', mode: 'Scan', filter: 'contains(Tags, :t)', proj: 'CustomerId, OrderId, #t, Tags', names: {'#t': 'Total'}, vals: {':t': 'gift'}},
    {label: 'Error: reserved word', bad: true, mode: 'Query', index: 'StatusIndex', kce: 'Status = :s', vals: {':s': 'SHIPPED'}},
    {label: 'Error: syntax', bad: true, mode: 'Query', kce: 'CustomerId = :c AND', vals: {':c': 'C-1001'}},
  ],
  Products: [
    {label: 'Low stock', mode: 'Scan', filter: 'Stock < :n', proj: 'Sku, #nm, Stock', names: {'#nm': 'Name'}, vals: {':n': 5}},
    {label: 'Comes in black', mode: 'Scan', filter: 'contains(Colors, :c)', vals: {':c': 'Black'}},
    {label: 'One product', mode: 'Query', kce: 'Sku = :s', vals: {':s': 'SKU-MN-04'}},
    {label: 'Error: unused value', bad: true, mode: 'Scan', filter: 'Price > :p', vals: {':p': 50, ':x': 1}},
  ],
};

/* ---------- state ---------- */
const st = {view: 'empty', tables: [], counts: {}, table: null, desc: null, tab: 'items', pages: [undefined], page: 0, items: [], lek: null, itemsErr: null, edit: null, q: null, qres: null, con: {op: 'Query', body: '', res: null}};
const keyNames = d => (d?.KeySchema || []).map(k => k.AttributeName);
function refreshTables() {
  st.tables = listTables();
  st.counts = {};
  for (const n of st.tables) { try { st.counts[n] = call('DescribeTable', {TableName: n}, true).Table.ItemCount; } catch {} }
  renderSide(); renderStats();
}
function selectTable(n) {
  st.table = n; st.view = 'table'; st.pages = [undefined]; st.page = 0; st.edit = null; st.qres = null;
  st.desc = call('DescribeTable', {TableName: n}, true).Table;
  const p = PRESETS[n]?.[0];
  st.q = blankQuery(); if (p) applyPreset(p, false);
  st.con.body = J(template(st.con.op));
  loadItems(); renderSide(); renderWork();
}
function loadItems() {
  st.itemsErr = null;
  try {
    const o = call('Scan', {TableName: st.table, Limit: 25, ...(st.pages[st.page] ? {ExclusiveStartKey: st.pages[st.page]} : {})});
    st.items = o.Items || []; st.lek = o.LastEvaluatedKey || null;
  } catch (e) { st.items = []; st.lek = null; st.itemsErr = e; }
}
function afterWrite() {
  refreshTables();
  if (st.table && !st.tables.includes(st.table)) { st.table = null; st.view = st.tables.length ? 'table' : 'empty'; if (st.tables.length) return selectTable(st.tables[0]); return renderWork(); }
  if (st.table) { st.desc = call('DescribeTable', {TableName: st.table}, true).Table; loadItems(); }
}

/* ---------- rendering ---------- */
function renderStats() {
  $('#stEngine').textContent = engineInfo || '…';
  $('#stTables').textContent = st.tables.length;
  $('#stItems').textContent = Object.values(st.counts).reduce((a, b) => a + b, 0);
  $('#stLast').textContent = lastMs == null ? '–' : (lastMs < 1 ? lastMs.toFixed(2) : lastMs.toFixed(1)) + ' ms';
}
function renderSide() {
  $('#tableList').innerHTML = st.tables.map(n => `<li><button data-table="${esc(n)}" aria-current="${n === st.table && st.view === 'table'}"><span>${esc(n)}</span><small>${st.counts[n] ?? ''} items</small></button></li>`).join('') || '<li class="note">No tables yet.</li>';
}
function cellText(av) {
  const [t, x] = Object.entries(av)[0];
  if (t === 'S' || t === 'N') return x;
  if (t === 'BOOL') return String(x);
  if (t === 'NULL') return 'null';
  if (t === 'B') { const n = Math.floor(x.replace(/=+$/, '').length * 3 / 4); return '<' + n + (n === 1 ? ' byte>' : ' bytes>'); }
  if (t === 'SS' || t === 'NS') return '{' + x.join(', ') + '}';
  if (t === 'BS') return '{' + x.length + ' binary values}';
  return JSON.stringify(unmarshal(av));
}
function gridHTML(items, keys, selectable) {
  if (!items.length) return '<div class="scroll"><div class="empty">No items.</div></div>';
  const seen = new Map();
  for (const it of items) for (const k of Object.keys(it)) seen.set(k, (seen.get(k) || 0) + 1);
  const cols = [...keys.filter(k => seen.has(k)), ...[...seen.keys()].filter(k => !keys.includes(k)).sort((a, b) => seen.get(b) - seen.get(a) || a.localeCompare(b))];
  const head = cols.map(c => `<th class="${keys.includes(c) ? 'key' : ''}">${esc(c)}</th>`).join('');
  const rows = items.map((it, i) => `<tr data-i="${i}" class="${selectable && st.edit?.index === i ? 'sel' : ''}">${cols.map(c => {
    if (!it[c]) return '<td></td>';
    const txt = cellText(it[c]);
    return `<td title="${esc(txt)}"><span class="ty">${esc(Object.keys(it[c])[0])}</span>${esc(txt)}</td>`;
  }).join('')}</tr>`).join('');
  return `<div class="scroll"><table class="grid"><thead><tr>${head}</tr></thead><tbody>${rows}</tbody></table></div>`;
}
const errHTML = e => e ? `<div class="errbox" role="alert"><b>${esc(e.type || 'Error')}</b>${esc(e.message)}</div>` : '';
const TABS = [['items', 'Items'], ['query', 'Query & scan'], ['table', 'Table'], ['console', 'Console'], ['log', 'Log']];
function renderTabs() {
  const t = $('#tabs'); if (!t) return;
  t.innerHTML = TABS.map(([id, label]) => `<button role="tab" data-tab="${id}" aria-selected="${st.tab === id}">${label}${id === 'log' && log.length ? ' (' + log.length + ')' : ''}</button>`).join('');
}
function renderWork() {
  const w = $('#work');
  if (st.view === 'create') { w.innerHTML = createHTML(); updateCreatePreview(); return; }
  if (st.view === 'io') { w.innerHTML = ioHTML(); return; }
  if (st.view === 'empty' || !st.table) { w.innerHTML = '<div class="empty">No tables. Create one, or reset to the sample data.</div>'; return; }
  w.innerHTML = '<nav class="tabs" id="tabs" role="tablist"></nav><div class="pane" id="pane"></div>';
  renderTabs(); renderPane();
}
function renderPane() {
  const p = $('#pane'); if (!p) return;
  p.innerHTML = ({items: itemsHTML, query: queryHTML, table: tableHTML, console: consoleHTML, log: logHTML})[st.tab]();
  if (st.tab === 'query') updateQueryPreview();
}

function itemsHTML() {
  const pg = st.page + 1;
  return `<div class="bar"><h2><code>${esc(st.table)}</code></h2>
    <div class="btns"><span class="crumb">Scan, 25 per page, page ${pg}</span>
    <button data-act="prev" ${st.page ? '' : 'disabled'}>Previous</button><button data-act="next" ${st.lek ? '' : 'disabled'}>Next</button>
    <button class="primary" data-act="newItem">New item</button></div></div>
    ${st.edit ? editorHTML() : ''}${errHTML(st.itemsErr)}${gridHTML(st.items, keyNames(st.desc), true)}
    <p class="hint">Click a row to edit it. Saving sends PutItem; deleting sends DeleteItem.</p>`;
}
function editorHTML() {
  const e = st.edit;
  return `<div class="card"><div class="bar"><h3>${e.index == null ? 'New item' : 'Edit item'}</h3>
    <div class="seg"><button data-mode="ddb" aria-pressed="${e.mode === 'ddb'}">DynamoDB JSON</button><button data-mode="plain" aria-pressed="${e.mode === 'plain'}">Plain JSON</button></div></div>
    <textarea id="edText" rows="12" spellcheck="false">${esc(e.text)}</textarea>
    ${e.mode === 'plain' ? '<p class="hint">Plain JSON has no sets and no binary; numbers beyond 15 digits stay strings. Use DynamoDB JSON for those.</p>' : ''}
    ${errHTML(e.err)}
    <div class="btns" style="margin-top:10px"><button class="primary" data-act="save">Save</button>
    ${e.index == null ? '' : `<button class="danger" data-act="del">${e.confirmDel ? 'Confirm delete' : 'Delete'}</button>`}
    <button data-act="cancel">Cancel</button></div></div>`;
}
function readEditor() {
  const e = st.edit; e.text = $('#edText').value;
  const v = JSON.parse(e.text);
  return e.mode === 'ddb' ? v : mapObj(v, marshal);
}
function newItemTemplate() {
  const defs = Object.fromEntries((st.desc.AttributeDefinitions || []).map(a => [a.AttributeName, a.AttributeType]));
  const it = {};
  for (const k of keyNames(st.desc)) it[k] = {[defs[k]]: defs[k] === 'N' ? '1' : defs[k] === 'B' ? 'AA==' : 'new-' + k.toLowerCase()};
  it.Note = {S: 'Edit me'};
  return it;
}

function blankQuery() { return {mode: 'Scan', index: '', kce: '', filter: '', proj: '', names: '', vals: '', limit: '', fwd: true}; }
function applyPreset(p, run) {
  st.q = {mode: p.mode, index: p.index || '', kce: p.kce || '', filter: p.filter || '', proj: p.proj || '', names: p.names ? J(p.names) : '', vals: p.vals ? J(p.vals) : '', limit: '', fwd: p.fwd !== false};
  st.qres = null;
  if (run) runQuery();
}
function buildQuery() {
  const q = st.q, r = {TableName: st.table};
  if (q.index) r.IndexName = q.index;
  if (q.mode === 'Query') r.KeyConditionExpression = q.kce;
  if (q.filter.trim()) r.FilterExpression = q.filter;
  if (q.proj.trim()) r.ProjectionExpression = q.proj;
  if (q.names.trim()) { try { r.ExpressionAttributeNames = JSON.parse(q.names); } catch (e) { throw Object.assign(new Error('Names are not valid JSON: ' + e.message), {type: 'Input'}); } }
  if (q.vals.trim()) { try { r.ExpressionAttributeValues = valuesIn(JSON.parse(q.vals)); } catch (e) { throw Object.assign(new Error('Values are not valid JSON: ' + e.message), {type: 'Input'}); } }
  if (q.limit) r.Limit = Number(q.limit);
  if (q.mode === 'Query' && !q.fwd) r.ScanIndexForward = false;
  r.ReturnConsumedCapacity = 'TOTAL';
  return r;
}
function updateQueryPreview() {
  const pre = $('#qPreview'); if (!pre) return;
  try { pre.textContent = J(buildQuery()); } catch (e) { pre.textContent = e.message; }
}
function runQuery(startKey) {
  let req;
  try { req = buildQuery(); if (startKey) req.ExclusiveStartKey = startKey; }
  catch (e) { st.qres = {err: e}; return renderPane(); }
  try { st.qres = {out: call(st.q.mode, req), req, ms: lastMs}; } catch (e) { st.qres = {err: e, req}; }
  renderPane();
}
function queryHTML() {
  const q = st.q, idx = [...(st.desc.GlobalSecondaryIndexes || []).map(g => [g.IndexName, 'GSI']), ...(st.desc.LocalSecondaryIndexes || []).map(l => [l.IndexName, 'LSI'])];
  const presets = PRESETS[st.table] || [];
  const r = st.qres;
  const keys = q.index ? ([...(st.desc.GlobalSecondaryIndexes || []), ...(st.desc.LocalSecondaryIndexes || [])].find(i => i.IndexName === q.index)?.KeySchema || []).map(k => k.AttributeName) : keyNames(st.desc);
  let result = '';
  if (r?.err) result = errHTML(r.err);
  else if (r?.out) {
    const o = r.out;
    result = `<div class="summary"><span>Count <b>${o.Count}</b></span><span>Scanned <b>${o.ScannedCount}</b></span><span>Capacity <b>${o.ConsumedCapacity?.CapacityUnits ?? '–'}</b> RCU</span><span>Time <b>${r.ms.toFixed(2)}</b> ms</span>
      ${o.LastEvaluatedKey ? '<button data-act="qmore">Next page</button>' : ''}</div>${gridHTML(o.Items || [], keys, false)}`;
  }
  return `${presets.length ? `<div class="chips">${presets.map((p, i) => `<button data-preset="${i}" class="${p.bad ? 'bad' : ''}">${esc(p.label)}</button>`).join('')}</div>` : ''}
  <div class="qgrid"><div class="form">
    <div class="wide btns"><div class="seg"><button data-qmode="Query" aria-pressed="${q.mode === 'Query'}">Query</button><button data-qmode="Scan" aria-pressed="${q.mode === 'Scan'}">Scan</button></div>
      <select id="q-index" aria-label="Index" style="width:auto"><option value="">Table: ${esc(keyNames(st.desc).join(', '))}</option>${idx.map(([n, t]) => `<option value="${esc(n)}" ${q.index === n ? 'selected' : ''}>${t}: ${esc(n)}</option>`).join('')}</select></div>
    ${q.mode === 'Query' ? `<label class="wide">Key condition<input id="q-kce" value="${esc(q.kce)}" spellcheck="false"></label>` : ''}
    <label class="wide">Filter<input id="q-filter" value="${esc(q.filter)}" spellcheck="false" placeholder="optional"></label>
    <label class="wide">Projection<input id="q-proj" value="${esc(q.proj)}" spellcheck="false" placeholder="optional, e.g. OrderId, ShipCity"></label>
    <label>Names<textarea id="q-names" rows="4" spellcheck="false" placeholder='{"#s": "Status"}'>${esc(q.names)}</textarea></label>
    <label>Values<textarea id="q-vals" rows="4" spellcheck="false" placeholder='{":c": "C-1001"}'>${esc(q.vals)}</textarea></label>
    <label>Limit<input id="q-limit" type="number" min="1" value="${esc(q.limit)}" placeholder="none"></label>
    ${q.mode === 'Query' ? `<label class="check" style="align-self:end"><input id="q-fwd" type="checkbox" ${q.fwd ? 'checked' : ''}> Ascending sort key</label>` : '<span></span>'}
    <div class="wide btns"><button class="primary" data-act="qrun">Run ${q.mode}</button><span class="crumb">Values take plain JSON or DynamoDB JSON.</span></div>
  </div>
  <div><h4 class="crumb" style="margin:0 0 4px">Request sent to minidyn</h4><pre id="qPreview"></pre></div></div>
  ${result}`;
}

function tableHTML() {
  const d = st.desc;
  const idx = [...(d.GlobalSecondaryIndexes || []).map(i => ['GSI', i]), ...(d.LocalSecondaryIndexes || []).map(i => ['LSI', i])];
  const keyStr = k => k.map(x => `${x.AttributeName} (${x.KeyType === 'HASH' ? 'partition' : 'sort'})`).join(', ');
  return `<div class="bar"><h2><code>${esc(d.TableName)}</code></h2><button class="danger" data-act="dropTable">${st.confirmDrop ? 'Confirm: delete table and items' : 'Delete table'}</button></div>
  <dl class="facts"><div><dt>Status</dt><dd>${esc(d.TableStatus)}</dd></div><div><dt>Items</dt><dd>${d.ItemCount}</dd></div>${d.TableSizeBytes != null ? `<div><dt>Size</dt><dd>${d.TableSizeBytes} B</dd></div>` : ''}
    <div><dt>Billing</dt><dd>${esc(d.BillingModeSummary?.BillingMode || 'PROVISIONED')}</dd></div><div><dt>Keys</dt><dd>${esc(keyStr(d.KeySchema))}</dd></div></dl>
  ${idx.length ? `<div class="scroll" style="margin-bottom:16px"><table class="grid"><thead><tr><th>Index</th><th>Type</th><th>Keys</th><th>Projection</th><th>Items</th></tr></thead><tbody>${idx.map(([t, i]) => `<tr><td>${esc(i.IndexName)}</td><td>${t}</td><td>${esc(keyStr(i.KeySchema))}</td><td>${esc(i.Projection?.ProjectionType || '')}</td><td>${i.ItemCount ?? ''}</td></tr>`).join('')}</tbody></table></div>` : ''}
  <div class="two"><div><h4>CreateTable input that rebuilds it</h4><pre>${esc(J(toCreate(d)))}</pre></div><div><h4>DescribeTable output</h4><pre>${esc(J(d))}</pre></div></div>`;
}

function sampleKey() {
  const it = st.items[0] || newItemTemplate();
  return Object.fromEntries(keyNames(st.desc).map(k => [k, it[k]]));
}
function template(op) {
  const t = st.table, key = st.table ? sampleKey() : {}, pk = keyNames(st.desc)[0];
  switch (op) {
    case 'CreateTable': return {TableName: 'Events', BillingMode: 'PAY_PER_REQUEST', AttributeDefinitions: [attr('Stream','S'), attr('Seq','N')], KeySchema: ks('Stream','Seq')};
    case 'ListTables': return {};
    case 'DescribeTable': case 'DeleteTable': return {TableName: t};
    case 'UpdateTable': return {TableName: t, BillingMode: 'PAY_PER_REQUEST'};
    case 'PutItem': return {TableName: t, Item: {...key, Note: {S: 'written from the console'}}, ReturnValues: 'ALL_OLD'};
    case 'GetItem': return {TableName: t, Key: key};
    case 'UpdateItem': return {TableName: t, Key: key, UpdateExpression: 'SET #n = :v ADD #c :one', ExpressionAttributeNames: {'#n': 'Note', '#c': 'Views'}, ExpressionAttributeValues: {':v': {S: 'updated'}, ':one': {N: '1'}}, ReturnValues: 'ALL_NEW'};
    case 'DeleteItem': return {TableName: t, Key: key, ConditionExpression: 'attribute_exists(#pk)', ExpressionAttributeNames: {'#pk': pk}, ReturnValues: 'ALL_OLD'};
    case 'Query': return {TableName: t, KeyConditionExpression: '#pk = :pk', ExpressionAttributeNames: {'#pk': pk}, ExpressionAttributeValues: {':pk': key[pk]}, ReturnConsumedCapacity: 'TOTAL'};
    case 'Scan': return {TableName: t, Limit: 5, ReturnConsumedCapacity: 'TOTAL'};
    case 'BatchGetItem': return {RequestItems: {[t]: {Keys: [key]}}};
    case 'BatchWriteItem': return {RequestItems: {[t]: [{PutRequest: {Item: {...key, Note: {S: 'batch'}}}}]}};
    case 'TransactGetItems': return {TransactItems: [{Get: {TableName: t, Key: key}}]};
    case 'TransactWriteItems': return {TransactItems: [{ConditionCheck: {TableName: t, Key: key, ConditionExpression: 'attribute_not_exists(#pk)', ExpressionAttributeNames: {'#pk': pk}}}]};
  }
  return {};
}
function consoleHTML() {
  const c = st.con, r = c.res;
  return `<div class="bar"><div class="btns"><select id="c-op" aria-label="Operation" style="width:auto">${OPS.map(o => `<option ${o === c.op ? 'selected' : ''}>${o}</option>`).join('')}</select>
    <button data-act="ctpl">Reset to template</button></div><button class="primary" data-act="csend">Send</button></div>
  <div class="two"><div><h4>Request body</h4><textarea id="c-body" rows="18" spellcheck="false">${esc(c.body)}</textarea></div>
  <div><h4>Response${r?.status ? ` <span class="pill ${r.ok ? '' : 'bad'}">${r.status}</span> <span class="crumb">${r.ms.toFixed(2)} ms</span>` : ''}</h4>${r ? (r.ok ? '' : errHTML(r.err)) + `<pre>${esc(J(r.out))}</pre>` : '<div class="empty">Pick an operation, edit the body, press Send.</div>'}</div></div>`;
}
function logHTML() {
  if (!log.length) return '<div class="empty">No calls yet.</div>';
  return `<div class="bar"><span class="crumb">Newest first. Every request the page sent to minidyn, with its response.</span><button data-act="clearLog">Clear</button></div>
  <div class="loglist">${log.map(l => `<details><summary><time>${l.at.toLocaleTimeString()}</time><span class="op">${l.op}</span><span class="msg">${l.status === 200 ? '' : esc(String(l.out.__type || '').split('#').pop() + ': ' + (l.out.message || ''))}</span><span class="ms"><span class="pill ${l.status === 200 ? '' : 'bad'}">${l.status}</span> ${l.ms.toFixed(2)} ms</span></summary>
    <div class="two"><div><h4>Request</h4><pre>${esc(J(l.body))}</pre></div><div><h4>Response</h4><pre>${esc(J(l.out))}</pre></div></div></details>`).join('')}</div>`;
}

const TYPEOPTS = t => ['S','N','B'].map(x => `<option ${x === t ? 'selected' : ''}>${x}</option>`).join('');
let cf = {name: 'Events', pk: 'Stream', pkT: 'S', sk: 'Seq', skT: 'N', gsi: false, gName: 'ByType', gPk: 'Type', gPkT: 'S', gSk: '', gSkT: 'S', err: null};
function createInput() {
  const defs = new Map([[cf.pk, cf.pkT]]);
  if (cf.sk) defs.set(cf.sk, cf.skT);
  const c = {TableName: cf.name, BillingMode: 'PAY_PER_REQUEST', KeySchema: ks(cf.pk, cf.sk)};
  if (cf.gsi) {
    defs.set(cf.gPk, cf.gPkT); if (cf.gSk) defs.set(cf.gSk, cf.gSkT);
    c.GlobalSecondaryIndexes = [{IndexName: cf.gName, KeySchema: ks(cf.gPk, cf.gSk), Projection: {ProjectionType: 'ALL'}}];
  }
  c.AttributeDefinitions = [...defs].map(([n, t]) => attr(n, t));
  return c;
}
function updateCreatePreview() { const p = $('#cfPreview'); if (p) p.textContent = J(createInput()); }
function createHTML() {
  const f = (id, label, v, extra = '') => `<label ${extra}>${label}<input data-cf="${id}" value="${esc(v)}" spellcheck="false"></label>`;
  const t = (id, label) => `<label>${label}<select data-cf="${id}">${TYPEOPTS(cf[id])}</select></label>`;
  return `<div class="pane"><div class="bar"><h2>New table</h2><button data-act="cancelCreate">Cancel</button></div>
  <div class="qgrid"><div class="form">
    ${f('name', 'Table name', cf.name, 'class="wide"')}
    ${f('pk', 'Partition key', cf.pk)}${t('pkT', 'Type')}
    ${f('sk', 'Sort key (optional)', cf.sk)}${t('skT', 'Type')}
    <label class="check wide"><input type="checkbox" data-cf="gsi" ${cf.gsi ? 'checked' : ''}> Add a global secondary index</label>
    ${cf.gsi ? f('gName', 'Index name', cf.gName, 'class="wide"') + f('gPk', 'Index partition key', cf.gPk) + t('gPkT', 'Type') + f('gSk', 'Index sort key (optional)', cf.gSk) + t('gSkT', 'Type') : ''}
    <div class="wide">${errHTML(cf.err)}<button class="primary" data-act="create">Create table</button></div>
  </div><div><h4 class="crumb" style="margin:0 0 4px">CreateTable request</h4><pre id="cfPreview"></pre><p class="hint">Invalid names and schemas get DynamoDB's own error text.</p></div></div></div>`;
}
let ioMsg = null;
function ioHTML() {
  let text = '';
  try { text = J(snapshot()); } catch (e) { text = ''; }
  return `<div class="pane"><div class="bar"><h2>Export / import</h2><button data-act="closeIo">Close</button></div>
  <p class="crumb" style="margin-top:0">The whole database as JSON: each table's CreateTable input and its items. Copy it to keep it; paste or load a file to replace everything.</p>
  <textarea id="ioText" rows="16" spellcheck="false">${esc(text)}</textarea>
  ${ioMsg ? (ioMsg.err ? errHTML(ioMsg.err) : `<p class="hint">${esc(ioMsg.ok)}</p>`) : ''}
  <div class="btns" style="margin-top:10px"><button data-act="copyIo">Copy</button><label class="check"><input type="file" id="ioFile" accept=".json,application/json"> </label>
  <button class="primary" data-act="importIo">${st.confirmImport ? 'Confirm: replace all tables' : 'Replace all tables with this JSON'}</button></div></div>`;
}

/* ---------- events ---------- */
document.addEventListener('click', ev => {
  const b = ev.target.closest('button, tr[data-i]'); if (!b) return;
  if (b.dataset.table) return selectTable(b.dataset.table);
  if (b.dataset.tab) { st.tab = b.dataset.tab; st.confirmDrop = false; renderTabs(); return renderPane(); }
  if (b.dataset.preset) { applyPreset(PRESETS[st.table][+b.dataset.preset], true); return; }
  if (b.dataset.qmode) { st.q.mode = b.dataset.qmode; st.qres = null; return renderPane(); }
  if (b.dataset.mode && st.edit) {
    try { const item = readEditor(); st.edit.mode = b.dataset.mode; st.edit.text = J(st.edit.mode === 'ddb' ? item : mapObj(item, unmarshal)); st.edit.err = null; }
    catch (e) { st.edit.err = {type: 'Input', message: 'Fix the JSON first: ' + e.message}; }
    return renderPane();
  }
  if (b.matches('tr[data-i]') && b.closest('#pane') && st.tab === 'items') {
    const i = +b.dataset.i; st.edit = {index: i, orig: st.items[i], mode: 'ddb', text: J(st.items[i])}; return renderPane();
  }
  const a = b.dataset.act; if (!a) return;
  if (a === 'prev') { st.page--; st.edit = null; loadItems(); return renderPane(); }
  if (a === 'next') { st.pages[st.page + 1] = st.lek; st.page++; st.edit = null; loadItems(); return renderPane(); }
  if (a === 'newItem') { st.edit = {index: null, mode: 'ddb', text: J(newItemTemplate())}; return renderPane(); }
  if (a === 'cancel') { st.edit = null; return renderPane(); }
  if (a === 'save') {
    try { const Item = readEditor(); call('PutItem', {TableName: st.table, Item}); st.edit = null; afterWrite(); }
    catch (e) { st.edit.err = e instanceof SyntaxError ? {type: 'Input', message: 'Not valid JSON: ' + e.message} : e; }
    return renderPane();
  }
  if (a === 'del') {
    if (!st.edit.confirmDel) { st.edit.confirmDel = true; return renderPane(); }
    try { call('DeleteItem', {TableName: st.table, Key: Object.fromEntries(keyNames(st.desc).map(k => [k, st.edit.orig[k]]))}); st.edit = null; afterWrite(); }
    catch (e) { st.edit.err = e; }
    return renderPane();
  }
  if (a === 'qrun') return runQuery();
  if (a === 'qmore') return runQuery(st.qres.out.LastEvaluatedKey);
  if (a === 'dropTable') {
    if (!st.confirmDrop) { st.confirmDrop = true; return renderPane(); }
    st.confirmDrop = false;
    try { call('DeleteTable', {TableName: st.table}); } catch {}
    st.table = null; refreshTables();
    return st.tables.length ? selectTable(st.tables[0]) : (st.view = 'empty', renderWork());
  }
  if (a === 'ctpl') { st.con.body = J(template(st.con.op)); st.con.res = null; return renderPane(); }
  if (a === 'csend') {
    const t0 = performance.now(); let body;
    try { body = JSON.parse($('#c-body').value); } catch (e) { st.con.res = {ok: false, err: {type: 'Input', message: 'Not valid JSON: ' + e.message}, out: {}}; return renderPane(); }
    st.con.body = $('#c-body').value;
    try { const out = call(st.con.op, body); st.con.res = {ok: true, status: 200, out, ms: lastMs}; }
    catch (e) { st.con.res = {ok: false, status: e.status, err: e, out: e.out || {}, ms: lastMs ?? performance.now() - t0}; }
    // A write DynamoDB rejected changed nothing, so there is nothing to refresh.
    if (st.con.res.ok && MUT.has(st.con.op)) { afterWrite(); renderSide(); }
    return renderPane();
  }
  if (a === 'clearLog') { log.length = 0; renderTabs(); return renderPane(); }
  if (a === 'cancelCreate') { st.view = st.table ? 'table' : 'empty'; return renderWork(); }
  if (a === 'create') {
    try { const c = createInput(); call('CreateTable', c); cf.err = null; refreshTables(); return selectTable(c.TableName); }
    catch (e) { cf.err = e; return renderWork(); }
  }
  if (a === 'closeIo') { ioMsg = null; st.confirmImport = false; st.view = st.table ? 'table' : 'empty'; return renderWork(); }
  if (a === 'copyIo') { navigator.clipboard?.writeText($('#ioText').value).then(() => { b.textContent = 'Copied'; }, () => { $('#ioText').select(); b.textContent = 'Press Ctrl+C / ⌘C'; }); return; }
  if (a === 'importIo') {
    const text = $('#ioText').value;
    if (!st.confirmImport) { st.confirmImport = true; b.textContent = 'Confirm: replace all tables'; return; }
    st.confirmImport = false;
    try { restore(JSON.parse(text)); scheduleSave(); ioMsg = {ok: 'Imported.'}; refreshTables(); st.table = null; if (st.tables.length) { selectTable(st.tables[0]); return; } }
    catch (e) { ioMsg = {err: e}; }
    return renderWork();
  }
});
$('#newTable').onclick = () => { st.view = 'create'; cf.err = null; renderSide(); renderWork(); };
$('#ioBtn').onclick = () => { st.view = 'io'; ioMsg = null; renderSide(); renderWork(); };
$('#resetBtn').onclick = ev => {
  const b = ev.currentTarget;
  if (b.dataset.armed !== '1') { b.dataset.armed = '1'; b.textContent = 'Confirm reset'; b.classList.add('danger'); return; }
  b.dataset.armed = ''; b.textContent = 'Reset sample'; b.classList.remove('danger');
  try { restore(SAMPLE); } catch (e) { st.view = 'io'; ioMsg = {err: e}; renderSide(); return renderWork(); }
  scheduleSave(); refreshTables(); selectTable('Orders');
};
document.addEventListener('input', ev => {
  const el = ev.target;
  if (el.id?.startsWith('q-') && st.q) {
    const k = el.id.slice(2); st.q[k] = el.type === 'checkbox' ? el.checked : el.value;
    if (k === 'index') { st.qres = null; return renderPane(); }
    return updateQueryPreview();
  }
  if (el.dataset.cf) {
    cf[el.dataset.cf] = el.type === 'checkbox' ? el.checked : el.value;
    if (el.dataset.cf === 'gsi') return renderWork();
    return updateCreatePreview();
  }
  if (el.id === 'c-body') st.con.body = el.value;
});
document.addEventListener('change', ev => {
  const el = ev.target;
  if (el.id === 'c-op') { st.con.op = el.value; st.con.body = J(template(el.value)); st.con.res = null; renderPane(); }
  if (el.id === 'ioFile' && el.files[0]) el.files[0].text().then(t => { $('#ioText').value = t; });
});

/* ---------- boot ---------- */
(async () => {
  const meter = $('#bootMeter'), text = $('#bootText');
  const t0 = performance.now();
  try {
    const res = await fetch('minidyn.wasm');
    if (!res.ok) throw new Error('HTTP ' + res.status + ' loading minidyn.wasm');
    // Content-Length is the size on the wire; a compressed response reads as more bytes than
    // that, so the total is only shown while it is still a true bound.
    const total = res.headers.get('content-encoding') ? 0 : +res.headers.get('content-length') || 0;
    const reader = res.body.getReader(); const chunks = []; let got = 0;
    for (;;) {
      const {done, value} = await reader.read(); if (done) break;
      chunks.push(value); got += value.length;
      meter.style.width = total ? Math.min(100, got / total * 100) + '%' : Math.min(95, got / 3e4) + '%';
      text.textContent = `Loading the minidyn engine… ${(got / 1e6).toFixed(1)}${total ? ' of ' + (total / 1e6).toFixed(1) : ''} MB`;
    }
    const bytes = new Uint8Array(got); let off = 0; for (const c of chunks) { bytes.set(c, off); off += c.length; }
    const go = new Go();
    const {instance} = await WebAssembly.instantiate(bytes, go.importObject);
    go.run(instance);
    if (typeof globalThis.minidynHandle !== 'function') throw new Error('the engine started but did not register minidynHandle');
    engineInfo = (got / 1e6).toFixed(1) + ' MB';
    let restored = false;
    try { const saved = localStorage.getItem(KEY); if (saved) { restore(JSON.parse(saved)); restored = true; } } catch {}
    if (!restored) restore(SAMPLE);
    refreshTables();
    $('#boot').hidden = true;
    engineInfo += ', ' + Math.round(performance.now() - t0) + ' ms';
    if (st.tables.length) selectTable(st.tables.includes('Orders') ? 'Orders' : st.tables[0]); else { st.view = 'empty'; renderWork(); }
    renderStats();
  } catch (e) {
    $('#boot').classList.add('err');
    text.textContent = 'Could not start the engine: ' + e.message;
    $('#work').innerHTML = `<div class="empty">${esc('The WebAssembly engine did not start: ' + e.message)}</div>`;
  }
})();
}

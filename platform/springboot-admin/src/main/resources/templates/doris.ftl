<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Doris | Realtime</title>
  <link rel="stylesheet" href="/admin.css">
  <style>
    nav {display:flex;flex-wrap:wrap;gap:10px}
    #source {width:auto;max-width:100%}
    .metrics {display:flex;flex-wrap:wrap;gap:18px 36px;margin:20px 0 0}
    dt {font-size:12px;color:#52606d}
    dd {margin:6px 0 0;overflow-wrap:anywhere}
    #rows td {white-space:nowrap}
    #reason, #task {overflow-wrap:anywhere}
    button:disabled {opacity:.5;cursor:default}
    @media(max-width:600px){header,main{padding:14px}}
  </style>
</head>
<body>
<header>
  <h1>Realtime / Doris</h1>
  <nav>
    <a href="/">Dashboard</a><a href="/realtime">Kudu / Impala</a>
    <a href="/logs">Logs</a><a href="/tasks">Task Config</a><a href="/logout">Logout</a>
  </nav>
</header>
<main>
<#if sources?size == 0>
  <section>No Doris sources configured.</section>
<#else>
  <section>
    <h2>Routine Load</h2>
    <div class="actions">
      <select id="source" aria-label="Source table">
        <#list sources as source><option>${source?html}</option></#list>
      </select>
      <button id="preview" class="secondary">Preview SQL</button>
      <button id="publish" disabled>Publish</button>
      <small id="updated" class="muted"></small>
    </div>
    <dl class="metrics">
      <#list ["State","Loaded","Errors","Lag","Progress"] as field>
        <div><dt>${field}</dt><dd id="${field?lower_case}">-</dd></div>
      </#list>
    </dl>
    <p id="reason" class="bad"></p>
    <div id="task" role="status"></div>
    <pre id="sql" hidden></pre>
  </section>
  <section>
    <h2>Latest live records</h2>
    <div class="query-result"><table id="rows"></table></div>
  </section>
<script>
  const el = id => document.getElementById(id);
  const fields = ['state','loaded','errors','lag','progress'];
  let generation = 0, pending = false;
  async function request(url, options) {
    const response = await fetch(url, options);
    if (response.status === 403) throw Error('Permission denied');
    if (response.status === 401) throw Error('Sign in required');
    const data = await response.json();
    if (!response.ok) throw Error(data.error || response.statusText);
    return data;
  }
  function render(data) {
    fields.forEach(key => el(key).textContent = data[key] ?? '-');
    el('state').className = !data.state ? '' : data.state === 'RUNNING' ? 'ok' : 'bad';
    el('reason').textContent = data.reason || '';
    el('updated').textContent = data.state ? 'Updated ' + new Date().toLocaleTimeString() : '';
    const table = el('rows');
    table.replaceChildren();
    if (!data.columns) return;
    const header = table.insertRow();
    data.columns.forEach(key => header.appendChild(document.createElement('th')).textContent = key);
    for (const row of data.rows) {
      const tr = table.insertRow();
      data.columns.forEach(key => tr.insertCell().textContent = row[key] ?? '-');
    }
    if (!data.rows.length) table.insertRow().insertCell().textContent = 'No records';
  }
  async function refresh() {
    if (pending || document.hidden) return;
    const token = generation;
    pending = true;
    try {
      const data = await request('/api/realtime/doris?source=' + encodeURIComponent(el('source').value));
      if (token === generation) render(data);
    } catch (err) {
      if (token === generation) render({reason: err.message});
    } finally {
      if (token === generation) pending = false;
    }
  }
  async function action(apply) {
    const source = el('source').value;
    if (apply && !confirm('Publish ' + source + ' to Doris?')) return;
    el('preview').disabled = el('publish').disabled = el('source').disabled = true;
    el('task').textContent = apply ? 'Submitting...' : 'Preparing SQL...';
    el('sql').hidden = true;
    try {
      const result = await request('/api/actions/doris-' + (apply ? 'apply' : 'preview'), {
        method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify({source})
      });
      if (!apply) {
        el('sql').textContent = result.output;
        el('sql').hidden = false;
        el('publish').disabled = result.exitCode !== 0;
        el('task').textContent = result.exitCode ? 'Preview failed' : '';
        return;
      }
      let job = result;
      while (['PENDING','RUNNING'].includes(job.status)) {
        el('task').textContent = 'Execution #' + job.id + ': ' + job.status;
        await new Promise(resolve => setTimeout(resolve, 2000));
        job = await request('/api/tasks/executions/' + result.id);
      }
      el('task').textContent = 'Execution #' + result.id + ': ' + job.status + ' ' + (job.errorMessage || '');
      refresh();
    } catch (err) { el('task').textContent = err.message; }
    finally { el('source').disabled = el('preview').disabled = false; }
  }
  el('source').onchange = () => {
    generation++;
    pending = false;
    el('sql').hidden = el('publish').disabled = true;
    el('task').textContent = '';
    render({});
    refresh();
  };
  el('preview').onclick = () => action(false);
  el('publish').onclick = () => action(true);
  refresh();
  setInterval(refresh, 5000);
</script>
</#if>
</main>
</body>
</html>

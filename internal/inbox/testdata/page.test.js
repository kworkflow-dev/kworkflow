// Runs the inbox page's script against a scripted server, with no browser. Usage: node page.test.js ui.html
const assert = require('node:assert');
const fs = require('node:fs');
const vm = require('node:vm');

const html = fs.readFileSync(process.argv[2], 'utf8');
const script = html.match(/<script>([\s\S]*)<\/script>/)[1];
const headers = reason => ({ get: name => name === 'Kworkflow-Reason' && reason || null });
const json = (status, body, reason) => ({ status, ok: status < 300, type: 'basic', statusText: '', headers: headers(reason), text: async () => JSON.stringify(body) });
const tasks = json(200, { user: { user: 'carol' }, tasks: [] });
const runs = json(200, { runs: [] });
const refused = json(401, { error: 'unauthenticated' });
const text = (status, statusText, body) => ({ status, ok: status < 300, type: 'basic', statusText, headers: headers(), text: async () => body });
// redirect is a proxy's redirect to another site. A fetch that follows it fails, as in a browser.
const redirect = { redirect: true };

// load runs the page with answers, which gives the server's answer to each request, and waits until the page is idle.
async function load(answers, search = '') {
  const elements = {}, calls = [], timers = [], created = [], listeners = {};
  const element = () => { const e = { hidden: false, textContent: '', value: '', replaceChildren() {}, append() {}, focus() { page.focused = this; }, set innerHTML(v) { page.html = v; } }; created.push(e); return e; };
  const byID = id => elements[id] ??= Object.assign(element(), { hidden: ['login', 'app', 'ended', 'unlisted', 'link', 'link-accounts', 'link-line', 'link-yes', 'link-retry'].includes(id) });
  const page = {
    elements: new Proxy({}, { get: (_, id) => byID(id) }), calls, timers, created, listeners, reloads: 0, urls: [],
    idle: () => new Promise(resolve => setImmediate(resolve)),
  };
  vm.runInNewContext(script, {
    document: { getElementById: byID, createElement: element, visibilityState: 'visible', addEventListener: (type, fn) => { listeners[type] = fn; } },
    location: { reload: () => page.reloads++, search, pathname: '/' },
    history: { replaceState: (_, __, url) => page.urls.push(url) },
    URLSearchParams,
    setInterval: fn => timers.push(fn),
    addEventListener: (type, fn) => { listeners[type] = fn; },
    navigator: { clipboard: { writeText: t => { page.copied = t; } } },
    fetch: async (path, options) => {
      calls.push({ path, ...options });
      const answer = answers(path, options);
      if (answer !== redirect) return answer;
      if (options.redirect !== 'manual') throw new TypeError('Failed to fetch');
      return { status: 0, ok: false, type: 'opaqueredirect', statusText: '', headers: headers(), text: async () => '' };
    },
    JSON, Object, Error, String,
  });
  await page.idle();
  return page;
}

const cases = {
  async 'a proxy that adds the token signs the person in with no token box'() {
    const page = await load(path => path === '/v1/runs' ? runs : tasks);
    assert.equal(page.elements.login.hidden, true);
    assert.equal(page.elements.app.hidden, false);
    assert.equal(page.elements.who.textContent, 'Signed in as carol');
    assert.deepEqual(page.calls[0].headers, {}, 'the page sends no Authorization header of its own');
  },
  async 'a person whose sign-in no record lists sees it once, with what to do, and can copy it'() {
    const signIn = 'https://id.example.com#c1';
    const as = (user, source) => path => path === '/v1/runs' ? runs : json(200, { user: { user, source, signIn }, tasks: [] });
    let page = await load(as('carol', 'sign-in'));
    assert.equal(page.elements.who.textContent, 'Signed in as carol. No record lists you yet.');
    assert.equal(page.elements.unlisted.hidden, false);
    assert.equal(page.elements['sign-in'].textContent, signIn);
    page.elements.copy.onclick();
    assert.equal(page.copied, signIn);
    page = await load(as(signIn, 'sign-in'));
    assert.equal(page.elements.who.textContent, "You're signed in, but no record lists you yet.", 'the string shows once');
    assert.equal(page.elements['sign-in'].textContent, signIn);
    page = await load(as('carol', 'record'));
    assert.equal(page.elements.who.textContent, 'Signed in as carol');
    assert.equal(page.elements.unlisted.hidden, true);
    assert.equal(page.elements['sign-in'].textContent, '');
  },
  async 'when another person signs in, the name and the sign-in change together'() {
    let who = { user: 'https://id.example.com#a1', source: 'sign-in', signIn: 'https://id.example.com#a1' };
    const page = await load(path => path === '/v1/runs' ? runs : json(200, { user: who, tasks: [] }));
    assert.equal(page.elements['sign-in'].textContent, 'https://id.example.com#a1');
    who = { user: 'bob', source: 'sign-in', signIn: 'https://id.example.com#b1' };
    page.timers[0]();
    await page.idle();
    assert.equal(page.elements.who.textContent, 'Signed in as bob. No record lists you yet.');
    assert.equal(page.elements['sign-in'].textContent, 'https://id.example.com#b1');
    assert.equal(page.calls.some(c => c.path === '/v1/admitted'), false, 'one answer gives both');
  },
  async 'without a proxy the page shows the token box and no error, and a pasted token signs in'() {
    const page = await load((path, options) => !options.headers.Authorization ? refused : path === '/v1/runs' ? runs : tasks);
    assert.equal(page.elements.login.hidden, false);
    assert.equal(page.focused, page.elements.token);
    assert.equal(page.elements.app.hidden, true);
    assert.equal(page.elements.error.textContent, '');
    page.elements.token.value = 'secret';
    page.elements.signin.onclick();
    await page.idle();
    assert.equal(page.elements.app.hidden, false);
    assert.equal(page.calls.at(-1).headers.Authorization, 'Bearer secret');
    assert.equal(page.reloads, 0);
  },
  async 'a wrong pasted token shows the error'() {
    const page = await load(() => refused);
    page.elements.token.value = 'wrong';
    page.elements.signin.onclick();
    await page.idle();
    assert.equal(page.elements.error.textContent, 'unauthenticated');
  },
  async 'a person whom the inbox refuses sees why, and the page does not load again'() {
    const page = await load(() => json(403, { error: 'this person may not act' }));
    assert.equal(page.elements.error.textContent, 'this person may not act');
    assert.equal(page.reloads, 0);
  },
};

// Each way a proxy's session can end while the page is open shows the notice and the link. The page never loads again.
const ended = {
  'a redirect to the provider': redirect,
  'a 401': refused,
  "the proxy's sign-in page": text(200, 'OK', '<html>Sign in</html>'),
};
for (const [name, answer] of Object.entries(ended)) {
  cases['the session ends with ' + name] = async () => {
    let over = false;
    const page = await load(path => over ? answer : path === '/v1/runs' ? runs : tasks);
    assert.equal(page.elements.ended.hidden, true);
    over = true;
    page.timers[0]();
    await page.idle();
    assert.equal(page.elements.ended.hidden, false);
    assert.equal(page.elements.error.textContent, 'Your sign-in ended.');
    assert.equal(page.reloads, 0);
    const asked = page.calls.length;
    for (const timer of page.timers) timer();
    await page.idle();
    assert.equal(page.calls.length, asked, 'the page stops asking on a timer');
    page.listeners.focus();
    page.listeners.visibilitychange();
    await page.idle();
    assert.equal(page.calls.length, asked + 1, 'the page asks once when the tab comes back, though two events say so');
    assert.equal(page.elements.ended.hidden, false);
    over = false;
    page.listeners.visibilitychange();
    await page.idle();
    assert.equal(page.elements.ended.hidden, true, 'a sign-in in another tab hides the line');
    page.timers[0]();
    await page.idle();
    assert.equal(page.calls.length, asked + 3, 'the page asks on its timer again');
  };
}
cases['the link to sign in again opens another tab, so the page and a half-written answer stay'] = async () => {
  assert.match(html, /<a href="\/" target="_blank" rel="noopener">Sign in again<\/a>/);
};
cases['an answer that is no JSON and no ended session keeps the page and shows the error'] = async () => {
  const busy = text(429, 'Too Many Requests', 'slow down');
  const page = await load(path => path === '/v1/tasks' ? tasks : busy);
  for (const timer of page.timers) timer();
  await page.idle();
  assert.equal(page.reloads, 0);
  assert.equal(page.elements.ended.hidden, true);
  assert.equal(page.elements['runs-error'].textContent, 'Too Many Requests');
};
cases['an answer sent after the session ended says that it was not sent, and the reason stays'] = async () => {
  let over = false;
  const task = { id: 't1', kind: 'approval', title: 'Ship?', namespace: 'team-a', workflow: 'release', step: 'ship' };
  const page = await load(path => over ? redirect : path === '/v1/runs' ? runs : json(200, { user: { user: 'carol' }, tasks: [task] }));
  const reason = page.created.find(e => e.placeholder === 'Reason (optional)');
  reason.value = 'half written';
  over = true;
  page.created.find(e => e.textContent === 'Approve').onclick();
  await page.idle();
  assert.equal(page.elements.refused.textContent, "Ship?: Your sign-in ended. Your answer wasn't sent.");
  assert.equal(page.elements.ended.hidden, false);
  assert.equal(reason.value, 'half written');
  assert.equal(page.reloads, 0);
};
cases['an approval that comes back under its ID has the reason that was written'] = async () => {
  let listed = true;
  const task = { id: 'run/team-a/trig/1/s/ok/v1/h', kind: 'approval', title: 'Go?', namespace: 'team-a', workflow: 'wf', step: 'ok' };
  const page = await load(path => path === '/v1/runs' ? runs : json(200, { user: { user: 'carol' }, tasks: listed ? [task] : [] }));
  const first = page.created.find(e => e.placeholder === 'Reason (optional)');
  first.value = 'half written';
  first.oninput();
  listed = false;
  page.timers[0]();
  await page.idle();
  listed = true;
  page.timers[0]();
  await page.idle();
  const again = page.created.filter(e => e.placeholder === 'Reason (optional)').at(-1);
  assert.notEqual(again, first, 'the card was drawn again');
  assert.equal(again.value, 'half written');
};
cases['a new version of an approval under a new ID starts with an empty reason'] = async () => {
  let id = 'run/team-a/trig/1/s/ok/v1/h';
  const task = () => ({ id, kind: 'approval', title: 'Go?', namespace: 'team-a', workflow: 'wf', step: 'ok' });
  const page = await load(path => path === '/v1/runs' ? runs : json(200, { user: { user: 'carol' }, tasks: [task()] }));
  const first = page.created.find(e => e.placeholder === 'Reason (optional)');
  first.value = 'half written';
  first.oninput();
  id = 'run/team-a/trig/1/s/ok/v2/h';
  page.timers[0]();
  await page.idle();
  const next = page.created.filter(e => e.placeholder === 'Reason (optional)').at(-1);
  assert.notEqual(next, first, 'the card was drawn again');
  assert.equal(next.value, '');
};
cases['a gateway error while the page is open keeps the page'] = async () => {
  let down = false;
  const page = await load(path => down ? text(502, 'Bad Gateway', '<html>') : path === '/v1/runs' ? runs : tasks);
  down = true;
  page.timers[0]();
  await page.idle();
  assert.equal(page.reloads, 0);
  assert.equal(page.elements.error.textContent, 'Bad Gateway');
};
cases['a pasted token that expires shows the error and keeps the page'] = async () => {
  let over = false;
  const page = await load((path, options) => over || !options.headers.Authorization ? refused : path === '/v1/runs' ? runs : tasks);
  page.elements.token.value = 'secret';
  page.elements.signin.onclick();
  await page.idle();
  over = true;
  page.timers[0]();
  await page.idle();
  assert.equal(page.reloads, 0);
  assert.equal(page.elements.error.textContent, 'unauthenticated');
};

cases['what hides in a task, a title and a document shows as <U+XXXX>, and the emoji variation selector U+FE0F stays'] = async () => {
  const hides = 'a\u3164b\u115fc\uffa0d\u2800e\u034ff\u2065g\u202eh\u{e0100}i\u200bj';
  const shown = 'a<U+3164>b<U+115F>c<U+FFA0>d<U+2800>e<U+034F>f<U+2065>g<U+202E>h<U+E0100>i<U+200B>j';
  const task = { id: 'run/team-a/trig/1/s/approve/v1/h', kind: 'approval', title: 'T' + hides, body: 'B' + hides + ' \u2764\ufe0f', namespace: 'team-a', workflow: 'wf', step: 'approve',
    document: { step: 'plan', name: 'P' + hides, version: 1 }, tools: [{ name: 'run', args: { cmd: hides } }] };
  const page = await load(path => path === '/v1/runs' ? runs : json(200, { user: { user: 'carol' }, tasks: [task] }));
  const texts = page.created.map(e => e.textContent);
  assert.ok(texts.includes('T' + shown), 'title');
  assert.ok(texts.includes('B' + shown + ' \u2764\ufe0f'), 'body');
  assert.ok(texts.includes('P' + shown + ', version 1'), 'document name');
  assert.ok(texts.some(t => t.startsWith('run') && t.includes('cmd: "a<U+3164>b')), 'tool arguments');
};
cases['an approval names its document and shows the earlier versions only when asked'] = async () => {
  const task = { id: 'run/team-a/trig/1/s/approve/v2/h', kind: 'approval', title: 'Go?', namespace: 'team-a', workflow: 'wf', step: 'approve', document: { step: 'plan', name: 'Plan', version: 3 } };
  const versions = [1, 2, 3, 4].map(v => ({ version: v, at: '2026-01-01T00:00:00Z', text: `text ${v}\u3164` }));
  const page = await load(path => path === '/v1/runs' ? runs : path.endsWith('/documents') ? json(200, { documents: [{ step: 'other', name: 'Other', version: 1, versions: [{ version: 1, text: 'no' }] }, { step: 'plan', name: 'Plan', version: 4, versions }] }) : json(200, { user: { user: 'carol' }, tasks: [task] }));
  assert.ok(page.created.some(e => e.textContent === 'Plan, version 3'));
  assert.equal(page.calls.some(c => c.path.endsWith('/documents')), false, 'nothing is asked before the click');
  const box = page.created.find(e => e.ontoggle);
  box.open = true;
  await box.ontoggle();
  assert.equal(page.calls.at(-1).path, '/v1/runs/team-a/trig/1/documents');
  const shown = page.created.map(e => e.textContent).filter(t => /^(text \d|Plan, version)/.test(t) && t !== 'Plan, version 3');
  assert.deepEqual(shown, ['Plan, version 2', 'text 2<U+3164>', 'Plan, version 1', 'text 1<U+3164>'], 'the earlier ones, newest first, and no other step');
};
cases['an approval shows the version once, with a body of its own and without'] = async () => {
  const base = { id: 'run/team-a/trig/1/s/approve/v2/h', kind: 'approval', title: 'Go?', namespace: 'team-a', workflow: 'wf', step: 'approve', document: { step: 'plan', name: 'Plan', version: 3 } };
  for (const [body, want] of [['Please look.\n\nPlan, version 3', 0], ['Step one.', 1], [undefined, 1]]) {
    const page = await load(path => path === '/v1/runs' ? runs : json(200, { user: { user: 'carol' }, tasks: [{ ...base, body }] }));
    assert.equal(page.created.filter(e => e.textContent === 'Plan, version 3').length, want, String(body));
    assert.ok(page.created.some(e => e.textContent === (want ? 'Earlier versions' : 'Versions')), 'the click stays, as Versions when the body is its own');
  }
};
cases['an approval with a body of its own offers the version being decided, also at version 1, and the text of old versions has a border'] = async () => {
  const task = (version, body) => ({ id: 'run/team-a/trig/1/s/approve/h', kind: 'approval', title: 'Go?', namespace: 'team-a', workflow: 'wf', step: 'approve', body, document: { step: 'plan', name: 'Plan', version } });
  const docs = json(200, { documents: [{ step: 'plan', name: 'Plan', version: 2, versions: [{ version: 1, text: 'one' }, { version: 2, text: 'two' }] }] });
  const open = async (t, answer = docs) => {
    const page = await load(path => path === '/v1/runs' ? runs : path.endsWith('/documents') ? answer : json(200, { user: { user: 'carol' }, tasks: [t] }));
    const box = page.created.find(e => e.ontoggle);
    if (box) { box.open = true; await box.ontoggle(); }
    return page;
  };
  let page = await open(task(2, 'Look.\n\nPlan, version 2'));
  const texts = () => page.created.map(e => e.textContent).filter(t => /^(one|two|Plan, version \d( \(this approval\))?)$/.test(t));
  assert.deepEqual(texts(), ['Plan, version 2 (this approval)', 'two', 'Plan, version 1', 'one']);
  assert.ok(page.created.some(e => e.className === 'version'));
  page = await open(task(2, 'two'));
  assert.deepEqual(texts(), ['two', 'Plan, version 2', 'Plan, version 1', 'one'], 'without a body the text is on the card already');
  page = await open(task(1, 'Look.\n\nPlan, version 1'), json(200, { documents: [{ step: 'plan', name: 'Plan', version: 1, versions: [{ version: 1, text: 'one' }] }] }));
  assert.deepEqual(texts(), ['Plan, version 1 (this approval)', 'one']);
  const named = { ...task(2, 'Look.\n\nPlan\u200d, version 2'), document: { step: 'plan', name: 'Plan\u200d', version: 2 } };
  page = await open(named);
  assert.ok(page.created.some(e => e.textContent === 'Versions'), 'a name with a hidden character still matches the body');
  page = await open(task(1, 'one'));
  assert.equal(page.created.some(e => e.ontoggle), false, 'version 1 with no body has nothing else to show');
  page = await open(task(2, 'two'), json(404, { error: 'no such run' }));
  assert.ok(page.created.some(e => e.textContent === "You can't read this run."));
};
cases['an agent question and its choices show what hides in them, and the answer keeps the choice as it is'] = async () => {
  const task = { id: 'q1', kind: 'question', title: 'Q', namespace: 'team-a', workflow: 'wf', step: 'ask', questions: [{ question: 'Which\u3164?', choices: ['a\u202e'] }] };
  const page = await load(path => path === '/v1/runs' ? runs : json(200, { user: { user: 'carol' }, tasks: [task] }));
  const texts = page.created.map(e => e.textContent);
  assert.ok(texts.includes('Which<U+3164>?'));
  assert.ok(page.created.some(e => e.value === 'a\u202e'), 'the value is the choice');
};
cases['an approval at version 1 has no earlier versions to open'] = async () => {
  const task = { id: 'run/team-a/trig/1/s/approve/h', kind: 'approval', title: 'Go?', namespace: 'team-a', workflow: 'wf', step: 'approve', document: { step: 'plan', name: 'Plan', version: 1 } };
  const page = await load(path => path === '/v1/runs' ? runs : json(200, { user: { user: 'carol' }, tasks: [task] }));
  assert.equal(page.created.some(e => e.textContent === 'Earlier versions'), false);
};

// The runs list draws rows from created elements, so a case reads the ones drawn since
// a mark, in the order they were drawn. The server answers each page in its own order;
// the page sorts the rows it shows by start.
const runIDs = (page, mark) => page.created.slice(mark).map(e => e.textContent).filter(t => typeof t === 'string' && t.startsWith('run/'));
const runStarts = (page, mark) => page.created.slice(mark).map(e => e.textContent).filter(t => typeof t === 'string' && /^\d{4}-\d{2}-\d{2} /.test(t));
const runsCalls = page => page.calls.filter(c => c.path.startsWith('/v1/runs')).length;
const twoPages = (first, second, third) => path => path === '/v1/runs' ? json(200, { ...first, next: 'c2' })
  : path === '/v1/runs?cursor=c2' ? json(200, third ? { ...second, next: 'c3' } : second)
  : path === '/v1/runs?cursor=c3' ? json(200, third)
  : tasks;
const run = (id, start) => ({ id, status: 'Running', start });

cases['Show more adds the next page, and hides the button when there is none'] = async () => {
  const page = await load(twoPages({ runs: [run('run/team-a/t/a', '2026-01-03 03:04:05Z')] }, { runs: [run('run/team-a/t/b', '2026-01-02 03:04:05Z')] }));
  assert.deepEqual(runIDs(page, 0), ['run/team-a/t/a']);
  assert.equal(page.elements['runs-more'].hidden, false);
  const mark = page.created.length;
  page.elements['runs-more'].onclick();
  await page.idle();
  assert.deepEqual(runIDs(page, mark), ['run/team-a/t/a', 'run/team-a/t/b']);
  assert.equal(page.elements['runs-more'].hidden, true, 'no next page is left');
  assert.equal(page.elements['runs-cut'].textContent, '');
};
cases['a refresh keeps the pages Show more opened'] = async () => {
  const page = await load(twoPages({ runs: [run('run/team-a/t/a', '2026-01-03 03:04:05Z')] }, { runs: [run('run/team-a/t/b', '2026-01-02 03:04:05Z')] }));
  page.elements['runs-more'].onclick();
  await page.idle();
  const asked = runsCalls(page), mark = page.created.length;
  page.timers[1]();
  await page.idle();
  assert.equal(runsCalls(page), asked + 2, 'the refresh re-fetches both pages');
  assert.deepEqual(runIDs(page, mark), ['run/team-a/t/a', 'run/team-a/t/b'], 'each run once');
};
cases['the rows of two pages show newest start first'] = async () => {
  const page = await load(twoPages(
    { runs: [run('run/team-a/t/older', '2026-01-02 03:04:05Z'), run('run/team-a/t/mid', '2026-01-03 03:04:05Z')] },
    { runs: [run('run/team-a/t/newest', '2026-01-04 03:04:05Z')] }));
  const mark = page.created.length;
  page.elements['runs-more'].onclick();
  await page.idle();
  assert.deepEqual(runStarts(page, mark), ['2026-01-04 03:04:05Z', '2026-01-03 03:04:05Z', '2026-01-02 03:04:05Z']);
};
cases['a run that two pages both list shows once'] = async () => {
  const a = run('run/team-a/t/a', '2026-01-03 03:04:05Z');
  const page = await load(twoPages({ runs: [a] }, { runs: [a, run('run/team-a/t/b', '2026-01-02 03:04:05Z')] }));
  const mark = page.created.length;
  page.elements['runs-more'].onclick();
  await page.idle();
  assert.deepEqual(runIDs(page, mark), ['run/team-a/t/a', 'run/team-a/t/b']);
};
cases['a refresh leaves the Show more button on, so it keeps the focus'] = async () => {
  const page = await load(twoPages({ runs: [] }, { runs: [] }));
  page.timers[1]();
  assert.ok(!page.elements['runs-more'].disabled);
  await page.idle();
};
cases['a double click on Show more counts once'] = async () => {
  const page = await load(twoPages(
    { runs: [run('run/team-a/t/a', '2026-01-03 03:04:05Z')] },
    { runs: [run('run/team-a/t/b', '2026-01-02 03:04:05Z')] },
    { runs: [run('run/team-a/t/c', '2026-01-01 03:04:05Z')] }));
  page.elements['runs-more'].onclick();
  assert.equal(page.elements['runs-more'].disabled, true, 'the button waits for the answer');
  page.elements['runs-more'].onclick();
  await page.idle();
  assert.equal(page.elements['runs-more'].disabled, false);
  assert.equal(runsCalls(page), 3, 'one click, two pages, not three');
  assert.equal(page.elements['runs-more'].hidden, false, 'the third page is still there to open');
};

// The card that a link from Slack opens. The server's answers are in internal/inbox/link.go.
const signIn = 'https://id.example.com#a1b2';
const NOT_YOU = 'Not you? Open the link in a private window and sign in with the other account.';
const asked = page => page.calls.filter(c => c.path === '/v1/connect/link');
const linkAnswer = (state, extra = {}) => json(200, { state, match: state === 'ready', slack: { handle: '@jane', workspace: 'Acme' }, user: 'jane@example.com', signIn, ...extra });
// withLink answers the page's own requests, and the request for the link with answer, which may be a function of its body.
const withLink = answer => (path, options) => path === '/v1/runs' ? runs
  : path === '/v1/connect/link' ? (typeof answer === 'function' ? answer(JSON.parse(options.body)) : answer)
  : json(200, { user: { user: 'jane@example.com', source: 'sign-in', signIn }, tasks: [] });
const opened = (answer, search = '?link=kw1.abc.def') => load(withLink(answer), search);
const shown = page => page.elements['link-text'].textContent;

const states = {
  ready: ["Are both of these you? If so, I'll connect them.", { yes: true }],
  connected: ['These two accounts are connected already. Go back to Slack and ask me again.', {}],
  no_match: ["The email addresses of these two accounts don't match, or one of them isn't confirmed. So I can't tell that both are you, and I won't connect them. An operator can connect them by hand.", { line: true }],
  taken: ["This Slack account is connected to another record already, so I can't add it to yours. Ask an operator to look at it.", {}],
  has_account: ["Your record lists a different Slack account already, so I can't add this one. Ask an operator to change your record if this one should replace it.", {}],
  no_record: ['No record lists your sign-in yet, so I have nowhere to add your Slack account. Ask an operator to add you.', { line: true }],
  operator: ["I'm not allowed to write this change myself. Ask an operator to add your Slack account to your record.", {}],
  refused: ["I can't act for you right now. Your record may be suspended, inactive or broken, or more than one record may fit. Ask an operator to check your kworkflow account.", {}],
};
for (const [state, [want, { yes, line }]] of Object.entries(states)) {
  cases[`the link card says what to do when the state is ${state}`] = async () => {
    const page = await opened(linkAnswer(state));
    assert.equal(page.elements.link.hidden, false);
    assert.equal(shown(page), want);
    assert.equal(page.elements['link-slack'].textContent, 'Slack: @jane in Acme');
    assert.equal(page.elements['link-you'].textContent, 'Signed in here: jane@example.com');
    assert.equal(page.elements['link-yes'].hidden, !yes, 'only ready has a button');
    assert.equal(page.elements['link-line'].hidden, !line, 'only no_match and no_record have the line');
    assert.equal(page.elements['link-retry'].hidden, true);
    if (line) assert.equal(page.elements['link-code'].textContent, `- {system: oidc, id: "${signIn}"}`, 'the reader\'s own sign-in, and no Slack account');
    assert.equal(page.focused, page.elements['link-title']);
  };
}
cases['the line to copy is the reader\'s sign-in, and Copy copies it'] = async () => {
  const page = await opened(linkAnswer('no_match'));
  page.elements['link-copy'].onclick();
  assert.equal(page.copied, `- {system: oidc, id: "${signIn}"}`);
  assert.ok(!page.copied.includes('U0456'));
};
cases['opening the page writes nothing, and the button connects'] = async () => {
  const page = await opened(body => linkAnswer(body.connect ? 'connected' : 'ready'));
  assert.deepEqual(asked(page).map(c => JSON.parse(c.body)), [{ link: 'kw1.abc.def', connect: false }], 'opening asks once, with connect false');
  assert.equal(page.elements['link-yes'].hidden, false);
  page.elements['link-yes'].onclick();
  await page.idle();
  assert.deepEqual(asked(page).map(c => JSON.parse(c.body).connect), [false, true]);
  assert.equal(shown(page), 'Done. Your Slack account is connected. Go back to Slack and ask me again.');
  assert.equal(page.elements['link-yes'].hidden, true);
};
cases['a page with no link writes nothing and shows no card'] = async () => {
  const page = await opened(linkAnswer('ready'), '');
  assert.equal(asked(page).length, 0);
  assert.equal(page.elements.link.hidden, true);
  assert.deepEqual(page.urls, []);
};
cases['the link leaves the address bar before the page asks anything'] = async () => {
  const page = await opened(linkAnswer('ready'), '?link=kw1.abc.def');
  assert.deepEqual(page.urls, ['/']);
  assert.equal(JSON.parse(asked(page)[0].body).link, 'kw1.abc.def', 'the page still has it');
};
cases['handle, workspace and name from outside are text'] = async () => {
  const evil = '<img src=x onerror=alert(1)>';
  const page = await opened(linkAnswer('ready', { slack: { handle: evil + '\u202e', workspace: '<b>' + '\u202e' + 'x' }, user: evil + '\u202e' }));
  assert.equal(page.html, undefined, 'the page never writes HTML');
  assert.equal(page.elements['link-slack'].textContent, 'Slack: ' + evil + '<U+202E> in <b><U+202E>x');
  assert.equal(page.elements['link-you'].textContent, 'Signed in here: ' + evil + '<U+202E>');
};
const failures = {
  'a link that is not ours': [json(400, { error: 'x' }, 'link_invalid'), "This isn't a link that I made, or somebody changed it. Ask me again in Slack, and I'll send you a new one."],
  'a link that is too old': [json(400, { error: 'x' }, 'link_expired'), "This link is over 30 minutes old. Ask me again in Slack, and I'll send you a new one."],
  'a refused person': [json(403, { error: 'x' }, 'person_refused'), "I can't act for you right now. Ask an operator to check your kworkflow account."],
  'a server without the setting': [json(404, { error: 'x' }), "This server doesn't connect accounts with a link. Ask an operator to connect them for you, or to turn the link on."],
};
for (const [name, [answer, want]] of Object.entries(failures)) {
  cases[`the link card says what to do for ${name}`] = async () => {
    const page = await opened(answer);
    assert.equal(shown(page), want);
    assert.equal(page.elements['link-yes'].hidden, true);
    assert.equal(page.elements['link-retry'].hidden, true, 'a retry cannot help');
    assert.equal(page.elements['link-accounts'].hidden, true);
  };
}
cases['when the server is away the card offers to try again, with the same link'] = async () => {
  let up = false;
  const page = await opened(body => up ? linkAnswer(body.connect ? 'connected' : 'ready') : json(503, { error: 'unavailable' }));
  assert.equal(shown(page), "I couldn't connect you just now. Try again in a minute.");
  assert.equal(page.elements['link-retry'].hidden, false);
  up = true;
  page.elements['link-retry'].onclick();
  await page.idle();
  assert.equal(shown(page), states.ready[0]);
  assert.deepEqual(asked(page).map(c => JSON.parse(c.body).link), ['kw1.abc.def', 'kw1.abc.def']);
};
cases['the first visit in token mode says to sign in below, and asks again once a token is pasted'] = async () => {
  const page = await load((path, options) => options.headers.Authorization ? withLink(linkAnswer('ready'))(path, options) : refused, '?link=kw1.abc.def');
  assert.equal(page.elements.login.hidden, false);
  assert.equal(shown(page), "Sign in below, and I'll check the link.");
  assert.equal(page.elements['link-retry'].hidden, true);
  assert.equal(page.elements['link-accounts'].hidden, true);
  page.elements.token.value = 'pasted';
  page.elements.signin.onclick();
  await page.idle();
  assert.equal(shown(page), states.ready[0]);
};
cases['a slow answer to an older request does not overwrite the newest'] = async () => {
  let late;
  const slow = new Promise(resolve => { late = resolve; });
  let first = true;
  const page = await load((path, options) => {
    if (path !== '/v1/connect/link') return options.headers.Authorization ? withLink(null)(path, options) : refused;
    if (first) { first = false; return slow; }
    return linkAnswer('ready');
  }, '?link=kw1.abc.def');
  page.elements.token.value = 'pasted';
  page.elements.signin.onclick();
  await page.idle();
  assert.equal(shown(page), states.ready[0]);
  late(json(401, { error: 'unauthenticated' }));
  await page.idle();
  assert.equal(shown(page), states.ready[0], 'the late 401 is ignored');
  assert.equal(page.elements['link-yes'].hidden, false);
};
cases['Try again before sign-in runs the whole sign-in, and clears the token box error'] = async () => {
  let up = false;
  const page = await load((path, options) => { if (!up) throw new TypeError('Failed to fetch'); return withLink(linkAnswer('ready'))(path, options); }, '?link=kw1.abc.def');
  assert.equal(page.elements.error.textContent, 'Failed to fetch');
  assert.equal(page.elements.login.hidden, false);
  up = true;
  page.elements['link-retry'].onclick();
  await page.idle();
  assert.equal(page.elements.error.textContent, '');
  assert.equal(page.elements.login.hidden, true);
  assert.equal(page.elements.app.hidden, false);
  assert.equal(shown(page), states.ready[0]);
};

// pasted signs in with a pasted token, which an ID token is not, and opens a link.
async function pasted(answer) {
  const page = await load((path, options) => options.headers.Authorization ? withLink(answer)(path, options) : refused, '?link=kw1.abc.def');
  page.elements.token.value = 'pasted';
  page.elements.signin.onclick();
  await page.idle();
  return page;
}
cases['a pasted shared token is told that it cannot be connected'] = async () => {
  const page = await pasted(json(401, { error: 'unauthenticated' }));
  assert.equal(shown(page), "I can't tell who you are from this sign-in. A shared token can't be connected. Sign in with your own account, or paste your own ID token, then open the link from Slack again.");
  assert.equal(page.elements['link-retry'].hidden, true);
  assert.equal(page.elements['link-out'].textContent, NOT_YOU);
};
cases['a person behind a proxy is told to sign out at the identity provider'] = async () => {
  assert.equal((await opened(linkAnswer('ready'))).elements['link-out'].textContent, NOT_YOU);
};
cases['the line for an operator is the sign-in of the request that the link answered, not of an earlier one'] = async () => {
  const bob = 'https://id.example.com#b0b0';
  const page = await opened(linkAnswer('no_match', { signIn: bob }));
  assert.equal(page.elements['link-code'].textContent, `- {system: oidc, id: "${bob}"}`, '/v1/tasks said alice');
  page.elements['link-copy'].onclick();
  assert.equal(page.copied, `- {system: oidc, id: "${bob}"}`);
};
cases['an answer with no sign-in gives no line'] = async () => {
  const page = await opened(linkAnswer('no_record', { signIn: undefined }));
  assert.equal(page.elements['link-line'].hidden, true);
};
cases['a network failure gets its own words and Try again'] = async () => {
  let down = true;
  const page = await opened(body => { if (down) throw new TypeError('Failed to fetch'); return linkAnswer(body.connect ? 'connected' : 'ready'); });
  assert.equal(shown(page), "I couldn't reach the server. Check your connection, then try again.");
  assert.equal(page.elements['link-retry'].hidden, false);
  down = false;
  page.elements['link-retry'].onclick();
  await page.idle();
  assert.equal(shown(page), states.ready[0]);
};
cases['a session that ends before the click gets the card\'s words and Try again'] = async () => {
  let ended = false;
  const page = await opened(body => ended ? redirect : linkAnswer('ready'));
  ended = true;
  page.elements['link-yes'].onclick();
  await page.idle();
  assert.equal(shown(page), "Your sign-in ended, so I didn't connect you. Sign in again, then try again.");
  assert.equal(page.elements['link-retry'].hidden, false);
  ended = false;
  page.elements['link-retry'].onclick();
  await page.idle();
  assert.equal(shown(page), states.ready[0]);
};
for (const status of [503, 403]) {
  cases[`the card shows and asks when /v1/tasks answers ${status}`] = async () => {
    const page = await load((path, options) => path === '/v1/tasks' ? json(status, { error: 'x' }) : withLink(linkAnswer('ready'))(path, options), '?link=kw1.abc.def');
    assert.equal(page.elements.link.hidden, false);
    assert.equal(shown(page), states.ready[0]);
    assert.equal(page.elements['link-yes'].hidden, false);
  };
}
cases['the general line to send an operator hides while the card is open'] = async () => {
  const page = await opened(linkAnswer('connected'));
  assert.equal(page.elements.unlisted.hidden, true, 'the tasks answer says no record lists the sign-in');
  assert.doesNotMatch(page.elements.who.textContent, /no record/i);
};

(async () => {
  for (const [name, run] of Object.entries(cases)) {
    try { await run(); } catch (e) { console.error('FAIL ' + name + '\n' + e.message); process.exitCode = 1; }
  }
})();

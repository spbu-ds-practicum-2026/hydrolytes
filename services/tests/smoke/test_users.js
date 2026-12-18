// Node.js regression test for user registry normalization and loadUsers.
const fs = require('node:fs');
const vm = require('node:vm');
const assert = require('node:assert/strict');
const path = require('node:path');
const root = path.resolve(__dirname, '../..');
const html = fs.readFileSync(path.join(root, 'services/web-client/public/index.html'), 'utf8');
const code = html.match(/<script>([\s\S]*?)<\/script>/)[1].split('(async function init(){')[0];
const config = JSON.parse(fs.readFileSync(path.join(root, 'config/users.json'), 'utf8'));
const elements = {userSelect: {}, status: {style: {}}};
let result = config;
let ok = true;
const sandbox = vm.createContext({
  document: {getElementById: id => elements[id]},
  fetch: async () => ({ok, status: ok ? 200 : 404, json: async () => result}),
});
vm.runInContext(code, sandbox);
(async () => {
  assert.equal(await vm.runInContext('loadUsers()', sandbox), true);
  assert.equal((elements.userSelect.innerHTML.match(/<option/g) || []).length, Object.keys(config).length);
  assert.ok(elements.userSelect.innerHTML.includes('value="15"'));
  assert.equal(await vm.runInContext('normalizeUsers({"1":{"name":"alice"}})[0].email', sandbox), 'alice');
  assert.equal(await vm.runInContext('normalizeUsers([{id:2,email:"bob@mail.example"}])[0].id', sandbox), '2');
  ok = false;
  assert.equal(await vm.runInContext('loadUsers()', sandbox), false);
  assert.equal(elements.userSelect.disabled, true);
  assert.equal(elements.status.style.display, 'block');
  console.log('OK: object/string values, object/nested values, array values, failed fetch');
})().catch(e => { console.error(e); process.exitCode = 1; });

// Run: node --test tests/test_segment_reports.cjs
// DOM tests additionally use jsdom when installed (NODE_PATH may point to it).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const reports = require('../assets/report-tools.js');
let JSDOM;
try { ({ JSDOM } = require('jsdom')); } catch (_) { /* optional browser test dependency */ }

test('issue draft identifies the exact OSM object and encodes Hebrew safely', () => {
  const url = new URL(reports.issueUrl({page: 'https://example.org/HTML/עיר.html?x=1#old', place: 'עיר & כפר', street: 'דרך א׳', rawId: 'r123', official: 'רחוב א', code: '23', status: 'מאושר'}));
  assert.equal(url.pathname, '/baobabprince/streets_name_id/issues/new');
  assert.match(url.searchParams.get('title'), /עיר & כפר — דרך א׳ \(r123\)/);
  const body = url.searchParams.get('body');
  assert.match(body, /יישוב: עיר & כפר/);
  assert.match(body, /שם הרחוב ב־OSM: דרך א׳/);
  assert.match(body, /מקטע OSM: r123 \(https:\/\/www.openstreetmap.org\/relation\/123\)/);
  assert.match(body, /#osm=r123/);
  assert.match(body, /מה הבעיה/);
  assert.match(body, /התוצאה הנכונה/);
  assert.equal(reports.parseId('123').key, 'w123');
  assert.equal(reports.parseId('bad'), null);
});

test('missing ID is not presented as an identified segment', () => {
  const body = new URL(reports.issueUrl({page:'https://example.org/p',place:'יישוב',street:'רחוב',rawId:''})).searchParams.get('body');
  assert.match(body, /לא זוהה מזהה מקטע/);
  assert.match(body, /#street=/);
  assert.doesNotMatch(body, /openstreetmap.org\/(way|node|relation)\//);
});

test('internal segment identifiers are retained without fabricating OSM links', () => {
  const body = new URL(reports.issueUrl({page:'https://example.org/p',place:'יישוב',street:'רחוב',rawId:'123-456-0'})).searchParams.get('body');
  assert.match(body, /מקטע OSM: 123-456-0 \(מזהה מקטע בנתונים/);
  assert.match(body, /#segment=123-456-0/);
  assert.doesNotMatch(body, /openstreetmap.org\/(way|node|relation)\//);
});

function makeRoom(hash = '') {
  let html = fs.readFileSync('HTML/אבו_גוש_roads.html', 'utf8');
  const get = (id) => JSON.parse(html.match(new RegExp(`<script id="${id}" type="application/json">(.*?)</script>`, 's'))[1]);
  const records = [
    ['perfect','רחוב אחד','שם רשמי','1',100,'','','',''],
    ['perfect','רחוב שני','שם רשמי','1',90,'','','',''],
    ['unmatched','רחוב חסר','','','','','','',''],
  ];
  const room = get('room-data');
  Object.assign(room, { geometry: [[],[],[]], osmIds: [['w11','w12'],['w13','123-456-0'],[]], matchInfo: [[],[],[]], missingOfficial: [], missingOfficialTotal: 0, missingOfficialListed: 0 });
  const replace = (id, data) => { html = html.replace(new RegExp(`(<script id="${id}" type="application/json">).*?(</script>)`, 's'), (_, a, b) => a + JSON.stringify(data) + b); };
  replace('street-records', records); replace('room-data', room);
  const dom = new JSDOM(html, {url:'https://example.org/HTML/city.html'+hash, runScripts:'outside-only'});
  dom.window.HTMLElement.prototype.scrollIntoView = function () {};
  dom.window.console.warn = () => {};
  for (const path of ['assets/score-tools.js','assets/report-tools.js','assets/room.js']) dom.window.eval(fs.readFileSync(path,'utf8'));
  return dom;
}

test('row action lists all individual segments and grouped official view preserves street names', {skip: !JSDOM}, () => {
  const dom = makeRoom(); const d = dom.window.document;
  assert.equal(d.getElementById('app-status').dataset.state, 'ready');
  const row = [...d.querySelectorAll('#rows tr')].find(r => r.textContent.includes('רחוב אחד'));
  row.querySelector('.row-report').click();
  let links = [...d.querySelectorAll('#segment-reports .segment-report-link')];
  assert.equal(links.length, 2);
  assert.match(new URL(links[1].href).searchParams.get('body'), /מקטע OSM: w12/);
  // Official grouping joins two OSM names under the same official code.
  d.querySelector('[data-view="official-all"]').click();
  d.querySelector('#rows .row-report').click();
  links = [...d.querySelectorAll('#segment-reports .segment-report-link')];
  assert.equal(links.length, 4);
  assert.match(new URL(links[2].href).searchParams.get('body'), /שם הרחוב ב־OSM: רחוב שני/);
  assert.match(new URL(links[2].href).searchParams.get('body'), /מקטע OSM: w13/);
  dom.window.close();
});

test('deep links select the right street and segment, with fallback for unknown IDs', {skip: !JSDOM}, () => {
  const dom = makeRoom('#osm=w12'); const d = dom.window.document;
  assert.equal(d.getElementById('selection-title').textContent, 'רחוב אחד');
  assert.match(d.getElementById('reported-segment').textContent, /w12/);
  assert.equal(d.querySelector('#reported-segment .segment-osm-link').href, 'https://www.openstreetmap.org/way/12');
  dom.window.location.hash = '#segment=123-456-0&street=' + encodeURIComponent('רחוב שני');
  dom.window.dispatchEvent(new dom.window.HashChangeEvent('hashchange'));
  assert.match(d.getElementById('reported-segment').textContent, /123-456-0/);
  assert.equal(d.querySelector('#reported-segment .segment-osm-link'), null);
  dom.window.location.hash = '#osm=w999';
  dom.window.dispatchEvent(new dom.window.HashChangeEvent('hashchange'));
  assert.match(d.getElementById('app-status').textContent, /לא נמצא/);
  dom.window.location.hash = '#street=' + encodeURIComponent('רחוב חסר');
  dom.window.dispatchEvent(new dom.window.HashChangeEvent('hashchange'));
  assert.equal(d.getElementById('selection-title').textContent, 'רחוב חסר');
  assert.match(d.getElementById('segment-reports').textContent, /מקטע לא מזוהה/);
  dom.window.close();
});

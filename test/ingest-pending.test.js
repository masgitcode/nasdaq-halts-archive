const test = require('node:test');
const assert = require('node:assert/strict');
const { mkdtempSync } = require('node:fs');
const { join } = require('node:path');
const { tmpdir } = require('node:os');

const { initializeDatabase } = require('../src/ingest');
const { runSql, queryJson } = require('../src/sqlite');
const { pendingDates, main } = require('../src/ingest-pending');
const { fetchFeedSnapshot } = require('../src/nasdaq');

const EMPTY_XML = '<rss version="2.0"><channel><pubDate>Wed, 16 Dec 2026 12:00:00 GMT</pubDate><ndaq:numItems>0</ndaq:numItems></channel></rss>';

function database(runs) {
  const dbPath = join(mkdtempSync(join(tmpdir(), 'halts-pending-')), 'halts.sqlite');
  initializeDatabase(dbPath);
  runs.forEach(([date, finished, ok = 1], index) => runSql(dbPath, `
    INSERT INTO ingestion_runs VALUES ('r${index}', 'daily_ingest', '${date}', '${finished}', '${finished}', 0, 0, 0, ${ok}, NULL);`));
  return dbPath;
}

test('late, premarket, skipped and failed dates stay pending until collected after the day ends', () => {
  const dbPath = database([
    ['2026-12-08', '2026-12-08T06:59:30.445Z'], // premarket run
    ['2026-12-09', '2026-12-10T04:59:59.000Z'], // one second before midnight ET
    ['2026-12-10', '2026-12-11T05:00:00.000Z'], // after the day ended
    ['2026-12-11', '2026-12-12T10:00:00.000Z', 0], // failed
  ]);
  const now = Date.parse('2026-12-12T10:53:43Z');
  assert.deepEqual(pendingDates(dbPath, now, 5), ['2026-12-07', '2026-12-08', '2026-12-09', '2026-12-11', '2026-12-12']);
});

test('a run before midnight ET and a daylight-saving change use New York dates', () => {
  const dbPath = database([
    ['2026-10-31', '2026-11-01T04:00:00.000Z'], // midnight EDT
    ['2026-11-01', '2026-11-02T04:59:00.000Z'], // 23:59 EST
  ]);
  assert.deepEqual(pendingDates(dbPath, Date.parse('2026-11-02T04:59:30Z'), 1), ['2026-11-01']);
});

test('one failed date does not stop the others, and the job still fails', async () => {
  const dbPath = database([]);
  const fetchImpl = async (url) => String(url).includes('12152026')
    ? { ok: false, status: 503 }
    : { ok: true, status: 200, text: async () => EMPTY_XML };
  await assert.rejects(
    main({ argv: ['--db', dbPath, '--days', '21'], now: Date.parse('2026-12-16T12:00:00Z'), fetchImpl, stdout: { write() {} } }),
    /2026-12-15/
  );
  const ok = queryJson(dbPath, 'SELECT target_date_et d FROM ingestion_runs WHERE ok = 1 ORDER BY 1;').map((row) => row.d);
  assert.equal(ok.length, 21);
  assert.ok(ok.includes('2026-12-14') && ok.includes('2026-12-16') && !ok.includes('2026-12-15'));
});

test('--days must be a usable number', async () => {
  await assert.rejects(main({ argv: ['--db', database([]), '--days', 'x'] }), /--days/);
});

test('a 200 response without the feed is retried and never read as zero halts', async () => {
  const page = { ok: true, status: 200, text: async () => '<html><body>Request</body></html>' };
  let calls = 0;
  const recovers = async () => (calls += 1) < 3 ? page : { ok: true, status: 200, text: async () => EMPTY_XML };
  assert.equal((await fetchFeedSnapshot({ haltdate: '12152026', fetchImpl: recovers, retryMs: 1 })).items.length, 0);
  assert.equal(calls, 3);
  await assert.rejects(fetchFeedSnapshot({ haltdate: '12152026', fetchImpl: async () => page, retryMs: 1 }), /incomplete/);
});

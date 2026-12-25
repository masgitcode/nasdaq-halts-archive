const { ingestDate, getTodayEtDate, nextIsoDate, initializeDatabase } = require('./ingest');
const { parseArgs, DEFAULT_DB_PATH } = require('./ingest-day');
const { parseEasternDateTime } = require('./nasdaq');
const { queryJson } = require('./sqlite');

const LOOKBACK_DAYS = 21;

function shiftIsoDate(dateEt, days) {
  return new Date(Date.parse(`${dateEt}T00:00:00Z`) + days * 86400000).toISOString().slice(0, 10);
}

// A date is complete once a successful run finished after that ET day ended.
// GitHub often starts this job hours late, so the current date alone can skip a session
// or record an empty premarket one.
function pendingDates(dbPath, now = Date.now(), lookbackDays = LOOKBACK_DAYS) {
  const today = getTodayEtDate(now);
  const from = shiftIsoDate(today, -lookbackDays);
  const rows = queryJson(
    dbPath,
    `SELECT target_date_et, MAX(finished_at_utc) AS finished
       FROM ingestion_runs WHERE ok = 1 AND target_date_et >= '${from}' GROUP BY target_date_et;`
  );
  const finished = new Map(rows.map((row) => [row.target_date_et, Date.parse(row.finished)]));
  const dates = [];
  for (let date = from; date <= today; date = nextIsoDate(date)) {
    const [year, month, day] = nextIsoDate(date).split('-');
    const dayEnd = parseEasternDateTime(`${month}/${day}/${year}`, '00:00:00');
    if (!(finished.get(date) >= dayEnd)) dates.push(date);
  }
  return dates;
}

function parseDays(argv) {
  const index = argv.indexOf('--days');
  if (index < 0) return LOOKBACK_DAYS;
  const days = Number(argv[index + 1]);
  if (!Number.isInteger(days) || days < 0 || days > 400) throw new Error('--days must be a whole number from 0 to 400.');
  return days;
}

async function main(options = {}) {
  const argv = options.argv || process.argv.slice(2);
  const { dbPath } = parseArgs(argv);
  const days = parseDays(argv);
  const stdout = options.stdout || process.stdout;
  initializeDatabase(dbPath);
  const results = [];
  const failures = [];
  for (const targetDateEt of pendingDates(dbPath, options.now, days)) {
    try {
      results.push(await ingestDate({ dbPath, targetDateEt, fetchImpl: options.fetchImpl || global.fetch }));
    } catch (error) {
      failures.push(`${targetDateEt}: ${error?.message || error}`);
    }
  }
  stdout.write(`${JSON.stringify(results, null, 2)}\n`);
  if (failures.length) throw new Error(`Could not collect ${failures.join('; ')}`);
  return results;
}

if (require.main === module) {
  main().catch((error) => {
    console.error(String(error?.message || error));
    process.exitCode = 1;
  });
}

module.exports = { DEFAULT_DB_PATH, LOOKBACK_DAYS, pendingDates, main };

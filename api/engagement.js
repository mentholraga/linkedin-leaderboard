const { google } = require('googleapis');

// --------------------------- Utilities ---------------------------

const SHEET_ID = process.env.GOOGLE_SHEET_ID;
const SA_EMAIL = process.env.GOOGLE_SERVICE_ACCOUNT_EMAIL;
const SA_PK = process.env.GOOGLE_PRIVATE_KEY?.replace(/\\n/g, '\n');

const SHEET_TAB = 'Employee posting';

function setCors(res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
}

function assertEnv() {
  const missing = [];
  if (!SHEET_ID) missing.push('GOOGLE_SHEET_ID');
  if (!SA_EMAIL) missing.push('GOOGLE_SERVICE_ACCOUNT_EMAIL');
  if (!SA_PK) missing.push('GOOGLE_PRIVATE_KEY');
  if (missing.length) {
    const err = new Error(`Missing required environment variables: ${missing.join(', ')}`);
    err.code = 'ENV_VARS_MISSING';
    throw err;
  }
}

async function getSheetsClient() {
  assertEnv();
  const auth = new google.auth.JWT(
    SA_EMAIL,
    null,
    SA_PK,
    ['https://www.googleapis.com/auth/spreadsheets.readonly']
  );
  return google.sheets({ version: 'v4', auth });
}

const MONTHS = [
  'january','february','march','april','may','june',
  'july','august','september','october','november','december'
];

function coerceNumber(v) {
  if (v === null || typeof v === 'undefined' || v === '') return null;
  const n = Number(v);
  return Number.isFinite(n) ? n : null;
}

// Parses a month/year block header like "July 2026" (or "07/2026", "2026-07") into
// an ISO period key (YYYY-MM) and a display label. Returns null if unparseable.
function parseMonthHeader(label) {
  if (!label) return null;
  const raw = String(label).trim();
  if (!raw) return null;

  const lower = raw.toLowerCase();
  const monthIndex = MONTHS.findIndex(m => lower.includes(m));
  const yearMatch = raw.match(/\b(20\d{2})\b/);
  if (monthIndex >= 0 && yearMatch) {
    const yyyy = Number(yearMatch[1]);
    const mm = String(monthIndex + 1).padStart(2, '0');
    return { periodKey: `${yyyy}-${mm}`, label: raw };
  }

  const mY = raw.match(/^(\d{1,2})[\/\-](\d{4})$/);
  if (mY) {
    const mm = String(Number(mY[1])).padStart(2, '0');
    const yyyy = mY[2];
    return { periodKey: `${yyyy}-${mm}`, label: raw };
  }

  const yM = raw.match(/^(\d{4})[\/\-](\d{1,2})$/);
  if (yM) {
    const yyyy = yM[1];
    const mm = String(Number(yM[2])).padStart(2, '0');
    return { periodKey: `${yyyy}-${mm}`, label: raw };
  }

  return null;
}

// --------------------------- Data Access ---------------------------

async function getPostingSheet() {
  const sheets = await getSheetsClient();

  const range = `${SHEET_TAB}!A1:ZZ3000`;
  const resp = await sheets.spreadsheets.values.get({
    spreadsheetId: SHEET_ID,
    range,
    valueRenderOption: 'UNFORMATTED_VALUE',
    dateTimeRenderOption: 'FORMATTED_STRING'
  });

  const values = resp?.data?.values || [];
  if (values.length < 2) return { monthRow: [], subHeaderRow: [], rows: [] };

  const [monthRow, subHeaderRow, ...rows] = values;
  return { monthRow, subHeaderRow, rows };
}

// --------------------------- Column Detection ---------------------------

const METRIC_KEYS = ['posts', 'likes', 'comments', 'shares'];

function findIdentityColumns(subHeaderRow) {
  const norm = subHeaderRow.map(h => String(h || '').trim().toLowerCase());

  const find = (candidates) => {
    for (const c of candidates) {
      const idx = norm.indexOf(c);
      if (idx >= 0) return idx;
    }
    return -1;
  };

  return {
    firstName: find(['first name (legal)', 'first name']),
    lastName: find(['last name (legal)', 'last name']),
    linkedinProfile: find(['linkedin profile', 'linkedin']),
    status: find(['status']),
    businessLine: find(['business line', 'business', 'businessline'])
  };
}

// Groups metric columns into month blocks by forward-filling the (merged-cell style)
// month header across the columns it spans, then matching each column's sub-header
// (Posts/Likes/Comments/Shares) within that block. Flexible to block width/order and
// to however many month blocks exist - nothing about specific months is hardcoded.
function detectPeriods(monthRow, subHeaderRow, identityCols) {
  const width = subHeaderRow.length;
  const identitySet = new Set(Object.values(identityCols).filter(i => i >= 0));

  const periodsByKey = new Map();
  let currentPeriod = null;

  for (let col = 0; col < width; col++) {
    if (identitySet.has(col)) continue;

    const monthLabel = String(monthRow[col] || '').trim();
    if (monthLabel) {
      const parsed = parseMonthHeader(monthLabel);
      currentPeriod = parsed ? parsed : null;
    }

    const subHeader = String(subHeaderRow[col] || '').trim().toLowerCase();
    const metricKey = METRIC_KEYS.find(k => k === subHeader);
    if (!metricKey || !currentPeriod) continue;

    if (!periodsByKey.has(currentPeriod.periodKey)) {
      periodsByKey.set(currentPeriod.periodKey, {
        periodKey: currentPeriod.periodKey,
        label: currentPeriod.label,
        columns: {}
      });
    }
    periodsByKey.get(currentPeriod.periodKey).columns[metricKey] = col;
  }

  return Array.from(periodsByKey.values()).sort((a, b) => a.periodKey.localeCompare(b.periodKey));
}

// --------------------------- Transformation ---------------------------

function buildEmployeeFromRow(row, identityCols, periods) {
  const get = (idx) => (idx >= 0 && typeof row[idx] !== 'undefined') ? row[idx] : '';

  const firstName = String(get(identityCols.firstName) || '').trim();
  const lastName = String(get(identityCols.lastName) || '').trim();
  const linkedinProfile = String(get(identityCols.linkedinProfile) || '').trim();
  const status = String(get(identityCols.status) || '').trim();
  const businessLine = String(get(identityCols.businessLine) || '').trim() || 'Unassigned';

  const engagement = {};
  const totals = { posts: 0, likes: 0, comments: 0, shares: 0 };

  for (const period of periods) {
    const posts = coerceNumber(get(period.columns.posts));
    const likes = coerceNumber(get(period.columns.likes));
    const comments = coerceNumber(get(period.columns.comments));
    const shares = coerceNumber(get(period.columns.shares));

    if (posts === null && likes === null && comments === null && shares === null) continue;

    const entry = {
      posts: posts ?? 0,
      likes: likes ?? 0,
      comments: comments ?? 0,
      shares: shares ?? 0
    };
    engagement[period.periodKey] = entry;

    totals.posts += entry.posts;
    totals.likes += entry.likes;
    totals.comments += entry.comments;
    totals.shares += entry.shares;
  }

  return { firstName, lastName, linkedinProfile, status, businessLine, engagement, metrics: totals };
}

function buildEngagementPayload(sheet) {
  const { monthRow, subHeaderRow, rows } = sheet;
  if (!subHeaderRow.length) return { employees: [], summary: baseSummary() };

  const identityCols = findIdentityColumns(subHeaderRow);
  const periods = detectPeriods(monthRow, subHeaderRow, identityCols);

  const employees = [];
  for (const row of rows) {
    const status = String((identityCols.status >= 0 ? row[identityCols.status] : '') || '').trim();
    const first = String((identityCols.firstName >= 0 ? row[identityCols.firstName] : '') || '').trim();
    const last = String((identityCols.lastName >= 0 ? row[identityCols.lastName] : '') || '').trim();
    if (!first && !last) continue;
    if (status && status.toLowerCase() !== 'active') continue;

    employees.push(buildEmployeeFromRow(row, identityCols, periods));
  }

  const summary = computeSummary(employees);
  return { employees, summary };
}

function baseSummary() {
  return {
    lastUpdated: new Date().toISOString(),
    totalEmployees: 0,
    totalPosts: 0,
    totalLikes: 0,
    totalComments: 0,
    totalShares: 0,
    topPoster: null
  };
}

function computeSummary(employees) {
  const s = baseSummary();
  s.totalEmployees = employees.length;
  s.totalPosts = employees.reduce((acc, e) => acc + (e.metrics?.posts || 0), 0);
  s.totalLikes = employees.reduce((acc, e) => acc + (e.metrics?.likes || 0), 0);
  s.totalComments = employees.reduce((acc, e) => acc + (e.metrics?.comments || 0), 0);
  s.totalShares = employees.reduce((acc, e) => acc + (e.metrics?.shares || 0), 0);

  const top = employees.reduce((best, e) =>
    (e.metrics?.posts || 0) > (best?.metrics?.posts ?? -Infinity) ? e : best, null);
  if (top && (top.metrics?.posts || 0) > 0) {
    s.topPoster = `${top.firstName || ''} ${top.lastName || ''}`.trim() || null;
  }

  return s;
}

// --------------------------- API Handler ---------------------------

module.exports = async function handler(req, res) {
  setCors(res);
  if (req.method === 'OPTIONS') return res.status(200).end();
  if (req.method !== 'GET') return res.status(405).json({ error: 'Method not allowed' });

  try {
    const sheet = await getPostingSheet();
    const payload = buildEngagementPayload(sheet);
    return res.status(200).json(payload);
  } catch (error) {
    console.error('[engagement API] Error:', error);
    return res.status(500).json({
      error: 'Failed to fetch engagement data',
      code: error?.code || 'INTERNAL_ERROR',
      details: error?.message || 'Unknown error'
    });
  }
};

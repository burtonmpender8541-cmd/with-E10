
const VERSION = "ETH-E10 Observer 1.3";

function json(data, status = 200) {
  return Response.json(data, {
    status,
    headers: {
      "Access-Control-Allow-Origin": "*",
      "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
      "Access-Control-Allow-Headers": "Content-Type, Authorization",
      "Cache-Control": "no-store"
    }
  });
}

function authorized(request, env) {
  return Boolean(
    env.UPLOAD_TOKEN &&
    request.headers.get("Authorization") ===
    "Bearer " + env.UPLOAD_TOKEN
  );
}

async function initDB(env) {
  if (!env.D8) {
    throw new Error("D8 binding not found");
  }

  await env.D8.prepare(`
    CREATE TABLE IF NOT EXISTS r02_dual_records (
      id TEXT PRIMARY KEY,
      track TEXT NOT NULL,
      signal_minute INTEGER NOT NULL,
      observed INTEGER NOT NULL,
      start INTEGER NOT NULL,
      end INTEGER NOT NULL,
      direction INTEGER NOT NULL,
      imbalance REAL NOT NULL,
      volume_ratio REAL NOT NULL,
      alignment REAL NOT NULL,
      status TEXT NOT NULL,
      entry REAL,
      exit REAL,
      settled_at INTEGER,
      pnl REAL,
      updated_at TEXT NOT NULL
    )
  `).run();

  await env.D8.prepare(`
    CREATE INDEX IF NOT EXISTS idx_r02_dual_track
    ON r02_dual_records(track, start)
  `).run();
}

function validate(r) {
  if (!r || typeof r !== "object") return false;

  if (!["A", "B"].includes(r.track)) return false;

  const numbers = [
    r.signalMinute,
    r.observed,
    r.start,
    r.end,
    r.direction,
    r.imbalance,
    r.volumeRatio,
    r.alignment
  ];

  if (!numbers.every(Number.isFinite)) return false;

  const times = [
    r.signalMinute,
    r.observed,
    r.start,
    r.end
  ];

  if (!times.every(Number.isSafeInteger)) return false;

  if (r.signalMinute % 60000 !== 0) return false;

  if (
    r.observed < r.signalMinute ||
    r.observed >= r.signalMinute + 60000
  ) return false;

  if (r.observed > Date.now() + 5000) return false;

  if (r.end - r.start !== 600000) return false;

  if (r.track === "A") {
    if (r.start !== r.signalMinute) return false;
  }

  if (r.track === "B") {
    if (r.start < r.observed) return false;
    if (r.start - r.observed > 10000) return false;

    if (!Number.isFinite(r.entry) || r.entry <= 0) {
      return false;
    }
  }

  if (![1, -1].includes(r.direction)) return false;

  if (
    Math.abs(r.imbalance) < 0.2 ||
    Math.abs(r.imbalance) > 1
  ) return false;

  if (r.volumeRatio < 2.5) return false;
  if (r.alignment < 1) return false;

  if (r.direction !== -Math.sign(r.imbalance)) {
    return false;
  }

  if (!["PENDING", "DONE", "INVALID"].includes(r.status)) {
    return false;
  }

  if (r.status === "DONE") {
    if (Date.now() < r.end) return false;

    if (![r.entry, r.exit].every(Number.isFinite)) {
      return false;
    }

    if (r.entry <= 0 || r.exit <= 0) return false;

    if (!Number.isSafeInteger(r.settledAt)) return false;

    if (r.settledAt < r.end) return false;

    if (r.settledAt > Date.now() + 5000) return false;

    if (
      r.track === "B" &&
      r.settledAt - r.end > 5000
    ) return false;
  }

  if (
    r.status === "INVALID" &&
    Date.now() < r.end
  ) return false;

  return true;
}

async function upload(request, env) {
  const body = await request.json();

  if (!Array.isArray(body.records)) {
    return json({
      error: "records must be an array"
    }, 400);
  }

  if (body.records.length > 100) {
    return json({
      error: "Maximum 100 records"
    }, 400);
  }

  if (!body.records.every(validate)) {
    return json({
      error: "Invalid research record"
    }, 400);
  }

  await initDB(env);

  const statements = [];

  for (const r of body.records) {
    const id = r.track + ":" + r.signalMinute;

    let pnl = null;

    const entry = Number.isFinite(r.entry)
      ? r.entry
      : null;

    const exit = r.status === "DONE"
      ? r.exit
      : null;

    const settledAt = r.status === "DONE"
      ? r.settledAt
      : null;

    if (r.status === "DONE") {
      const move = Math.sign(exit - entry);

      pnl = move === 0
        ? 0
        : move === r.direction
          ? 0.8
          : -1;
    }

    statements.push(
      env.D8.prepare(`
        INSERT INTO r02_dual_records (
          id,
          track,
          signal_minute,
          observed,
          start,
          end,
          direction,
          imbalance,
          volume_ratio,
          alignment,
          status,
          entry,
          exit,
          settled_at,
          pnl,
          updated_at
        )
        VALUES (
          ?, ?, ?, ?, ?, ?, ?, ?,
          ?, ?, ?, ?, ?, ?, ?, ?
        )

        ON CONFLICT(id) DO UPDATE SET
          status = excluded.status,
          entry = excluded.entry,
          exit = excluded.exit,
          settled_at = excluded.settled_at,
          pnl = excluded.pnl,
          updated_at = excluded.updated_at

        WHERE r02_dual_records.status = 'PENDING'
          AND excluded.status IN ('DONE', 'INVALID')
          AND r02_dual_records.direction = excluded.direction
          AND r02_dual_records.observed = excluded.observed
          AND r02_dual_records.start = excluded.start
          AND r02_dual_records.end = excluded.end
          AND r02_dual_records.imbalance = excluded.imbalance
          AND r02_dual_records.volume_ratio = excluded.volume_ratio
          AND r02_dual_records.alignment = excluded.alignment
          AND (
            r02_dual_records.track = 'A'
            OR r02_dual_records.entry = excluded.entry
          )
      `).bind(
        id,
        r.track,
        r.signalMinute,
        r.observed,
        r.start,
        r.end,
        r.direction,
        r.imbalance,
        r.volumeRatio,
        r.alignment,
        r.status,
        entry,
        exit,
        settledAt,
        pnl,
        new Date().toISOString()
      )
    );
  }

  if (statements.length) {
    await env.D8.batch(statements);
  }

  return json({
    status: "ok",
    received: body.records.length,
    version: VERSION
  });
}

function calculateStats(records) {
  const sorted = [...records].sort(
    (a, b) => a.start - b.start
  );

  const done = sorted.filter(
    r => r.status === "DONE"
  );

  const wins = done.filter(r => r.pnl > 0).length;
  const losses = done.filter(r => r.pnl < 0).length;
  const ties = done.filter(r => r.pnl === 0).length;

  let equity = 0;
  let peak = 0;
  let maxDrawdown = 0;
  let lossStreak = 0;
  let maxLossStreak = 0;
  let previousEnd = 0;
  let overlapCount = 0;

  for (const r of sorted) {
    if (r.start < previousEnd) overlapCount++;
    previousEnd = Math.max(previousEnd, r.end);
  }

  for (const r of done) {
    equity += r.pnl;
    peak = Math.max(peak, equity);

    maxDrawdown = Math.max(
      maxDrawdown,
      peak - equity
    );

    lossStreak = r.pnl < 0
      ? lossStreak + 1
      : 0;

    maxLossStreak = Math.max(
      maxLossStreak,
      lossStreak
    );
  }

  return {
    total: sorted.length,
    settled: done.length,

    pending: sorted.filter(
      r => r.status === "PENDING"
    ).length,

    invalid: sorted.filter(
      r => r.status === "INVALID"
    ).length,

    wins,
    losses,
    ties,

    winRate: wins + losses
      ? wins / (wins + losses)
      : null,

    profit: Number(equity.toFixed(4)),

    expectation: done.length
      ? Number((equity / done.length).toFixed(6))
      : null,

    maxDrawdown: Number(maxDrawdown.toFixed(4)),
    maxLossStreak,
    overlapCount,

    recent: sorted.slice(-20).reverse()
  };
}

async function getStats(env) {
  await initDB(env);

  const result = await env.D8.prepare(`
    SELECT *
    FROM r02_dual_records
    ORDER BY start ASC
  `).all();

  const records = result.results || [];

  const a = records.filter(r => r.track === "A");
  const b = records.filter(r => r.track === "B");

  let legacy = [];

  const oldTable = await env.D8.prepare(`
    SELECT name
    FROM sqlite_master
    WHERE type = 'table'
      AND name = 'r02_records'
  `).first();

  if (oldTable) {
    const old = await env.D8.prepare(`
      SELECT *
      FROM r02_records
      ORDER BY start ASC
    `).all();

    legacy = old.results || [];
  }

  return {
    project: VERSION,
    mode: "research-only",
    model: "R02",
    source: "client-reported spot simulation",

    trackA: {
      description: "Theoretical minute-open benchmark",
      ...calculateStats(a)
    },

    trackB: {
      description: "Prospective spot-price observation",
      settlementToleranceMs: 5000,
      ...calculateStats(b)
    },

    legacy: {
      description: "Previous one-minute-delay simulation",
      ...calculateStats(legacy)
    }
  };
}

async function health(env) {
  await initDB(env);

  const result = await env.D8.prepare(`
    SELECT COUNT(*) AS total
    FROM r02_dual_records
  `).first();

  return {
    project: VERSION,
    status: "ok",
    mode: "research-only",
    checkedAt: new Date().toISOString(),

    model: {
      name: "R02",
      windowMinutes: 15,
      volumeBaselineMinutes: 1440,
      volumeRatio: 2.5,
      imbalance: 0.2,
      alignment: 1,
      holdingSeconds: 600
    },

    tracks: {
      A: "theoretical",
      B: "prospective-spot",
      legacy: "preserved"
    },

    market: {
      status: "client-side",
      cloudFetch: "disabled"
    },

    authentication: {
      configured: Boolean(env.UPLOAD_TOKEN)
    },

    database: {
      status: "ok",
      binding: "D8",
      researchRecords: result.total
    }
  };
}

export default {
  async fetch(request, env) {
    try {
      const url = new URL(request.url);

      if (request.method === "OPTIONS") {
        return new Response(null, {
          status: 204,
          headers: {
            "Access-Control-Allow-Origin": "*",
            "Access-Control-Allow-Methods":
              "GET, POST, OPTIONS",
            "Access-Control-Allow-Headers":
              "Content-Type, Authorization"
          }
        });
      }

      if (
        request.method === "GET" &&
        (
          url.pathname === "/" ||
          url.pathname === "/health"
        )
      ) {
        return json(await health(env));
      }

      if (
        url.pathname === "/upload" ||
        url.pathname === "/stats"
      ) {
        if (!authorized(request, env)) {
          return json({
            error: "Unauthorized"
          }, 401);
        }
      }

      if (
        request.method === "POST" &&
        url.pathname === "/upload"
      ) {
        return await upload(request, env);
      }

      if (
        request.method === "GET" &&
        url.pathname === "/stats"
      ) {
        return json(await getStats(env));
      }

      return json({
        error: "Not found"
      }, 404);

    } catch (error) {
      console.error(String(error));

      return json({
        status: "error",
        message: "Request failed"
      }, 500);
    }
  },

  async scheduled(event, env, ctx) {
    // Cloud market requests remain disabled.
    // Research-only client synchronization.
  }
};

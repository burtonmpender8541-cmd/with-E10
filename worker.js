
const VERSION = "ETH-E10 Observer 1.2";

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
    CREATE TABLE IF NOT EXISTS r02_records (
      start INTEGER PRIMARY KEY,
      observed INTEGER NOT NULL,
      end INTEGER NOT NULL,
      direction INTEGER NOT NULL,
      imbalance REAL NOT NULL,
      volume_ratio REAL NOT NULL,
      alignment REAL NOT NULL,
      status TEXT NOT NULL,
      entry REAL,
      exit REAL,
      pnl REAL,
      updated_at TEXT NOT NULL
    )
  `).run();
}

function validate(r) {
  if (!r || typeof r !== "object") return false;

  const numbers = [
    r.start,
    r.observed,
    r.end,
    r.direction,
    r.imbalance,
    r.volumeRatio,
    r.alignment
  ];

  if (!numbers.every(Number.isFinite)) return false;

  if (!Number.isSafeInteger(r.start)) return false;
  if (r.start % 60000 !== 0) return false;
  if (r.end - r.start !== 600000) return false;

  if (r.start <= r.observed) return false;
  if (r.start - r.observed > 60000) return false;
  if (r.observed > Date.now() + 5000) return false;

  if (![1, -1].includes(r.direction)) return false;

  if (Math.abs(r.imbalance) < 0.2) return false;
  if (Math.abs(r.imbalance) > 1) return false;
  if (r.volumeRatio < 2.5) return false;
  if (r.alignment < 1) return false;

  if (r.direction !== -Math.sign(r.imbalance)) {
    return false;
  }

  if (!["PENDING", "DONE"].includes(r.status)) {
    return false;
  }

  if (r.status === "DONE") {
    if (Date.now() < r.end) return false;

    if (![r.entry, r.exit].every(Number.isFinite)) {
      return false;
    }

    if (r.entry <= 0 || r.exit <= 0) return false;
  }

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
      error: "Maximum 100 records per request"
    }, 400);
  }

  const records = body.records;

  if (!records.every(validate)) {
    return json({
      error: "Invalid research record"
    }, 400);
  }

  await initDB(env);

  const statements = [];

  for (const r of records) {
    let pnl = null;
    let entry = null;
    let exit = null;

    if (r.status === "DONE") {
      entry = r.entry;
      exit = r.exit;

      const move = Math.sign(exit - entry);

      pnl = move === 0
        ? 0
        : move === r.direction
          ? 0.8
          : -1;
    }

    statements.push(
      env.D8.prepare(`
        INSERT INTO r02_records (
          start,
          observed,
          end,
          direction,
          imbalance,
          volume_ratio,
          alignment,
          status,
          entry,
          exit,
          pnl,
          updated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)

        ON CONFLICT(start) DO UPDATE SET
          status = excluded.status,
          entry = excluded.entry,
          exit = excluded.exit,
          pnl = excluded.pnl,
          updated_at = excluded.updated_at

        WHERE r02_records.status = 'PENDING'
          AND excluded.status = 'DONE'
          AND r02_records.direction = excluded.direction
          AND r02_records.observed = excluded.observed
          AND r02_records.imbalance = excluded.imbalance
          AND r02_records.volume_ratio = excluded.volume_ratio
          AND r02_records.alignment = excluded.alignment
      `).bind(
        r.start,
        r.observed,
        r.end,
        r.direction,
        r.imbalance,
        r.volumeRatio,
        r.alignment,
        r.status,
        entry,
        exit,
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
    received: records.length,
    version: VERSION
  });
}

async function getStats(env) {
  await initDB(env);

  const result = await env.D8.prepare(`
    SELECT *
    FROM r02_records
    ORDER BY start ASC
  `).all();

  const records = result.results || [];

  const done = records.filter(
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
  let overlapCount = 0;
  let previousEnd = 0;

  for (const r of records) {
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
    project: VERSION,
    mode: "research-only",
    model: "R02",
    source: "client-reported spot simulation",
    entryDelayMinutes: 1,
    total: records.length,
    settled: done.length,
    pending: records.length - done.length,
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
    recent: records.slice(-20).reverse()
  };
}

async function health(env) {
  await initDB(env);

  const result = await env.D8.prepare(`
    SELECT COUNT(*) AS total
    FROM r02_records
  `).first();

  return {
    project: VERSION,
    status: "ok",
    mode: "research-only",
    checkedAt: new Date().toISOString(),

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
        (url.pathname === "/" ||
         url.pathname === "/health")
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
    // 云端行情接口暂时停用。
    // 保留定时触发器，不再反复请求403接口。
  }
};

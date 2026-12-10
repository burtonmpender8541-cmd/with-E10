const VERSION = "ETH-E10 Observer 1.0";

async function checkMarket() {
  const url =
    "https://data-api.binance.vision/api/v3/klines" +
    "?symbol=ETHUSDT&interval=1m&limit=20";

  const response = await fetch(url);

  if (!response.ok) {
    throw new Error("Market HTTP " + response.status);
  }

  const data = await response.json();
  const now = Date.now();
  const closed = data.filter(k => Number(k[6]) < now);
  const last = closed[closed.length - 1];

  if (!last) {
    throw new Error("No closed candles");
  }

  return {
    symbol: "ETHUSDT",
    price: Number(last[4]),
    candleTime: Number(last[0]),
    checkedAt: now
  };
}

async function initDB(env) {
  if (!env.D8) {
    throw new Error("D8 binding missing");
  }

  await env.D8.prepare(`
    CREATE TABLE IF NOT EXISTS market_checks (
      candle_time INTEGER PRIMARY KEY,
      price REAL NOT NULL,
      checked_at INTEGER NOT NULL
    )
  `).run();
}

async function saveMarket(env) {
  await initDB(env);

  const market = await checkMarket();

  await env.D8.prepare(`
    INSERT OR IGNORE INTO market_checks
    (candle_time, price, checked_at)
    VALUES (?, ?, ?)
  `).bind(
    market.candleTime,
    market.price,
    market.checkedAt
  ).run();

  console.log(JSON.stringify({
    status: "ok",
    database: "D8",
    ...market
  }));
}

async function getStatus(env) {
  await initDB(env);

  const market = await checkMarket();

  const count = await env.D8.prepare(`
    SELECT COUNT(*) AS total
    FROM market_checks
  `).first();

  const latest = await env.D8.prepare(`
    SELECT *
    FROM market_checks
    ORDER BY candle_time DESC
    LIMIT 1
  `).first();

  return {
    project: VERSION,
    mode: "research-only",
    status: "ok",
    database: "connected",
    symbol: market.symbol,
    price: market.price,
    savedRecords: count.total,
    latestSaved: latest,
    checkedAt: new Date().toISOString(),
    model: "R02 pending",
    realTrading: false
  };
}

export default {
  async fetch(request, env) {
    try {
      return Response.json(
        await getStatus(env)
      );
    } catch (error) {
      return Response.json({
        project: VERSION,
        status: "error",
        message: String(error)
      }, { status: 502 });
    }
  },

  async scheduled(event, env, ctx) {
    ctx.waitUntil(
      saveMarket(env)
        .catch(error => {
          console.error(String(error));
          throw error;
        })
    );
  }
};

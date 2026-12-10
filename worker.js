const VERSION = "ETH-E10 Observer 1.1";

async function checkMarket() {
  const url =
    "https://data-api.binance.vision/api/v3/klines" +
    "?symbol=ETHUSDT&interval=1m&limit=20";

  const start = Date.now();

  try {
    const response = await fetch(url);
    const body = await response.text();

    const result = {
      status: response.ok ? "ok" : "error",
      httpStatus: response.status,
      latencyMs: Date.now() - start,
      contentType: response.headers.get("content-type"),
      server: response.headers.get("server"),
      checkedAt: new Date().toISOString()
    };

    if (!response.ok) {
      result.errorBody = body.slice(0, 2000);
      return result;
    }

    const data = JSON.parse(body);

    const closed = data.filter(
      k => Number(k[6]) < Date.now()
    );

    const last = closed[closed.length - 1];

    if (!last) {
      throw new Error("No closed candles");
    }

    result.symbol = "ETHUSDT";
    result.price = Number(last[4]);
    result.candleTime =
      new Date(Number(last[6])).toISOString();

    return result;

  } catch (error) {
    return {
      status: "error",
      message: String(error)
    };
  }
}

async function checkDatabase(env) {
  try {
    if (!env.D8) {
      throw new Error("D8 binding not found");
    }

    await env.D8.prepare(`
      CREATE TABLE IF NOT EXISTS system_health (
        id INTEGER PRIMARY KEY,
        checked_at TEXT NOT NULL,
        market_status TEXT NOT NULL
      )
    `).run();

    const result = await env.D8.prepare(`
      SELECT COUNT(*) AS total
      FROM system_health
    `).first();

    return {
      status: "ok",
      binding: "D8",
      totalRecords: result.total
    };

  } catch (error) {
    return {
      status: "error",
      message: String(error)
    };
  }
}

async function runCheck(env, save) {
  const market = await checkMarket();
  const database = await checkDatabase(env);

  if (save && database.status === "ok") {
    try {
      await env.D8.prepare(`
        INSERT INTO system_health
        (checked_at, market_status)
        VALUES (?, ?)
      `).bind(
        new Date().toISOString(),
        market.status
      ).run();

      database.writeStatus = "ok";

    } catch (error) {
      database.writeStatus = "error";
      database.writeError = String(error);
    }
  }

  return {
    project: VERSION,
    mode: "research-only",
    checkedAt: new Date().toISOString(),
    market,
    database
  };
}

export default {
  async fetch(request, env) {
    const result = await runCheck(env, false);

    return Response.json(result);
  },

  async scheduled(event, env, ctx) {
    ctx.waitUntil(
      runCheck(env, true)
        .then(result => {
          console.log(JSON.stringify(result));
        })
        .catch(error => {
          console.error(String(error));
        })
    );
  }
};

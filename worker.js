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
    project: "ETH-E10",
    mode: "research-only",
    status: "ok",
    symbol: "ETHUSDT",
    price: Number(last[4]),
    candleTime: new Date(Number(last[6])).toISOString(),
    checkedAt: new Date().toISOString()
  };
}

export default {
  async fetch() {
    try {
      return Response.json(await checkMarket());
    } catch (error) {
      return Response.json({
        status: "error",
        message: String(error)
      }, { status: 502 });
    }
  },

  async scheduled(event, env, ctx) {
    ctx.waitUntil(
      checkMarket()
        .then(result => console.log(JSON.stringify(result)))
        .catch(error => console.error(String(error)))
    );
  }
};

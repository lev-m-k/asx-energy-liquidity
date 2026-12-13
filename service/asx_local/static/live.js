// "Today (provisional)" panel for the ASX liquidity dashboard.
// Injected by the local service. Reuses the dashboard's own CSS classes, fetches /live.json
// every 60 s and never touches the daily (final) figures. Also shows the daily build status.
(function () {
  const REFRESH_MS = 60000;
  const STALE_MIN = 3;
  const STATES = { N: "NSW", Q: "QLD", V: "VIC", S: "SA" };
  let filter = "ALL";
  let showAll = false;
  let data = null;

  const esc = (s) => String(s == null ? "" : s).replace(/[&<>"']/g, (c) =>
    ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
  const num = (v, d = 2) => (v == null || Number.isNaN(v)) ? "—"
    : Number(v).toLocaleString("en-AU", { minimumFractionDigits: d, maximumFractionDigits: d });
  const sgn = (v, d = 2) => (v == null || Number.isNaN(v)) ? "—"
    : (v > 0 ? "+" : v < 0 ? "−" : "") + num(Math.abs(v), d);
  const cls = (v) => (v > 0 ? "pos" : v < 0 ? "neg" : "");

  const host = document.querySelector("main.container") || document.body;
  const box = document.createElement("section");
  box.className = "section";
  box.id = "livePanel";
  host.insertBefore(box, host.firstChild);

  function stale(meta) {
    if (!meta || !meta.last_poll) return null;
    if (!["Trading", "Pre-open"].includes(meta.market_state)) return null;
    const mins = (Date.now() - new Date(meta.last_poll).getTime()) / 60000;
    return mins > STALE_MIN ? Math.round(mins) : null;
  }

  function buildLine() {
    const b = (data && data.service && data.service.daily_build) || {};
    if (b.running) return { bad: false, txt: "Daily build running now" };
    if (!b.result) return null;
    const when = (b.last_attempt || "").replace("T", " ").slice(0, 16);
    return b.result === "ok" ? { bad: false, txt: `Daily build OK (${when})` }
      : { bad: true, txt: `Daily build ${b.result} (attempt ${b.attempts}, ${when}) - see ${b.log || "the log"}` };
  }

  function render() {
    const bl = buildLine();
    if (!data || !data.meta || !data.meta.last_poll) {
      box.innerHTML = bl && bl.bad ? `<div class="notice show"><strong>${esc(bl.txt)}</strong></div>` : "";
      return;
    }
    const m = data.meta;
    const old = stale(m);
    let rows = (data.contracts || []).filter((c) =>
      filter === "ALL" || STATES[(c.code || "").charAt(1)] === filter);
    rows.sort((a, b) => (b.trades - a.trades) || ((b.session_volume || 0) - (a.session_volume || 0))
      || ((b.two_sided_pct || 0) - (a.two_sided_pct || 0)));
    const total = rows.length;
    if (!showAll) rows = rows.filter((c) => c.trades > 0 || c.block_lots > 0 || (c.two_sided_pct || 0) > 0).slice(0, 15);

    const pills = ["ALL", "NSW", "QLD", "VIC", "SA"].map((s) =>
      `<button class="flt-btn flt-btn-sm ${s === filter ? "active" : ""}" data-lf="${s}">${s === "ALL" ? "All states" : s}</button>`).join("");

    const body = rows.length ? rows.map((c) => {
      const net = (c.buy_lots || 0) - (c.sell_lots || 0);
      return `<tr>
        <td class="left"><strong>${esc(c.code)}</strong></td>
        <td>${num(c.bid)}</td><td>${num(c.ask)}</td>
        <td>${c.spread == null ? "—" : "$" + num(c.spread)}</td>
        <td>${c.two_sided_pct == null ? "—" : num(c.two_sided_pct, 0) + "%"}</td>
        <td>${c.trades || 0}</td><td>${num(c.lots, 0)}</td>
        <td class="${cls(net)}">${sgn(net, 0)}</td>
        <td>${c.block_lots ? num(c.block_lots, 0) : "—"}</td>
        <td>${num(c.last)}</td>
        <td class="${cls(c.net_change)}">${sgn(c.net_change)}</td>
      </tr>`;
    }).join("") : `<tr class="empty-tr"><td class="empty-row" colspan="11">No on-screen activity yet today.</td></tr>`;

    const events = [...(data.blocks || []).map((b) => ({ t: b.time, txt: `Block ${esc(b.code)}: ${num(b.lots, 0)} lots @ $${num(b.price)}` })),
                    ...(data.rfqs || []).map((r) => ({ t: r.time, txt: esc(r.message) }))]
      .sort((a, b) => (a.t < b.t ? 1 : -1)).slice(0, 8);

    box.innerHTML = `
      ${old ? `<div class="notice show"><strong>Live data is ${old} minutes old.</strong> The poller may have stopped; the daily figures below are unaffected.</div>` : ""}
      ${bl && bl.bad ? `<div class="notice show"><strong>${esc(bl.txt)}</strong></div>` : ""}
      <div class="fig-head">
        <div>
          <div class="fig-title">Today so far (provisional)</div>
          <div class="fig-sub">${esc(m.date)} · market ${esc(m.market_state)} · updated ${esc((m.last_poll || "").slice(11, 16))}${bl && !bl.bad ? " · " + esc(bl.txt) : ""} ·
            on-screen trades signed against the book at the end of the previous second; final figures replace these after ASX's 07:30 finals</div>
        </div>
        <div class="btn-group">${pills}</div>
      </div>
      <div style="overflow-x:auto;">
        <table class="data-tbl">
          <thead><tr>
            <th class="left">Contract</th><th>Bid</th><th>Ask</th><th>Spread</th><th>Two-sided today</th>
            <th>Trades</th><th>Lots</th><th>Net buy lots</th><th>Block lots</th><th>Last</th><th>Chg vs settle</th>
          </tr></thead>
          <tbody>${body}</tbody>
        </table>
      </div>
      <div class="tbl-note">
        ${showAll ? `Showing all ${total} contracts.` : `Showing the most active ${rows.length} of ${total}.`}
        <a href="#" id="liveToggle">${showAll ? "Show most active" : "Show all"}</a>
        ${events.length ? `<br><strong>Latest blocks and RFQs:</strong> ${events.map((e) => `${esc(e.t)} ${e.txt}`).join(" · ")}` : ""}
      </div>`;

    box.querySelectorAll("[data-lf]").forEach((b) => b.addEventListener("click", () => { filter = b.dataset.lf; render(); }));
    const t = box.querySelector("#liveToggle");
    if (t) t.addEventListener("click", (e) => { e.preventDefault(); showAll = !showAll; render(); });
  }

  async function load() {
    try {
      const r = await fetch("/live.json", { cache: "no-store", credentials: "same-origin" });
      if (r.ok) data = await r.json();
    } catch (e) { /* keep the last good snapshot; the stale banner covers outages */ }
    render();
  }

  load();
  setInterval(load, REFRESH_MS);
})();

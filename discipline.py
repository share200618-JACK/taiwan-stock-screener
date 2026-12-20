"""
每週摘要（週六）＋每月紀律報告（每月第一個週六，回顧上個月）

紀律報告把「心理影響」變成數字：
- 照系統 vs 自己判斷：筆數、勝率、平均報酬、和 0050 同期比
- 提早賣：系統單沒到計畫天數、也沒跌破停損就賣掉 → 照計畫抱到期會差多少
- 停損沒執行：虧損超過停損 2% 以上才賣
- 逾期沒賣：持有超過計畫天數還沒賣
- 跟單率：計畫建議買的，3 個交易日內有沒有真的買
"""
import os
import sys
import statistics
from datetime import datetime, timedelta

import notify
import plan as PL


def log(m):
    print(m, flush=True)


def _closed(trades, d0, d1):
    return [t for t in trades if t.get("sell_date") and d0 <= str(t["sell_date"])[:10] <= d1 and t.get("sell_price")]


def trade_ret(t):
    try:
        if t.get("net_pct") is not None:
            return float(t["net_pct"])
        return (float(t["sell_price"]) / float(t["buy_price"]) - 1) * 100
    except (TypeError, ValueError, ZeroDivisionError):
        return None


def group_stats(ts, P=None):
    rs = [r for r in (trade_ret(t) for t in ts) if r is not None]
    if not rs:
        return None
    out = {"n": len(rs), "win": round(sum(1 for r in rs if r > 0) / len(rs) * 100), "avg": round(statistics.mean(rs), 2),
           "pnl": round(sum(float(t.get("net_pnl") or 0) for t in ts))}
    if P is not None:
        ex = []
        for t in ts:
            b = P.ret("0050", str(t["buy_date"])[:10], str(t["sell_date"])[:10])
            r = trade_ret(t)
            if b is not None and r is not None:
                ex.append(r - b)
        if ex:
            out["vs0050"] = round(statistics.mean(ex), 2)
    return out


def checks(trades, P, plan, d0, d1, plans=None):
    """紀律檢查（d0～d1 期間）"""
    closed = _closed(trades, d0, d1)
    early, late_stop, overdue = [], [], []
    stop_pct = float(plan["stop_pct"])
    for t in closed:
        basis = PL.basis_of(t.get("source"))
        hold = PL.HOLD.get(basis)
        bd, sd = str(t["buy_date"])[:10], str(t["sell_date"])[:10]
        r = trade_ret(t)
        sp = float(t.get("stop_loss_pct") or stop_pct)
        if r is not None and r < -(sp + 2):
            late_stop.append({"code": t["code"], "name": t.get("name"), "ret": round(r, 1), "stop": sp})
        if hold:
            held = P.held_days(bd, sd)
            stopped = t.get("stop_loss") and float(t["sell_price"]) <= float(t["stop_loss"])
            if held < hold and not stopped:
                plan_exit = P.nth_day_after(bd, hold)
                if plan_exit:
                    would = P.ret(t["code"], bd, plan_exit)
                    actual = P.ret(t["code"], bd, sd)
                    diff = round(would - actual, 1) if would is not None and actual is not None else None
                else:
                    diff = None
                early.append({"code": t["code"], "name": t.get("name"), "held": held, "hold": hold, "diff": diff})
    for t in trades:
        if t.get("sell_price"):
            continue
        hold = PL.HOLD.get(PL.basis_of(t.get("source")))
        held = P.held_days(str(t["buy_date"])[:10], d1)
        if hold and held > hold + 2:
            overdue.append({"code": t["code"], "name": t.get("name"), "held": held, "hold": hold})
    # 跟單率：計畫建議的買進，3 個交易日內有沒有記錄
    sug = got = 0
    missed = []
    for day, a in (plans or []):
        if not (d0 <= day <= d1):
            continue
        lim = P.nth_day_after(day, 3)
        if lim is None:                      # 3 個交易日還沒過完（例如昨天才建議的）→ 先不算
            continue
        for b in a.get("buys", []):
            sug += 1
            hit = any(str(t.get("code")) == b["code"] and day <= str(t.get("buy_date"))[:10] <= lim for t in trades)
            got += hit
            if not hit:
                missed.append(b["name"])
    return {"early": early, "late_stop": late_stop, "overdue": overdue,
            "follow": {"suggested": sug, "bought": got, "rate": round(got / sug * 100) if sug else None,
                       "missed": missed[:8]}}


def monthly(trades, P, plan, month, plans=None):
    """month＝'2026-12'"""
    d0 = f"{month}-01"
    d1 = (datetime.strptime(d0, "%Y-%m-%d").replace(day=28) + timedelta(days=4)).replace(day=1) - timedelta(days=1)
    d1 = d1.strftime("%Y-%m-%d")
    closed = _closed(trades, d0, d1)
    sys_t = [t for t in closed if PL.basis_of(t.get("source")) != "自己判斷"]
    own_t = [t for t in closed if PL.basis_of(t.get("source")) == "自己判斷"]
    by = {}
    for t in closed:
        by.setdefault(PL.basis_of(t.get("source")), []).append(t)
    allc = [t for t in trades if t.get("sell_price")]
    return {"month": month, "from": d0, "to": d1, "n_closed": len(closed),
            "system": group_stats(sys_t, P), "own": group_stats(own_t, P),
            "by_basis": {k: group_stats(v, P) for k, v in by.items()},
            "all_time": {"system": group_stats([t for t in allc if PL.basis_of(t.get("source")) != "自己判斷"], P),
                         "own": group_stats([t for t in allc if PL.basis_of(t.get("source")) == "自己判斷"], P)},
            **checks(trades, P, plan, d0, d1, plans)}


def _gs(s):
    if not s:
        return "沒有"
    v = f"、比 0050 {s['vs0050']:+.1f}%" if s.get("vs0050") is not None else ""
    return f"{s['n']} 筆、勝率 {s['win']}%、平均 {s['avg']:+.1f}%{v}、損益 {s['pnl']:+,} 元"


def compose_monthly(m):
    e = notify.esc
    L = [f"🧭 <b>{int(m['month'][5:])} 月紀律報告</b>（{m['from'][5:].replace('-', '/')}～{m['to'][5:].replace('-', '/')}）"]
    if not m["n_closed"] and not m["follow"]["suggested"]:
        L.append("這個月沒有平倉交易，也沒有計畫建議。成交後記得到網站交易日誌記錄，下個月才算得出來。")
        return "\n".join(L)
    L += ["", f"🤖 照系統：{_gs(m['system'])}", f"🙋 自己判斷：{_gs(m['own'])}"]
    a = m["all_time"]
    if a["system"] and a["own"]:
        better = "照系統" if a["system"]["avg"] >= a["own"]["avg"] else "自己判斷"
        L.append(f"　累計：照系統平均 {a['system']['avg']:+.1f}%（{a['system']['n']} 筆）vs 自己判斷 {a['own']['avg']:+.1f}%"
                 f"（{a['own']['n']} 筆）→ {better}比較好")
    f = m["follow"]
    if f["suggested"]:
        L += ["", f"📋 跟單率 {f['rate']}%（計畫建議 {f['suggested']} 筆、實際買 {f['bought']} 筆）"]
        if f["missed"]:
            L.append("　沒買的：" + "、".join(e(x) for x in f["missed"]))
    if m["early"]:
        diffs = [x["diff"] for x in m["early"] if x["diff"] is not None]
        tail = f"，照計畫抱到期平均{'多賺' if statistics.mean(diffs) > 0 else '少賺'} {abs(statistics.mean(diffs)):.1f}%" if diffs else ""
        L.append(f"⏩ 提早賣 {len(m['early'])} 筆（沒到計畫天數、也沒跌破停損）{tail}")
    if m["late_stop"]:
        L.append(f"🛑 停損沒執行 {len(m['late_stop'])} 筆：" + "、".join(f"{e(x['name'])} {x['ret']:+.0f}%" for x in m["late_stop"][:5]))
    if m["overdue"]:
        L.append(f"⏳ 逾期沒賣 {len(m['overdue'])} 檔：" + "、".join(f"{e(x['name'])}（{x['held']}/{x['hold']} 天）" for x in m["overdue"][:5]))
    if not (m["early"] or m["late_stop"] or m["overdue"]):
        L.append("✅ 沒有提早賣、停損都有執行、沒有逾期")
    return "\n".join(L)


# ── 每週摘要 ──────────────────────────────────────────
def arena_lines(d0):
    """每週摘要：選股模式自動排名（mode_arena.py 每週六先跑完）"""
    a = PL.store_get("mode_arena") or {}
    if not a.get("modes"):
        return []
    e = notify.esc
    dec = a.get("decision") or {}
    mark = {"eligible": "✅ 合格", "bad": "⛔ 停跟", "watch": "觀察中"}
    ms = sorted(a["modes"], key=lambda m: (m.get("status") != "eligible",
                                           -(m["t"] if m.get("t") is not None else -99)))
    dt = str(a.get("date") or "")
    L = ["", f"🏆 <b>選股模式排名</b>（每月比全市場多賺{f'，{int(dt[5:7])}/{int(dt[8:10])} 為止' if len(dt) >= 10 else ''}）"]
    for i, m in enumerate(ms, 1):
        nm = e(m["name"])
        if not m.get("picks"):
            L.append(f"{i}. {nm}：還沒有名單")
        elif not m.get("done"):
            L.append(f"{i}. {nm}：持有中 {m['picks']} 筆，還沒結算")
        elif m.get("m_ex") is None:
            L.append(f"{i}. {nm}：{m['done']} 筆，資料太少")
        else:
            tt = f"t {m['t']}" if m.get("t") is not None else "t —"
            L.append(f"{i}. {nm} {m['m_ex']:+.2f}%（{tt}，{m['months']} 個月）{mark.get(m.get('status'), '')}")
    if a.get("auto", True):
        L.append(f"→ 主力 <b>{e(dec.get('primary') or '無')}</b>｜補名額順序："
                 + (" → ".join(e(x) for x in dec.get("follow") or []) or "無"))
    else:
        L.append("→ 自動選擇已關閉：只排名，計畫照你的勾選")
    h = a.get("history") or []
    if h and str(h[0].get("date", "")) >= d0:
        L.append(f"本週調整：{e(h[0].get('reason', ''))}")
    elif dec.get("reason"):
        L.append(f"本週沒換：{e(dec['reason'])}")
    return L


def weekly(day, trades, P, plan):
    e = notify.esc
    d0 = (datetime.strptime(day, "%Y-%m-%d") - timedelta(days=6)).strftime("%Y-%m-%d")
    md = lambda d: f"{int(d[5:7])}/{int(d[8:10])}"
    L = [f"🗓️ <b>每週摘要</b>（{md(d0)}～{md(day)}）"]
    # 帳戶
    hold = [t for t in trades if not t.get("sell_price")]
    unreal = []
    for t in hold:
        c, _ = P.latest_close(str(t["code"]), day)
        if c and t.get("buy_price"):
            unreal.append((c / float(t["buy_price"]) - 1) * 100)
    wk = _closed(trades, d0, day)
    acct = f"持有 {len(hold)} 檔" + (f"（平均 {statistics.mean(unreal):+.1f}%）" if unreal else "")
    if wk:
        acct += f"｜本週平倉 {len(wk)} 筆、損益 {sum(float(t.get('net_pnl') or 0) for t in wk):+,.0f} 元"
    L += ["", f"💼 {acct}"]
    plans = PL.store_rows("action_plan", since=d0, limit=10)
    c = checks(trades, P, plan, d0, day, plans)
    if c["follow"]["suggested"]:
        L.append(f"📋 跟單率 {c['follow']['rate']}%（建議 {c['follow']['suggested']}、買 {c['follow']['bought']}）"
                 + (f"｜提早賣 {len(c['early'])}" if c["early"] else "")
                 + (f"｜停損沒執行 {len(c['late_stop'])}" if c["late_stop"] else ""))
    if c["overdue"]:
        L.append("⏳ 逾期沒賣：" + "、".join(e(x["name"]) for x in c["overdue"][:5]))
    # 系統
    st = PL.store_get("ai2_status") or {}
    ar = arena_lines(d0)
    if ar:
        L += ar
    elif st:
        h = st.get("h2h") or {}
        L += ["", f"🧠 AI 主力：{'AI 2.0' if st.get('promoted') else '舊 AI'}"
              + (f"｜AI 2.0 同日對比 {h['ex']:+.2f}%（t={h['t']}）" if h.get("days") else "")]
    dres = (PL.store_get("div_results") or {}).get("results") or []
    if dres:
        rs = [x.get("ret") for x in dres if x.get("ret") is not None]
        if rs:
            L.append(f"🏦 存股＋營運動能：已到期 {len(rs)} 筆，平均 {statistics.mean(rs):+.1f}%")
    # 市場
    fut = PL.store_get("futures_oi") or {}
    rows = fut.get("rows") or []
    if rows:
        t, w = rows[-1], rows[max(0, len(rows) - 6)]
        if "fi" in t:
            L += ["", f"📉 外資台指期 {'淨空' if t['fi'] < 0 else '淨多'} {abs(t['fi']):,} 口（一週 {t['fi'] - w.get('fi', t['fi']):+,}）"
                  + (f"｜散戶多空比 {t['retail']:+.1f}%" if t.get("retail") is not None else "")]
    mc = PL.store_get("margin_call") or {}
    if mc.get("keep"):
        tr = [x for x in mc.get("trend", []) if x.get("date", "") >= d0]
        L.append(f"🧯 全市場維持率 {mc['keep']:.1f}%｜本週斷頭合計 {sum(x.get('exe', 0) for x in tr):,} 戶")
    br = PL.store_rows("branch_9268", since=d0, limit=7)
    if br:
        tot = {}
        for _, p in br:
            for x in p.get("picks", []):
                k = tot.setdefault(x["code"], [x.get("name") or x["code"], 0])
                k[1] += x.get("amt") or 0
        top = sorted(tot.values(), key=lambda v: -v[1])[:5]
        if top:
            L.append("🏦 凱基台北本週買超：" + "、".join(e(n) for n, _ in top))
    L += ["", "※ 這些是背景資訊，不是買賣理由；要做的事以每天的「明天要做的事」為準"]
    return "\n".join(L)


def run(day=None, P=None, send=True):
    P = P or PL.Prices(n=400)
    day = day or P.last
    plan = PL.load_plan()
    trades = PL.load_journal()
    msg = weekly(day, trades, P, plan)
    log(msg)
    if send:
        notify.send(msg, kind="action")
    # 每月第一個週六：上個月的紀律報告
    today = datetime.strptime(PL.today_tw(), "%Y-%m-%d")
    if today.day <= 7 or os.environ.get("DISCIPLINE_FORCE") == "1":
        prev = (today.replace(day=1) - timedelta(days=1)).strftime("%Y-%m")
        plans = PL.store_rows("action_plan", since=f"{prev}-01", limit=40)
        m = monthly(trades, P, plan, prev, plans)
        mm = compose_monthly(m)
        log(mm)
        PL.store_put("discipline", f"{prev}-01", {**m, "text": mm})
        if send:
            notify.send(mm, kind="action")
    return msg


if __name__ == "__main__":
    run()
    sys.exit(0)

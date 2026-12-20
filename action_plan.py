"""
每天一則「明天要做的事」（AI 2.0 每日排程跑完後產生，約 16:30）

- 賣出：持股跌破停損價、持有滿計畫天數（依據的系統決定：AI 20 天、存股＋營運動能 60 天…）、你設的提醒價
- 買進：交易計畫「自動選擇」打開 → 照每週選股模式自動優化（mode_arena.py）決定的系統順序補名額；
  關掉 → 照勾選（主力 AI 前 5 名、存股＋營運動能新入選、改良版買進訊號）；已持有的跳過；名額滿了就不買
- 每檔：股數（總資金 × 每檔比例，可零股）、約多少錢、停損價、計畫到期日、一鍵記錄連結（依據自動帶入）
- 排程有步驟失敗也寫在這裡
存 analysis_store key=action_plan（每天一列），網站交易日誌頁會顯示
"""
import os
import sys
from datetime import datetime, timedelta

import notify
import plan as PL


def log(m):
    print(m, flush=True)


def primary_ai(day):
    """主力 AI 的名單：AI 2.0 已接手 → ai2_picks；否則舊 AI（analysis_results）"""
    st = PL.store_get("ai2_status") or {}
    if st.get("promoted"):
        p = PL.store_get("ai2_picks") or {}
        if p.get("date") == day:
            return "AI 2.0", [{"code": x["code"], "name": x.get("name") or x["code"], "price": x.get("close")}
                              for x in p.get("picks", [])[:5]]
        return "AI 2.0", []
    return "舊 AI", old_ai_top(day)


def old_ai_top(day, n=5):
    import requests
    if not PL.SUPABASE_URL or not PL.SUPABASE_KEY:
        return []
    try:
        r = requests.get(f"{PL.SUPABASE_URL}/rest/v1/analysis_results", headers=PL._h(), timeout=20,
                         params={"select": "date,stocks,created_at", "date": f"eq.{day}",
                                 "order": "created_at.desc", "limit": "1"})
        rows = r.json() if r.status_code == 200 else []
    except Exception:
        rows = []
    if not rows:
        return []
    st = rows[0].get("stocks") or []
    if isinstance(st, str):                      # analysis_results.stocks 存的是 JSON 字串
        import json
        try:
            st = json.loads(st)
        except ValueError:
            st = []
    st = [x for x in st if isinstance(x, dict)]
    return [{"code": str(x.get("code")), "name": x.get("name") or x.get("code"), "price": x.get("price")}
            for x in st[:n] if x.get("code")]


def day_list(key, day, field="picks"):
    for d, p in PL.store_rows(key, since=day, limit=3):
        if d == day:
            return p.get(field) or []
    return []


def left_top(day, n=5):
    """籌碼左側當天名單前 n 名（left_side_results）"""
    import requests
    if not PL.SUPABASE_URL or not PL.SUPABASE_KEY:
        return []
    try:
        r = requests.get(f"{PL.SUPABASE_URL}/rest/v1/left_side_results", headers=PL._h(), timeout=20,
                         params={"select": "date,stocks", "date": f"eq.{day}", "limit": "1"})
        rows = r.json() if r.status_code == 200 else []
    except Exception:
        rows = []
    st = (rows[0].get("stocks") if rows else None) or []
    if isinstance(st, str):
        import json
        try:
            st = json.loads(st)
        except ValueError:
            st = []
    return [{"code": str(x.get("code")), "name": x.get("name") or x.get("code"),
             "price": x.get("price") or x.get("close")} for x in st[:n] if isinstance(x, dict) and x.get("code")]


def source_picks(name, day):
    """各系統當天的名單 → [{code, name, price}]"""
    if name == "AI 2.0":
        p = PL.store_get("ai2_picks") or {}
        return [{"code": x["code"], "name": x.get("name") or x["code"], "price": x.get("close")}
                for x in (p.get("picks") or [])[:5]] if p.get("date") == day else []
    if name == "舊 AI":
        return old_ai_top(day)
    if name == "存股＋營運動能":
        return day_list("div_picks", day)
    if name == "買進訊號":
        return day_list("signal_picks", day)
    if name == "籌碼左側":
        return left_top(day)
    if name == "凱基台北跟單":
        return [{"code": x.get("code"), "name": x.get("name"), "price": x.get("close")}
                for x in day_list("branch_9268", day)[:5] if x.get("code")]
    return []


def follow_order(plan):
    """（依序要跟的系統, 是否自動）：交易計畫「自動選擇」打開且有每週決定 → 照決定；否則照勾選"""
    if plan.get("auto_mode", True):
        dec = (PL.store_get("mode_arena") or {}).get("decision") or {}
        if dec.get("follow"):
            return list(dec["follow"]), True
    st = PL.store_get("ai2_status") or {}
    out = []
    if plan.get("follow_ai"):
        out.append("AI 2.0" if st.get("promoted") else "舊 AI")
    if plan.get("follow_div"):
        out.append("存股＋營運動能")
    if plan.get("follow_signal"):
        out.append("買進訊號")
    return out, False


def build(day, plan, holdings, P, ai=None, div=None, sig=None, watch_hits=None, status=None,
          sources=None, auto=False):
    """sources：[(依據, 名單)] 依序補名額（自動選擇用）；沒給就照 follow_ai／follow_div／follow_signal"""
    stop_pct = float(plan["stop_pct"])
    sells, keep = [], []
    for t in holdings:
        code = str(t.get("code"))
        basis = PL.basis_of(t.get("source"))
        close, cd = P.latest_close(code, day)
        held = P.held_days(str(t.get("buy_date")), day)
        hold = PL.HOLD.get(basis)
        stop = t.get("stop_loss") or PL.stop_price(float(t.get("buy_price") or 0), float(t.get("stop_loss_pct") or stop_pct))
        why = []
        if close is not None and stop and close <= float(stop):
            why.append(f"收 {close:g} 跌破停損 {float(stop):g}")
        if hold and held >= hold:
            why.append(f"持有滿 {hold} 個交易日（計畫到期）")
        for w in (watch_hits or []):
            if w.get("code") == code:
                why.append(w.get("text", "碰到提醒價"))
        pct = (close / float(t["buy_price"]) - 1) * 100 if close and t.get("buy_price") else None
        item = {"id": t.get("id"), "code": code, "name": t.get("name") or code, "basis": basis, "close": close,
                "held": held, "hold": hold, "pct": round(pct, 1) if pct is not None else None, "why": why,
                "shares": t.get("shares")}
        (sells if why else keep).append(item)

    held_codes = {str(t.get("code")) for t in holdings}
    cands = []
    ai_name, ai_list = ai or ("舊 AI", [])
    if sources is not None:
        order = [b for b, _ in sources]
        for basis, lst in sources:
            cands += [(basis, x) for x in (lst or [])]
    else:
        order = []
        if plan.get("follow_ai"):
            cands += [(ai_name, x) for x in ai_list]
            order.append(ai_name)
        if plan.get("follow_div"):
            cands += [("存股＋營運動能", x) for x in (div or [])]
            order.append("存股＋營運動能")
        if plan.get("follow_signal"):
            cands += [("買進訊號", x) for x in (sig or [])]
            order.append("買進訊號")
    slots = max(int(plan["max_pos"]) - len(keep), 0)
    buys, skipped, seen = [], [], set()
    for basis, x in cands:
        code = str(x.get("code"))
        if code in held_codes or code in seen:
            continue
        seen.add(code)
        price = P.close(code, day) or x.get("price")
        if not price:
            continue
        price = float(price)
        it = {"code": code, "name": x.get("name") or code, "basis": basis, "price": price}
        if len(buys) >= slots:
            skipped.append(it)
            continue
        sh = PL.size(float(plan["capital"]), float(plan["pos_pct"]), price)
        if sh <= 0:
            skipped.append({**it, "why": "金額不夠買 1 股"})
            continue
        it.update(shares=sh, amount=round(sh * price), stop=PL.stop_price(price, stop_pct),
                  due=PL.add_weekdays(day, PL.HOLD.get(basis, 20)),
                  link=PL.buy_link(code, it["name"], price, sh, basis, stop_pct))
        buys.append(it)
    fails = (status or {}).get("failed") or []
    warns = (status or {}).get("warn") or []
    return {"date": day, "sells": sells, "buys": buys, "skipped": skipped, "keep": keep, "slots": slots,
            "failed": fails, "warn": warns, "ai_source": ai_name, "order": order, "auto": bool(auto),
            "plan": {k: plan[k] for k in ("capital", "pos_pct", "max_pos", "stop_pct")}}


def compose(a):
    e = notify.esc
    md = lambda d: f"{int(d[5:7])}/{int(d[8:10])}"
    nxt = PL.add_weekdays(a["date"], 1)
    L = [f"📋 <b>明天要做的事</b>（{md(nxt)} 開盤；依 {md(a['date'])} 收盤）"]
    if a["sells"]:
        L += ["", "🔴 <b>賣出</b>"]
        for s in a["sells"]:
            pct = f"（{s['pct']:+.1f}%）" if s.get("pct") is not None else ""
            L.append(f"• {e(s['name'])} {s['code']} {PL.fmt_shares(s.get('shares'))}{pct}：{e('；'.join(s['why']))}")
    if a["buys"]:
        p = a["plan"]
        L += ["", f"🟢 <b>買進</b>（每檔 {p['pos_pct']:g}% ≈ {p['capital'] * p['pos_pct'] / 100:,.0f} 元，開盤買）"]
        for b in a["buys"]:
            L.append(f"• <a href=\"{b['link']}\">{e(b['name'])} {b['code']}</a>｜{PL.fmt_shares(b['shares'])}"
                     f"（收 {b['price']:g}，約 {b['amount']:,} 元）｜停損 {b['stop']:g}｜到期 {md(b['due'])}｜{b['basis']}")
        L.append("　點名稱可一鍵記錄（依據已帶入）；開盤就漲停買不到就跳過")
    if a["skipped"]:
        full = [s for s in a["skipped"] if not s.get("why")]
        if full:
            L.append(f"⏸ 名額已滿（最多 {a['plan']['max_pos']} 檔）沒買：" + "、".join(e(s["name"]) for s in full[:6]))
    if not a["sells"] and not a["buys"]:
        L += ["", "✅ 明天不用動作" + (f"（持有 {len(a['keep'])} 檔，都還在計畫內）" if a["keep"] else "")]
    elif a["keep"]:
        L.append(f"📦 其他 {len(a['keep'])} 檔照計畫續抱")
    if a["failed"]:
        L += ["", "⚠️ 今天排程有步驟失敗：" + "、".join(e(x) for x in a["failed"][:6])]
    for w in a["warn"][:3]:
        L.append(f"⚠️ {e(w)}")
    if a.get("auto") and a.get("order"):
        L.append("🏆 跟單順序（每週自動選）：" + " → ".join(e(x) for x in a["order"]))
    L.append("※ 照計畫做、不臨時加減；成交後記得記錄，月初會出紀律報告")
    return "\n".join(L)


def run(day=None, P=None, send=True, force=False):
    P = P or PL.Prices()
    day = day or P.last
    if not day:
        log("❌ 沒有價格資料")
        return None
    prev = PL.store_get("action_plan") or {}
    if prev.get("date") == day and prev.get("sent") and not force:
        log(f"{day} 已經發過，跳過")
        return None
    plan = PL.load_plan()
    holdings = [t for t in PL.load_journal() if not t.get("sell_price")]
    order, auto = follow_order(plan)
    sources = [(name, source_picks(name, day)) for name in order]
    wl = PL.store_get("watch_log") or {}
    hits = [x for x in wl.get("recent", []) if x.get("date") == day and x.get("sig") in ("below", "above")]
    status = PL.store_get("daily_status") or {}
    if status.get("date") != day:
        status = {}
    a = build(day, plan, holdings, P, watch_hits=hits, status=status, sources=sources, auto=auto)
    msg = compose(a)
    log(msg)
    a["sent"] = bool(send and notify.send(msg, kind="action"))
    PL.store_put("action_plan", day, a)
    return {"plan": a, "msg": msg}


if __name__ == "__main__":
    run(force=os.environ.get("ACTION_FORCE") == "1")
    sys.exit(0)

"""
選股模式自動優化：系統自己比較所有選股模式，自動決定交易計畫跟哪些系統、誰優先
================================================================================
每週六接在 AI 2.0 每週驗證之後跑（ai2.yml weekly），結果存 analysis_store key=mode_arena，
「明天要做的事」照這裡的順序補名額（交易計畫「自動選擇」打開時；關掉就只排名、不改計畫）。

比哪些模式（每天的名單）
  AI 2.0         ：走動式驗證每天前 5 名（每一天都是模型沒看過的資料）＋上線後的實際名單
  舊 AI          ：每天推薦前 5 名
  存股＋營運動能 ：每天新入選
  買進訊號       ：改良版券商條件每天的訊號
  籌碼左側       ：每天名單前 5 名
  凱基台北跟單   ：分點當天買超金額前 5 名
  只用「當天真的產生的名單」或走動式驗證，不用事後回測調出來的歷史 → 避免高估

同一套交易規則（和「明天要做的事」一樣）
  隔天開盤買（開盤漲停買不到 → 不算）、收盤跌破買價「停損 %」隔天開盤賣、持有滿各系統天數隔天開盤賣、
  扣手續費＋證交稅；報酬用 收盤／參考價 串（除權息不算虧損）

怎麼比（不同持有天數也能公平比）
  每個模式＝每天把「手上所有持股」等權平均的組合；每天報酬減掉同一段時間的「全市場平均」→ 每月加總
  → 每月超額報酬的平均、t 值、前後兩半是否都賺；另外列對 0050 的超額（參考）

自動決定（規則事先寫死，不臨時改）
  合格：≥ 6 個月、≥ 40 筆已結束，每月超額 t ≥ 2，前後兩半都 > 0
  主力：現行合格 → 除非挑戰者「同月份配對」也贏（重疊 ≥ 6 個月、t ≥ 2、前後兩半都贏）才換
        現行還沒證明（樣本不足或沒優勢）→ 換成合格者裡 t 最高的；都不合格 → 維持
        兩次換主力至少隔 20 個交易日
  其他合格模式依 t 排在主力後面；每月超額 t ≤ −2（≥ 6 個月）的模式自動停跟
  樣本不足的模式維持你原本勾的設定（不自動加、也不自動刪）
"""
import os
import re
import sys
import json
import gzip
import glob
import math
from datetime import datetime, timedelta

import requests

import plan as PL
import notify

CACHE = os.environ.get("AI2_CACHE", "ai2_cache")
OOS_FILE = os.path.join(CACHE, "ai2_oos_top.json")     # ai2_model 每週寫：走動式驗證每天前 10 名
BUY_COST = 0.001425                  # 手續費（和交易日誌一樣不打折，保守估）
SELL_COST = 0.001425 + 0.003         # 手續費＋證交稅
LIMIT_UP = 0.095                     # 開盤漲 ≥ 9.5% 視為漲停買不到
MIN_MONTHS, MIN_PICKS, MIN_T = 6, 40, 2.0
MIN_DAYS_IN_MONTH = 5                # 一個月至少持有 5 天才算進月統計
COOLDOWN = 20                        # 兩次換主力至少隔 20 個交易日
STOCK_RE = re.compile(r"^[1-9]\d{3}$")

MODES = [   # (代號, 名稱＝交易紀錄的「依據」, 每天取前幾名；None＝全部)
    ("ai2", "AI 2.0", 5),
    ("ai_old", "舊 AI", 5),
    ("div", "存股＋營運動能", None),
    ("signal", "買進訊號", None),
    ("left", "籌碼左側", 5),
    ("branch", "凱基台北跟單", 5),
]
AI_NAMES = {"AI 2.0", "舊 AI"}
RULE = (f"合格＝≥{MIN_MONTHS} 個月、≥{MIN_PICKS} 筆、每月超額 t ≥ {MIN_T:g}、前後兩半都賺；"
        f"主力要被同月份配對贏（t ≥ {MIN_T:g}、前後兩半都贏）才換（都還沒證明時，配對穩定贏的也可以換），"
        f"兩次至少隔 {COOLDOWN} 個交易日；"
        f"t ≤ −{MIN_T:g} 自動停跟；樣本不足的照你原本的設定")


def log(m):
    print(m, flush=True)


# ── 各模式每天的名單 ────────────────────────────────
def _sb_get(table, params):
    if not PL.SUPABASE_URL or not PL.SUPABASE_KEY:
        return []
    try:
        r = requests.get(f"{PL.SUPABASE_URL}/rest/v1/{table}", params=params, headers=PL._h(), timeout=30)
        return r.json() if r.status_code == 200 else []
    except Exception:
        return []


def _jsonish(v):
    if isinstance(v, str):
        try:
            return json.loads(v)
        except ValueError:
            return []
    return v or []


def _codes(xs, n=None):
    out = []
    for x in xs or []:
        c = str((x.get("code") if isinstance(x, dict) else x) or "").strip()
        if c and c not in out:
            out.append(c)
    return out[:n] if n else out


def load_picks():
    """{模式代號: {訊號日: [代號, ...]}}（訊號日＝收盤後產生名單的那天，隔天開盤買）"""
    P = {k: {} for k, _, _ in MODES}
    try:
        with open(OOS_FILE, encoding="utf-8") as f:
            for d, cs in (json.load(f).get("top") or {}).items():
                P["ai2"][d] = [str(c) for c in cs[:5]]
    except (OSError, ValueError):
        log("⚠️ 沒有 AI 2.0 走動式驗證名單（要先跑過一次 AI 2.0 每週驗證）")
    for d, p in PL.store_rows("ai2_picks", limit=500):
        cs = _codes(p.get("picks"), 5)
        if cs:
            P["ai2"].setdefault(d, cs)
    for r in _sb_get("analysis_results", {"select": "date,stocks,created_at", "order": "created_at.desc",
                                          "limit": "3000"}):
        d = str(r.get("date") or "")[:10].replace("/", "-")
        if d and d not in P["ai_old"]:
            cs = _codes(_jsonish(r.get("stocks")), 5)
            if cs:
                P["ai_old"][d] = cs
    for k, key, n in (("div", "div_picks", None), ("signal", "signal_picks", None), ("branch", "branch_9268", 5)):
        for d, p in PL.store_rows(key, limit=600):
            cs = _codes(p.get("picks"), n)
            if cs:
                P[k][d] = cs
    for r in _sb_get("left_side_results", {"select": "date,stocks", "order": "date.desc", "limit": "600"}):
        d = str(r.get("date") or "")[:10]
        cs = _codes(_jsonish(r.get("stocks")), 5)
        if d and cs and d not in P["left"]:
            P["left"][d] = cs
    return P


# ── 價格（ai2_cache 每日全市場資料）＋同日全市場平均 ─────────
def load_prices(codes, cache=CACHE):
    """回傳 days、D{日: {代號: (開, 收, 參考價, 量)}}（只留需要的代號＋0050）、
    M{日: {"cc": 收/參考, "oc": 收/開, "co": 開/參考}}＝全體普通股等權平均報酬"""
    keep = set(codes) | {"0050"}
    days, D, M = [], {}, {}
    for p in sorted(glob.glob(os.path.join(cache, "day", "*.json.gz"))):
        day = os.path.basename(p)[:10]
        try:
            with gzip.open(p, "rt", encoding="utf-8") as f:
                x = json.load(f)
        except Exception:
            continue
        bars, cc, oc, co, n = {}, 0.0, 0.0, 0.0, 0
        for c, v in x.items():
            if not v or len(v) < 6:
                continue
            o, cl, ref, vol = v[0] or 0.0, v[3], v[4], v[5] or 0
            if c in keep and cl and ref:
                bars[c] = (o, cl, ref, vol)
            if o and cl and ref and vol > 0 and STOCK_RE.match(c):
                r = cl / ref - 1
                if abs(r) <= 0.11:
                    cc += r
                    oc += cl / o - 1
                    co += o / ref - 1
                    n += 1
        if n < 100:
            continue
        days.append(day)
        D[day] = bars
        M[day] = {"cc": cc / n, "oc": oc / n, "co": co / n}
    return days, D, M


def bench_0050(D, days):
    B = {}
    for d in days:
        b = D[d].get("0050")
        if b and b[0] and b[1] and b[2]:
            o, c, ref, _ = b
            B[d] = {"cc": c / ref - 1, "oc": c / o - 1, "co": o / ref - 1}
    return B


# ── 模擬一筆（和「明天要做的事」同規則）──────────────────
def sim(code, sig_day, hold, stop, days, pos, D, M, B):
    """None＝還沒到買進日；{"skip": 原因}＝買不到；否則 {"legs": [(日, 個股報酬, 全市場, 0050)], "done", …}"""
    i = pos.get(sig_day)
    if i is None or i + 1 >= len(days):
        return None
    e = i + 1
    bar = D[days[e]].get(code)
    if not bar or not bar[0] or bar[3] <= 0:
        return {"skip": "notrade"}
    o, c, ref, _ = bar
    if o >= ref * (1 + LIMIT_UP):
        return {"skip": "limit"}

    def bm(day, kind):
        b = B.get(day)
        return M[day][kind], (b[kind] if b else 0.0)

    entry = o
    legs = [(days[e], c / o - 1 - BUY_COST, *bm(days[e], "oc"))]
    held, d, last = 0, e, c
    while True:
        reason = "stop" if last <= entry * (1 - stop) else ("hold" if held >= hold else None)
        if reason:
            x = d + 1
            if x >= len(days):
                return {"legs": legs, "done": False, "entry_day": days[e], "reason": reason}
            xb = D[days[x]].get(code)
            r = (xb[0] / xb[2] - 1) if xb and xb[0] and xb[2] else 0.0      # 停牌：當平盤賣
            legs.append((days[x], r - SELL_COST, *bm(days[x], "co")))
            return {"legs": legs, "done": True, "entry_day": days[e], "exit_day": days[x], "reason": reason}
        d += 1
        if d >= len(days):
            return {"legs": legs, "done": False, "entry_day": days[e]}
        held += 1
        bb = D[days[d]].get(code)
        if bb and bb[1] and bb[2]:
            r, last = bb[1] / bb[2] - 1, bb[1]
        else:
            r = 0.0
        legs.append((days[d], r, *bm(days[d], "cc")))


def evaluate(picks_by_day, hold, stop, days, pos, D, M, B):
    """每筆結果＋每月超額（等權持有所有部位，每天減全市場平均／0050）"""
    trades, skipped, daily = [], {"limit": 0, "notrade": 0}, {}
    for sd in sorted(picks_by_day):
        for code in picks_by_day[sd]:
            t = sim(code, sd, hold, stop, days, pos, D, M, B)
            if t is None:
                continue
            if "skip" in t:
                skipped[t["skip"]] += 1
                continue
            R = Mt = Bt = 1.0
            for day, r, m, b in t["legs"]:
                R, Mt, Bt = R * (1 + r), Mt * (1 + m), Bt * (1 + b)
                a = daily.setdefault(day, [0.0, 0.0, 0])
                a[0] += r - m
                a[1] += r - b
                a[2] += 1
            t.update(code=code, sig=sd, ret=(R - 1) * 100, ex=(R - Mt) * 100, vs0050=(R - Bt) * 100)
            trades.append(t)
    months = {}
    for day, (sm, sb, n) in daily.items():
        mm = months.setdefault(day[:7], [0.0, 0.0, 0])
        mm[0] += sm / n
        mm[1] += sb / n
        mm[2] += 1
    series = [{"m": k, "ex": round(v[0] * 100, 2), "b": round(v[1] * 100, 2), "days": v[2]}
              for k, v in sorted(months.items())]
    return trades, skipped, series


def _mean(xs):
    return round(sum(xs) / len(xs), 2) if xs else None


def tstat(xs):
    n = len(xs)
    if n < 2:
        return None
    mu = sum(xs) / n
    sd = math.sqrt(sum((x - mu) ** 2 for x in xs) / (n - 1))
    if sd > 1e-12:
        return round(mu / sd * math.sqrt(n), 2)
    return None if abs(mu) < 1e-12 else (99.0 if mu > 0 else -99.0)    # 每月都一樣：方向確定


def summarize(mid, name, hold, picks_by_day, trades, skipped, series):
    done = [t for t in trades if t["done"]]
    S = [s for s in series if s["days"] >= MIN_DAYS_IN_MONTH]
    xs, bs = [s["ex"] for s in S], [s["b"] for s in S]
    h = len(xs) // 2
    s = {"id": mid, "name": name, "hold": hold,
         "from": min(picks_by_day) if picks_by_day else None, "to": max(picks_by_day) if picks_by_day else None,
         "signal_days": len(picks_by_day), "picks": len(trades), "done": len(done), "skipped": skipped,
         "win": round(sum(t["ret"] > 0 for t in done) / len(done) * 100, 1) if done else None,
         "avg": _mean([t["ret"] for t in done]), "ex": _mean([t["ex"] for t in done]),
         "vs0050": _mean([t["vs0050"] for t in done]),
         "worst": round(min(t["ret"] for t in done), 1) if done else None,
         "stopped": round(sum(t.get("reason") == "stop" for t in done) / len(done) * 100, 1) if done else None,
         "months": len(xs), "m_ex": _mean(xs), "t": tstat(xs), "h1": _mean(xs[:h]), "h2": _mean(xs[h:]),
         "pos_months": round(sum(x > 0 for x in xs) / len(xs) * 100) if xs else None,
         "m_b": _mean(bs), "t_b": tstat(bs), "_series": series, "series": series[-24:]}
    t = s["t"]
    if s["months"] >= MIN_MONTHS and t is not None and t <= -MIN_T:
        s["status"], s["why"] = "bad", f"每月明顯輸全市場（t={t}）"
    elif (s["months"] >= MIN_MONTHS and s["done"] >= MIN_PICKS and t is not None and t >= MIN_T
          and (s["h1"] or 0) > 0 and (s["h2"] or 0) > 0):
        s["status"], s["why"] = "eligible", f"合格（每月超額 {s['m_ex']:+.2f}%、t={t}、前後兩半都賺）"
    else:
        s["status"] = "watch"
        if s["months"] < MIN_MONTHS or s["done"] < MIN_PICKS:
            s["why"] = f"資料累積中（{s['months']}/{MIN_MONTHS} 個月、{s['done']}/{MIN_PICKS} 筆）"
        elif t is None or t < MIN_T:
            s["why"] = f"還沒有穩定優勢（t={t}，要 ≥ {MIN_T:g}）"
        else:
            s["why"] = "前後兩半沒有都賺（可能只是某段運氣）"
    return s


def paired(a, b):
    """同月份比：a − b 的每月超額差"""
    A = {s["m"]: s["ex"] for s in a.get("_series", []) if s["days"] >= MIN_DAYS_IN_MONTH}
    Bm = {s["m"]: s["ex"] for s in b.get("_series", []) if s["days"] >= MIN_DAYS_IN_MONTH}
    ms = sorted(set(A) & set(Bm))
    if len(ms) < 2:
        return None
    diff = [A[m] - Bm[m] for m in ms]
    h = len(diff) // 2
    return {"n": len(diff), "mean": _mean(diff), "t": tstat(diff), "h1": _mean(diff[:h]), "h2": _mean(diff[h:])}


# ── 自動決定 ─────────────────────────────────────────
def legacy_follow(plan, legacy_ai):
    """你原本勾的系統（交易計畫的勾選）→ 依序名單"""
    out = []
    if plan.get("follow_ai"):
        out.append(legacy_ai)
    if plan.get("follow_div"):
        out.append("存股＋營運動能")
    if plan.get("follow_signal"):
        out.append("買進訊號")
    return out


def decide(summ, prev, plan, legacy_ai, day, days):
    by = {s["name"]: s for s in summ}
    elig = sorted((s for s in summ if s["status"] == "eligible"), key=lambda s: -(s["t"] or 0))
    bad = {s["name"] for s in summ if s["status"] == "bad"}
    legacy = legacy_follow(plan, legacy_ai)
    inc = prev.get("primary") if "primary" in prev else (legacy[0] if legacy else None)
    since = prev.get("since")
    pos = {d: i for i, d in enumerate(days)}
    cooling = bool(since and since in pos and day in pos and pos[day] - pos[since] < COOLDOWN)
    cur = by.get(inc)
    primary, switched, reason = inc, False, ""
    if inc in bad:
        primary, switched = (elig[0]["name"] if elig else None), True
        reason = (f"{inc} 實際成績明顯輸全市場（月 t={cur['t']}）→ 停跟"
                  + (f"，改由 {primary}（每月超額 {elig[0]['m_ex']:+.2f}%、t={elig[0]['t']}）當主力" if elig
                     else "；目前沒有合格的模式可以接手"))
    elif cur and cur["status"] == "eligible":
        win = None
        for ch in elig:
            if ch["name"] == inc:
                continue
            pr = paired(ch, cur)
            if (pr and pr["n"] >= MIN_MONTHS and (pr["mean"] or 0) > 0 and (pr["t"] or 0) >= MIN_T
                    and (pr["h1"] or 0) > 0 and (pr["h2"] or 0) > 0):
                win = (ch, pr)
                break
        if win and not cooling:
            primary, switched = win[0]["name"], True
            reason = (f"{primary} 同月份配對贏 {inc}（每月多 {win[1]['mean']:+.2f}%、t={win[1]['t']}、"
                      f"前後兩半都贏）→ 換主力")
        elif win:
            reason = f"{win[0]['name']} 比 {inc} 好，但距上次換主力未滿 {COOLDOWN} 個交易日，之後再評估"
        else:
            reason = f"維持 {inc}：合格（每月超額 {cur['m_ex']:+.2f}%、t={cur['t']}），沒有模式穩定贏它"
    else:
        why = cur["why"] if cur else "沒有紀錄"
        rel = None
        if cur and not elig:
            for ch in sorted(summ, key=lambda s: -(s["t"] or -99)):
                if ch["name"] == inc or ch["status"] == "bad" or (ch["m_ex"] or 0) <= 0:
                    continue
                pr = paired(ch, cur)
                if (pr and pr["n"] >= MIN_MONTHS and (pr["mean"] or 0) > 0 and (pr["t"] or 0) >= MIN_T
                        and (pr["h1"] or 0) > 0 and (pr["h2"] or 0) > 0):
                    rel = (ch, pr)
                    break
        if rel and not cooling:
            primary, switched = rel[0]["name"], True
            reason = (f"兩個都還沒證明能穩定贏大盤，但 {primary} 同月份配對穩定贏 {inc}（每月多 {rel[1]['mean']:+.2f}%、"
                      f"t={rel[1]['t']}、前後兩半都贏）→ 改跟比較好的")
        elif rel:
            reason = f"{rel[0]['name']} 比 {inc} 好，但距上次換主力未滿 {COOLDOWN} 個交易日，之後再評估"
        elif elig and not cooling:
            primary, switched = elig[0]["name"], True
            reason = (f"{inc or '原本的設定'} 還沒證明有優勢（{why}）；{primary} 是"
                      f"{'唯一' if len(elig) == 1 else '最強的'}合格模式（每月超額 {elig[0]['m_ex']:+.2f}%、"
                      f"t={elig[0]['t']}）→ 改當主力")
        elif elig:
            reason = f"{elig[0]['name']} 合格，但距上次換主力未滿 {COOLDOWN} 個交易日，之後再評估"
        else:
            reason = (f"還沒有模式達到合格標準（≥{MIN_MONTHS} 個月、t ≥ {MIN_T:g}、前後兩半都賺），"
                      f"維持 {inc or '原本的設定'}")
    follow = [primary] if primary else []
    follow += [s["name"] for s in elig if s["name"] not in follow]
    for n in legacy:          # 樣本不足的：照你原本勾的
        if n in follow or n in bad or (n in AI_NAMES and any(f in AI_NAMES for f in follow)):
            continue
        follow.append(n)
    return {"primary": primary, "follow": follow, "since": day if switched else (since or day),
            "switched": switched, "reason": reason, "legacy": legacy,
            "dropped": [n for n in legacy if n in bad]}


# ── 推播 ────────────────────────────────────────────
def _brief(s):
    if s["status"] == "watch" and s["months"] < MIN_MONTHS:
        return f"{s['name']} 觀察中（{s['months']} 個月）"
    tag = {"eligible": "合格", "bad": "停跟", "watch": "觀察中"}[s["status"]]
    return f"{s['name']} {s['m_ex']:+.2f}%/月（t {s['t']}，{tag}）" if s["m_ex"] is not None else f"{s['name']} 無紀錄"


def compose(pay, old_primary, old_follow):
    e = notify.esc
    d = pay["decision"]
    L = ["🏆 <b>選股模式自動調整</b>"]
    if d["primary"] != old_primary:
        L.append(f"主力：{e(old_primary or '無')} → <b>{e(d['primary'] or '無')}</b>")
    L.append(f"原因：{e(d['reason'])}")
    L.append("現在跟（依序補名額）：" + (" → ".join(e(x) for x in d["follow"]) or "無"))
    if old_follow != d["follow"]:
        L.append("原本：" + (" → ".join(e(x) for x in old_follow) or "無"))
    ranked = sorted(pay["modes"], key=lambda s: -(s["t"] if s["t"] is not None else -99))
    L.append("排名（每月比全市場多賺）：" + "｜".join(e(_brief(s)) for s in ranked))
    L.append("※ 規則事先寫死、每週六檢查；不想自動換：交易日誌 → 交易計畫 → 關掉「自動選擇」")
    return "\n".join(L)


def _public(s):
    return {k: v for k, v in s.items() if not k.startswith("_")}


def run(send=True, store=True, picks=None, prices=None, stop_override=None):
    plan = PL.load_plan()
    if stop_override is not None:
        plan = {**plan, "stop_pct": stop_override if stop_override > 0 else 100}   # 0＝不設停損
    auto = bool(plan.get("auto_mode", True))
    picks = picks if picks is not None else load_picks()
    codes = {c for m in picks.values() for cs in m.values() for c in cs}
    days, D, M = prices if prices is not None else load_prices(codes)
    if len(days) < 60:
        log(f"❌ 價格資料不足（{len(days)} 天）")
        return None
    pos = {d: i for i, d in enumerate(days)}
    B = bench_0050(D, days)
    stop = float(plan.get("stop_pct") or 8) / 100
    summ = []
    for mid, name, _n in MODES:
        hold = PL.HOLD.get(name, 20)
        pb = {d: cs for d, cs in picks.get(mid, {}).items() if d in pos}
        trades, skipped, series = evaluate(pb, hold, stop, days, pos, D, M, B)
        s = summarize(mid, name, hold, pb, trades, skipped, series)
        summ.append(s)
        log(f"{name:<8} {s['from'] or '—'}～{s['to'] or '—'}｜{s['done']} 筆（持有中 {s['picks'] - s['done']}）"
            f"｜勝率 {s['win']}%｜每筆 {s['avg']}%、比全市場 {s['ex']}%、比 0050 {s['vs0050']}%"
            f"｜{s['months']} 個月 每月超額 {s['m_ex']}%（t={s['t']}，前半 {s['h1']}／後半 {s['h2']}）→ {s['why']}")
    prev_pay = PL.store_get("mode_arena") or {}
    prev = prev_pay.get("decision") or {}
    st = PL.store_get("ai2_status") or {}
    legacy_ai = "AI 2.0" if st.get("promoted") else "舊 AI"
    dec = decide(summ, prev, plan, legacy_ai, days[-1], days)
    inc = prev.get("primary") if "primary" in prev else (dec["legacy"][0] if dec["legacy"] else None)
    by = {s["name"]: s for s in summ}
    pairs = {}
    for s in summ:
        if inc in by and s["name"] != inc:
            pr = paired(s, by[inc])
            if pr:
                pairs[s["name"]] = pr
                log(f"同月份配對 {s['name']} vs {inc}：每月 {pr['mean']:+.2f}%（t={pr['t']}，{pr['n']} 個月，"
                    f"前半 {pr['h1']}／後半 {pr['h2']}）")
    old_primary = prev["primary"] if "primary" in prev else (dec["legacy"][0] if dec["legacy"] else None)
    old_follow = prev.get("follow") if "follow" in prev else dec["legacy"]
    changed = dec["primary"] != old_primary or dec["follow"] != old_follow
    hist = prev_pay.get("history") or []
    if changed:
        hist = [{"date": days[-1], "primary": dec["primary"], "follow": dec["follow"], "reason": dec["reason"],
                 "applied": auto}] + hist
    pay = {"date": days[-1], "generated": (datetime.utcnow() + timedelta(hours=8)).strftime("%Y-%m-%d %H:%M"),
           "auto": auto, "modes": [_public(s) for s in summ], "decision": dec, "changed": changed,
           "history": hist[:20], "rule": RULE, "stop_pct": stop * 100, "pairs": pairs, "vs": inc}
    log(f"結論：主力 {dec['primary']}｜跟 {' → '.join(dec['follow']) or '無'}｜{dec['reason']}"
        f"{'' if auto else '（自動選擇關閉：只排名，不改計畫）'}")
    if store:
        PL.store_put("mode_arena", days[-1], pay)
    if send and auto and changed:
        notify.send(compose(pay, old_primary, old_follow), kind="system")
    return pay


if __name__ == "__main__":
    dry = os.environ.get("ARENA_DRY") == "1"          # 只看結果：不存、不推、不改計畫
    stops = [x for x in os.environ.get("ARENA_STOP", "").split(",") if x.strip()]
    if stops:                                          # 研究：不同停損各試跑一次
        pk = load_picks()
        pr = load_prices({c for m in pk.values() for cs in m.values() for c in cs})
        for x in stops:
            log(f"\n===== 停損 {x}%（0＝不設）試跑 =====")
            run(send=False, store=False, picks=pk, prices=pr, stop_override=float(x))
    else:
        if dry:
            log("（試跑：不存檔、不推播）")
        run(send=not dry, store=not dry)
    sys.exit(0)

"""
期貨籌碼：三大法人（外資／投信／自營商）台指期未平倉多空，與小台散戶多空比
資料：臺灣期貨交易所「三大法人－區分各期貨契約」CSV 下載、「期貨每日交易行情」（盤後約 15:00 公布）

- 淨未平倉（口）＝多方未平倉 − 空方未平倉；負數＝淨空單
- 大台約當＝大台 ＋ 小台 ÷ 4 ＋ 微台 ÷ 20（契約乘數 200／50／10）
- 小台散戶多空比＝ −（三大法人小台淨未平倉）÷ 小台全市場未平倉（一般盤）× 100%
  （法人以外就是散戶；正＝散戶偏多、負＝散戶偏空，常被當反向指標）

輸出：notify.record("fut") 給日報、analysis_store key=futures_oi（最近 40 天）給網站
"""
import os
import csv
import io
from datetime import datetime, timedelta

import requests

import notify

SUPABASE_URL = os.environ.get("SUPABASE_URL", "")
SUPABASE_KEY = os.environ.get("SUPABASE_KEY", "")
H = {"User-Agent": "Mozilla/5.0"}
INST_URL = "https://www.taifex.com.tw/cht/3/futContractsDateDown"
DAILY_URL = "https://www.taifex.com.tw/cht/3/futDataDown"
COMM = {"TXF": 1.0, "MXF": 0.25, "TMF": 0.05}          # 大台約當倍數
WHO = {"外資及陸資": "fi", "外資": "fi", "投信": "it", "自營商": "dl"}
NAME = {"fi": "外資", "it": "投信", "dl": "自營商"}


def log(m):
    print(m, flush=True)


def today_tw():
    return (datetime.utcnow() + timedelta(hours=8)).strftime("%Y-%m-%d")


def _csv(url, params):
    """回傳 (rows, 是否日期錯誤)；期交所查詢日期超過已公布資料會回「DateTime error」"""
    import re as _re
    import time as _time
    for k in range(4):
        try:
            r = requests.get(url, params=params, headers=H, timeout=60)
            if r.status_code == 200 and r.content:
                txt = r.content.decode("cp950", errors="replace")
                if "," in txt[:200]:
                    return list(csv.reader(io.StringIO(txt))), False
                if "DateTime error" in txt:
                    return [], True
                snip = _re.sub(r"<[^>]+>|\s+", " ", txt)[:120]
                log(f"⚠️ 期交所回應不是 CSV（{k + 1}/4）：{snip}")
            else:
                log(f"⚠️ 期交所 HTTP {r.status_code}（{k + 1}/4）")
        except Exception as e:
            log(f"⚠️ 期交所連線失敗（{k + 1}/4）：{type(e).__name__}")
        _time.sleep(5 * (k + 1))
    return [], False


def _int(x):
    try:
        return int(str(x).replace(",", "").strip())
    except ValueError:
        return None


def _iso(d):
    y, m, dd = str(d).strip().split("/")
    return f"{int(y):04d}-{int(m):02d}-{int(dd):02d}"


def parse_inst(rows):
    """→ {日期: {fi/it/dl: 淨未平倉口數}}"""
    out = {}
    if not rows:
        return out
    head = rows[0]
    try:
        i_d, i_who, i_net = head.index("日期"), head.index("身份別"), head.index("多空未平倉口數淨額")
    except ValueError:
        return out
    for r in rows[1:]:
        if len(r) <= i_net or not r[i_d].strip():
            continue
        who = WHO.get(r[i_who].strip())
        v = _int(r[i_net])
        if who and v is not None:
            out.setdefault(_iso(r[i_d]), {})[who] = v
    return out


def parse_total_oi(rows):
    """小台一般盤各月份未沖銷契約數加總（排除價差單） → {日期: 口數}"""
    out = {}
    if not rows:
        return out
    head = rows[0]
    try:
        i_d, i_m, i_oi, i_s = head.index("交易日期"), head.index("到期月份(週別)"), head.index("未沖銷契約數"), head.index("交易時段")
    except ValueError:
        return out
    for r in rows[1:]:
        if len(r) <= max(i_oi, i_s) or r[i_s].strip() != "一般" or "/" in r[i_m]:
            continue
        v = _int(r[i_oi])
        if v is not None:
            d = _iso(r[i_d])
            out[d] = out.get(d, 0) + v
    return out


def fetch(days=30, end=None):
    """期交所一次最多查一個月；當天資料約 15:00 才公布，還沒出來就往前找最近有資料的一天"""
    d_end = datetime.strptime(end or today_tw(), "%Y-%m-%d")
    for back in range(8):
        e_dt = d_end - timedelta(days=back)
        if e_dt.weekday() >= 5:
            continue
        e = e_dt.strftime("%Y/%m/%d")
        start = (e_dt - timedelta(days=days)).strftime("%Y/%m/%d")
        rows, date_err = _csv(INST_URL, {"queryStartDate": start, "queryEndDate": e, "commodityId": "TXF"})
        if date_err:
            continue
        if not rows:
            break
        inst = {"TXF": parse_inst(rows)}
        for c in ("MXF", "TMF"):
            inst[c] = parse_inst(_csv(INST_URL, {"queryStartDate": start, "queryEndDate": e, "commodityId": c})[0])
        total = parse_total_oi(_csv(DAILY_URL, {"down_type": 1, "commodity_id": "MTX", "queryStartDate": start,
                                                "queryEndDate": e})[0])
        return inst, total
    return {"TXF": {}, "MXF": {}, "TMF": {}}, {}


def build(inst, total):
    days = sorted(inst.get("TXF", {}))
    rows = []
    for d in days:
        row = {"date": d}
        for w in ("fi", "it", "dl"):
            tx = inst["TXF"].get(d, {}).get(w)
            if tx is None:
                continue
            mx = inst.get("MXF", {}).get(d, {}).get(w, 0)
            tm = inst.get("TMF", {}).get(d, {}).get(w, 0)
            row[w] = tx
            row[f"{w}_mx"] = mx
            row[f"{w}_eq"] = round(tx + mx * COMM["MXF"] + tm * COMM["TMF"])
        mx_inst = sum(inst.get("MXF", {}).get(d, {}).get(w, 0) for w in ("fi", "it", "dl"))
        if total.get(d):
            row["retail"] = round(-mx_inst / total[d] * 100, 1)
            row["mx_oi"] = total[d]
        rows.append(row)
    for a, b in zip(rows, rows[1:]):
        for w in ("fi", "it", "dl"):
            if w in a and w in b:
                b[f"{w}_chg"] = b[w] - a[w]
                b[f"{w}_eq_chg"] = b[f"{w}_eq"] - a[f"{w}_eq"]
        if "retail" in a and "retail" in b:
            b["retail_chg"] = round(b["retail"] - a["retail"], 1)
    return rows


def describe(v, chg=None):
    """−35120, +1234 → 淨空單 35,120 口（空單減少 1,234）"""
    if v is None:
        return "—"
    side = "淨空單" if v < 0 else "淨多單"
    s = f"{side} {abs(v):,} 口"
    if chg:
        if v < 0:
            s += f"（空單{'增加' if chg < 0 else '減少'} {abs(chg):,}）"
        else:
            s += f"（多單{'增加' if chg > 0 else '減少'} {abs(chg):,}）"
    return s


def summary(rows):
    if not rows:
        return None
    t = rows[-1]
    out = {"date": t["date"]}
    for k in ("fi", "fi_chg", "fi_eq", "fi_eq_chg", "it", "it_chg", "dl", "dl_chg", "retail", "retail_chg"):
        if k in t:
            out[k] = t[k]
    fis = [r["fi"] for r in rows[-20:] if "fi" in r]
    if len(fis) >= 5:
        out["fi_min20"], out["fi_max20"] = min(fis), max(fis)
    return out


def compose_lines(s):
    """日報用的幾行（純文字＋<b>）"""
    if not s:
        return []
    md = f"{int(s['date'][5:7])}/{int(s['date'][8:10])}"
    L = [f"📉 <b>期貨籌碼</b>（{md} 台指期未平倉）",
         f"外資 {describe(s.get('fi'), s.get('fi_chg'))}"
         + (f"｜含小台、微台約當{describe(s['fi_eq'])}" if s.get("fi_eq") is not None else ""),
         f"投信 {describe(s.get('it'), s.get('it_chg'))}",
         f"自營商 {describe(s.get('dl'), s.get('dl_chg'))}"]
    if s.get("retail") is not None:
        ch = f"（{s['retail_chg']:+.1f}）" if s.get("retail_chg") is not None else ""
        L.append(f"小台散戶多空比 {s['retail']:+.1f}%{ch}｜{'散戶偏多' if s['retail'] > 0 else '散戶偏空'}")
    if s.get("fi_min20") is not None and s.get("fi") is not None:
        if s["fi"] <= s["fi_min20"]:
            L.append("⚠️ 外資淨空單是近 20 個交易日最多")
        elif s["fi"] >= s["fi_max20"]:
            L.append("✅ 外資部位是近 20 個交易日最偏多")
    return L


def save(rows):
    if not SUPABASE_URL or not SUPABASE_KEY or not rows:
        return False
    h = {"apikey": SUPABASE_KEY, "Authorization": f"Bearer {SUPABASE_KEY}", "Content-Type": "application/json",
         "Prefer": "return=minimal"}
    url = f"{SUPABASE_URL}/rest/v1/analysis_store"
    day = rows[-1]["date"]
    try:
        requests.delete(url, params={"key": "eq.futures_oi", "date": f"eq.{day}"}, headers=h, timeout=15)
        r = requests.post(url, json={"key": "futures_oi", "date": day, "payload": {"date": day, "rows": rows[-40:]}},
                          headers=h, timeout=15)
        return r.status_code in (200, 201, 204)
    except Exception as e:
        log(f"⚠️ 儲存失敗：{e}")
        return False


def run(inst=None, total=None, store=True):
    if inst is None:
        inst, total = fetch()
    rows = build(inst, total or {})
    if not rows:
        log("❌ 抓不到期交所三大法人資料")
        notify.record("fut", {"error": "no_data"})
        return None
    s = summary(rows)
    for line in compose_lines(s):
        log(line.replace("<b>", "").replace("</b>", ""))
    if store:
        save(rows)
    notify.record("fut", s)
    return {"rows": rows, "summary": s}


if __name__ == "__main__":
    run()

"""
交易計畫（事先定好的規則，交易時只照做）

- 設定存在 analysis_store key=trade_plan（網站「交易日誌」頁可改）
- 依據（交易日誌的 source 欄）：系統名稱或「自己判斷」，每個系統有自己的持有天數
- 部位：總資金 × 每檔比例 → 股數（可零股）、停損價
- 價格：AI 2.0 的全市場每日資料（ai2_cache），用「收盤／參考價」串報酬 → 除權息不會算成虧損
"""
import os
import json
import glob
import gzip
from datetime import datetime, timedelta

import requests

SUPABASE_URL = os.environ.get("SUPABASE_URL", "")
SUPABASE_KEY = os.environ.get("SUPABASE_KEY", "")
SITE = os.environ.get("SITE_URL", "https://taiwan-stock-screener-783z.onrender.com")
CACHE = os.environ.get("AI2_CACHE", "ai2_cache")

BASIS = ["AI 2.0", "舊 AI", "存股＋營運動能", "買進訊號", "籌碼左側", "凱基台北跟單", "自己判斷"]
SYSTEMS = BASIS[:-1]
HOLD = {"AI 2.0": 20, "舊 AI": 20, "存股＋營運動能": 60, "買進訊號": 20,
        "籌碼左側": 20, "凱基台北跟單": 5}      # 交易日
# auto_mode：每週依實際成績自動決定跟哪些系統（mode_arena.py）；關掉就照下面三個勾選
DEFAULT = {"capital": 1_000_000, "pos_pct": 10.0, "max_pos": 10, "stop_pct": 8.0,
           "follow_ai": True, "follow_div": True, "follow_signal": False, "tg_mode": "focus", "auto_mode": True}


def today_tw():
    return (datetime.utcnow() + timedelta(hours=8)).strftime("%Y-%m-%d")


# ── Supabase ──────────────────────────────────────────
def _h():
    return {"apikey": SUPABASE_KEY, "Authorization": f"Bearer {SUPABASE_KEY}", "Content-Type": "application/json",
            "Prefer": "return=minimal"}


def store_rows(key, since=None, limit=60):
    """[(date, payload)] 新到舊"""
    if not SUPABASE_URL or not SUPABASE_KEY:
        return []
    params = {"select": "date,payload", "key": f"eq.{key}", "order": "date.desc", "limit": str(limit)}
    if since:
        params["date"] = f"gte.{since}"
    try:
        r = requests.get(f"{SUPABASE_URL}/rest/v1/analysis_store", params=params, headers=_h(), timeout=20)
        rows = r.json() if r.status_code == 200 else []
        out = []
        for x in rows:
            p = x.get("payload") or {}
            if isinstance(p, str):
                try:
                    p = json.loads(p)
                except Exception:
                    p = {}
            out.append((str(x.get("date"))[:10], p))
        return out
    except Exception:
        return []


def store_get(key):
    rows = store_rows(key, limit=1)
    return rows[0][1] if rows else {}


def store_put(key, day, payload, single=False):
    """single=True：這個 key 只留一列"""
    if not SUPABASE_URL or not SUPABASE_KEY:
        return False
    url = f"{SUPABASE_URL}/rest/v1/analysis_store"
    try:
        params = {"key": f"eq.{key}"} if single else {"key": f"eq.{key}", "date": f"eq.{day}"}
        requests.delete(url, params=params, headers=_h(), timeout=20)
        r = requests.post(url, json={"key": key, "date": day, "payload": payload}, headers=_h(), timeout=20)
        return r.status_code in (200, 201, 204)
    except Exception:
        return False


def load_plan():
    p = dict(DEFAULT)
    p.update({k: v for k, v in (store_get("trade_plan") or {}).items() if k in DEFAULT and v is not None})
    return p


def load_journal(token="default"):
    if not SUPABASE_URL or not SUPABASE_KEY:
        return []
    try:
        r = requests.get(f"{SUPABASE_URL}/rest/v1/trade_journal", headers=_h(), timeout=20,
                         params={"user_token": f"eq.{token}", "order": "buy_date.asc", "limit": "1000"})
        return r.json() if r.status_code == 200 else []
    except Exception:
        return []


# ── 部位 ──────────────────────────────────────────────
def size(capital, pct, price):
    """→ 股數（零股可），用每檔金額上限往下取整"""
    if not price or price <= 0:
        return 0
    return int(capital * pct / 100 // price)


def fmt_shares(n):
    n = int(n or 0)
    lots, odd = divmod(n, 1000)
    if lots and odd:
        return f"{lots} 張 {odd} 股"
    return f"{lots} 張" if lots else f"{odd} 股"


def stop_price(price, pct):
    return round(price * (1 - pct / 100), 2)


def add_weekdays(day, n):
    d = datetime.strptime(day, "%Y-%m-%d")
    while n > 0:
        d += timedelta(days=1)
        if d.weekday() < 5:
            n -= 1
    return d.strftime("%Y-%m-%d")


def basis_of(src):
    """舊資料或手打的來源 → 標準依據"""
    s = (src or "").strip()
    if s in BASIS:
        return s
    if "2.0" in s:
        return "AI 2.0"
    if "AI" in s or "推薦" in s:
        return "舊 AI"
    if "存股" in s:
        return "存股＋營運動能"
    if "訊號" in s:
        return "買進訊號"
    if "左側" in s:
        return "籌碼左側"
    if "凱基" in s or "分點" in s:
        return "凱基台北跟單"
    return "自己判斷"


def buy_link(code, name, price, shares, basis, stop_pct):
    from urllib.parse import urlencode
    q = urlencode({"buy": code, "name": name or "", "price": price, "shares": shares, "basis": basis, "stop": stop_pct})
    return f"{SITE}/watchlist?{q}"


# ── 價格（ai2_cache 每日檔）────────────────────────────
class Prices:
    """最近 n 個交易日的 收盤／參考價；ret() 用 收/參考 串起來（含除權息調整）"""

    def __init__(self, n=160, cache=CACHE, data=None):
        if data is not None:
            self.days, self.d = sorted(data), data
            return
        files = sorted(glob.glob(os.path.join(cache, "day", "*.json.gz")))[-n:]
        self.days, self.d = [], {}
        for p in files:
            day = os.path.basename(p)[:10]
            try:
                with gzip.open(p, "rt", encoding="utf-8") as f:
                    x = json.load(f)
            except Exception:
                continue
            self.days.append(day)
            self.d[day] = {c: (v[3], v[4]) for c, v in x.items() if v and v[3]}

    @property
    def last(self):
        return self.days[-1] if self.days else None

    def close(self, code, day=None):
        day = day or self.last
        v = self.d.get(day, {}).get(code)
        return v[0] if v else None

    def latest_close(self, code, upto=None):
        for d in reversed(self.days):
            if upto and d > upto:
                continue
            v = self.d[d].get(code)
            if v:
                return v[0], d
        return None, None

    def held_days(self, buy_date, upto=None):
        """買進日之後到 upto（含）的交易日數"""
        upto = upto or self.last
        return sum(1 for d in self.days if buy_date < d <= upto)

    def nth_day_after(self, day, n):
        later = [d for d in self.days if d > day]
        return later[n - 1] if len(later) >= n else None

    def ret(self, code, d0, d1):
        """d0 收盤 → d1 收盤 的還原報酬（%）"""
        r, ok = 1.0, False
        for d in self.days:
            if d0 < d <= d1:
                v = self.d[d].get(code)
                if v and v[1]:
                    r *= v[0] / v[1]
                    ok = True
        return (r - 1) * 100 if ok else None

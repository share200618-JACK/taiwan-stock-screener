"""
美股晨報：每天早上把前一晚的美股盤勢、台股連動、新聞重點推到 Telegram
====================================================================
資料：Yahoo Finance（四大指數、VIX、美債 10 年、美元指數、台幣、原油、黃金、比特幣、科技權值股、
     台積電 ADR 對台股溢價）＋鉅亨網美股新聞（〈美股盤後〉摘要＋重點新聞，附連結；抓不到改用 Google 新聞）
排程：台灣時間週二～週六 07:15 由排程準時觸發（repository_dispatch us-market）；GitHub 自己的排程當備援（常延遲）
     同一個美股交易日只推一次（analysis_store key=us_market）→ 美股休市、週末自然不推
推播：kind="action"（專注模式也會推）
「解讀」是照固定規則從數字整理出來的，不是預測；新聞摘要是鉅亨網編輯寫的
"""
import os
import re
import sys
import html
from datetime import datetime, timedelta, timezone

import requests

import notify
import plan as PL

UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
                    "Chrome/124.0 Safari/537.36"}
YH = "https://query1.finance.yahoo.com/v8/finance/chart/"
CNYES = "https://api.cnyes.com/media/api/v1/newslist/category/us_stock"
GNEWS = "https://news.google.com/rss/search?q=%E7%BE%8E%E8%82%A1&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"
NEWS_HOURS = 18                 # 只看最近 18 小時的新聞
WEEK = "一二三四五六日"

INDEX = [("^DJI", "道瓊"), ("^GSPC", "標普"), ("^IXIC", "那指"), ("^SOX", "費半")]
MACRO = [("^VIX", "VIX"), ("^TNX", "美債10年"), ("DX-Y.NYB", "美元指數"), ("TWD=X", "台幣"),
         ("CL=F", "原油"), ("GC=F", "黃金"), ("BTC-USD", "比特幣")]
AI = [("NVDA", "輝達"), ("AVGO", "博通"), ("AMD", "超微"), ("MU", "美光"), ("ORCL", "甲骨文")]
BIG = [("AAPL", "蘋果"), ("MSFT", "微軟"), ("GOOGL", "谷歌"), ("AMZN", "亞馬遜"), ("META", "Meta"), ("TSLA", "特斯拉")]
TSM, TW2330 = "TSM", "2330.TW"
ALL = [s for s, _ in INDEX + MACRO + AI + BIG] + [TSM, TW2330]


def log(m):
    print(m, flush=True)


# ── 行情 ──────────────────────────────────────────
def quote(sym, get=None):
    """最後一根日線 vs 前一根：{date（交易所當地日期）, close, prev, pct, gmtoffset}"""
    get = get or (lambda url, **kw: requests.get(url, headers=UA, timeout=15, **kw))
    try:
        j = get(YH + requests.utils.quote(sym, safe=""), params={"range": "1mo", "interval": "1d"}).json()
        j = j["chart"]["result"][0]
    except Exception as e:
        log(f"⚠️ {sym} 抓不到：{e}")
        return None
    off = j["meta"].get("gmtoffset") or 0
    closes = (j["indicators"]["quote"][0].get("close") or [])
    bars = {}
    for t, c in zip(j.get("timestamp") or [], closes):
        if c:
            bars[datetime.fromtimestamp(t + off, timezone.utc).strftime("%Y-%m-%d")] = c
    ds = sorted(bars)
    if len(ds) < 2:
        return None
    c, p = bars[ds[-1]], bars[ds[-2]]
    return {"sym": sym, "date": ds[-1], "close": c, "prev": p, "pct": (c / p - 1) * 100, "gmtoffset": off}


def fetch_quotes(get=None):
    return {s: quote(s, get) for s in ALL}


# ── 新聞 ──────────────────────────────────────────
def _clean(s):
    s = html.unescape(s or "").replace("\r", "")
    return re.sub(r"\s+", " ", s).strip()


def cnyes_news(now, get=None):
    get = get or (lambda url, **kw: requests.get(url, headers=UA, timeout=20, **kw))
    try:
        items = get(CNYES, params={"limit": 40}).json()["items"]["data"]
    except Exception as e:
        log(f"⚠️ 鉅亨新聞抓不到：{e}")
        return []
    out = []
    for x in items:
        t = datetime.fromtimestamp(int(x.get("publishAt") or 0), timezone.utc)
        title = _clean(x.get("title"))
        if not title or now - t > timedelta(hours=NEWS_HOURS) or t > now + timedelta(minutes=5):
            continue
        if re.match(r"^(鉅亨速報|盤中速報)", title) or re.match(r"^〈美股(早盤|盤前|盤中)〉", title):
            continue                       # 速報、盤中的舊消息早上看沒意義
        out.append({"title": title, "summary": _clean(x.get("summary")), "t": t,
                    "url": f"https://news.cnyes.com/news/id/{x.get('newsId')}"})
    return out


def google_news(now, get=None):
    """鉅亨抓不到時的備援：Google 新聞「美股」"""
    get = get or (lambda url, **kw: requests.get(url, headers=UA, timeout=20, **kw))
    try:
        xml = get(GNEWS).text
    except Exception as e:
        log(f"⚠️ Google 新聞抓不到：{e}")
        return []
    out = []
    for it in re.findall(r"<item>(.*?)</item>", xml, re.S):
        title = _clean(re.sub(r"<!\[CDATA\[|\]\]>", "", (re.findall(r"<title>(.*?)</title>", it, re.S) or [""])[0]))
        link = _clean((re.findall(r"<link>(.*?)</link>", it, re.S) or [""])[0])
        pub = (re.findall(r"<pubDate>(.*?)</pubDate>", it, re.S) or [""])[0]
        try:
            t = datetime.strptime(pub.strip(), "%a, %d %b %Y %H:%M:%S %Z").replace(tzinfo=timezone.utc)
        except ValueError:
            continue
        if title and now - t <= timedelta(hours=NEWS_HOURS):
            out.append({"title": title, "summary": "", "t": t, "url": link})
    out.sort(key=lambda x: x["t"], reverse=True)
    return out


# ── 解讀（固定規則，不是預測）────────────────────────────
def _arrow(p):
    return f"{'▲' if p > 0 else '▼' if p < 0 else '＝'}{abs(p):.2f}%"


def tw_bias(sox, tsm):
    s = (sox + tsm) / 2
    return ("偏多" if s >= 1.5 else "小幅偏多" if s >= 0.5 else "偏空" if s <= -1.5
            else "小幅偏空" if s <= -0.5 else "中性")


def insights(Q):
    out = []
    g = lambda s: Q.get(s) or None
    sox, ndx, dji, vix, tnx, twd, tsm = (g(s) for s in ("^SOX", "^IXIC", "^DJI", "^VIX", "^TNX", "TWD=X", TSM))
    if sox and ndx:
        d = sox["pct"] - ndx["pct"]
        if d >= 1:
            out.append(f"半導體強於大盤：費半 {_arrow(sox['pct'])}，那指 {_arrow(ndx['pct'])}")
        elif d <= -1:
            out.append(f"半導體弱於大盤：費半 {_arrow(sox['pct'])}，那指 {_arrow(ndx['pct'])}")
    if ndx and dji and abs(ndx["pct"] - dji["pct"]) >= 1:
        out.append(f"{'科技股強、傳產弱' if ndx['pct'] > dji['pct'] else '傳產強、科技股弱'}："
                   f"那指 {_arrow(ndx['pct'])}，道瓊 {_arrow(dji['pct'])}")
    if vix:
        v = vix["close"]
        if vix["pct"] >= 15:
            out.append(f"避險情緒升溫：VIX 跳升 {vix['pct']:.0f}% 到 {v:.1f}")
        elif vix["pct"] <= -15:
            out.append(f"恐慌消退：VIX 降 {abs(vix['pct']):.0f}% 到 {v:.1f}")
        elif v >= 30:
            out.append(f"VIX {v:.1f}：市場仍在恐慌區（≥30）")
        elif v >= 20:
            out.append(f"VIX {v:.1f} 偏高（≥20），波動大")
    if tnx:
        bp = (tnx["close"] - tnx["prev"]) * 100
        if bp >= 8:
            out.append(f"美債 10 年殖利率大升 {bp:.0f}bp 到 {tnx['close']:.2f}%，壓抑科技股評價")
        elif bp <= -8:
            out.append(f"美債 10 年殖利率大降 {abs(bp):.0f}bp 到 {tnx['close']:.2f}%，有利成長股")
        elif tnx["close"] >= 5:
            out.append(f"美債 10 年殖利率 {tnx['close']:.2f}%，仍在 5% 以上的高檔")
    if twd and abs(twd["pct"]) >= 0.3:
        out.append(f"台幣{'貶' if twd['pct'] > 0 else '升'} {abs(twd['pct']):.2f}%"
                   f"（{'資金外流壓力' if twd['pct'] > 0 else '資金回流訊號'}）")
    if sox and tsm:
        out.append(f"台股連動：費半 {_arrow(sox['pct'])}、台積電 ADR {_arrow(tsm['pct'])} → "
                   f"今天開盤<b>{tw_bias(sox['pct'], tsm['pct'])}</b>（只是連動參考，不是預測）")
    return out


# ── 組訊息 ─────────────────────────────────────────
def _num(x, nd=0):
    return f"{x:,.{nd}f}"


def compose(sdate, Q, news):
    e = notify.esc
    d = datetime.strptime(sdate, "%Y-%m-%d")
    L = [f"🇺🇸 <b>美股晨報</b>｜{d.month}/{d.day}（{WEEK[d.weekday()]}）收盤"]
    idx = [f"{n} {_num(Q[s]['close'])} {_arrow(Q[s]['pct'])}" for s, n in INDEX if Q.get(s)]
    L += ["｜".join(idx[:2]), "｜".join(idx[2:])] if idx else []
    m = []
    if Q.get("^VIX"):
        m.append(f"VIX {Q['^VIX']['close']:.1f}（{_arrow(Q['^VIX']['pct'])}）")
    if Q.get("^TNX"):
        bp = (Q["^TNX"]["close"] - Q["^TNX"]["prev"]) * 100
        m.append(f"美債10年 {Q['^TNX']['close']:.2f}%（{bp:+.0f}bp）")
    if m:
        L.append("｜".join(m))
    m = []
    if Q.get("DX-Y.NYB"):
        m.append(f"美元指數 {Q['DX-Y.NYB']['close']:.1f} {_arrow(Q['DX-Y.NYB']['pct'])}")
    if Q.get("TWD=X"):
        p = Q["TWD=X"]["pct"]
        m.append(f"台幣 {Q['TWD=X']['close']:.2f}（{'貶' if p > 0 else '升' if p < 0 else '平'} {abs(p):.2f}%）")
    if m:
        L.append("｜".join(m))
    m = [f"{n} {_num(Q[s]['close'], 1 if Q[s]['close'] < 1000 else 0)} {_arrow(Q[s]['pct'])}"
         for s, n in MACRO[4:] if Q.get(s)]
    if m:
        L.append("｜".join(m))

    ins = insights(Q)
    if ins:
        L += ["", "🔎 <b>解讀</b>"] + [f"• {x}" for x in ins]

    L += ["", "🇹🇼 <b>台股相關</b>"]
    tsm, tw, fx = Q.get(TSM), Q.get(TW2330), Q.get("TWD=X")
    if tsm and tw and fx:
        conv = tsm["close"] * fx["close"] / 5            # 1 張 ADR＝5 股台股
        prem = (conv / tw["close"] - 1) * 100
        L.append(f"台積電 ADR {tsm['close']:.2f} {_arrow(tsm['pct'])} → 折台股 {_num(conv)} 元，"
                 f"比台股昨收 {_num(tw['close'])} {'溢價' if prem >= 0 else '折價'} {abs(prem):.1f}%")
    for title, group in (("AI／半導體", AI), ("大型科技", BIG)):
        g = [f"{n} {_arrow(Q[s]['pct'])}" for s, n in group if Q.get(s)]
        if g:
            L.append(f"{title}：" + "｜".join(g))

    recap = next((n for n in news if "〈美股盤後〉" in n["title"]), None)
    others = [n for n in news if n is not recap][:6]
    if recap or others:
        L += ["", "📰 <b>新聞重點</b>"]
    if recap:
        s = recap["summary"]
        L.append(f"<a href=\"{e(recap['url'])}\">{e(recap['title'])}</a>")
        if s:
            L.append(e(s if len(s) <= 220 else s[:218] + "…"))
    for n in others:
        t = n["title"] if len(n["title"]) <= 60 else n["title"][:58] + "…"
        tt = (n["t"] + timedelta(hours=8)).strftime("%H:%M")
        L.append(f"• <a href=\"{e(n['url'])}\">{e(t)}</a>（{tt}）")
    L += ["", "※ 解讀是照固定規則整理數字，不是預測；交易照「明天要做的事」"]
    return "\n".join(L)


# ── 主程式 ─────────────────────────────────────────
def already_sent(sdate):
    return any(d == sdate and p.get("sent") for d, p in PL.store_rows("us_market", since=sdate, limit=3))


def run(force=False, send=True, store=True, now=None, Q=None, news=None):
    now = now or datetime.now(timezone.utc)
    Q = Q if Q is not None else fetch_quotes()
    sp = Q.get("^GSPC")
    if not sp:
        log("❌ 抓不到美股資料，結束")
        return None
    sdate = sp["date"]
    close_utc = (datetime.strptime(sdate, "%Y-%m-%d").replace(tzinfo=timezone.utc)
                 + timedelta(hours=16) - timedelta(seconds=sp["gmtoffset"]))
    if not force and now < close_utc + timedelta(minutes=10):
        log(f"美股 {sdate} 還沒收盤，先不推")
        return None
    if not force and already_sent(sdate):
        log(f"美股 {sdate} 這個交易日已經推過（週末或休市就不會有新的）")
        return None
    if news is None:
        news = cnyes_news(now) or google_news(now)
    msg = compose(sdate, Q, news)
    log(msg)
    sent = notify.send(msg, kind="action") if send else False
    if store and (sent or not send):
        PL.store_put("us_market", sdate, {"date": sdate, "sent": bool(sent), "text": msg,
                                          "generated": (now + timedelta(hours=8)).strftime("%Y-%m-%d %H:%M")})
    return msg


if __name__ == "__main__":
    run(force=os.environ.get("US_FORCE") == "1")
    sys.exit(0)

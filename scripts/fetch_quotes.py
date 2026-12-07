#!/usr/bin/env python3
"""
실시간 시세 수집 — 키 없이 쓸 수 있는 소스만으로 quotes.json 을 만든다.

  python3 scripts/fetch_quotes.py [출력경로]      # 기본값: quotes.json
  python3 scripts/fetch_quotes.py --dry-run       # 파일을 쓰지 않고 결과만 출력

설계 원칙 (Tripod-Trading 의 src/fetch.py 와 같은 이유)
  · 표준 라이브러리만 쓴다. pip 설치 단계가 없다.
  · Actions 러너 IP 는 전 세계가 공유해서 Yahoo 가 429 를 던질 때가 있다.
    그래서 소스를 겹쳐 둔다 — Yahoo chart(1·2호스트) → Nasdaq 공식 API
    (ETF·지수) → CBOE VIX 미러(raw.githubusercontent, VIX 보조).
  · 하나라도 못 받으면 quotes.json 을 건드리지 않고 종료코드 1.
    워크플로가 실패로 뜨고 메일이 간다. 페이지는 직전 파일을 그대로 읽어
    "갱신 지연" 경고를 띄운다. 조용히 틀린 값을 남기지 않는다.
  · 값이 그대로면 매번 새로 쓰지 않는다. 장중 10분, 장 마감 뒤 3시간마다
    한 번은 시각을 갱신해 "자동 갱신이 살아 있다"는 것만 남긴다.

출력 형식
{
  "schema": 1,
  "updated_utc": "2026-12-07T06:15:00Z", "updated_kst": "2026-12-07 15:15",
  "market": "open|pre|after|closed", "market_label": "장중",
  "ok": true, "notes": [],
  "quotes": [{"symbol":"QQQ","name":"나스닥100 ETF","currency":"USD",
              "price":654.41,"prev":672.16,"chg_pct":-2.64,
              "asof":"2026-12-04T21:00:01Z","session":"20261204",
              "prev_session":"20261203","source":"yahoo"}]
}
가격은 정규장 기준(프리·애프터마켓 체결가 제외). session 은 그 가격의 거래일이다.
250일선·낙폭·VIX10 같은 기준값은 페이지가 판정 JSON(신호 기준일)에서 가져와
실시간 가격을 대입해 계산한다 — 신호와 숫자가 어긋나지 않게 하려는 것이다.
"""
import csv
import datetime
import io
import json
import os
import random
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import zoneinfo

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36")
YAHOO_HOSTS = ("query1", "query2")
TIMEOUT = 20

# 표시 순서 = 페이지 표시 순서
SYMBOLS = [
    ("QQQ", "나스닥100 ETF", "USD", "etf"),
    ("QLD", "나스닥100 2배", "USD", "etf"),
    ("TQQQ", "나스닥100 3배", "USD", "etf"),
    ("^NDX", "나스닥100 지수", "PTS", "index"),
    ("^VIX", "VIX 변동성", "PTS", "index"),
]

ET = zoneinfo.ZoneInfo("America/New_York")
KST = zoneinfo.ZoneInfo("Asia/Seoul")

OPEN_REFRESH_MIN = 10      # 장중: 값이 같아도 10분마다 시각 갱신
CLOSED_REFRESH_MIN = 180   # 장 마감: 3시간마다
MARKET_LABEL = {"open": "장중", "pre": "프리마켓", "after": "애프터마켓", "closed": "장 마감"}


class FetchError(RuntimeError):
    pass


def _get(url, headers=None, tries=3, timeout=TIMEOUT, backoff=1.5):
    """재시도 + 백오프. 429 는 더 길게 쉰다(러너 IP 공유 대비)."""
    hdr = {"User-Agent": UA, "Accept": "application/json,text/plain,*/*",
           "Accept-Language": "en-US,en;q=0.9", **(headers or {})}
    last = None
    for i in range(tries):
        try:
            req = urllib.request.Request(url, headers=hdr)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            last = e
            if e.code in (429, 503) and i < tries - 1:
                time.sleep(6 + 5 * i + random.random())
                continue
        except Exception as e:  # noqa: BLE001 — 어떤 실패든 다음 시도로
            last = e
        if i < tries - 1:
            time.sleep(backoff * (i + 1) + random.random())
    raise FetchError(f"{url.split('?')[0]} 실패: {last}")


def parse_bars(res):
    """[(세션날짜 'YYYYMMDD', 종가)] — 종가 없는 봉은 버린다."""
    ts = res.get("timestamp") or []
    closes = ((res.get("indicators") or {}).get("quote") or [{}])[0].get("close") or []
    return [(datetime.datetime.fromtimestamp(t, ET).strftime("%Y%m%d"), float(c))
            for t, c in zip(ts, closes) if c is not None]


def et_market_estimate():
    """Yahoo 메타를 못 쓸 때의 시각 기반 추정(휴장일은 구분 못 함)."""
    now = datetime.datetime.now(ET)
    if now.weekday() >= 5:
        return "closed"
    hm = now.hour * 60 + now.minute
    if 4 * 60 <= hm < 9 * 60 + 30:
        return "pre"
    if 9 * 60 + 30 <= hm < 16 * 60:
        return "open"
    if 16 * 60 <= hm < 20 * 60:
        return "after"
    return "closed"


def market_state(meta):
    """거래소 당일 세션 시간표로 프리·정규·애프터·마감을 판정."""
    now = time.time()
    per = (meta or {}).get("currentTradingPeriod") or {}
    for key, label in (("pre", "pre"), ("regular", "open"), ("post", "after")):
        w = per.get(key) or {}
        if w.get("start") and w.get("end") and w["start"] <= now < w["end"]:
            return label
    return et_market_estimate()


def mk_quote(symbol, name, currency, price, prev, prev_day, session, epoch, source, market):
    chg_pct = round((price / prev - 1) * 100, 2) if prev else None
    asof = (datetime.datetime.fromtimestamp(epoch, datetime.timezone.utc)
            .strftime("%Y-%m-%dT%H:%M:%SZ") if epoch else None)
    return {
        "symbol": symbol, "name": name, "currency": currency,
        "price": round(price, 2),
        "prev": round(prev, 2) if prev is not None else None,
        "chg_pct": chg_pct,
        "asof": asof, "session": session, "prev_session": prev_day,
        "source": source, "market": market,
    }


# ── 소스 1: Yahoo chart ───────────────────────────────────────

def yahoo_chart(symbol, rng="5d", interval="1d"):
    q = urllib.parse.quote(symbol, safe="")
    last = None
    for host in YAHOO_HOSTS:
        try:
            txt = _get(f"https://{host}.finance.yahoo.com/v8/finance/chart/"
                       f"{q}?range={rng}&interval={interval}&includePrePost=false", tries=2)
            return json.loads(txt)
        except (FetchError, ValueError) as e:
            last = e
    raise FetchError(f"yahoo {symbol}: {last}")


def yahoo_quote(symbol, name, currency):
    res = ((yahoo_chart(symbol).get("chart") or {}).get("result") or [{}])[0]
    meta = res.get("meta") or {}
    b = parse_bars(res)
    if not b:
        raise FetchError(f"yahoo {symbol}: 종가 없음")
    price = meta.get("regularMarketPrice")
    price = float(price) if price is not None else b[-1][1]
    prev_day, prev = b[-2] if len(b) >= 2 else (None, None)
    return mk_quote(symbol, name, meta.get("currency") or currency, price, prev,
                    prev_day, b[-1][0], meta.get("regularMarketTime"), "yahoo",
                    market_state(meta))


# ── 소스 2: Nasdaq 공식 API (Yahoo 가 막힐 때) ─────────────────

def nasdaq_quote(symbol, name, currency, assetclass):
    """나스닥 공식 API — ETF·지수 현재가. VIX 는 여기서 안 나온다."""
    sym = symbol.lstrip("^")
    txt = _get(f"https://api.nasdaq.com/api/quote/{sym}/info?assetclass={assetclass}",
               headers={"Accept": "application/json", "Referer": "https://www.nasdaq.com/"},
               tries=2)
    d = json.loads(txt).get("data") or {}
    p = d.get("primaryData") or {}
    if not p.get("lastSalePrice"):
        raise FetchError(f"nasdaq {sym}: 시세 없음")
    try:
        price = float(p["lastSalePrice"].replace("$", "").replace(",", ""))
    except (TypeError, ValueError):
        raise FetchError(f"nasdaq {sym}: 가격 해석 실패 {p['lastSalePrice']!r}")
    prev = None
    try:
        if p.get("netChange"):
            prev = price - float(str(p["netChange"]).replace(",", "").replace("+", ""))
        elif p.get("percentageChange"):
            pct = float(str(p["percentageChange"]).replace("%", "").replace(",", ""))
            prev = price / (1 + pct / 100) if pct != -100 else None
    except (TypeError, ValueError):
        prev = None
    ts, day = p.get("lastTradeTimestamp"), None
    for fmt in ("%b %d, %Y %I:%M %p ET", "%b %d, %Y"):
        try:
            day = datetime.datetime.strptime(ts, fmt).strftime("%Y%m%d")
            break
        except (TypeError, ValueError):
            continue
    return mk_quote(symbol, name, currency, price, prev, None, day, None, "nasdaq",
                    et_market_estimate())


# ── 소스 3: CBOE VIX 미러 (VIX 보조) ──────────────────────────

def cboe_vix_quote(name):
    txt = _get("https://raw.githubusercontent.com/datasets/finance-vix/"
               "main/data/vix-daily.csv", tries=2)
    rows = sorted((r["DATE"].replace("-", ""), float(r["CLOSE"]))
                  for r in csv.DictReader(io.StringIO(txt)) if r.get("CLOSE"))
    if len(rows) < 2:
        raise FetchError("cboe mirror: 종가 없음")
    (pday, prev), (day, close) = rows[-2], rows[-1]
    return mk_quote("^VIX", name, "PTS", close, prev, pday, day, None, "cboe", "closed")


# ── 조립 ─────────────────────────────────────────────────────

def build():
    quotes, notes = [], []
    for sym, name, cur, cls in SYMBOLS:
        try:
            quotes.append(yahoo_quote(sym, name, cur))
            continue
        except FetchError as e:
            notes.append(f"{sym}: {e}")
        try:
            q = (cboe_vix_quote(name) if sym == "^VIX"
                 else nasdaq_quote(sym, name, cur, cls))
            notes.append(f"{sym}: Yahoo 실패 → {q['source']} 대체")
            quotes.append(q)
        except FetchError as e:
            notes.append(f"{sym}: 대체 소스도 실패 — {e}")
    if len(quotes) < len(SYMBOLS):
        raise FetchError("; ".join(notes))

    market = next((q["market"] for q in quotes if q["symbol"] == "QQQ"), "closed")
    now = datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0)
    return {
        "schema": 1,
        "updated_utc": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "updated_kst": now.astimezone(KST).strftime("%Y-%m-%d %H:%M"),
        "market": market,
        "market_label": MARKET_LABEL[market],
        "ok": True,
        "quotes": quotes,
        "notes": notes,
    }


def snapshot(pay):
    """시각 필드만 빼고 비교 — 값이 그대로면 파일을 다시 쓰지 않는다."""
    return json.dumps({k: v for k, v in pay.items()
                       if k not in ("updated_utc", "updated_kst")},
                      sort_keys=True, ensure_ascii=False)


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("-")]
    dry = "--dry-run" in sys.argv
    out = args[0] if args else "quotes.json"

    prev = None
    if os.path.exists(out):
        try:
            prev = json.load(open(out))
        except (ValueError, OSError):
            prev = None

    try:
        pay = build()
    except FetchError as e:
        print(f"::error::시세 수집 실패 — quotes.json 을 갱신하지 않습니다: {e}")
        print("직전 quotes.json 을 그대로 둡니다(페이지가 '갱신 지연'을 표시합니다).")
        return 1

    reason = "값 변경"
    if prev and prev.get("ok") and snapshot(prev) == snapshot(pay):
        try:
            age = (datetime.datetime.now(datetime.timezone.utc)
                   - datetime.datetime.strptime(prev["updated_utc"], "%Y-%m-%dT%H:%M:%SZ")
                   .replace(tzinfo=datetime.timezone.utc)).total_seconds() / 60
        except (KeyError, ValueError):
            age = 1e9
        limit = (OPEN_REFRESH_MIN if pay["market"] in ("open", "pre", "after")
                 else CLOSED_REFRESH_MIN)
        if age < limit:
            print(json.dumps({"ok": True, "changed": False, "market": pay["market"],
                              "age_min": round(age, 1),
                              "note": "값 변화 없음 — 파일 유지"}, ensure_ascii=False))
            return 0
        reason = f"시각 갱신({int(age)}분 경과)"

    if not dry:
        os.makedirs(os.path.dirname(out) or ".", exist_ok=True)
        tmp = out + ".tmp"
        with open(tmp, "w") as f:
            json.dump(pay, f, ensure_ascii=False, indent=1)
            f.write("\n")
        os.replace(tmp, out)

    print(json.dumps({"ok": True, "changed": not dry, "reason": reason,
                      "market": pay["market"], "updated_utc": pay["updated_utc"],
                      "quotes": [{k: q[k] for k in ("symbol", "price", "prev", "chg_pct",
                                                    "session", "source")}
                                 for q in pay["quotes"]],
                      "notes": pay["notes"]},
                     ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())

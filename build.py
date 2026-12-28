"""GitHub Pages용 데이터 빌드: docs/data.json 생성.

- mini-apps/stock-decision/app.py 와 같은 계산 로직(app.py)을 그대로 쓴다.
- 감시 풀: 고정 62종목(기존 40 + 진스탁 포착 7 + 진스탁 코스닥 감시 누락분·미코 15) + 코스피200 200 + 코스닥150 150 (중복 제거, 총 375종목).
- 375종목을 병렬로 한 번에 분석한다(종목당 1회 분석으로 일봉·기본지표·수급을 모두 채움).
- 차트는 60일치를 배열(chart2)로 압축해 data.json 크기를 줄인다(페이지에서 chart로 펼침).
- 이전 상태(state.json)와 비교해 '신규 진입' 배지를 계산한다.
- 공개 사이트라 보유/관심 같은 개인 태그는 '감시'로 가린다.
- 환경변수 DASHBOARD_PASSWORD 가 있으면 data.json을 AES-GCM(PBKDF2)으로 암호화해
  비밀번호를 아는 사람만 페이지에서 풀어 볼 수 있게 한다.
"""
import base64
from concurrent.futures import ThreadPoolExecutor, as_completed
import hashlib
import json
import os
import sys
import time

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
os.environ.setdefault("DATA_DIR", "/tmp/sd_build_data")
os.makedirs(os.environ["DATA_DIR"], exist_ok=True)
sys.path.insert(0, BASE_DIR)

import app as core  # noqa: E402

OUT_PATH = os.path.join(BASE_DIR, "docs", "data.json")
STATE_PATH = os.path.join(BASE_DIR, "state.json")
BUY = ("1차 매수", "2차 매수", "바닥 분할 매수")
PRIVATE_WORDS = ("보유", "관심", "단타", "스윙")
PBKDF2_ITER = 200_000
BUILD_WORKERS = 24
CHART_DAYS = 60


def scrub_tag(tag):
    if not tag:
        return ""
    if any(w in tag for w in PRIVATE_WORDS):
        return "감시"
    return tag


def encrypt_payload(data, password):
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM

    salt = os.urandom(16)
    iv = os.urandom(12)
    key = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, PBKDF2_ITER, dklen=32)
    raw = json.dumps(data, ensure_ascii=False).encode("utf-8")
    ct = AESGCM(key).encrypt(iv, raw, None)
    return {
        "v": 1,
        "kdf": "PBKDF2-SHA256",
        "iter": PBKDF2_ITER,
        "salt": base64.b64encode(salt).decode(),
        "iv": base64.b64encode(iv).decode(),
        "ct": base64.b64encode(ct).decode(),
    }


def compact_chart(d, n=CHART_DAYS):
    """차트 90일 dict 목록을 최근 n일 배열로 압축 (페이지에서 chart로 복원)."""
    chart = d.pop("chart", None) or []
    d["chart2"] = [
        [b["d"], b["o"], b["h"], b["l"], b["c"], b["e5"], b["e20"], b["e40"], b["e60"],
         b["eu"], b["ed"], b["cci"], b["sig"]]
        for b in chart[-n:]
    ]
    return d


def analyze_pool(pool, workers=BUILD_WORKERS):
    """375종목을 병렬로 1회씩 분석(일봉 + 기본지표 + 5일 수급 + 차트)."""
    results = []
    failed = []
    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = {
            ex.submit(core._analyze_stock, p["code"], p["name"], p["market"], p.get("tag", ""), True, True): p
            for p in pool
        }
        for f in as_completed(futs):
            p = futs[f]
            try:
                d = f.result()
            except Exception:
                d = None
            if d:
                results.append(d)
            else:
                failed.append(p["code"])
    return results, failed


def main():
    t0 = time.time()
    prev = None
    if os.path.exists(STATE_PATH):
        try:
            with open(STATE_PATH, encoding="utf-8") as f:
                prev = json.load(f)
        except Exception:
            prev = None

    macro = core.get_macro(force=True)
    t_macro = time.time() - t0

    pool = core.get_watch_pool()
    t_pool = time.time() - t0
    t1 = time.time()
    results, failed = analyze_pool(pool)
    t_analyze = time.time() - t1

    order = {p["code"]: i for i, p in enumerate(pool)}
    results.sort(key=lambda x: (-x["score"]["total"], order.get(x["code"], 9999)))
    day = max((s["as_of"] for s in results), default="")

    prev_day = (prev or {}).get("day") or ""
    prev_verdicts = (prev or {}).get("verdicts") or {}
    prev_new = (prev or {}).get("new") or {}

    stocks = []
    for s in results:
        d = s
        code = d["code"]
        if prev_day and prev_day == day:
            d["is_new"] = bool(prev_new.get(code))
        elif prev_day:
            d["is_new"] = bool(d["buy_verdict"] in BUY and prev_verdicts.get(code) not in BUY)
        else:
            d["is_new"] = False
        d["tag"] = scrub_tag(d.get("tag", ""))
        compact_chart(d)
        stocks.append(d)

    counts = {
        "buy1": sum(1 for s in stocks if s["buy_verdict"] == "1차 매수"),
        "buy2": sum(1 for s in stocks if s["buy_verdict"] == "2차 매수"),
        "bottom": sum(1 for s in stocks if s["buy_verdict"] == "바닥 분할 매수"),
        "watch": sum(1 for s in stocks if s["buy_verdict"] == "관망"),
    }
    recs = [
        s for s in stocks
        if (s["buy_verdict"] in BUY or s["ankle_hit"] or s["cci_state"] == "진입타점" or s["swing_cross_down"])
    ]
    recs.sort(key=lambda x: (-x["score"]["total"], -x["panic_count"]))
    top5_codes = [s["code"] for s in recs[:5]]

    groups = {}
    for p in pool:
        g = p.get("group", "")
        groups[g] = groups.get(g, 0) + 1

    scan = {
        "updated_at": core.datetime.now(core.KST).strftime("%Y-%m-%d %H:%M"),
        "as_of": day,
        "pool_size": len(stocks),
        "pool_info": {
            "total": len(pool), "fixed": groups.get("fixed", 0),
            "kospi200": groups.get("kospi200", 0), "kosdaq150": groups.get("kosdaq150", 0),
            "failed": len(failed),
        },
        "top5_codes": top5_codes,
        "new_count": sum(1 for s in stocks if s.get("is_new")),
        "counts": counts,
        "stocks": stocks,
    }

    out = {"macro": macro, "scan": scan}
    password = os.environ.get("DASHBOARD_PASSWORD", "")
    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    if password:
        payload = encrypt_payload(out, password)
        with open(OUT_PATH, "w", encoding="utf-8") as f:
            json.dump(payload, f)
    else:
        with open(OUT_PATH, "w", encoding="utf-8") as f:
            json.dump(out, f, ensure_ascii=False)

    with open(STATE_PATH, "w", encoding="utf-8") as f:
        json.dump(
            {
                "day": day,
                "verdicts": {s["code"]: s["buy_verdict"] for s in stocks},
                "new": {s["code"]: bool(s.get("is_new")) for s in stocks},
            },
            f,
            ensure_ascii=False,
        )

    print(f"wrote {OUT_PATH} ({os.path.getsize(OUT_PATH) / 1024:.1f} KB), "
          f"encrypted={bool(password)}, stocks={len(stocks)}/{len(pool)} failed={len(failed)} new={scan['new_count']} "
          f"| pool={scan['pool_info']} | macro {t_macro:.1f}s, pool {t_pool:.1f}s, analyze {t_analyze:.1f}s, "
          f"total {time.time() - t0:.1f}s")


if __name__ == "__main__":
    main()

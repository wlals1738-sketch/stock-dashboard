"""GitHub Pages용 데이터 빌드: docs/data.json 생성.

- mini-apps/stock-decision/app.py 와 같은 계산 로직(app.py)을 그대로 쓴다.
- 이전 data.json과 비교해 '신규 진입' 배지를 계산한다.
- 공개 사이트라 보유/관심 같은 개인 태그는 '감시'로 가린다.
"""
import json
import os
import sys

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
os.environ.setdefault("DATA_DIR", "/tmp/sd_build_data")
os.makedirs(os.environ["DATA_DIR"], exist_ok=True)
sys.path.insert(0, BASE_DIR)

import app as core  # noqa: E402

OUT_PATH = os.path.join(BASE_DIR, "docs", "data.json")
BUY = ("1차 매수", "2차 매수", "바닥 분할 매수")
PRIVATE_WORDS = ("보유", "관심", "단타", "스윙")


def scrub_tag(tag):
    if not tag:
        return ""
    if any(w in tag for w in PRIVATE_WORDS):
        return "감시"
    return tag


def main():
    prev = None
    if os.path.exists(OUT_PATH):
        try:
            with open(OUT_PATH, encoding="utf-8") as f:
                prev = json.load(f)
        except Exception:
            prev = None

    macro = core.get_macro(force=True)
    scan = core.get_scan(force=True)

    prev_map = {}
    prev_day = None
    if prev:
        ps = (prev.get("scan") or {}).get("stocks") or []
        if ps:
            prev_day = ps[0].get("as_of")
            prev_map = {s.get("code"): s for s in ps}

    day = scan["stocks"][0]["as_of"] if scan.get("stocks") else ""

    stocks = []
    for s in scan["stocks"]:
        code = s["code"]
        detail = core._analyze_stock(
            code, s.get("name"), s.get("market"), s.get("tag", ""),
            include_chart=True, include_flow=True,
        )
        d = detail if detail else s
        p = prev_map.get(code) or {}
        if prev_day and prev_day == day:
            d["is_new"] = bool(p.get("is_new"))
        elif prev_day:
            d["is_new"] = bool(d["buy_verdict"] in BUY and p.get("buy_verdict") not in BUY)
        else:
            d["is_new"] = False
        d["tag"] = scrub_tag(d.get("tag", ""))
        stocks.append(d)

    scan["stocks"] = stocks
    scan["new_count"] = sum(1 for s in stocks if s.get("is_new"))
    scan["counts"] = {
        "buy1": sum(1 for s in stocks if s["buy_verdict"] == "1차 매수"),
        "buy2": sum(1 for s in stocks if s["buy_verdict"] == "2차 매수"),
        "bottom": sum(1 for s in stocks if s["buy_verdict"] == "바닥 분할 매수"),
        "watch": sum(1 for s in stocks if s["buy_verdict"] == "관망"),
    }

    out = {"macro": macro, "scan": scan}
    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    with open(OUT_PATH, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False)
    print(f"wrote {OUT_PATH} ({os.path.getsize(OUT_PATH) / 1024:.1f} KB), "
          f"stocks={len(stocks)} new={scan['new_count']}")


if __name__ == "__main__":
    main()

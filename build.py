"""GitHub Pages용 데이터 빌드: docs/data.json 생성.

- mini-apps/stock-decision/app.py 와 같은 계산 로직(app.py)을 그대로 쓴다.
- 이전 상태(state.json)와 비교해 '신규 진입' 배지를 계산한다.
- 공개 사이트라 보유/관심 같은 개인 태그는 '감시'로 가린다.
- 환경변수 DASHBOARD_PASSWORD 가 있으면 data.json을 AES-GCM(PBKDF2)으로 암호화해
  비밀번호를 아는 사람만 페이지에서 풀어 볼 수 있게 한다.
"""
import base64
import hashlib
import json
import os
import sys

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


def main():
    prev = None
    if os.path.exists(STATE_PATH):
        try:
            with open(STATE_PATH, encoding="utf-8") as f:
                prev = json.load(f)
        except Exception:
            prev = None

    macro = core.get_macro(force=True)
    scan = core.get_scan(force=True)

    day = scan["stocks"][0]["as_of"] if scan.get("stocks") else ""
    prev_day = (prev or {}).get("day") or ""
    prev_verdicts = (prev or {}).get("verdicts") or {}
    prev_new = (prev or {}).get("new") or {}

    stocks = []
    for s in scan["stocks"]:
        code = s["code"]
        detail = core._analyze_stock(
            code, s.get("name"), s.get("market"), s.get("tag", ""),
            include_chart=True, include_flow=True,
        )
        d = detail if detail else s
        if prev_day and prev_day == day:
            d["is_new"] = bool(prev_new.get(code))
        elif prev_day:
            d["is_new"] = bool(d["buy_verdict"] in BUY and prev_verdicts.get(code) not in BUY)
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
          f"encrypted={bool(password)}, stocks={len(stocks)} new={scan['new_count']}")


if __name__ == "__main__":
    main()

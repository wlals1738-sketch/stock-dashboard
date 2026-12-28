import ast
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
import json
import os
import re
import sqlite3
import threading
import time
from flask import Flask, jsonify, request
import requests

app = Flask(__name__)

KST = timezone(timedelta(hours=9))
MOBILE_HEADERS = {
    "User-Agent": "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Mobile/15E148 Safari/604.1",
    "Referer": "https://stock.naver.com/",
}
DESKTOP_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Referer": "https://stock.naver.com/",
}
DB_PATH = os.path.join(os.environ.get("DATA_DIR", "."), "dashboard_cache.db")

MACRO_TTL = 600      # 10 min
FLOW_TTL = 180       # 3 min
SCAN_TTL = 900       # 15 min
STOCK_TTL = 300      # 5 min

# 지민님 보유/모의투자/관심 + 2026-12-28 진스탁 포착 7종목 + 진스탁 코스닥 감시 32종목 누락분·미코 (고정 62종목)
# 여기에 코스피200(200) + 코스닥150(150) 구성종목을 합쳐(중복 제거) 총 375종목을 스캔한다.
FIXED_POOL = [
    # 보유·모의투자·관심 우선
    {"code": "005380", "name": "현대차", "market": "KOSPI", "tag": "보유·단타"},
    {"code": "005930", "name": "삼성전자", "market": "KOSPI", "tag": "대표"},
    {"code": "000660", "name": "SK하이닉스", "market": "KOSPI", "tag": "반도체"},
    {"code": "267260", "name": "HD현대일렉트릭", "market": "KOSPI", "tag": "스윙보유"},
    {"code": "051910", "name": "LG화학", "market": "KOSPI", "tag": "스윙보유"},
    {"code": "012450", "name": "한화에어로스페이스", "market": "KOSPI", "tag": "단타보유"},
    {"code": "190510", "name": "나무가", "market": "KOSDAQ", "tag": "스윙보유"},
    {"code": "475400", "name": "씨메스로보틱스", "market": "KOSDAQ", "tag": "관심"},
    {"code": "108490", "name": "로보티즈", "market": "KOSDAQ", "tag": "관심"},
    {"code": "448900", "name": "한국피아이엠", "market": "KOSDAQ", "tag": "관심"},
    {"code": "218410", "name": "RFHIC", "market": "KOSDAQ", "tag": "보유"},
    {"code": "001440", "name": "대한전선", "market": "KOSPI", "tag": "보유"},
    {"code": "006340", "name": "대원전선", "market": "KOSPI", "tag": "보유"},
    {"code": "006800", "name": "미래에셋증권", "market": "KOSPI", "tag": "보유"},
    {"code": "263860", "name": "지니언스", "market": "KOSDAQ", "tag": "관심"},
    # 코스피 대표 시총 상위
    {"code": "373220", "name": "LG에너지솔루션", "market": "KOSPI", "tag": "시총상위"},
    {"code": "207940", "name": "삼성바이오로직스", "market": "KOSPI", "tag": "시총상위"},
    {"code": "000270", "name": "기아", "market": "KOSPI", "tag": "시총상위"},
    {"code": "068270", "name": "셀트리온", "market": "KOSPI", "tag": "시총상위"},
    {"code": "105560", "name": "KB금융", "market": "KOSPI", "tag": "금융"},
    {"code": "055550", "name": "신한지주", "market": "KOSPI", "tag": "금융"},
    {"code": "035420", "name": "NAVER", "market": "KOSPI", "tag": "플랫폼"},
    {"code": "035720", "name": "카카오", "market": "KOSPI", "tag": "플랫폼"},
    {"code": "012330", "name": "현대모비스", "market": "KOSPI", "tag": "자동차"},
    {"code": "009150", "name": "삼성전기", "market": "KOSPI", "tag": "IT부품"},
    {"code": "042700", "name": "한미반도체", "market": "KOSPI", "tag": "반도체"},
    {"code": "034020", "name": "두산에너빌리티", "market": "KOSPI", "tag": "에너지"},
    {"code": "042660", "name": "한화오션", "market": "KOSPI", "tag": "조선"},
    {"code": "064350", "name": "현대로템", "market": "KOSPI", "tag": "방산"},
    {"code": "259960", "name": "크래프톤", "market": "KOSPI", "tag": "게임"},
    # 코스닥 대표 시총 상위
    {"code": "196170", "name": "알테오젠", "market": "KOSDAQ", "tag": "시총상위"},
    {"code": "247540", "name": "에코프로비엠", "market": "KOSDAQ", "tag": "2차전지"},
    {"code": "086520", "name": "에코프로", "market": "KOSDAQ", "tag": "2차전지"},
    {"code": "028300", "name": "HLB", "market": "KOSDAQ", "tag": "바이오"},
    {"code": "277810", "name": "레인보우로보틱스", "market": "KOSDAQ", "tag": "로봇"},
    {"code": "058470", "name": "리노공업", "market": "KOSDAQ", "tag": "반도체"},
    {"code": "039030", "name": "이오테크닉스", "market": "KOSDAQ", "tag": "반도체"},
    {"code": "214150", "name": "클래시스", "market": "KOSDAQ", "tag": "미용"},
    {"code": "145020", "name": "휴젤", "market": "KOSDAQ", "tag": "바이오"},
    {"code": "000250", "name": "삼천당제약", "market": "KOSDAQ", "tag": "바이오"},
    # 2026-12-28 진스탁 스크린샷 포착 7종목 (네이버 검색으로 6자리 코드 확인)
    {"code": "456010", "name": "아이씨티케이", "market": "KOSDAQ", "tag": "진스탁포착"},
    {"code": "121440", "name": "골프존홀딩스", "market": "KOSDAQ", "tag": "진스탁포착"},
    {"code": "295310", "name": "에이치브이엠", "market": "KOSDAQ", "tag": "진스탁포착"},
    {"code": "236200", "name": "슈프리마", "market": "KOSDAQ", "tag": "진스탁포착"},
    {"code": "032500", "name": "케이엠더블유", "market": "KOSDAQ", "tag": "진스탁포착"},
    {"code": "181710", "name": "NHN", "market": "KOSPI", "tag": "진스탁포착"},
    {"code": "093520", "name": "매커스", "market": "KOSDAQ", "tag": "진스탁포착"},
    # 2026-12-28 진스탁 눌림 언급 종목(엑스게이트·미코) + 진스탁 코스닥 감시 32종목 중 누락 14종목
    {"code": "356680", "name": "엑스게이트", "market": "KOSDAQ", "tag": "진스탁포착"},
    {"code": "059090", "name": "미코", "market": "KOSDAQ", "tag": "진스탁포착"},
    {"code": "204620", "name": "글로벌텍스프리", "market": "KOSDAQ", "tag": "진스탁감시"},
    {"code": "024850", "name": "HLB이노베이션", "market": "KOSDAQ", "tag": "진스탁감시"},
    {"code": "126340", "name": "비나텍", "market": "KOSDAQ", "tag": "진스탁감시"},
    {"code": "053610", "name": "프로텍", "market": "KOSDAQ", "tag": "진스탁감시"},
    {"code": "036710", "name": "심텍홀딩스", "market": "KOSDAQ", "tag": "진스탁감시"},
    {"code": "053300", "name": "한국정보인증", "market": "KOSDAQ", "tag": "진스탁감시"},
    {"code": "122640", "name": "예스티", "market": "KOSDAQ", "tag": "진스탁감시"},
    {"code": "290550", "name": "디케이티", "market": "KOSDAQ", "tag": "진스탁감시"},
    {"code": "079940", "name": "가비아", "market": "KOSDAQ", "tag": "진스탁감시"},
    {"code": "093320", "name": "케이아이엔엑스", "market": "KOSDAQ", "tag": "진스탁감시"},
    {"code": "203650", "name": "드림시큐리티", "market": "KOSDAQ", "tag": "진스탁감시"},
    {"code": "073490", "name": "LIG아큐버", "market": "KOSDAQ", "tag": "진스탁감시"},
    {"code": "060720", "name": "KH바텍", "market": "KOSDAQ", "tag": "진스탁감시"},
]

# 네이버 증권 편입종목 API(front-api/.../enrollStock/list: KPI200/KQI150) 실패 시 쓰는 정적 목록 (2026-12-28 기준)
# 형식: 종목코드,시장(K=코스피/Q=코스닥),종목명
INDEX_POOL_STATIC_TEXT = """
005930,K,삼성전자
000660,K,SK하이닉스
402340,K,SK스퀘어
373220,K,LG에너지솔루션
207940,K,삼성바이오로직스
009150,K,삼성전기
005380,K,현대차
032830,K,삼성생명
068270,K,셀트리온
105560,K,KB금융
028260,K,삼성물산
000270,K,기아
012330,K,현대모비스
055550,K,신한지주
012450,K,한화에어로스페이스
034730,K,SK
034020,K,두산에너빌리티
006400,K,삼성SDI
086790,K,하나금융지주
329180,K,HD현대중공업
066570,K,LG전자
000810,K,삼성화재
035420,K,NAVER
018260,K,삼성에스디에스
010120,K,LS ELECTRIC
138040,K,메리츠금융지주
011200,K,HMM
316140,K,우리금융지주
005490,K,POSCO홀딩스
010130,K,고려아연
298040,K,효성중공업
267260,K,HD현대일렉트릭
009540,K,HD한국조선해양
051910,K,LG화학
015760,K,한국전력
086280,K,현대글로비스
033780,K,KT&G
003550,K,LG
017670,K,SK텔레콤
096770,K,SK이노베이션
042660,K,한화오션
042700,K,한미반도체
003670,K,포스코퓨처엠
024110,K,기업은행
006800,K,미래에셋증권
028050,K,삼성E&A
035720,K,카카오
010140,K,삼성중공업
272210,K,한화시스템
307950,K,현대오토에버
267250,K,HD현대
030200,K,KT
005830,K,DB손해보험
0126Z0,K,삼성에피스홀딩스
180640,K,한진칼
003490,K,대한항공
010950,K,S-Oil
047810,K,한국항공우주
278470,K,에이피알
323410,K,카카오뱅크
064400,K,LG씨엔에스
000720,K,현대건설
079550,K,LIG디펜스앤에어로스페이스
000150,K,두산
047050,K,포스코인터내셔널
443060,K,HD현대마린솔루션
005940,K,NH투자증권
259960,K,크래프톤
011070,K,LG이노텍
071050,K,한국금융지주
003230,K,삼양식품
161390,K,한국타이어앤테크놀로지
064350,K,현대로템
090430,K,아모레퍼시픽
352820,K,하이브
006260,K,LS
016360,K,삼성증권
326030,K,SK바이오팜
000500,K,가온전선
021240,K,코웨이
078930,K,GS
039490,K,키움증권
032640,K,LG유플러스
128940,K,한미약품
000100,K,유한양행
007660,K,이수페타시스
009830,K,한화솔루션
029780,K,삼성카드
000880,K,한화
047040,K,대우건설
241560,K,두산밥캣
271560,K,오리온
175330,K,JB금융지주
377300,K,카카오페이
004020,K,현대제철
138930,K,BNK금융지주
062040,K,산일전기
008930,K,한미사이언스
267270,K,HD건설기계
001440,K,대한전선
018880,K,한온시스템
036570,K,NC
001450,K,현대해상
353200,K,대덕전자
002380,K,KCC
192820,K,코스맥스
454910,K,두산로보틱스
010060,K,OCI홀딩스
022100,K,포스코DX
001040,K,CJ
051900,K,LG생활건강
088350,K,한화생명
034220,K,LG디스플레이
036460,K,한국가스공사
012750,K,에스원
011790,K,SKC
000990,K,DB하이텍
052690,K,한전기술
111770,K,영원무역
009420,K,한올바이오파마
103590,K,일진전기
161890,K,한국콜마
302440,K,SK바이오사이언스
035250,K,강원랜드
028670,K,팬오션
007340,K,DN오토모티브
097950,K,CJ제일제당
011780,K,금호석유화학
066970,K,엘앤에프
004990,K,롯데지주
004170,K,신세계
031210,K,서울보증보험
004800,K,효성
251270,K,넷마블
011170,K,롯데케미칼
457190,K,이수스페셜티케미컬
017800,K,현대엘리베이터
139130,K,iM금융지주
026960,K,동서
082740,K,한화엔진
005850,K,에스엘
282330,K,BGF리테일
009970,K,영원무역홀딩스
005440,K,현대지에프홀딩스
383220,K,F&F
204320,K,HL만도
004370,K,농심
000240,K,한국앤컴퍼니
450080,K,에코프로머티
023530,K,롯데쇼핑
002790,K,아모레퍼시픽홀딩스
139480,K,이마트
014680,K,한솔케미칼
375500,K,DL이앤씨
030000,K,제일기획
336260,K,두산퓨얼셀
112610,K,씨에스윈드
006040,K,동원산업
007070,K,GS리테일
051600,K,한전KPS
069960,K,현대백화점
081660,K,미스토홀딩스
000120,K,CJ대한통운
001800,K,오리온홀딩스
483650,K,달바글로벌
103140,K,풍산
073240,K,금호타이어
011210,K,현대위아
006280,K,녹십자
001430,K,세아베스틸지주
008770,K,호텔신라
192080,K,더블유게임즈
071970,K,HD현대마린엔진
280360,K,롯데웰푸드
298020,K,효성티앤씨
007310,K,오뚜기
001740,K,SK네트웍스
069620,K,대웅제약
300720,K,한일시멘트
000080,K,하이트진로
120110,K,코오롱인더
003240,K,태광산업
003090,K,대웅
000210,K,DL
005300,K,롯데칠성
093370,K,후성
185750,K,종근당
298050,K,HS효성첨단소재
006110,K,삼아알미늄
004000,K,롯데정밀화학
034230,K,파라다이스
285130,K,SK케미칼
137310,K,에스디바이오센서
017960,K,한국카본
268280,K,미원에스씨
002840,K,미원상사
014820,K,동원시스템즈
002960,K,한국쉘석유
003030,K,세아제강지주
178920,K,PI첨단소재
196170,Q,알테오젠
277810,Q,레인보우로보틱스
247540,Q,에코프로비엠
086520,Q,에코프로
036930,Q,주성엔지니어링
000250,Q,삼천당제약
053800,Q,안랩
108490,Q,로보티즈
058470,Q,리노공업
222800,Q,심텍
310210,Q,보로노이
028300,Q,HLB
039030,Q,이오테크닉스
403870,Q,HPSP
240810,Q,원익IPS
031980,Q,피에스케이홀딩스
298380,Q,에이비엘바이오
437730,Q,삼현
226950,Q,올릭스
141080,Q,리가켐바이오
218410,Q,RFHIC
145020,Q,휴젤
058610,Q,에스피지
319660,Q,피에스케이
214450,Q,파마리서치
087010,Q,펩트론
095340,Q,ISC
030530,Q,원익홀딩스
010170,Q,대한광통신
041510,Q,에스엠
319400,Q,현대무벡스
095610,Q,테스
064760,Q,티씨케이
068760,Q,셀트리온제약
263750,Q,펄어비스
237690,Q,에스티팜
357780,Q,솔브레인
257720,Q,실리콘투
035900,Q,JYP Ent.
178320,Q,서진시스템
131290,Q,티에스이
214150,Q,클래시스
005290,Q,동진쎄미켐
080220,Q,제주반도체
347850,Q,디앤디파마텍
078600,Q,대주전자재료
098460,Q,고영
214370,Q,케어젠
084370,Q,유진테크
036540,Q,SFA반도체
067310,Q,하나마이크론
032820,Q,우리기술
204270,Q,제이앤티씨
323280,Q,태성
083650,Q,비에이치아이
003380,Q,하림지주
100790,Q,미래에셋벤처투자
293490,Q,카카오게임즈
232140,Q,와이씨
347700,Q,스피어
043260,Q,성호전자
007390,Q,네이처셀
096530,Q,씨젠
0009K0,Q,에임드바이오
195940,Q,HK이노엔
060370,Q,LS마린솔루션
445680,Q,큐리옥스바이오시스템즈
131970,Q,두산테스나
140860,Q,파크시스템스
241710,Q,코스메카코리아
328130,Q,루닛
089030,Q,테크윙
290650,Q,엘앤씨바이오
039200,Q,오스코텍
086450,Q,DK센텔리안
032500,Q,케이엠더블유
099320,Q,쎄트렉아이
082920,Q,비츠로셀
420770,Q,기가비스
121600,Q,나노신소재
056190,Q,SFA
127120,Q,제이에스링크
356860,Q,티엘비
295310,Q,에이치브이엠
065350,Q,신성델타테크
032190,Q,다우데이타
089970,Q,브이엠
253450,Q,스튜디오드래곤
035760,Q,CJ ENM
122870,Q,와이지엔터테인먼트
476830,Q,알지노믹스
251970,Q,펌텍코리아
281740,Q,레이크머티리얼즈
090710,Q,휴림로봇
166090,Q,하나머티리얼즈
458870,Q,씨어스
466100,Q,클로봇
085660,Q,차바이오텍
036830,Q,솔브레인홀딩스
189300,Q,인텔리안테크
115180,Q,큐리언트
083450,Q,GST
183300,Q,코미코
038500,Q,삼표시멘트
388720,Q,유일로보틱스
171090,Q,선익시스템
417200,Q,LS머트리얼즈
031330,Q,에스에이엠티
491000,Q,리브스메드
101490,Q,에스앤에스텍
252990,Q,샘씨엔에스
050890,Q,쏠리드
052400,Q,코나아이
090360,Q,로보스타
048410,Q,현대바이오
036810,Q,에프에스티
074600,Q,원익QnC
137400,Q,피엔티
033100,Q,제룡전기
027360,Q,아주IB투자
014620,Q,성광벤드
060250,Q,NHN KCP
006730,Q,서부T&D
102710,Q,이엔에프테크놀로지
112040,Q,위메이드
161580,Q,필옵틱스
125490,Q,한라캐스트
222080,Q,SFA넥셀
211050,Q,인카금융서비스
225570,Q,넥슨게임즈
009520,Q,포스코엠텍
376300,Q,디어유
124500,Q,아이티센글로벌
213420,Q,덕산네오룩스
015750,Q,성우하이텍
397030,Q,에이프릴바이오
215200,Q,메가스터디교육
101730,Q,위메이드맥스
067160,Q,SOOP
475830,Q,오름테라퓨틱
018290,Q,브이티
033500,Q,동성화인텍
069080,Q,웹젠
388210,Q,씨엠티엑스
095660,Q,네오위즈
078340,Q,컴투스
041190,Q,우리기술투자
025980,Q,아난티
278280,Q,천보
036620,Q,감성코퍼레이션
"""

INDEX_POOL_TTL = 86400   # 편입종목 목록 24시간 캐시
POOL_TTL = 21600         # 합친 감시 풀 6시간 캐시
SCAN_CHUNK_SIZE = 45     # 미니앱 백엔드 1회 요청(10초 제한)당 스캔할 종목 수
SCAN_WORKERS = 18        # 스캔 병렬 스레드 수


def _parse_index_static():
    out = []
    for line in INDEX_POOL_STATIC_TEXT.strip().splitlines():
        line = line.strip()
        if not line:
            continue
        code, mk, name = line.split(",", 2)
        out.append({
            "code": code, "name": name,
            "market": "KOSPI" if mk == "K" else "KOSDAQ",
            "src": "KPI200" if mk == "K" else "KQI150",
        })
    return out


INDEX_POOL_STATIC = _parse_index_static()

POOL_MAP = {}
for _it in FIXED_POOL:
    POOL_MAP[_it["code"]] = {"name": _it["name"], "market": _it["market"], "tag": _it["tag"]}
for _it in INDEX_POOL_STATIC:
    if _it["code"] not in POOL_MAP:
        POOL_MAP[_it["code"]] = {
            "name": _it["name"], "market": _it["market"],
            "tag": "코스피200" if _it["market"] == "KOSPI" else "코스닥150",
        }

INDEX_HEADERS = dict(MOBILE_HEADERS, Referer="https://m.stock.naver.com/domestic/index/KPI200/enrollstocks")
_TL = threading.local()


def _session():
    # 스레드별 HTTP 세션(keep-alive)으로 350종목 이상 대량 조회 시 TLS 핸드셰이크를 줄인다
    s = getattr(_TL, "session", None)
    if s is None:
        s = requests.Session()
        ad = requests.adapters.HTTPAdapter(pool_connections=8, pool_maxsize=8)
        s.mount("https://", ad)
        s.mount("http://", ad)
        _TL.session = s
    return s


def _get(url, **kwargs):
    return _session().get(url, **kwargs)


def _fetch_index_list(code, src):
    out = []
    seen = set()
    page = 1
    while page <= 8:
        res = None
        for _attempt in range(3):
            try:
                r = _get(
                    "https://m.stock.naver.com/front-api/stock/domestic/index/enrollStock/list",
                    params={"code": code, "domesticStockExchangeType": "KRX", "page": page, "pageSize": 50},
                    headers=INDEX_HEADERS, timeout=6,
                )
                if r.status_code == 200:
                    res = (r.json() or {}).get("result") or {}
                    break
            except Exception:
                pass
            time.sleep(0.25)
        if res is None:
            # 한 페이지라도 실패하면 불완전한 목록을 캐시하지 않도록 예외를 올려 정적/이전 목록으로 대체한다
            raise RuntimeError(f"index list fetch failed: {code} page {page}")
        for s in res.get("stocks") or []:
            c = str(s.get("itemCode") or "").upper()
            if not re.fullmatch(r"[0-9A-Z]{6}", c) or c in seen:
                continue
            seen.add(c)
            out.append({
                "code": c,
                "name": s.get("name") or s.get("stockName") or c,
                "market": s.get("marketType") or ("KOSPI" if code == "KPI200" else "KOSDAQ"),
                "src": src,
            })
        if not res.get("hasNext"):
            break
        page += 1
    return out


def get_index_pool(force=False):
    if not force:
        cached = _cache_get("index_pool_v1", INDEX_POOL_TTL)
        if cached:
            return cached
    try:
        with ThreadPoolExecutor(max_workers=2) as ex:
            f1 = ex.submit(_fetch_index_list, "KPI200", "KPI200")
            f2 = ex.submit(_fetch_index_list, "KQI150", "KQI150")
            k2, kq = f1.result(), f2.result()
        if len(k2) >= 150 and len(kq) >= 100:
            out = k2 + kq
            _cache_set("index_pool_v1", out)
            _cache_set("index_pool_last", out)
            return out
    except Exception:
        pass
    last = _cache_get("index_pool_last", 10 ** 9)
    if last:
        return last
    return INDEX_POOL_STATIC


def get_watch_pool(force=False):
    # 고정 62종목 우선 + 코스피200 + 코스닥150 (중복 제거)
    if not force:
        cached = _cache_get("watch_pool_v2", POOL_TTL)
        if cached:
            return cached
    idx = get_index_pool()
    merged = []
    seen = set()
    for it in FIXED_POOL:
        merged.append({"code": it["code"], "name": it["name"], "market": it["market"],
                       "tag": it["tag"], "group": "fixed"})
        seen.add(it["code"])
    for it in idx:
        c = it["code"]
        if c in seen:
            continue
        seen.add(c)
        grp = "kospi200" if it.get("src") == "KPI200" else "kosdaq150"
        merged.append({
            "code": c, "name": it["name"], "market": it["market"],
            "tag": "코스피200" if grp == "kospi200" else "코스닥150", "group": grp,
        })
    _cache_set("watch_pool_v2", merged)
    _cache_set("watch_pool_last", merged)
    return merged



def _get_db():
    conn = sqlite3.connect(DB_PATH, timeout=5)
    conn.execute("CREATE TABLE IF NOT EXISTS cache (k TEXT PRIMARY KEY, ts REAL, v TEXT)")
    return conn


def _cache_get(key, ttl):
    try:
        conn = _get_db()
        row = conn.execute("SELECT ts, v FROM cache WHERE k=?", (key,)).fetchone()
        conn.close()
        if row and (time.time() - row[0]) < ttl:
            return json.loads(row[1])
    except Exception:
        pass
    return None


def _cache_set(key, val):
    try:
        conn = _get_db()
        conn.execute(
            "REPLACE INTO cache (k, ts, v) VALUES (?, ?, ?)",
            (key, time.time(), json.dumps(val, ensure_ascii=False)),
        )
        conn.commit()
        conn.close()
    except Exception:
        pass


def _to_int(val):
    if val is None:
        return 0
    if isinstance(val, (int, float)):
        return int(val)
    s = str(val).replace(",", "").replace("+", "").strip()
    if not s or s == "-":
        return 0
    try:
        return int(float(s))
    except Exception:
        return 0


def _to_float(val):
    if val is None:
        return 0.0
    if isinstance(val, (int, float)):
        return float(val)
    s = str(val).replace(",", "").replace("+", "").replace("%", "").strip()
    if not s or s == "-":
        return 0.0
    try:
        return float(s)
    except Exception:
        return 0.0


def _ema_series(values, period):
    if not values:
        return []
    k = 2.0 / (period + 1)
    out = [float(values[0])]
    for v in values[1:]:
        out.append(float(v) * k + out[-1] * (1.0 - k))
    return out


def _sma_series(values, period):
    out = []
    running = 0.0
    for i, v in enumerate(values):
        running += v
        if i >= period:
            running -= values[i - period]
        if i + 1 >= period:
            out.append(running / period)
        else:
            out.append(None)
    return out


def _cci_series(bars, period=20, sig_period=10):
    tps = [(b["h"] + b["l"] + b["c"]) / 3.0 for b in bars]
    cci = []
    for i in range(len(tps)):
        if i + 1 < period:
            cci.append(None)
            continue
        window = tps[i - period + 1 : i + 1]
        sma = sum(window) / period
        md = sum(abs(x - sma) for x in window) / period
        if md == 0:
            cci.append(0.0)
        else:
            cci.append((tps[i] - sma) / (0.015 * md))
    # signal: SMA(10) over valid CCI values
    sig = [None] * len(cci)
    valid_buf = []
    for i, v in enumerate(cci):
        if v is None:
            continue
        valid_buf.append(v)
        if len(valid_buf) > sig_period:
            valid_buf.pop(0)
        if len(valid_buf) == sig_period:
            sig[i] = sum(valid_buf) / sig_period
    return cci, sig


def _vwap_window(bars, window):
    sub = bars[-window:] if len(bars) >= window else bars
    pv = 0.0
    vv = 0.0
    for b in sub:
        tp = (b["h"] + b["l"] + b["c"]) / 3.0
        pv += tp * b["v"]
        vv += b["v"]
    if vv <= 0:
        return None
    return pv / vv


def _gap_zone(pct):
    if pct is None:
        return "중립"
    if pct <= -2.0:
        return "할인"
    if pct >= 2.0:
        return "저항"
    return "중립"


PULLBACK_REASON_BITS = {
    "ENV 하단 이탈": 1,
    "ENV 하단 근접": 2,
    "ENV 25% 이하": 4,
    "60일 VWAP 할인": 8,
    "발목타점": 16,
    "거래량 1.2배": 32,
}


def _pullback_fields(close, env_dn, env_pos, gap60, buy_verdict, ankle_hit, vol_surge_12):
    # 📌 눌림타점 (2026-12-28 지민님 지시, 진스탁 눌림타점 푸시 관측 기반)
    #  - 강한 눌림: ENV 하단 이탈/근접(env_pos<=15 또는 현재가<=ENV하단*1.02) AND 60일 VWAP 할인(gap60<=-2)
    #  - 눌림타점: 1차/2차/바닥 분할 매수이면서 env_pos<=25 또는 gap60<=-2
    below_env = close <= env_dn
    near_env = below_env or (close <= env_dn * 1.02) or (env_pos <= 15.0)
    vwap_discount = (gap60 is not None and gap60 <= -2.0)
    buy = buy_verdict in ("1차 매수", "2차 매수", "바닥 분할 매수")
    strong = near_env and vwap_discount
    entry = buy and ((env_pos <= 25.0) or vwap_discount)
    hit = bool(strong or entry)
    reasons = []
    if hit:
        if below_env:
            reasons.append("ENV 하단 이탈")
        elif (env_pos <= 15.0) or (close <= env_dn * 1.02):
            reasons.append("ENV 하단 근접")
        elif env_pos <= 25.0:
            reasons.append("ENV 25% 이하")
        if vwap_discount:
            reasons.append("60일 VWAP 할인")
        if buy:
            reasons.append(buy_verdict)
        if ankle_hit:
            reasons.append("발목타점")
        if vol_surge_12:
            reasons.append("거래량 1.2배")
    return hit, reasons


def _fetch_sise_bars(code, days=400):
    end_dt = datetime.now(KST)
    start_dt = end_dt - timedelta(days=days)
    params = {
        "symbol": code,
        "requestType": 1,
        "startTime": start_dt.strftime("%Y%m%d"),
        "endTime": end_dt.strftime("%Y%m%d"),
        "timeframe": "day",
    }
    r = _get(
        "https://api.finance.naver.com/siseJson.naver",
        params=params,
        headers=DESKTOP_HEADERS,
        timeout=4,
    )
    if r.status_code != 200 or not r.text.strip():
        return []
    raw = ast.literal_eval(r.text.strip())
    bars = []
    for row in raw[1:]:
        if len(row) < 6:
            continue
        d_str = str(row[0]).strip()
        o, h, l, c, v = row[1], row[2], row[3], row[4], row[5]
        fr = float(row[6]) if len(row) > 6 and row[6] is not None else None
        if c is None or int(c) <= 0:
            continue
        bars.append({
            "d": d_str,
            "o": float(o),
            "h": float(h),
            "l": float(l),
            "c": float(c),
            "v": float(v or 0),
            "fr": fr,
        })
    return bars


def _analyze_stock(code, name=None, market=None, tag="", include_chart=False, include_flow=False):
    meta = POOL_MAP.get(code, {})
    name = name or meta.get("name") or code
    market = market or meta.get("market") or ""
    tag = tag or meta.get("tag") or ""

    bars = _fetch_sise_bars(code, days=400)
    if len(bars) < 25:
        return None

    closes = [b["c"] for b in bars]
    ema5 = _ema_series(closes, 5)
    ema20 = _ema_series(closes, 20)
    ema40 = _ema_series(closes, 40)
    ema60 = _ema_series(closes, 60)
    cci_s, sig_s = _cci_series(bars, 20, 10)

    last = bars[-1]
    prev = bars[-2] if len(bars) >= 2 else last
    close = last["c"]
    prev_close = prev["c"]
    chg_pct = ((close / prev_close) - 1.0) * 100.0 if prev_close > 0 else 0.0
    chg_5d = ((close / bars[-6]["c"]) - 1.0) * 100.0 if len(bars) >= 6 and bars[-6]["c"] > 0 else 0.0

    e5 = ema5[-1]
    e20 = ema20[-1]
    e40 = ema40[-1]
    e60 = ema60[-1]
    prev_e40 = ema40[-2] if len(ema40) >= 2 else e40

    env_up = e20 * 1.07
    env_dn = e20 * 0.93
    env_pos = ((e5 - env_dn) / (env_up - env_dn) * 100.0) if env_up > env_dn else 50.0
    env_pos_clamped = max(0.0, min(100.0, env_pos))

    vwap60 = _vwap_window(bars, 60)
    vwap120 = _vwap_window(bars, 120)
    vwap240 = _vwap_window(bars, 240)
    gap60 = ((close / vwap60) - 1.0) * 100.0 if vwap60 else None
    gap120 = ((close / vwap120) - 1.0) * 100.0 if vwap120 else None
    gap240 = ((close / vwap240) - 1.0) * 100.0 if vwap240 else None

    cci = cci_s[-1]
    sig = sig_s[-1]
    cci_gap = (cci - sig) if (cci is not None and sig is not None) else None

    # 매수판정 (뮤즈 역산 규칙)
    if close > e5:
        buy_verdict = "관망"
    elif close > e20:
        buy_verdict = "1차 매수"
    else:
        buy_verdict = "2차 매수"

    # 발목타점: EMA60 > 20EMA * 1.07
    ankle_hit = e60 > (e20 * 1.07)
    ankle_spread = ((e60 / (e20 * 1.07)) - 1.0) * 100.0 if e20 > 0 else 0.0

    # 스윙 매수타점: EMA40 하향돌파 이벤트
    swing_cross_down = (prev_close > prev_e40) and (close <= e40)
    near_ema40 = abs((close / e40) - 1.0) * 100.0 <= 2.5 if e40 > 0 else False

    # CCI 신호 분류
    if cci is None:
        cci_state = "데이터 부족"
    elif cci <= -100:
        cci_state = "과매도(매수완료 추정)"
    elif cci_gap is not None and cci < 0 and cci_gap <= 0:
        cci_state = "음수 관망"
    elif cci_gap is not None and 0 < cci_gap <= 30:
        cci_state = "진입타점"
    elif cci_gap is not None and cci_gap > 30:
        cci_state = "진행중"
    else:
        cci_state = "관망"

    # 상한가전략: 당일 +29.7% 탐지 또는 최근 5일 내 +29.7% 이력
    limit_up_today = chg_pct >= 29.7
    recent_limit_up = False
    for idx in range(max(1, len(bars) - 5), len(bars)):
        pc = bars[idx - 1]["c"]
        if pc > 0 and ((bars[idx]["c"] / pc) - 1.0) * 100.0 >= 29.7:
            recent_limit_up = True
            break
    limit_buy_done = bool(cci is not None and cci <= -100)

    # 패닉 n/4 (자체 규칙)
    p1 = close <= e20
    p2 = (cci is not None and cci <= -100)
    p3 = (env_pos <= 20.0) or (close <= env_dn * 1.02)
    p4 = chg_5d <= -7.0
    panic_items = [
        {"label": "20EMA 하회", "on": p1},
        {"label": "CCI ≤ -100", "on": p2},
        {"label": "ENV 하단 근접", "on": p3},
        {"label": "5일 낙폭 -7%", "on": p4},
    ]
    panic_count = sum(1 for x in panic_items if x["on"])

    # 패닉 4/4 완성 시 매수 판정을 '바닥 분할 매수'로 승격 (지민님 지시 2026-12-26)
    if panic_count >= 4:
        buy_verdict = "바닥 분할 매수"

    # PER·EPS + 주봉 정배열 (2026-12-26 jin-stock 대조 후 추가)
    fund = _fetch_fundamentals(code)
    wq = _weekly_from_daily(bars)

    # 20일 평균 거래량 대비 배수 (2026-12-26 백테스트 핵심 조건: 1.2배 이상)
    vol_w = [b["v"] for b in bars[-20:]] if len(bars) >= 20 else [b["v"] for b in bars]
    vol_avg_20 = (sum(vol_w) / len(vol_w)) if vol_w else 0
    vol_ratio_20 = round(last["v"] / vol_avg_20, 2) if vol_avg_20 > 0 else None
    vol_surge_12 = bool(vol_ratio_20 is not None and vol_ratio_20 >= 1.2)

    # 외국인 소진율 최근 5일 변화 (스캔 단계 수급 대용)
    fr_now = last.get("fr")
    fr_5d_ago = bars[-6].get("fr") if len(bars) >= 6 else None
    fr_delta_5d = round(fr_now - fr_5d_ago, 3) if (fr_now is not None and fr_5d_ago is not None) else None

    # 5일 수급 상세 (옵션)
    flow_info = None
    if include_flow:
        flow_info = _fetch_stock_flow_detail(code)

    # 다중 관점 스코어카드 (100점 = 5축 x 20점)
    # 1. 추세 (20)
    s_trend = 10
    if e5 > e20:
        s_trend += 4
    if e20 > e60:
        s_trend += 4
    if close >= e20:
        s_trend += 2
    else:
        s_trend -= 3
    s_trend = max(0, min(20, s_trend))

    # 2. 모멘텀 (20)
    s_mom = 10
    if cci_state == "진입타점":
        s_mom += 8
    elif cci_state == "진행중":
        s_mom += 5
    elif cci_state == "과매도(매수완료 추정)":
        s_mom += 6
    elif cci_state == "음수 관망":
        s_mom -= 3
    if cci_gap is not None and cci_gap > 0:
        s_mom += 2
    s_mom = max(0, min(20, s_mom))

    # 3. 위치·밸류 (20)
    s_val = 10
    if gap120 is not None:
        if gap120 <= -2.0:
            s_val += 6
        elif gap120 <= 2.0:
            s_val += 3
        elif gap120 >= 12.0:
            s_val -= 4
    if env_pos <= 35:
        s_val += 4
    elif env_pos >= 85:
        s_val -= 4
    s_val = max(0, min(20, s_val))

    # 4. 변동성·리스크 (20)
    s_risk = 16
    if panic_count >= 3:
        s_risk -= 6
    elif panic_count == 2:
        s_risk -= 2
    if env_pos >= 95:
        s_risk -= 5
    if chg_pct >= 12.0:
        s_risk -= 3
    s_risk = max(0, min(20, s_risk))

    # 5. 수급 (20, 피클 업그레이드)
    s_flow = 10
    if flow_info and flow_info.get("trend"):
        f_sum = sum(x["foreign_qty"] for x in flow_info["trend"][:5])
        i_sum = sum(x["inst_qty"] for x in flow_info["trend"][:5])
        if f_sum > 0:
            s_flow += 5
        elif f_sum < 0:
            s_flow -= 3
        if i_sum > 0:
            s_flow += 5
        elif i_sum < 0:
            s_flow -= 2
        if flow_info.get("foreign_est_net", 0) > 0:
            s_flow += 2
    elif fr_delta_5d is not None:
        if fr_delta_5d >= 0.1:
            s_flow += 7
        elif fr_delta_5d > 0:
            s_flow += 4
        elif fr_delta_5d <= -0.1:
            s_flow -= 4
        elif fr_delta_5d < 0:
            s_flow -= 2
    s_flow = max(0, min(20, s_flow))

    total_score = s_trend + s_mom + s_val + s_risk + s_flow

    # 3초 판단 (진입/손절/목표/비중)
    entry_price = round(close)
    stop_price = round(max(env_dn, close * 0.94))
    target_price = round(max(env_up, close * 1.12))
    if buy_verdict == "관망" and env_pos >= 80:
        weight = "0% (과열 관망)"
        action_line = "단기 상단권 · 눌림 대기"
    elif buy_verdict == "관망":
        weight = "0% (대기)"
        action_line = "5EMA 지지 확인 후 분할"
    elif buy_verdict == "1차 매수":
        weight = "10~15%"
        action_line = "1차 분할 진입 구간"
    elif buy_verdict == "바닥 분할 매수":
        weight = "20%"
        action_line = "패닉 4/4 완성 · 바닥 분할 매수"
    else:
        weight = "20%" if panic_count >= 2 else "15%"
        action_line = "2차·바닥 분할 구간"

    res = {
        "code": code,
        "name": name,
        "market": market,
        "tag": tag,
        "as_of": last["d"],
        "price": round(close),
        "change_pct": round(chg_pct, 2),
        "change_5d": round(chg_5d, 2),
        "volume": int(last["v"]),
        "vol_ratio_20": vol_ratio_20,
        "vol_surge_12": vol_surge_12,
        "ema5": round(e5),
        "ema20": round(e20),
        "ema40": round(e40),
        "ema60": round(e60),
        "env_upper": round(env_up),
        "env_lower": round(env_dn),
        "env_pos": round(env_pos, 1),
        "env_pos_bar": round(env_pos_clamped, 1),
        "vwap60": round(vwap60) if vwap60 else None,
        "vwap120": round(vwap120) if vwap120 else None,
        "vwap240": round(vwap240) if vwap240 else None,
        "gap60": round(gap60, 2) if gap60 is not None else None,
        "gap120": round(gap120, 2) if gap120 is not None else None,
        "gap240": round(gap240, 2) if gap240 is not None else None,
        "zone60": _gap_zone(gap60),
        "zone120": _gap_zone(gap120),
        "zone240": _gap_zone(gap240),
        "cci": round(cci, 1) if cci is not None else None,
        "cci_signal": round(sig, 1) if sig is not None else None,
        "cci_gap": round(cci_gap, 1) if cci_gap is not None else None,
        "cci_state": cci_state,
        "buy_verdict": buy_verdict,
        "ankle_hit": ankle_hit,
        "ankle_spread": round(ankle_spread, 2),
        "swing_cross_down": swing_cross_down,
        "near_ema40": near_ema40,
        "limit_up_today": limit_up_today,
        "recent_limit_up": recent_limit_up,
        "limit_buy_done": limit_buy_done,
        "panic_count": panic_count,
        "panic_items": panic_items,
        "fr_now": round(fr_now, 2) if fr_now is not None else None,
        "fr_delta_5d": fr_delta_5d,
        "per": fund["per"],
        "eps": fund["eps"],
        "cns_per": fund["cns_per"],
        "pbr": fund["pbr"],
        "per_desc": fund["per_desc"],
        "weekly_bull": wq["weekly_bull"],
        "weekly_bear": wq["weekly_bear"],
        "weekly_ma": {"w5": wq["w5"], "w10": wq["w10"], "w20": wq["w20"]},
        "quick3": {
            "entry": entry_price,
            "stop": stop_price,
            "target": target_price,
            "weight": weight,
            "note": action_line,
            "rr": round((target_price - entry_price) / max(1, entry_price - stop_price), 2),
        },
        "score": {
            "total": total_score,
            "trend": s_trend,
            "momentum": s_mom,
            "value": s_val,
            "risk": s_risk,
            "flow": s_flow,
        },
    }

    pb_hit, pb_reasons = _pullback_fields(close, env_dn, env_pos, gap60, buy_verdict, ankle_hit, vol_surge_12)
    res["pullback_hit"] = pb_hit
    res["pullback_reasons"] = pb_reasons

    if include_chart:
        n_chart = min(90, len(bars))
        offset = len(bars) - n_chart
        series = []
        for i in range(offset, len(bars)):
            b = bars[i]
            e20v = ema20[i]
            series.append({
                "d": b["d"],
                "o": round(b["o"]),
                "h": round(b["h"]),
                "l": round(b["l"]),
                "c": round(b["c"]),
                "v": int(b["v"]),
                "e5": round(ema5[i]),
                "e20": round(e20v),
                "e40": round(ema40[i]),
                "e60": round(ema60[i]),
                "eu": round(e20v * 1.07),
                "ed": round(e20v * 0.93),
                "cci": round(cci_s[i], 1) if cci_s[i] is not None else None,
                "sig": round(sig_s[i], 1) if sig_s[i] is not None else None,
            })
        res["chart"] = series
        res["flow"] = flow_info

    return res


def _fetch_fundamentals(code):
    """PER·EPS 등 기본 지표 (네이버 종목 integration). 12시간 캐시."""
    ck = f"fund_{code}"
    cached = _cache_get(ck, 43200)
    if cached is not None:
        return cached
    out = {"per": None, "eps": None, "cns_per": None, "pbr": None, "per_desc": ""}
    try:
        r = _get(
            f"https://m.stock.naver.com/api/stock/{code}/integration",
            headers=MOBILE_HEADERS,
            timeout=4,
        )
        if r.status_code == 200:
            def _num(v):
                s = str(v or "").replace(",", "").strip()
                buf = ""
                for ch in s:
                    if ch.isdigit() or ch in ".-":
                        buf += ch
                    elif buf:
                        break
                try:
                    return float(buf)
                except Exception:
                    return None

            for t in (r.json().get("totalInfos") or []):
                c = t.get("code")
                if c == "per":
                    out["per"] = _num(t.get("value"))
                    out["per_desc"] = t.get("valueDesc") or ""
                elif c == "eps":
                    out["eps"] = _num(t.get("value"))
                elif c == "cnsPer":
                    out["cns_per"] = _num(t.get("value"))
                elif c == "pbr":
                    out["pbr"] = _num(t.get("value"))
    except Exception:
        pass
    _cache_set(ck, out)
    return out


def _weekly_from_daily(bars):
    """일봉을 주 단위로 묶어 주봉 5/10/20 이동평균과 정배열 여부를 계산."""
    weeks = []
    cur_key = None
    for b in bars:
        d = str(b.get("d") or "")
        if len(d) != 8:
            continue
        try:
            dt = datetime.strptime(d, "%Y%m%d")
        except Exception:
            continue
        iso = dt.isocalendar()
        key = f"{iso[0]}-{iso[1]}"
        if key != cur_key:
            weeks.append(b["c"])
            cur_key = key
        else:
            weeks[-1] = b["c"]
    if len(weeks) < 20:
        return {"weekly_bull": False, "w5": None, "w10": None, "w20": None, "weekly_bear": False}
    w5 = sum(weeks[-5:]) / 5.0
    w10 = sum(weeks[-10:]) / 10.0
    w20 = sum(weeks[-20:]) / 20.0
    return {
        "weekly_bull": bool(w5 > w10 > w20),
        "weekly_bear": bool(w5 < w10 < w20),
        "w5": round(w5),
        "w10": round(w10),
        "w20": round(w20),
    }


def _fetch_stock_flow_detail(code):
    trend = []
    try:
        r = _get(f"https://m.stock.naver.com/api/stock/{code}/trend", headers=MOBILE_HEADERS, timeout=4)
        if r.status_code == 200:
            arr = r.json()
            if isinstance(arr, list):
                for item in arr[:5]:
                    trend.append({
                        "date": item.get("bizdate", ""),
                        "foreign_qty": _to_int(item.get("foreignerPureBuyQuant")),
                        "inst_qty": _to_int(item.get("organPureBuyQuant")),
                        "ind_qty": _to_int(item.get("individualPureBuyQuant")),
                        "close": item.get("closePrice", ""),
                        "ratio": item.get("foreignerHoldRatio", ""),
                    })
    except Exception:
        pass

    est_net = 0
    est_date = ""
    try:
        r2 = _get(
            f"https://stock.naver.com/api/stockSecurity/items/v2/domestic/{code}/broker-trades",
            headers=DESKTOP_HEADERS,
            timeout=4,
        )
        if r2.status_code == 200:
            data = r2.json()
            est = data.get("foreignEstimate") or {}
            est_net = _to_int(est.get("netVolume"))
            est_date = data.get("tradingDateKst", "")
    except Exception:
        pass

    return {"trend": trend, "foreign_est_net": est_net, "foreign_est_date": est_date}


def _fetch_yahoo_quote(symbol, label, unit=""):
    try:
        r = _get(
            f"https://query1.finance.yahoo.com/v8/finance/chart/{symbol}",
            params={"range": "5d", "interval": "1d"},
            headers=DESKTOP_HEADERS,
            timeout=4,
        )
        if r.status_code != 200:
            return {"symbol": symbol, "label": label, "price": None, "chg_pct": None, "unit": unit, "date": ""}
        res = (r.json().get("chart") or {}).get("result") or []
        if not res:
            return {"symbol": symbol, "label": label, "price": None, "chg_pct": None, "unit": unit, "date": ""}
        meta = res[0].get("meta") or {}
        closes = ((res[0].get("indicators") or {}).get("quote") or [{}])[0].get("close") or []
        closes = [c for c in closes if c is not None]
        price = meta.get("regularMarketPrice") or (closes[-1] if closes else None)
        prev = closes[-2] if len(closes) >= 2 else meta.get("chartPreviousClose")
        chg_pct = ((price / prev) - 1.0) * 100.0 if (price and prev) else 0.0
        ts = meta.get("regularMarketTime")
        d_str = datetime.fromtimestamp(ts, KST).strftime("%m/%d") if ts else ""
        return {
            "symbol": symbol,
            "label": label,
            "price": round(float(price), 2) if price is not None else None,
            "chg_pct": round(float(chg_pct), 2),
            "unit": unit,
            "date": d_str,
        }
    except Exception:
        return {"symbol": symbol, "label": label, "price": None, "chg_pct": None, "unit": unit, "date": ""}


def _fetch_naver_stock_quote(code, label, unit="원"):
    try:
        r = _get(f"https://m.stock.naver.com/api/stock/{code}/basic", headers=MOBILE_HEADERS, timeout=4)
        if r.status_code != 200:
            return {"symbol": code, "label": label, "price": None, "chg_pct": None, "unit": unit, "date": ""}
        b = r.json()
        return {
            "symbol": code,
            "label": label,
            "price": _to_int(b.get("closePrice")),
            "chg_pct": _to_float(b.get("fluctuationsRatio")),
            "unit": unit,
            "date": (b.get("localTradedAt") or "")[:10].replace("-", "/")[5:],
        }
    except Exception:
        return {"symbol": code, "label": label, "price": None, "chg_pct": None, "unit": unit, "date": ""}


def _fetch_index_flow(code):
    try:
        b = _get(f"https://m.stock.naver.com/api/index/{code}/basic", headers=MOBILE_HEADERS, timeout=4).json()
        i = _get(f"https://m.stock.naver.com/api/index/{code}/integration", headers=MOBILE_HEADERS, timeout=4).json()
        deal = i.get("dealTrendInfo") or {}
        prog = i.get("programTrendInfo") or {}
        return {
            "code": code,
            "name": b.get("stockName") or code,
            "price": b.get("closePrice") or "-",
            "chg_pct": _to_float(b.get("fluctuationsRatio")),
            "market_status": b.get("marketStatus") or "CLOSE",
            "bizdate": deal.get("bizdate") or "",
            "foreign_eok": _to_int(deal.get("foreignValue")),
            "inst_eok": _to_int(deal.get("institutionalValue")),
            "personal_eok": _to_int(deal.get("personalValue")),
            "program_total_eok": _to_int(prog.get("indexTotalReal")),
        }
    except Exception:
        return {"code": code, "name": code, "price": "-", "chg_pct": 0.0, "market_status": "CLOSE", "bizdate": "", "foreign_eok": 0, "inst_eok": 0, "personal_eok": 0, "program_total_eok": 0}


def get_macro(force=False):
    if not force:
        cached = _cache_get("macro", MACRO_TTL)
        if cached:
            return cached

    env_tasks = {
        "vix": lambda: _fetch_yahoo_quote("^VIX", "VIX 변동성"),
        "dxy": lambda: _fetch_yahoo_quote("DX-Y.NYB", "달러인덱스"),
        "tnx": lambda: _fetch_yahoo_quote("^TNX", "미 10년물", "%"),
        "btc": lambda: _fetch_yahoo_quote("BTC-USD", "비트코인", "$"),
        "sp500": lambda: _fetch_yahoo_quote("^GSPC", "S&P 500"),
    }
    qj_tasks = {
        "ndx": lambda: _fetch_yahoo_quote("^NDX", "나스닥 100"),
        "qld": lambda: _fetch_yahoo_quote("QLD", "QLD (2배)", "$"),
        "tiger": lambda: _fetch_naver_stock_quote("123320", "TIGER 레버리지", "원"),
        "usdkrw": lambda: _fetch_yahoo_quote("KRW=X", "원/달러 환율", "원"),
        "gold": lambda: _fetch_yahoo_quote("GC=F", "금 선물", "$"),
    }

    def fetch_cnn():
        try:
            r = _get(
                "https://production.dataviz.cnn.io/index/fearandgreed/graphdata",
                headers=DESKTOP_HEADERS,
                timeout=4,
            )
            fg = (r.json() or {}).get("fear_and_greed") or {}
            return {
                "score": round(float(fg.get("score", 0)), 1),
                "rating": fg.get("rating", ""),
                "prev": round(float(fg.get("previous_close", 0)), 1) if fg.get("previous_close") is not None else None,
            }
        except Exception:
            return {"score": None, "rating": "조회 불가", "prev": None}

    def fetch_crypto_fg():
        try:
            r = _get("https://api.alternative.me/fng/?limit=1", timeout=4)
            d = (r.json().get("data") or [{}])[0]
            return {"score": _to_int(d.get("value")), "rating": d.get("value_classification", "")}
        except Exception:
            return {"score": None, "rating": "조회 불가"}

    env = {}
    qj = {}
    with ThreadPoolExecutor(max_workers=10) as ex:
        futs = {}
        for k, fn in env_tasks.items():
            futs[ex.submit(fn)] = ("env", k)
        for k, fn in qj_tasks.items():
            futs[ex.submit(fn)] = ("qj", k)
        futs[ex.submit(fetch_cnn)] = ("fg", "cnn")
        futs[ex.submit(fetch_crypto_fg)] = ("fg", "crypto")
        futs[ex.submit(_fetch_index_flow, "KOSPI")] = ("idx", "KOSPI")
        futs[ex.submit(_fetch_index_flow, "KOSDAQ")] = ("idx", "KOSDAQ")

        fg = {}
        indices = {}
        for f in as_completed(futs):
            grp, key = futs[f]
            try:
                val = f.result()
            except Exception:
                val = None
            if grp == "env":
                env[key] = val
            elif grp == "qj":
                qj[key] = val
            elif grp == "fg":
                fg[key] = val
            elif grp == "idx":
                indices[key] = val

    # 버핏지수는 무료 공개 실시간 API가 없어 참고치로 정직 표시
    data = {
        "updated_at": datetime.now(KST).strftime("%Y-%m-%d %H:%M"),
        "env": [env.get(k) for k in ("vix", "dxy", "tnx", "btc", "sp500") if env.get(k)],
        "fear_greed": fg,
        "quantum": [qj.get(k) for k in ("ndx", "qld", "tiger", "usdkrw", "gold") if qj.get(k)] + [
            {"symbol": "BUFFETT", "label": "버핏지수", "price": None, "chg_pct": None, "unit": "%", "note": "공개 API 미지원 · 참고"}
        ],
        "indices": [indices.get("KOSPI"), indices.get("KOSDAQ")],
    }
    _cache_set("macro", data)
    return data


VERDICT_NAMES = ("관망", "1차 매수", "2차 매수", "바닥 분할 매수")
VERDICT_CODE = {v: i for i, v in enumerate(VERDICT_NAMES)}
CCI_STATE_NAMES = ("관망", "과매도(매수완료 추정)", "음수 관망", "진입타점", "진행중", "데이터 부족")
CCI_STATE_CODE = {v: i for i, v in enumerate(CCI_STATE_NAMES)}
FLAG_FIELDS = ("weekly_bull", "weekly_bear", "ankle_hit", "swing_cross_down", "near_ema40",
               "vol_surge_12", "limit_up_today", "recent_limit_up", "limit_buy_done")
# compact row 인덱스 (미니앱 목록 응답 192KB 제한 대응):
# 0 code, 1 name, 2 market(KOSPI=0/KOSDAQ=1), 3 tag, 4 price, 5 change_pct,
# 6 env_pos, 7 env_lower, 8 env_upper, 9 gap60, 10 gap120, 11 cci, 12 cci_gap, 13 cci_state,
# 14 fr_delta_5d, 15 per, 16 eps, 17 flags, 18 verdict, 19 panic_count, 20 ankle_spread,
# 21 vol_ratio_20, 22 score_total, 23 is_new, 24 pullback 비트(1 ENV 하단 이탈, 2 ENV 하단 근접, 4 ENV 25% 이하,
# 8 60일 VWAP 할인, 16 발목타점, 32 거래량 1.2배; 0이면 눌림타점 아님)


def _compact_row(r):
    flags = 0
    for i, k in enumerate(FLAG_FIELDS):
        if r.get(k):
            flags |= (1 << i)
    pb = 0
    for t in r.get("pullback_reasons") or []:
        pb |= PULLBACK_REASON_BITS.get(t, 0)
    return [
        r["code"], r["name"], 0 if r["market"] == "KOSPI" else 1, r.get("tag", ""),
        r["price"], r["change_pct"], r["env_pos"], r["env_lower"], r["env_upper"],
        r["gap60"], r["gap120"], r["cci"], r["cci_gap"], CCI_STATE_CODE.get(r["cci_state"], 0),
        r["fr_delta_5d"], r["per"], r["eps"], flags,
        VERDICT_CODE.get(r["buy_verdict"], 0), r["panic_count"], r["ankle_spread"],
        r["vol_ratio_20"], r["score"]["total"], 0, pb,
    ]


def _new_scan_session():
    pool = get_watch_pool()
    meta = {
        "id": str(int(time.time() * 1000)),
        "started_at": time.time(),
        "codes": [p["code"] for p in pool],
        "meta": {p["code"]: {"code": p["code"], "name": p["name"], "market": p["market"],
                             "tag": p.get("tag", ""), "group": p.get("group", "")} for p in pool},
        "rows": {},
        "days": {},
        "failed": [],
    }
    _cache_set("scan_session_v2", meta)
    return meta


def _scan_item(item):
    r = _analyze_stock(item["code"], item.get("name"), item.get("market"), item.get("tag", ""), False, False)
    if not r:
        return None
    return _compact_row(r), r["as_of"]


def _finalize_scan(meta):
    codes = meta["codes"]
    rows = meta.get("rows") or {}
    days = meta.get("days") or {}
    day = max(days.values()) if days else ""
    row_list = [rows[c] for c in codes if c in rows]
    order = {c: i for i, c in enumerate(codes)}
    row_list.sort(key=lambda r: (-r[22], order.get(r[0], 999)))

    # 신규 진입: 전 거래일 스냅샷엔 관망이었는데 오늘 매수판정(1차·2차·바닥)이 된 종목
    st = _cache_get("scan_state_v2", 10 ** 9) or {}
    if st.get("day") != day:
        st = {"day": day, "base": st.get("verdicts") or {}, "verdicts": {}}
    base = st.get("base") or {}
    for r in row_list:
        prev_v = base.get(r[0])
        r[23] = 1 if (base and r[18] in (1, 2, 3) and prev_v not in (1, 2, 3)) else 0
    st["verdicts"] = {r[0]: r[18] for r in row_list}
    _cache_set("scan_state_v2", st)

    # 매수 조건 충족 상위 5개 (1차/2차/바닥 매수 or 발목타점 or CCI 진입타점 or EMA40 하향돌파)
    recs = [r for r in row_list if (r[18] != 0 or (r[17] & 4) or r[13] == 3 or (r[17] & 8))]
    recs.sort(key=lambda r: (-r[22], -r[19]))
    top5_codes = [r[0] for r in recs[:5]]

    groups = {}
    for c in codes:
        g = (meta.get("meta") or {}).get(c, {}).get("group", "")
        groups[g] = groups.get(g, 0) + 1

    scan = {
        "updated_at": datetime.now(KST).strftime("%Y-%m-%d %H:%M"),
        "as_of": day,
        "pool_size": len(row_list),
        "pool_info": {
            "total": len(codes), "fixed": groups.get("fixed", 0),
            "kospi200": groups.get("kospi200", 0), "kosdaq150": groups.get("kosdaq150", 0),
            "failed": len(meta.get("failed") or []),
        },
        "top5_codes": top5_codes,
        "new_count": sum(1 for r in row_list if r[23]),
        "counts": {
            "buy1": sum(1 for r in row_list if r[18] == 1),
            "buy2": sum(1 for r in row_list if r[18] == 2),
            "bottom": sum(1 for r in row_list if r[18] == 3),
            "watch": sum(1 for r in row_list if r[18] == 0),
        },
        "compact": 1,
        "rows": row_list,
    }
    _cache_set("scan_v2", scan)
    return scan


def run_scan_chunk(chunk_size=None, workers=None):
    # 매 호출이 10초를 넘지 않도록 정해진 종목 수만 병렬 스캔하고, 진행 상태를 sqlite에 이어서 저장한다.
    meta = _cache_get("scan_session_v2", 10 ** 9)
    if not meta or not meta.get("codes"):
        meta = _new_scan_session()
    done_set = set(meta.get("rows") or {}) | set(meta.get("failed") or [])
    todo = [c for c in meta["codes"] if c not in done_set]
    batch = todo[: (chunk_size or SCAN_CHUNK_SIZE)]
    if batch:
        with ThreadPoolExecutor(max_workers=(workers or SCAN_WORKERS)) as ex:
            futs = {ex.submit(_scan_item, meta["meta"][c]): c for c in batch}
            for f in as_completed(futs):
                c = futs[f]
                try:
                    res = f.result()
                except Exception:
                    res = None
                if res:
                    row, d = res
                    meta.setdefault("rows", {})[c] = row
                    meta.setdefault("days", {})[c] = d
                else:
                    meta.setdefault("failed", []).append(c)
        _cache_set("scan_session_v2", meta)
    total = len(meta["codes"])
    done = len(meta.get("rows") or {}) + len(meta.get("failed") or [])
    if done >= total:
        scan = _finalize_scan(meta)
        return {"finished": True, "progress": {"done": total, "total": total}, "scan": scan}
    return {"finished": False, "progress": {"done": done, "total": total}}


def get_scan(force=False):
    # 전체 스캔을 청크 루프로 끝까지 돌린다 (백엔드 밖 테스트·수동 호출용)
    if not force:
        cached = _cache_get("scan_v2", SCAN_TTL)
        if cached:
            return cached
    _new_scan_session()
    while True:
        res = run_scan_chunk()
        if res.get("finished"):
            return res["scan"]


@app.get("/api/load")
def load():
    # 초기 로드는 sqlite 캐시만 읽어 즉시 응답 (전체 스캔은 페이지가 /api/scan_chunk로 이어서 진행)
    macro = _cache_get("macro", 3600) or get_macro(force=False)
    scan = _cache_get("scan_v2", 10 ** 9)
    scan_ts = None
    try:
        conn = _get_db()
        row = conn.execute("SELECT ts FROM cache WHERE k=?", ("scan_v2",)).fetchone()
        conn.close()
        scan_ts = row[0] if row else None
    except Exception:
        pass
    session = _cache_get("scan_session_v2", 10 ** 9) or {}
    sess_total = len(session.get("codes") or [])
    sess_done = len(session.get("rows") or {}) + len(session.get("failed") or [])
    stale = (not scan) or (scan_ts is None) or ((time.time() - scan_ts) > SCAN_TTL)
    return jsonify(
        macro=macro,
        scan=scan,
        scan_meta={"stale": bool(stale), "session_total": sess_total, "session_done": sess_done},
    )


@app.get("/api/refresh")
def refresh():
    # 새 스캔 세션 시작 + 매크로 갱신. 실제 스캔은 페이지가 /api/scan_chunk를 반복 호출해 나눠서 한다.
    macro = get_macro(force=True)
    meta = _new_scan_session()
    return jsonify(started=True, macro=macro, progress={"done": 0, "total": len(meta["codes"])})


@app.get("/api/scan_chunk")
def scan_chunk():
    chunk = request.args.get("chunk")
    try:
        chunk_n = int(chunk) if chunk else None
    except Exception:
        chunk_n = None
    return jsonify(run_scan_chunk(chunk_size=chunk_n))


@app.get("/api/stock")
def stock_detail():
    code = (request.args.get("code") or "").strip().upper()
    if not code or not re.fullmatch(r"[0-9A-Z]{6}", code):
        return jsonify(error="6자리 종목코드가 필요해요."), 400
    force = request.args.get("refresh") == "1"
    ck = f"stock_{code}"
    if not force:
        cached = _cache_get(ck, STOCK_TTL)
        if cached:
            return jsonify(cached)

    # 종목명·시장 정보 보충
    name = None
    market = None
    tag = ""
    if code in POOL_MAP:
        name = POOL_MAP[code]["name"]
        market = POOL_MAP[code]["market"]
        tag = POOL_MAP[code]["tag"]
    else:
        try:
            b = _get(f"https://m.stock.naver.com/api/stock/{code}/basic", headers=MOBILE_HEADERS, timeout=4).json()
            name = b.get("stockName") or code
            exch = ((b.get("stockExchangeType") or {}).get("name") or "").upper()
            market = "KOSDAQ" if "KOSDAQ" in exch else "KOSPI"
        except Exception:
            pass

    data = _analyze_stock(code, name=name, market=market, tag=tag, include_chart=True, include_flow=True)
    if not data:
        return jsonify(error="일봉 데이터를 불러오지 못했어요."), 404
    _cache_set(ck, data)
    return jsonify(data)


@app.get("/api/search")
def search():
    q = (request.args.get("q") or "").strip()
    if not q:
        return jsonify(items=[])
    try:
        r = _get(
            "https://ac.stock.naver.com/ac",
            params={"q": q, "target": "stock"},
            headers=MOBILE_HEADERS,
            timeout=4,
        )
        raw_items = (r.json() or {}).get("items") or []
        items = []
        for it in raw_items:
            if it.get("nationCode") != "KOR":
                continue
            code = str(it.get("code") or "")
            if not re.fullmatch(r"[0-9A-Z]{6}", code):
                continue
            items.append({
                "code": code,
                "name": it.get("name") or code,
                "market": "KOSDAQ" if "코스닥" in (it.get("typeName") or "") else "KOSPI",
            })
            if len(items) >= 10:
                break
        return jsonify(items=items)
    except Exception:
        return jsonify(items=[])

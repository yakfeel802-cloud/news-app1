from flask import Flask, jsonify, Response
from flask_cors import CORS
import requests
from bs4 import BeautifulSoup
from html import unescape
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from urllib.parse import quote_plus
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
import threading
import time
import os
import re
import json

app = Flask(__name__)
CORS(app)

BASE_DIR = Path(__file__).resolve().parent
INDEX_PATH = BASE_DIR / "index_v7.html"
STORE_PATH = BASE_DIR / "news_store.json"
PORT = int(os.environ.get("PORT", "5055"))
CACHE_TTL = 600
PER_CATEGORY_FETCH = 15
MAX_STORE_ITEMS = 10000

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "ko-KR,ko;q=0.9,en;q=0.8",
}

CATEGORY_QUERIES = {
    "테크": "AI OR 반도체 OR 스타트업 OR 구글 OR 애플 OR 삼성 when:3d",
    "주식": "주식 OR 증시 OR 코스피 OR 코스닥 OR 나스닥 OR 달러 when:3d",
    "예술": "예술 OR 전시 OR 미술관 OR 공연 OR 뮤지컬 when:7d",
    "건강": "건강 OR 의학 OR 헬스 OR 다이어트 OR 병원 OR 치료 when:7d",
    "취미": "여행 OR 맛집 OR 요리 OR 독서 OR 캠핑 OR 라이프스타일 when:7d",
}

FALLBACK_RSS = {
    "테크": [
        ("TechCrunch", "https://techcrunch.com/feed/"),
        ("NYTimes Tech", "https://rss.nytimes.com/services/xml/rss/nyt/Technology.xml"),
    ],
    "주식": [
        ("Bloomberg", "https://feeds.bloomberg.com/markets/news.rss"),
        ("Yahoo Finance", "https://finance.yahoo.com/news/rss"),
        ("NYTimes Business", "https://rss.nytimes.com/services/xml/rss/nyt/Business.xml"),
    ],
    "예술": [
        ("NYTimes Arts", "https://rss.nytimes.com/services/xml/rss/nyt/Arts.xml"),
        ("NYTimes Theater", "https://rss.nytimes.com/services/xml/rss/nyt/Theater.xml"),
    ],
    "건강": [
        ("NYTimes Health", "https://rss.nytimes.com/services/xml/rss/nyt/Health.xml"),
    ],
    "취미": [
        ("NYTimes Travel", "https://rss.nytimes.com/services/xml/rss/nyt/Travel.xml"),
    ],
}

CATEGORY_FALLBACK_IMAGES = {
    "테크": "https://images.pexels.com/photos/546819/pexels-photo-546819.jpeg?auto=compress&cs=tinysrgb&w=800",
    "주식": "https://images.pexels.com/photos/159888/pexels-photo-159888.jpeg?auto=compress&cs=tinysrgb&w=800",
    "예술": "https://images.pexels.com/photos/1183992/pexels-photo-1183992.jpeg?auto=compress&cs=tinysrgb&w=800",
    "건강": "https://images.pexels.com/photos/1640777/pexels-photo-1640777.jpeg?auto=compress&cs=tinysrgb&w=800",
    "취미": "https://images.pexels.com/photos/1271619/pexels-photo-1271619.jpeg?auto=compress&cs=tinysrgb&w=800",
}

store_lock = threading.Lock()
brief_lock = threading.Lock()
store = {
    "articles": [],
    "seen_keys": set(),
    "next_id": 1,
    "updated_at": 0.0,
    "is_refreshing": False,
}
brief_cache = {}

STOPWORDS = {
    "속보", "단독", "인터뷰", "분석", "종합", "포토", "영상", "라이브", "뉴스", "기자",
    "reuters", "bloomberg", "yna", "연합뉴스", "뉴시스", "조선일보", "중앙일보", "한겨레",
    "머니투데이", "한국경제", "매일경제", "서울경제", "국민일보", "동아일보", "이데일리",
}


def now_ts() -> float:
    return time.time()


def build_gnews_rss(query: str) -> str:
    return f"https://news.google.com/rss/search?q={quote_plus(query)}&hl=ko&gl=KR&ceid=KR:ko"


def clean_text(raw: str, *noise_list) -> str:
    text = re.sub(r"<[^>]+>", " ", raw or "")
    text = unescape(text)
    text = re.sub(r"\s+", " ", text).strip()
    for n in noise_list:
        if n:
            text = text.replace(n, " ")
    text = re.sub(r"\s{2,}", " ", text).strip()
    return text


def normalize_title(text: str) -> str:
    text = re.sub(r"\[[^\]]+\]", " ", text or "")
    text = re.sub(r"\([^\)]*\)", " ", text)
    text = re.sub(r"\s*[-|｜]\s*[^-|｜]{1,40}$", "", text).strip()
    text = re.sub(r"\s{2,}", " ", text).strip()
    return text


def title_tokens(text: str):
    tokens = re.findall(r"[가-힣A-Za-z0-9]{2,}", normalize_title(text).lower())
    return [t for t in tokens if t not in STOPWORDS]


def parse_pub_ts(pub_date: str) -> float:
    try:
        dt = parsedate_to_datetime(pub_date)
        if not dt.tzinfo:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).timestamp()
    except Exception:
        return now_ts()


def rel_time(pub_date: str) -> str:
    try:
        s = int(now_ts() - parse_pub_ts(pub_date))
        if s < 60:
            return "방금 전"
        if s < 3600:
            return f"{s//60}분 전"
        if s < 86400:
            return f"{s//3600}시간 전"
        return f"{s//86400}일 전"
    except Exception:
        return "최근"


def decode_gnews_url(google_url: str) -> str:
    try:
        from googlenewsdecoder import gnewsdecoder
        result = gnewsdecoder(google_url, interval=0.2)
        if result.get("status"):
            return result["decoded_url"]
    except Exception:
        pass
    return google_url


def fetch_og_image(url: str, fallback: str) -> str:
    try:
        r = requests.get(url, headers=HEADERS, timeout=5, allow_redirects=True)
        soup = BeautifulSoup(r.text, "html.parser")
        for prop, attr in [("og:image", "property"), ("twitter:image", "name")]:
            tag = soup.find("meta", {attr: prop})
            if tag and tag.get("content", "").startswith("http"):
                img = tag["content"]
                img = re.sub(r"\?type=\w+", "?type=w800", img)
                img = re.sub(r"=s0-w\d+", "=s0-w800", img)
                return img
    except Exception:
        pass
    return fallback


def extract_paragraphs(soup: BeautifulSoup):
    paras = []
    for p in soup.find_all("p"):
        txt = clean_text(p.get_text(" ", strip=True))
        if len(txt) >= 55:
            paras.append(txt)
        if len(paras) >= 6:
            break
    return paras


def trim_snippet(text: str, limit: int = 120) -> str:
    text = clean_text(text)
    if len(text) <= limit:
        return text
    shortened = text[:limit].rsplit(" ", 1)[0].strip()
    return (shortened or text[:limit]).rstrip("., ") + "…"


def description_is_weak(title: str, desc: str) -> bool:
    title_norm = normalize_title(title or "")
    desc_norm = clean_text(desc or "")
    if len(desc_norm) < 28:
        return True
    if desc_norm == title_norm:
        return True
    if title_norm and desc_norm.startswith(title_norm[: min(len(title_norm), 24)]):
        return True

    title_tokens_set = set(title_tokens(title_norm))
    desc_tokens_set = set(title_tokens(desc_norm))
    if title_tokens_set and desc_tokens_set:
        overlap = len(title_tokens_set & desc_tokens_set) / max(1, len(title_tokens_set))
        if overlap >= 0.8 and len(desc_norm) <= len(title_norm) + 20:
            return True
    return False


def fetch_page_preview(url: str, fallback_image: str = ""):
    image = fallback_image
    summary = ""
    try:
        r = requests.get(url, headers=HEADERS, timeout=6, allow_redirects=True)
        soup = BeautifulSoup(r.text, "html.parser")

        for prop, attr in [("og:image", "property"), ("twitter:image", "name")]:
            tag = soup.find("meta", {attr: prop})
            if tag and tag.get("content", "").startswith("http"):
                image = re.sub(r"\?type=\w+", "?type=w800", tag["content"])
                image = re.sub(r"=s0-w\d+", "=s0-w800", image)
                break

        desc_candidates = []
        for prop, attr in [
            ("og:description", "property"),
            ("description", "name"),
            ("twitter:description", "name"),
        ]:
            tag = soup.find("meta", {attr: prop})
            if tag and tag.get("content"):
                desc_candidates.append(clean_text(tag["content"]))

        for d in desc_candidates:
            if len(d) >= 40:
                summary = d
                break

        if not summary:
            paras = extract_paragraphs(soup)
            if paras:
                summary = " ".join(paras[:2])
    except Exception:
        pass
    return image or fallback_image, trim_snippet(summary, 120) if summary else ""


def fetch_page_summary(url: str) -> str:
    _, summary = fetch_page_preview(url)
    return summary


def make_dedupe_key(item: dict) -> str:
    title = normalize_title(item.get("title", "")).lower()
    source = (item.get("source") or "").strip().lower()
    link = (item.get("link") or "").strip().lower()
    return f"{title}|{source}|{link}"


def save_store():
    payload = {
        "articles": store["articles"],
        "next_id": store["next_id"],
        "updated_at": store["updated_at"],
    }
    STORE_PATH.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")


def load_store():
    if not STORE_PATH.exists():
        return
    try:
        payload = json.loads(STORE_PATH.read_text(encoding="utf-8"))
        store["articles"] = payload.get("articles", [])
        store["next_id"] = payload.get("next_id", 1)
        store["updated_at"] = payload.get("updated_at", 0.0)
        seen = set()
        for article in store["articles"]:
            seen.add(make_dedupe_key(article))
        store["seen_keys"] = seen
        print(f"[저장소 로드] {len(store['articles'])}건")
    except Exception as e:
        print(f"[저장소 로드 실패] {e}")


def parse_gnews(cat: str) -> list:
    items = []
    try:
        r = requests.get(build_gnews_rss(CATEGORY_QUERIES[cat]), headers=HEADERS, timeout=10)
        r.raise_for_status()
        soup = BeautifulSoup(r.text, "xml")
        for item in soup.find_all("item"):
            title = item.title.get_text(strip=True) if item.title else ""
            google_url = item.link.get_text(strip=True) if item.link else ""
            source = item.source.get_text(strip=True) if item.source else "출처 미상"
            pub = item.pubDate.get_text(strip=True) if item.pubDate else ""
            desc = clean_text(item.description.get_text(strip=True) if item.description else "", title, source, "Google 뉴스")
            if not title or not google_url or "사용할 수 없는 피드" in title:
                continue
            items.append({
                "title": normalize_title(title),
                "description": desc,
                "category": cat,
                "source": source,
                "google_url": google_url,
                "link": google_url,
                "time": rel_time(pub),
                "published_at": pub,
                "published_ts": parse_pub_ts(pub),
                "is_google": True,
            })
            if len(items) >= PER_CATEGORY_FETCH:
                break
    except Exception as e:
        print(f"[{cat}] gnews 오류: {e}")
    return items


def parse_fallback(cat: str) -> list:
    items = []
    for src_name, feed_url in FALLBACK_RSS.get(cat, []):
        try:
            r = requests.get(feed_url, headers=HEADERS, timeout=8)
            r.raise_for_status()
            soup = BeautifulSoup(r.text, "xml")
            for item in soup.find_all("item"):
                title = item.title.get_text(strip=True) if item.title else ""
                link = item.link.get_text(strip=True) if item.link else ""
                pub = item.pubDate.get_text(strip=True) if item.pubDate else ""
                desc = clean_text(item.description.get_text(strip=True) if item.description else "", title, src_name)
                if not title or not link:
                    continue
                items.append({
                    "title": normalize_title(title),
                    "description": desc,
                    "category": cat,
                    "source": src_name,
                    "google_url": "",
                    "link": link,
                    "time": rel_time(pub),
                    "published_at": pub,
                    "published_ts": parse_pub_ts(pub),
                    "is_google": False,
                })
                if len(items) >= PER_CATEGORY_FETCH:
                    return items
        except Exception as e:
            print(f"[{cat}] fallback 오류 ({src_name}): {e}")
    return items


def process_one(item: dict, fallback_img: str) -> dict:
    url = item["google_url"] if item.get("is_google") else item["link"]
    if item.get("is_google"):
        url = decode_gnews_url(url)
    item["link"] = url

    preview_image, preview_summary = fetch_page_preview(url, fallback_img)
    item["image"] = preview_image or fetch_og_image(url, fallback_img)

    current_desc = clean_text(item.get("description", ""), item.get("source", ""))
    if description_is_weak(item.get("title", ""), current_desc):
        item["description"] = preview_summary or current_desc or trim_snippet(item.get("title", ""), 80)
    else:
        item["description"] = trim_snippet(current_desc, 120)

    item.pop("is_google", None)
    item.pop("google_url", None)
    return item


def fetch_one_category(cat: str) -> list:
    fallback_img = CATEGORY_FALLBACK_IMAGES[cat]
    primary = parse_gnews(cat)
    backup = parse_fallback(cat) if len(primary) < max(4, PER_CATEGORY_FETCH // 3) else []
    merged = []
    seen = set()
    for item in primary + backup:
        key = f"{normalize_title(item['title']).lower()}|{item['source'].lower()}"
        if key in seen:
            continue
        seen.add(key)
        merged.append(item)
        if len(merged) >= PER_CATEGORY_FETCH:
            break
    with ThreadPoolExecutor(max_workers=6) as ex:
        results = list(ex.map(lambda row: process_one(row, fallback_img), merged))
    results.sort(key=lambda row: row.get("published_ts", 0), reverse=True)
    return results


def trim_store():
    if len(store["articles"]) > MAX_STORE_ITEMS:
        store["articles"] = store["articles"][:MAX_STORE_ITEMS]
        store["seen_keys"] = {make_dedupe_key(a) for a in store["articles"]}


def refresh_store():
    with store_lock:
        if store["is_refreshing"]:
            return
        store["is_refreshing"] = True

    print(f"\n[기사 수집 시작] {datetime.now().strftime('%H:%M:%S')}")
    started = now_ts()
    try:
        categories = list(CATEGORY_QUERIES.keys())
        with ThreadPoolExecutor(max_workers=5) as ex:
            results = list(ex.map(fetch_one_category, categories))

        fresh = []
        with store_lock:
            for items in results:
                for item in items:
                    key = make_dedupe_key(item)
                    if key in store["seen_keys"]:
                        continue
                    item["id"] = store["next_id"]
                    store["next_id"] += 1
                    store["articles"].append(item)
                    store["seen_keys"].add(key)
                    fresh.append(item)
            store["articles"].sort(key=lambda row: row.get("published_ts", 0), reverse=True)
            trim_store()
            store["updated_at"] = now_ts()
            save_store()
        print(f"[기사 수집 완료] 신규 {len(fresh)}건 / 총 {len(store['articles'])}건 / {now_ts() - started:.1f}s\n")
    except Exception as e:
        print(f"[기사 수집 오류] {e}")
    finally:
        with store_lock:
            store["is_refreshing"] = False


def backfill_recent_descriptions(limit: int = 40):
    with store_lock:
        targets = [a.copy() for a in store["articles"][:limit] if description_is_weak(a.get("title", ""), a.get("description", "")) and a.get("link")]
    if not targets:
        return

    print(f"[설명 보강] 최근 {len(targets)}건 점검")

    def improve(article: dict):
        _, summary = fetch_page_preview(article["link"])
        return article.get("id"), summary

    updates = {}
    with ThreadPoolExecutor(max_workers=6) as ex:
        for article_id, summary in ex.map(improve, targets):
            if summary:
                updates[article_id] = summary

    if not updates:
        return

    with store_lock:
        changed = 0
        for article in store["articles"]:
            aid = article.get("id")
            if aid in updates:
                article["description"] = updates[aid]
                changed += 1
        if changed:
            save_store()
            print(f"[설명 보강 완료] {changed}건")


def background_scheduler():
    refresh_store()
    backfill_recent_descriptions()
    while True:
        time.sleep(CACHE_TTL)
        refresh_store()


def article_by_id(article_id: int):
    with store_lock:
        for article in store["articles"]:
            if article.get("id") == article_id:
                return article.copy()
    return None


def build_related_query(title: str) -> str:
    tokens = title_tokens(title)
    if not tokens:
        return normalize_title(title)
    return " ".join(tokens[:6])


def similarity_score(base_title: str, candidate_title: str) -> int:
    base = set(title_tokens(base_title))
    cand = set(title_tokens(candidate_title))
    if not base or not cand:
        return 0
    overlap = len(base & cand)
    prefix_bonus = 2 if normalize_title(base_title)[:18] and normalize_title(base_title)[:18] in normalize_title(candidate_title) else 0
    return overlap * 3 + prefix_bonus


def clean_brief_sentence(text: str, fallback: str = "") -> str:
    text = clean_text(text or fallback or "")
    if not text:
        return ""

    patterns = [
        r"^\[[^\]]{0,40}\]\s*",
        r"^\([^\)]{0,40}\)\s*",
        r"^[^\s]{1,20}\s*=\s*",
        r"^[가-힣A-Za-z·\s]{1,30}기자\s*=\s*",
        r"^[가-힣A-Za-z·\s]{1,30}특파원\s*=\s*",
        r"^[가-힣A-Za-z·\s]{1,30}연구원\s*=\s*",
        r"^사진\s*=\s*[^.。!?]+",
        r"^자료\s*=\s*[^.。!?]+",
        r"^이미지\s*=\s*[^.。!?]+",
        r"^영상\s*=\s*[^.。!?]+",
        r"^그래픽\s*=\s*[^.。!?]+",
    ]
    for pattern in patterns:
        text = re.sub(pattern, "", text, flags=re.IGNORECASE)

    text = re.sub(r"\([^\)]*(기자|특파원|사진|자료사진|제공|연합뉴스|뉴시스|뉴스1)[^\)]*\)", "", text, flags=re.IGNORECASE)
    text = re.sub(r"\[[^\]]*(사진|자료사진|제공|연합뉴스|뉴시스|뉴스1)[^\]]*\]", "", text, flags=re.IGNORECASE)
    text = re.sub(r"\s+", " ", text).strip(" \t\r\n-–—:;,.·")
    if not text:
        return ""

    sentences = re.split(r"(?<=[.!?。다요죠\.])\s+", text)
    picked = ""
    for sentence in sentences:
        sentence = sentence.strip(" \t\r\n-–—")
        if len(sentence) >= 24:
            picked = sentence
            break
    if not picked:
        picked = sentences[0].strip() if sentences else text

    picked = picked.strip(" \t\r\n-–—")
    picked = re.sub(r"(\.\.\.|…)+$", "", picked).strip()
    if len(picked) > 220:
        shorter = re.split(r"(?<=[.!?。])\s+", picked[:220])[0].strip()
        if shorter and len(shorter) >= 30:
            picked = shorter
        else:
            picked = picked[:220].rsplit(" ", 1)[0].strip()
    if picked and not re.search(r"[.!?。]$", picked):
        picked += "."
    return picked


def normalize_brief_key(text: str) -> str:
    text = normalize_title(text)
    text = re.sub(r"[^0-9a-z가-힣]+", "", text)
    return text[:90]


def distinct_related_points(rows: list, wanted: int = 3):
    unique = []
    seen_sources = set()
    seen_keys = set()
    for row in rows:
        source = (row.get("source") or "").strip()
        if not row.get("text") or not row.get("url"):
            continue
        if source in seen_sources:
            continue

        body_key = normalize_brief_key(row.get("text") or row.get("title") or "")
        title_key = normalize_brief_key(row.get("title") or "")
        if body_key and body_key in seen_keys:
            continue
        if title_key and title_key in seen_keys:
            continue

        seen_sources.add(source)
        if body_key:
            seen_keys.add(body_key)
        if title_key:
            seen_keys.add(title_key)
        unique.append(row)
        if len(unique) >= wanted:
            break
    return unique


def fetch_related_publishers(article: dict, wanted: int = 3):
    query = build_related_query(article.get("title", ""))
    rss_url = build_gnews_rss(query)
    candidates = []
    original_source = (article.get("source") or "").strip()
    seen_sources = set()

    try:
        r = requests.get(rss_url, headers=HEADERS, timeout=10)
        r.raise_for_status()
        soup = BeautifulSoup(r.text, "xml")
        for item in soup.find_all("item"):
            title = item.title.get_text(strip=True) if item.title else ""
            source = item.source.get_text(strip=True) if item.source else "출처 미상"
            google_url = item.link.get_text(strip=True) if item.link else ""
            desc = clean_text(item.description.get_text(strip=True) if item.description else "", title, source, "Google 뉴스")
            if not title or not google_url:
                continue
            score = similarity_score(article.get("title", ""), title)
            if score < 3:
                continue
            if source in seen_sources:
                continue
            seen_sources.add(source)
            candidates.append({
                "title": normalize_title(title),
                "source": source,
                "google_url": google_url,
                "desc": desc,
                "score": score + (0 if source == original_source else 1),
            })
            if len(candidates) >= 15:
                break
    except Exception as e:
        print(f"[관련 기사 검색 실패] {e}")

    candidates.sort(key=lambda row: row.get("score", 0), reverse=True)
    top = candidates[:10]
    collected = []

    def resolve_candidate(row):
        real_url = decode_gnews_url(row["google_url"])
        raw_text = fetch_page_summary(real_url) or row["desc"] or row["title"]
        sentence = clean_brief_sentence(raw_text, row["title"])
        return {
            "source": row["source"],
            "title": row["title"],
            "url": real_url,
            "text": sentence,
            "score": row["score"],
        }

    with ThreadPoolExecutor(max_workers=4) as ex:
        futures = [ex.submit(resolve_candidate, row) for row in top]
        for future in as_completed(futures):
            try:
                resolved = future.result()
                if not resolved["text"]:
                    continue
                collected.append(resolved)
            except Exception:
                continue

    collected.sort(key=lambda row: row.get("score", 0), reverse=True)
    return distinct_related_points(collected, wanted=wanted)


def build_article_lead(article: dict, points: list) -> str:
    lead = clean_brief_sentence(article.get("description", ""), article.get("title", ""))
    if lead:
        return lead
    if points:
        return points[0].get("text", "")
    title = normalize_title(article.get("title", ""))
    return clean_brief_sentence(title, title)


@app.route("/")
def index():
    if INDEX_PATH.exists():
        return Response(INDEX_PATH.read_text(encoding="utf-8"), mimetype="text/html")
    return Response(f"<h1>index_v7.html 없음</h1><p>경로: {INDEX_PATH}</p>", mimetype="text/html")


@app.route("/api/news")
def get_news():
    with store_lock:
        data = list(store["articles"])
        refreshing = store["is_refreshing"]
        updated_at = store["updated_at"]

    if not data:
        return jsonify({
            "status": "loading",
            "message": "서버가 뉴스를 수집 중입니다. 잠시 후 다시 시도해 주세요.",
        }), 202

    return jsonify(data), 200, {
        "Cache-Control": "public, max-age=60",
        "X-Store-Count": str(len(data)),
        "X-Store-Refreshing": str(refreshing),
        "X-Store-Age": str(int(now_ts() - updated_at) if updated_at else -1),
    }


@app.route("/api/news/<int:article_id>/brief")
def get_article_brief(article_id: int):
    with brief_lock:
        if article_id in brief_cache:
            return jsonify(brief_cache[article_id])

    article = article_by_id(article_id)
    if not article:
        return jsonify({"error": "article not found"}), 404

    related = fetch_related_publishers(article, wanted=3)
    payload = {
        "article_id": article_id,
        "headline": article.get("title", ""),
        "lead": build_article_lead(article, related),
        "blocks": related,
        "references": [
            {
                "source": row.get("source", "출처 미상"),
                "title": row.get("title", ""),
                "url": row.get("url", ""),
            }
            for row in related
        ],
        "generated_at": int(now_ts()),
    }

    with brief_lock:
        brief_cache[article_id] = payload
    return jsonify(payload)


@app.route("/health")
def health():
    with store_lock:
        return jsonify({
            "ok": True,
            "port": PORT,
            "articles": len(store["articles"]),
            "updated_at": store["updated_at"],
            "is_refreshing": store["is_refreshing"],
            "store_path": str(STORE_PATH),
            "index_path": str(INDEX_PATH),
        })


def create_app():
    load_store()
    t = threading.Thread(target=background_scheduler, daemon=True)
    t.start()
    return app


if __name__ == "__main__":
    print(f"\n{'='*60}")
    print(" Premium News Hub v7")
    print(f" 브라우저 : http://127.0.0.1:{PORT}")
    print(f" 헬스체크 : http://127.0.0.1:{PORT}/health")
    print(f" 저장파일 : {STORE_PATH.name}")
    print(" 설명     : 기사 누적 저장 + 기사형 상세 페이지 + 원문 바로가기")
    print(f"{'='*60}\n")
    create_app()
    app.run(host="0.0.0.0", port=PORT, debug=False, use_reloader=False)

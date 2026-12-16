#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
台股雷達 TWStockRadar — 官方盤後數據自動抓取與整合腳本 (方案 B 三層交叉驗證版)
資料來源：
1. 臺灣證券交易所 (TWSE OpenAPI / RWD JSON：含 BFI82U + BFIAUU 鉅額明細 + TWT44U/T86 逐檔校準)
2. 證券櫃檯買賣中心 (TPEx OpenAPI / DailyTrade JSON)
3. 臺灣期貨交易所 (TAIFEX OpenAPI + 官方 CSV 雙軌備援，含台指期/小台/微台三大法人未平倉、散戶多空比、選擇權 P/C Ratio)
4. 公開全市場三大法人備援 (鉅亨網 cnyes / HiStock / 聚財網 Wearn)
5. Yahoo Finance Public Chart API (加權分時走勢與國際股市/匯率)
"""

import csv
import html
import io
import json
import os
import re
import ssl
import time
from datetime import datetime, timedelta, timezone
import requests
from requests.adapters import HTTPAdapter
import urllib3

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

TST = timezone(timedelta(hours=8))
DATA_FILE = "data.json"
MAX_HISTORY_DAYS = 10

SECTOR_CODE_MAP = {
    "01": "水泥工業",
    "02": "食品工業",
    "03": "塑膠工業",
    "04": "紡織纖維",
    "05": "電機機械",
    "06": "電器電纜",
    "08": "玻璃陶瓷",
    "09": "造紙工業",
    "10": "鋼鐵工業",
    "11": "橡膠工業",
    "12": "汽車工業",
    "14": "建材營造",
    "15": "航運業",
    "16": "觀光餐旅",
    "17": "金融保險",
    "18": "貿易百貨",
    "20": "其他業",
    "21": "化學工業",
    "22": "生技醫療",
    "23": "油電燃氣",
    "24": "半導體業",
    "25": "電腦及週邊",
    "26": "光電業",
    "27": "通信網路",
    "28": "電子零組件",
    "29": "電子通路",
    "30": "資訊服務",
    "31": "其他電子",
    "35": "綠能環保",
    "36": "數位雲端",
    "37": "運動休閒",
    "38": "居家生活",
}

INDEX_TO_SECTOR_MAP = {
    "水泥類指數": "水泥工業",
    "食品類指數": "食品工業",
    "塑膠類指數": "塑膠工業",
    "紡織纖維類指數": "紡織纖維",
    "電機機械類指數": "電機機械",
    "電器電纜類指數": "電器電纜",
    "化學工業類指數": "化學工業",
    "生技醫療類指數": "生技醫療",
    "玻璃陶瓷類指數": "玻璃陶瓷",
    "造紙類指數": "造紙工業",
    "鋼鐵類指數": "鋼鐵工業",
    "橡膠類指數": "橡膠工業",
    "汽車類指數": "汽車工業",
    "半導體類指數": "半導體業",
    "電腦及週邊設備類指數": "電腦及週邊",
    "光電類指數": "光電業",
    "通信網路類指數": "通信網路",
    "電子零組件類指數": "電子零組件",
    "電子通路類指數": "電子通路",
    "資訊服務類指數": "資訊服務",
    "其他電子類指數": "其他電子",
    "建材營造類指數": "建材營造",
    "航運類指數": "航運業",
    "觀光餐旅類指數": "觀光餐旅",
    "金融保險類指數": "金融保險",
    "貿易百貨類指數": "貿易百貨",
    "油電燃氣類指數": "油電燃氣",
    "綠能環保類指數": "綠能環保",
    "數位雲端類指數": "數位雲端",
    "運動休閒類指數": "運動休閒",
    "居家生活類指數": "居家生活",
    "其他類指數": "其他業",
}


class LegacySSLAdapter(HTTPAdapter):
    """解決台灣期交所/證交所舊版 TLS 憑證交握相容性問題"""
    def init_poolmanager(self, *args, **kwargs):
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        try:
            ctx.set_ciphers("DEFAULT:@SECLEVEL=1")
        except Exception:
            pass
        if hasattr(ssl, "OP_LEGACY_SERVER_CONNECT"):
            ctx.options |= ssl.OP_LEGACY_SERVER_CONNECT
        kwargs["ssl_context"] = ctx
        return super().init_poolmanager(*args, **kwargs)


SESSION = requests.Session()
SESSION.mount("https://", LegacySSLAdapter())
SESSION.headers.update({
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "zh-TW,zh;q=0.9,en-US;q=0.8,en;q=0.7",
})


def get_json(url, params=None, headers=None, retries=3, sleep_after=1.0):
    for attempt in range(retries):
        try:
            resp = SESSION.get(url, params=params, headers=headers, timeout=20, verify=False)
            if resp.status_code == 200:
                data = resp.json()
                if sleep_after > 0:
                    time.sleep(sleep_after)
                return data
            else:
                print(f"[WARN] HTTP {resp.status_code} for {url}")
        except Exception as e:
            print(f"[WARN] Fetch JSON failed ({attempt + 1}/{retries}) {url}: {e}")
            time.sleep(2 * (attempt + 1))
    return None


def post_csv_rows(url, form_data, encoding="cp950", retries=3):
    for attempt in range(retries):
        try:
            resp = SESSION.post(
                url,
                data=form_data,
                headers={"Referer": "https://www.taifex.com.tw/cht/3/futContractsDate"},
                timeout=20,
                verify=False,
            )
            if resp.status_code == 200 and resp.content:
                text = resp.content.decode(encoding, errors="replace")
                reader = csv.reader(io.StringIO(text))
                rows = [[c.strip() for c in row] for row in reader if any(c.strip() for c in row)]
                if len(rows) >= 2:
                    return rows
        except Exception as e:
            print(f"[WARN] Post CSV failed ({attempt + 1}/{retries}) {url}: {e}")
            time.sleep(2 * (attempt + 1))
    return []


def parse_float(val, default=0.0):
    if val is None:
        return default
    if isinstance(val, (int, float)):
        return float(val)
    s = str(val).replace(",", "").replace("%", "").replace("+", "").replace("−", "-").replace("－", "-").strip()
    s = re.sub(r"<[^>]+>", "", s).strip()
    if s in ("", "--", "---", "N/A", "X"):
        return default
    try:
        return float(s)
    except ValueError:
        return default


def apply_reported_sign(value, sign_raw):
    """Apply an exchange sign column without flipping values already signed."""
    value = parse_float(value)
    sign_text = str(sign_raw or "").strip()
    negative = any(mark in sign_text for mark in ("-", "−", "－", "負"))
    positive = "+" in sign_text or "正" in sign_text
    if value < 0:
        return value
    if negative:
        return -abs(value)
    return abs(value) if positive else value


def parse_int(val, default=0):
    return int(round(parse_float(val, float(default))))


def fetch_company_industry_map():
    """從證交所 OpenAPI 取得上市公司代碼與產業別對照表"""
    url = "https://openapi.twse.com.tw/v1/opendata/t187ap03_L"
    data = get_json(url, sleep_after=0.5)
    mapping = {}
    if isinstance(data, list):
        for row in data:
            code = str(row.get("公司代號", "")).strip()
            ind_code = str(row.get("產業別", "")).strip().zfill(2)
            if code:
                mapping[code] = SECTOR_CODE_MAP.get(ind_code, "其他業")
    print(f"[INFO] Loaded {len(mapping)} TWSE company industry mappings.")
    return mapping


def find_latest_twse_mi_index(now_tst):
    """往回搜尋最近一個有收盤資料的交易日 (最多回溯 10 天)"""
    for offset in range(10):
        dt = now_tst - timedelta(days=offset)
        if dt.weekday() >= 5:
            continue
        ymd = dt.strftime("%Y%m%d")
        url = "https://www.twse.com.tw/rwd/zh/afterTrading/MI_INDEX"
        data = get_json(url, params={"response": "json", "date": ymd, "type": "ALLBUT0999"}, sleep_after=1.2)
        if data and data.get("stat") == "OK" and data.get("tables"):
            has_quotes = any("每日收盤行情" in t.get("title", "") for t in data["tables"])
            if has_quotes:
                print(f"[INFO] Found valid TWSE trading date: {ymd}")
                return ymd, dt.strftime("%Y-%m-%d"), data
    return None, None, None


def parse_twse_mi_index(mi_data, industry_map):
    tables = mi_data.get("tables", [])
    taiex_close = 0.0
    taiex_change = 0.0
    taiex_pct = 0.0
    total_turnover_yi = 0.0
    adv_count = 0
    dec_count = 0
    unch_count = 0
    limit_up = 0
    limit_down = 0

    sector_change_map = {}

    for t in tables:
        title = t.get("title", "")
        rows = t.get("data", [])
        if "價格指數(臺灣證券交易所)" in title:
            for r in rows:
                name = str(r[0]).strip()
                close_val = parse_float(r[1])
                sign_raw = str(r[2])
                diff_val = apply_reported_sign(r[3], sign_raw)
                pct_val = apply_reported_sign(r[4], sign_raw)
                if name == "發行量加權股價指數":
                    taiex_close = close_val
                    taiex_change = round(diff_val, 2)
                    taiex_pct = round(pct_val, 2)
                elif name in INDEX_TO_SECTOR_MAP:
                    sec_name = INDEX_TO_SECTOR_MAP[name]
                    sector_change_map[sec_name] = round(pct_val, 2)

        elif "大盤統計資訊" in title:
            for r in rows:
                if "總計" in str(r[0]):
                    total_turnover_yi = round(parse_float(r[1]) / 1e8, 2)

        elif "漲跌證券數合計" in title:
            for r in rows:
                label = str(r[0]).strip()
                cell = str(r[2]) if len(r) > 2 else str(r[1])
                m = re.match(r"([\d,]+)(?:\(([\d,]+)\))?", cell.strip())
                if m:
                    main_num = parse_int(m.group(1))
                    sub_num = parse_int(m.group(2)) if m.group(2) else 0
                    if "上漲" in label:
                        adv_count = main_num
                        limit_up = sub_num
                    elif "下跌" in label:
                        dec_count = main_num
                        limit_down = sub_num
                    elif "持平" in label:
                        unch_count = main_num

    stocks = {}
    sector_turnover_acc = {}
    for t in tables:
        title = t.get("title", "")
        if "每日收盤行情" in title:
            for r in t.get("data", []):
                code = str(r[0]).strip()
                name = str(r[1]).strip()
                if not (len(code) == 4 and code.isdigit() and not code.startswith("00")):
                    continue
                vol_shares = parse_float(r[2])
                turnover_ntd = parse_float(r[4])
                close_price = parse_float(r[8])
                if close_price <= 0:
                    continue
                sign_raw = str(r[9])
                diff_price = apply_reported_sign(r[10], sign_raw)
                prev_close = close_price - diff_price
                pct = round((diff_price / prev_close * 100.0), 2) if prev_close > 0 else 0.0

                sector = industry_map.get(code, "其他業")
                vol_lots = int(round(vol_shares / 1000.0))
                turnover_yi = round(turnover_ntd / 1e8, 2)

                sector_turnover_acc[sector] = sector_turnover_acc.get(sector, 0.0) + turnover_ntd

                stocks[code] = {
                    "code": code,
                    "name": name,
                    "sector": sector,
                    "close": round(close_price, 2),
                    "change": round(diff_price, 2),
                    "changePct": pct,
                    "volumeLots": vol_lots,
                    "turnoverYi": turnover_yi,
                    "foreignNet": 0,
                    "trustNet": 0,
                    "dealerNet": 0,
                    "totalInstNet": 0,
                }

    total_stock_turnover = sum(sector_turnover_acc.values()) or 1.0
    sectors_list = []
    for sec_name, pct_val in sector_change_map.items():
        sec_amt = sector_turnover_acc.get(sec_name, 0.0)
        share_pct = round(sec_amt / total_stock_turnover * 100.0, 2)
        sectors_list.append({
            "name": sec_name,
            "changePct": pct_val,
            "turnoverYi": round(sec_amt / 1e8, 1),
            "sharePct": share_pct,
        })
    sectors_list.sort(key=lambda x: x["turnoverYi"], reverse=True)
    sectors_list = sectors_list[:21]

    all_close_prices = {}
    for t in tables:
        if "每日收盤行情" in t.get("title", ""):
            for r in t.get("data", []):
                c_code = str(r[0]).strip()
                c_px = parse_float(r[8])
                if c_code and c_px > 0:
                    all_close_prices[c_code] = c_px

    return {
        "allClosePrices": all_close_prices,
        "taiex": {
            "close": taiex_close,
            "change": taiex_change,
            "changePct": taiex_pct,
            "turnoverYi": total_turnover_yi,
        },
        "breadth": {
            "adv": adv_count,
            "dec": dec_count,
            "unch": unch_count,
            "limitUp": limit_up,
            "limitDown": limit_down,
        },
        "sectors": sectors_list,
        "stocks": stocks,
    }


def enrich_etf_close_prices(ymd, all_close_prices):
    """
    MI_INDEX (ALLBUT0999) 僅包含一般股票，不含 00xx ETF；
    透過 MI_INDEX (type=0099P) 與 STOCK_DAY_ALL 補齊所有 00 開頭 ETF 收盤價，
    確保投信在 ETF 上的鉅額申贖/轉倉 (TWT44U - T86) 能精準換算成交金額。
    """
    before_cnt = len(all_close_prices)
    etf_mi = get_json(
        "https://www.twse.com.tw/rwd/zh/afterTrading/MI_INDEX",
        params={"response": "json", "date": ymd, "type": "0099P"},
        sleep_after=0.8,
    )
    if isinstance(etf_mi, dict) and etf_mi.get("stat") == "OK":
        for t in etf_mi.get("tables", []):
            if "每日收盤行情" in t.get("title", ""):
                for r in t.get("data", []):
                    if not r or len(r) < 9:
                        continue
                    c_code = str(r[0]).strip()
                    c_px = parse_float(r[8])
                    if c_code and c_px > 0:
                        all_close_prices[c_code] = c_px

    if len(all_close_prices) == before_cnt:
        day_all = get_json("https://openapi.twse.com.tw/v1/exchangeReport/STOCK_DAY_ALL", sleep_after=0.5)
        if isinstance(day_all, list):
            for row in day_all:
                c_code = str(row.get("Code", "")).strip()
                c_px = parse_float(row.get("ClosingPrice"))
                if c_code and c_px > 0 and c_code not in all_close_prices:
                    all_close_prices[c_code] = c_px

    print(f"[INFO] Enriched close prices for ETFs: {before_cnt} -> {len(all_close_prices)} securities.")
    return all_close_prices


def _extract_name_and_diff_from_dict(row_dict):
    """相容 TWSE / TPEx OpenAPI 中英文欄位名稱"""
    name = ""
    diff_val = None
    for k, v in row_dict.items():
        ks = str(k).strip()
        if any(tag in ks for tag in ("單位名稱", "Name", "Item", "Title")):
            name = str(v).strip()
        elif any(tag in ks for tag in ("買賣差額", "Difference", "Net", "Diff")):
            diff_val = parse_float(v)
    if not name or diff_val is None:
        vals = list(row_dict.values())
        if len(vals) >= 5 and str(vals[0]).strip().isdigit():
            name = name or str(vals[1]).strip()
            if diff_val is None:
                diff_val = parse_float(vals[4])
        elif len(vals) >= 4:
            name = name or str(vals[0]).strip()
            if diff_val is None:
                diff_val = parse_float(vals[3])
    return name, (diff_val if diff_val is not None else 0.0)


def _extract_twse_fields_and_rows(json_obj):
    """
    統一解析證交所 RWD API 回傳結構：
    支援頂層 fields/data 以及新版 tables[*].fields / tables[*].data 兩種格式。
    """
    if not isinstance(json_obj, dict) or json_obj.get("stat") != "OK":
        return [], []
    if isinstance(json_obj.get("data"), list) and json_obj["data"]:
        return json_obj.get("fields", []), json_obj["data"]
    if isinstance(json_obj.get("tables"), list):
        for tbl in json_obj["tables"]:
            if isinstance(tbl, dict) and isinstance(tbl.get("data"), list) and tbl["data"]:
                return tbl.get("fields", []), tbl["data"]
    return [], []


def _parse_twse_bfi_rows(json_obj):
    """
    解析 TWSE BFI82U / BFIAUU 報表列，回傳各身分買賣差額 (單位：元)。
    自動清除半形與全形空白。
    """
    out = {
        "foreignMain": 0.0,
        "foreignDealer": 0.0,
        "trust": 0.0,
        "dealerSelf": 0.0,
        "dealerHedge": 0.0,
        "rawTotal": 0.0,
        "ok": False,
    }
    if not isinstance(json_obj, dict) or json_obj.get("stat") != "OK":
        return out

    candidate_rows = []
    if isinstance(json_obj.get("data"), list):
        candidate_rows.extend(json_obj["data"])
    if isinstance(json_obj.get("tables"), list):
        for tbl in json_obj["tables"]:
            if isinstance(tbl, dict) and isinstance(tbl.get("data"), list):
                candidate_rows.extend(tbl["data"])

    if not candidate_rows:
        return out

    matched_any = False
    for r in candidate_rows:
        if not r or len(r) < 4:
            continue
        name = re.sub(r"\s+", "", str(r[0]))
        raw_ntd = parse_float(r[3])
        if "外資及陸資(不含外資自營商)" in name or "外資及陸資（不含外資自營商）" in name:
            out["foreignMain"] = raw_ntd
            matched_any = True
        elif "外資自營商" in name:
            out["foreignDealer"] = raw_ntd
            matched_any = True
        elif name == "投信" or ("投信" in name and "合計" not in name):
            out["trust"] = raw_ntd
            matched_any = True
        elif "自營商(自行買賣)" in name or "自營商（自行買賣）" in name:
            out["dealerSelf"] = raw_ntd
            matched_any = True
        elif "自營商(避險)" in name or "自營商（避險）" in name:
            out["dealerHedge"] = raw_ntd
            matched_any = True
        elif "合計" in name and "外資" not in name and "自營" not in name:
            out["rawTotal"] = raw_ntd
            matched_any = True

    out["ok"] = matched_any
    return out


def _fetch_twse_bfiauu_block(ymd):
    """
    【方案 B 第一層】抓取證交所鉅額交易三大法人買賣金額統計 (BFIAUU)。
    相容新版 (date/selectType=S) 與舊版 (dayDate/type=day) 參數格式。
    """
    url = "https://www.twse.com.tw/rwd/zh/block/BFIAUU"
    for params in (
        {"response": "json", "date": ymd, "selectType": "S"},
        {"response": "json", "dayDate": ymd, "type": "day"},
    ):
        data = get_json(url, params=params, retries=2, sleep_after=0.6)
        parsed = _parse_twse_bfi_rows(data)
        if parsed["ok"]:
            print(
                f"[INFO] TWSE BFIAUU block trades ({ymd}): "
                f"foreignMain={parsed['foreignMain']/1e8:+.2f}, trust={parsed['trust']/1e8:+.2f}, "
                f"dealerSelf={parsed['dealerSelf']/1e8:+.2f}, dealerHedge={parsed['dealerHedge']/1e8:+.2f} Yi"
            )
            return parsed
    return _parse_twse_bfi_rows(None)


def _fetch_t86_table(ymd):
    """抓取證交所個股三大法人買賣超日報 (T86)，回傳 (fields, rows) 供後續共用避免重複請求。"""
    url = "https://www.twse.com.tw/rwd/zh/fund/T86"
    data = get_json(url, params={"response": "json", "date": ymd, "selectType": "ALL"}, sleep_after=0.8)
    return _extract_twse_fields_and_rows(data)


def _compute_twt44u_trust_delta_ntd(ymd, t86_fields, t86_rows, all_close_prices):
    """
    【方案 B 第二層】核心校準機制：
    比對證交所 TWT44U（投信買賣超彙總表，含盤後定價與鉅額交易）與 T86（僅一般交易）的逐檔股數差額，
    並乘上當日收盤價（含 00xx ETF），精準還原漏算的投信鉅額/盤後買賣金額（單位：元）。
    """
    if not all_close_prices:
        return 0.0, False

    t44_data = get_json(
        "https://www.twse.com.tw/rwd/zh/fund/TWT44U",
        params={"response": "json", "date": ymd},
        retries=2,
        sleep_after=0.8,
    )
    t44_fields, t44_rows = _extract_twse_fields_and_rows(t44_data)
    if not t44_rows:
        return 0.0, False

    # 解析 T86 各檔投信買賣超股數
    t86_trust_shares = {}
    if t86_rows:
        idx_t86_code = next((i for i, f in enumerate(t86_fields) if "證券代號" in str(f)), 0)
        idx_t86_trust = next((i for i, f in enumerate(t86_fields) if "投信買賣超股數" in str(f)), 10)
        for r in t86_rows:
            if len(r) > max(idx_t86_code, idx_t86_trust):
                code = str(r[idx_t86_code]).strip()
                if code:
                    t86_trust_shares[code] = parse_float(r[idx_t86_trust])

    # 解析 TWT44U 各檔投信買賣超股數（相容第一欄為空白序號或直接為證券代號）
    idx_t44_code = next((i for i, f in enumerate(t44_fields) if "證券代號" in str(f)), -1)
    idx_t44_diff = next((i for i, f in enumerate(t44_fields) if "買賣超股數" in str(f)), -1)

    t44_trust_shares = {}
    for r in t44_rows:
        if not r or len(r) < 5:
            continue
        if idx_t44_code >= 0 and idx_t44_code < len(r):
            code = str(r[idx_t44_code]).strip()
        else:
            c0 = str(r[0]).strip()
            c1 = str(r[1]).strip()
            code = c0 if re.match(r"^[0-9A-Z]{4,6}$", c0) else c1
        if not code or not re.match(r"^[0-9A-Z]{4,6}$", code):
            continue

        if idx_t44_diff >= 0 and idx_t44_diff < len(r):
            diff_shares = parse_float(r[idx_t44_diff])
        else:
            diff_shares = parse_float(r[-1])
        t44_trust_shares[code] = diff_shares

    if not t44_trust_shares:
        return 0.0, False

    delta_ntd = 0.0
    matched_codes = 0
    for code in set(t44_trust_shares.keys()) | set(t86_trust_shares.keys()):
        diff_shares = t44_trust_shares.get(code, 0.0) - t86_trust_shares.get(code, 0.0)
        if abs(diff_shares) < 1.0:
            continue
        px = parse_float(all_close_prices.get(code, 0.0))
        if px > 0:
            delta_ntd += diff_shares * px
            matched_codes += 1

    print(
        f"[INFO] TWT44U vs T86 trust share delta ({ymd}): "
        f"{matched_codes} securities adjusted, delta={delta_ntd/1e8:+.2f} Yi"
    )
    return delta_ntd, True


def _fetch_cnyes_institutions(ymd):
    """【方案 B 第三層備援 A】鉅亨網全市場三大法人買賣超 (回傳單位：億元)"""
    target_date = datetime.strptime(ymd, "%Y%m%d").strftime("%Y-%m-%d")
    url = "https://marketinfo.api.cnyes.com/mi/api/v1/investors/buysell/TWS:0000:INDEX"
    data = get_json(url, headers={"Referer": "https://www.cnyes.com/"}, retries=2, sleep_after=0.4)
    if not isinstance(data, dict):
        return None
    items = data.get("data")
    if isinstance(items, dict):
        items = items.get("items") or items.get("data") or []
    if not isinstance(items, list):
        return None

    for row in items:
        if not isinstance(row, dict):
            continue
        raw_d = row.get("date") or row.get("tradeDate") or row.get("d")
        row_date = ""
        if isinstance(raw_d, (int, float)) and raw_d > 1e8:
            row_date = datetime.fromtimestamp(float(raw_d), tz=TST).strftime("%Y-%m-%d")
        elif isinstance(raw_d, str):
            digits = re.sub(r"\D", "", raw_d)
            if len(digits) >= 8:
                row_date = f"{digits[:4]}-{digits[4:6]}-{digits[6:8]}"
        if row_date != target_date:
            continue

        f_raw = parse_float(row.get("foreignNet") or row.get("foreign") or row.get("qfiiNet"))
        t_raw = parse_float(row.get("trustNet") or row.get("trust") or row.get("itcNet"))
        d_raw = parse_float(row.get("dealerNet") or row.get("dealer"))
        tot_raw = parse_float(row.get("totalNet") or row.get("total"))

        # 鉅亨網有時以「元」或「千元」回傳，依量級自動正規化為「億元」
        sample = max(abs(f_raw), abs(t_raw), abs(d_raw), abs(tot_raw))
        if sample > 1e7:
            scale = 1e8
        elif sample > 1e4:
            scale = 1e5
        else:
            scale = 1.0

        f_yi = round(f_raw / scale, 2)
        t_yi = round(t_raw / scale, 2)
        d_yi = round(d_raw / scale, 2)
        tot_yi = round(f_yi + t_yi + d_yi, 2)
        if any(x != 0.0 for x in (f_yi, t_yi, d_yi)):
            return {"foreign": f_yi, "trust": t_yi, "dealer": d_yi, "total": tot_yi, "source": "cnyes"}
    return None


def _fetch_histock_institutions(ymd):
    """【方案 B 第三層備援 B】HiStock 嗨投資全市場三大法人買賣超 (回傳單位：億元)"""
    dt_obj = datetime.strptime(ymd, "%Y%m%d")
    date_slash = dt_obj.strftime("%Y/%m/%d")
    date_md = dt_obj.strftime("%m/%d")
    url = "https://histock.tw/stock/three.aspx"
    try:
        resp = SESSION.get(url, headers={"Referer": "https://histock.tw/"}, timeout=15, verify=False)
        if resp.status_code != 200 or not resp.text:
            return None
        for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", resp.text, flags=re.S | re.I):
            cells = [
                re.sub(r"\s+", "", html.unescape(re.sub(r"<[^>]+>", "", cell)))
                for cell in re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", tr, flags=re.S | re.I)
            ]
            if len(cells) >= 5 and (cells[0] == date_slash or cells[0] == date_md):
                f_yi = round(parse_float(cells[1]), 2)
                t_yi = round(parse_float(cells[2]), 2)
                d_yi = round(parse_float(cells[3]), 2)
                tot_yi = round(f_yi + t_yi + d_yi, 2)
                if any(x != 0.0 for x in (f_yi, t_yi, d_yi)):
                    return {"foreign": f_yi, "trust": t_yi, "dealer": d_yi, "total": tot_yi, "source": "HiStock"}
    except Exception as e:
        print(f"[WARN] HiStock institutions lookup failed ({ymd}): {e}")
    return None


def fetch_wearn_institutions(ymd):
    """【方案 B 第三層備援 C】讀取聚財網三大法人日表；回傳單位為億元。"""
    dt_obj = datetime.strptime(ymd, "%Y%m%d")
    roc_date = f"{dt_obj.year - 1911}/{dt_obj.month:02d}/{dt_obj.day:02d}"
    url = "https://stock.wearn.com/fundthree.asp"
    try:
        resp = SESSION.get(url, headers={"Referer": "https://stock.wearn.com/"}, timeout=15, verify=False)
        if resp.status_code != 200 or not resp.text:
            return None
        for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", resp.text, flags=re.S | re.I):
            cells = [
                re.sub(r"\s+", "", html.unescape(re.sub(r"<[^>]+>", "", cell)))
                for cell in re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", tr, flags=re.S | re.I)
            ]
            # 欄位順序: [民國日期, 投信, 自營商, 外資, 合計]
            if len(cells) >= 5 and cells[0] == roc_date:
                t_yi = round(parse_float(cells[1]), 2)
                d_yi = round(parse_float(cells[2]), 2)
                f_yi = round(parse_float(cells[3]), 2)
                tot_yi = round(f_yi + t_yi + d_yi, 2)
                return {"foreign": f_yi, "trust": t_yi, "dealer": d_yi, "total": tot_yi, "source": "Wearn"}
    except Exception as e:
        print(f"[WARN] Wearn institutions lookup failed ({ymd}): {e}")
    return None


def _fetch_public_full_market_institutions(ymd):
    """依序查詢鉅亨網 -> HiStock -> Wearn，取得全市場三大法人彙總（絕不拋出例外中斷腳本）。"""
    for fetcher in (_fetch_cnyes_institutions, _fetch_histock_institutions, fetch_wearn_institutions):
        try:
            res = fetcher(ymd)
            if res:
                return res
        except Exception as e:
            print(f"[WARN] Public institution fallback {fetcher.__name__} failed: {e}")
    return None


def fetch_twse_institutions(ymd, all_close_prices=None):
    """
    【方案 B 三層交叉驗證架構】抓取集中市場全市場三大法人買賣金額統計（對齊券商看盤軟體與證交所全市場口徑）：
    1. 第一層：證交所 BFI82U（一般交易） + BFIAUU（鉅額交易明細加總）。
    2. 第二層：若 BFIAUU 投信未命中或為 0，比對官方 TWT44U（含盤後與鉅額）與 T86（不含鉅額）逐檔股數差額 × 收盤價，精準補計 ETF 與個股盤後/鉅額部位。
    3. 第三層：整合鉅亨網、HiStock 與聚財網公開全市場彙總數據進行交叉驗證與降級備援，絕不因單一來源異常拋出 RuntimeError 中斷程式。
    """
    res = {
        "foreign": 0.0,
        "foreignMain": 0.0,
        "foreignDealer": 0.0,
        "trust": 0.0,
        "dealer": 0.0,
        "dealerSelf": 0.0,
        "dealerHedge": 0.0,
        "total": 0.0,
        "_t86Fields": [],
        "_t86Rows": [],
        "_reconcileSource": "init",
    }

    # 第一層 A：BFI82U 一般交易
    reg_data = get_json(
        "https://www.twse.com.tw/rwd/zh/fund/BFI82U",
        params={"response": "json", "dayDate": ymd, "type": "day"},
        sleep_after=0.8,
    )
    reg = _parse_twse_bfi_rows(reg_data)

    # 預先抓取 T86 供第二層差額比對與個股明細共用
    t86_fields, t86_rows = _fetch_t86_table(ymd)
    res["_t86Fields"] = t86_fields
    res["_t86Rows"] = t86_rows

    if reg["ok"]:
        total_f_main = reg["foreignMain"]
        total_f_dlr = reg["foreignDealer"]
        total_trust = reg["trust"]
        total_d_self = reg["dealerSelf"]
        total_d_hedge = reg["dealerHedge"]
        source_tags = ["TWSE_BFI82U"]

        # 第一層 B：BFIAUU 鉅額交易明細加總
        block = _fetch_twse_bfiauu_block(ymd)
        has_block_trust = False
        if block["ok"]:
            total_f_main += block["foreignMain"]
            total_f_dlr += block["foreignDealer"]
            total_trust += block["trust"]
            total_d_self += block["dealerSelf"]
            total_d_hedge += block["dealerHedge"]
            has_block_trust = abs(block["trust"]) >= 1e5
            source_tags.append("BFIAUU")

        # 第二層：若 BFIAUU 投信未命中，啟用 TWT44U vs T86 逐檔股數差額 × 收盤價精準補計
        has_twt44u_adj = False
        if not has_block_trust:
            delta_trust_ntd, twt44u_ok = _compute_twt44u_trust_delta_ntd(
                ymd, t86_fields, t86_rows, all_close_prices
            )
            if twt44u_ok and abs(delta_trust_ntd) >= 1e5:
                total_trust += delta_trust_ntd
                has_twt44u_adj = True
                source_tags.append("TWT44U_T86_delta")

        # 第三層：公開全市場彙總交叉驗證（僅在尚未取得鉅額/TWT44U 調整且第三方全市場口徑明顯包含鉅額時校準）
        pub_inst = _fetch_public_full_market_institutions(ymd)
        if pub_inst and not has_block_trust and not has_twt44u_adj:
            bfi_trust_yi = round(total_trust / 1e8, 2)
            if pub_inst["source"] in ("cnyes", "HiStock") and abs(pub_inst["trust"] - bfi_trust_yi) >= 0.5:
                total_trust = pub_inst["trust"] * 1e8
                source_tags.append(f"{pub_inst['source']}_reconciled")

        total_foreign = total_f_main + total_f_dlr
        total_dealer = total_d_self + total_d_hedge

        res["foreignMain"] = round(total_f_main / 1e8, 2)
        res["foreignDealer"] = round(total_f_dlr / 1e8, 2)
        res["foreign"] = round(total_foreign / 1e8, 2)
        res["trust"] = round(total_trust / 1e8, 2)
        res["dealerSelf"] = round(total_d_self / 1e8, 2)
        res["dealerHedge"] = round(total_d_hedge / 1e8, 2)
        res["dealer"] = round(total_dealer / 1e8, 2)
        res["total"] = round(res["foreign"] + res["trust"] + res["dealer"], 2)
        res["_reconcileSource"] = "+".join(source_tags)
    else:
        # BFI82U 異常時，安全降級至第三層公開全市場備援，絕不中斷腳本
        pub_inst = _fetch_public_full_market_institutions(ymd)
        if pub_inst:
            res["foreign"] = pub_inst["foreign"]
            res["foreignMain"] = pub_inst["foreign"]
            res["trust"] = pub_inst["trust"]
            res["dealer"] = pub_inst["dealer"]
            res["dealerSelf"] = pub_inst["dealer"]
            res["total"] = round(res["foreign"] + res["trust"] + res["dealer"], 2)
            res["_reconcileSource"] = f"Fallback_{pub_inst['source']}"
            print(f"[WARN] TWSE BFI82U unavailable for {ymd}; recovered via {res['_reconcileSource']}.")
        else:
            res["_reconcileSource"] = "Unavailable_SafeZero"
            print(f"[WARN] All institutional sources unavailable for {ymd}; continuing safely with 0.0 values.")

    print(
        f"[INFO] TWSE Institutions (Yi): "
        f"foreign={res['foreign']}, trust={res['trust']}, "
        f"dealer={res['dealer']} (self={res['dealerSelf']}, hedge={res['dealerHedge']}), "
        f"total={res['total']}, source={res['_reconcileSource']}"
    )
    return res


def fetch_twse_stock_institutions(ymd, stocks, all_close_prices=None, inst_summary=None):
    """
    抓取個股三大法人買賣超日報 (T86) 並寫入 stocks 字典（優先複用 inst_summary 已抓取的快取列）。
    """
    fields, rows = [], []
    if isinstance(inst_summary, dict) and inst_summary.get("_t86Rows"):
        fields = inst_summary.get("_t86Fields", [])
        rows = inst_summary.get("_t86Rows", [])
    else:
        fields, rows = _fetch_t86_table(ymd)

    if rows:
        idx_foreign = next((i for i, f in enumerate(fields) if "外陸資買賣超股數" in str(f)), 4)
        idx_foreign_dealer = next((i for i, f in enumerate(fields) if "外資自營商買賣超股數" in str(f)), 7)
        idx_trust = next((i for i, f in enumerate(fields) if "投信買賣超股數" in str(f)), 10)
        idx_dealer = next((i for i, f in enumerate(fields) if str(f).strip() == "自營商買賣超股數"), 11)
        idx_total = next((i for i, f in enumerate(fields) if "三大法人買賣超股數" in str(f)), -1)

        for r in rows:
            if not r:
                continue
            code = str(r[0]).strip()
            if code in stocks:
                f_main = parse_float(r[idx_foreign]) / 1000.0 if idx_foreign < len(r) else 0.0
                f_dlr = parse_float(r[idx_foreign_dealer]) / 1000.0 if idx_foreign_dealer < len(r) else 0.0
                f_lots = int(round(f_main + f_dlr))
                t_lots = int(round(parse_float(r[idx_trust]) / 1000.0)) if idx_trust < len(r) else 0
                d_lots = int(round(parse_float(r[idx_dealer]) / 1000.0)) if idx_dealer < len(r) else 0
                tot_lots = (
                    int(round(parse_float(r[idx_total]) / 1000.0))
                    if (idx_total >= 0 and idx_total < len(r))
                    else (f_lots + t_lots + d_lots)
                )
                stocks[code]["foreignNet"] = f_lots
                stocks[code]["trustNet"] = t_lots
                stocks[code]["dealerNet"] = d_lots
                stocks[code]["totalInstNet"] = tot_lots

    if isinstance(inst_summary, dict):
        print(
            f"[SUMMARY] TWSE Institutions ({ymd}): "
            f"foreign={inst_summary['foreign']}, trust={inst_summary['trust']}, "
            f"dealer={inst_summary['dealer']}, total={inst_summary['total']} "
            f"[source={inst_summary.get('_reconcileSource')}]"
        )
        for tmp_k in ("_t86Fields", "_t86Rows", "_reconcileSource"):
            inst_summary.pop(tmp_k, None)


def fetch_twse_margin(ymd):
    """抓取集中市場融資融券餘額 (MI_MARGN)"""
    url = "https://www.twse.com.tw/rwd/zh/marginTrading/MI_MARGN"
    data = get_json(url, params={"response": "json", "date": ymd, "selectType": "MS"}, sleep_after=1.2)
    res = {
        "date": "",
        "available": False,
        "marginBalanceYi": 0.0,
        "marginChangeYi": 0.0,
        "shortBalanceLots": 0,
        "shortChangeLots": 0,
    }
    if not data or data.get("stat") != "OK":
        return res
    try:
        margin_date = datetime.strptime(ymd, "%Y%m%d").strftime("%Y-%m-%d")
    except ValueError:
        margin_date = ""
    for t in data.get("tables", []):
        if "信用交易統計" in t.get("title", ""):
            for r in t.get("data", []):
                item = str(r[0]).strip()
                prev_val = parse_float(r[4])
                curr_val = parse_float(r[5])
                if "融資金額" in item:
                    res["marginBalanceYi"] = round(curr_val / 1e5, 2)
                    res["marginChangeYi"] = round((curr_val - prev_val) / 1e5, 2)
                    res["date"] = margin_date
                    res["available"] = curr_val > 0
                elif "融券" in item and "金額" not in item:
                    res["shortBalanceLots"] = int(round(curr_val))
                    res["shortChangeLots"] = int(round(curr_val - prev_val))
    return res


def fetch_latest_available_twse_margin(ymd, macro_series, history=None):
    """
    取得最新已公布的集中市場融資融券報告；若當日尚未公布或 API 暫時異常，
    往回尋找最近交易日報告或保留既有歷史融資與融券張數（絕不將 shortBalanceLots 覆寫為 0）。
    """
    current = fetch_twse_margin(ymd)
    if current.get("available"):
        return current

    target_dt = datetime.strptime(ymd, "%Y%m%d")
    target_date_str = target_dt.strftime("%Y-%m-%d")

    for days_back in range(1, 8):
        prior_dt = target_dt - timedelta(days=days_back)
        if prior_dt.weekday() >= 5:
            continue
        prior = fetch_twse_margin(prior_dt.strftime("%Y%m%d"))
        if prior.get("available"):
            print(f"[INFO] TWSE margin for {ymd} not published; using latest report {prior['date']}")
            return prior

    # 備援 1：從 history 尋找最近一筆完整包含融資與融券的紀錄
    if isinstance(history, dict):
        for hist_date in sorted(history.keys(), reverse=True):
            if hist_date > target_date_str:
                continue
            hist_margin = (history.get(hist_date) or {}).get("margin") or {}
            if parse_float(hist_margin.get("marginBalanceYi")) > 0:
                return {
                    "date": hist_margin.get("date") or hist_date,
                    "available": True,
                    "marginBalanceYi": parse_float(hist_margin.get("marginBalanceYi")),
                    "marginChangeYi": parse_float(hist_margin.get("marginChangeYi")),
                    "shortBalanceLots": parse_int(hist_margin.get("shortBalanceLots")),
                    "shortChangeLots": parse_int(hist_margin.get("shortChangeLots")),
                }

    # 備援 2：從 macro_series 讀取最近一筆已知紀錄（同步保留 shortBalanceLots / shortChangeLots）
    previous = next(
        (item for item in reversed(macro_series or [])
         if item.get("date", "") <= target_date_str
         and parse_float(item.get("marginBalanceYi")) > 0),
        None,
    )
    if previous:
        return {
            "date": previous["date"],
            "available": True,
            "marginBalanceYi": parse_float(previous.get("marginBalanceYi")),
            "marginChangeYi": parse_float(previous.get("marginChangeYi")),
            "shortBalanceLots": parse_int(previous.get("shortBalanceLots")),
            "shortChangeLots": parse_int(previous.get("shortChangeLots")),
        }
    return current


def fetch_tpex_data(date_str):
    """抓取櫃買指數與上櫃三大法人買賣超 (TPEx OpenAPI v1/tpex_3insti_summary)"""
    trade_dt = datetime.strptime(date_str, "%Y-%m-%d")
    tpex_roc_date = f"{trade_dt.year - 1911:03d}{trade_dt.month:02d}{trade_dt.day:02d}"
    tpex_res = {
        "date": "",
        "valid": False,
        "close": 0.0,
        "change": 0.0,
        "changePct": 0.0,
        "turnoverYi": 0.0,
        "foreign": 0.0,
        "trust": 0.0,
        "dealer": 0.0,
        "instTotal": 0.0,
    }
    # 1. 櫃買指數 OpenAPI
    idx_list = get_json("https://www.tpex.org.tw/openapi/v1/tpex_index", sleep_after=0.6)
    if isinstance(idx_list, list) and idx_list:
        def value_for(item, keys):
            for key in keys:
                if key in item and str(item.get(key, "")).strip() not in ("", "--", "---"):
                    return item.get(key)
            return None

        def normalized_date(raw_date):
            digits = re.sub(r"\D", "", str(raw_date or ""))
            if len(digits) == 8:
                return f"{digits[:4]}-{digits[4:6]}-{digits[6:8]}"
            if len(digits) == 7:
                return f"{int(digits[:3]) + 1911:04d}-{digits[3:5]}-{digits[5:7]}"
            return ""

        expected_date = date_str
        dated_rows = []
        for item in idx_list:
            if not isinstance(item, dict):
                continue
            raw_name = " ".join(str(value_for(item, [key]) or "") for key in
                                ("IndexName", "Name", "IndexNameChinese", "指數名稱", "指數"))
            raw_code = str(value_for(item, ("IndexCode", "Code", "指數代號")) or "").strip().upper()
            is_main_index = (
                "櫃買" in raw_name
                or any(marker in raw_name.upper() for marker in ("OTC", "TPEX", "TWOI"))
                or raw_code == "IX0043"
            )
            if (raw_name or raw_code) and not is_main_index:
                continue
            row_date = normalized_date(value_for(item, ("Date", "date", "日期", "DataDate")))
            if row_date and row_date <= expected_date:
                dated_rows.append((row_date, item))
        if dated_rows:
            row_date, latest = max(dated_rows, key=lambda pair: pair[0])
            close_v = parse_float(value_for(latest, (
                "Close", "ClosingIndex", "CloseIndex", "IndexValue", "Index", "收市指數", "收盤指數"
            )))
            change_raw = value_for(latest, (
                "Change", "ChangePoints", "ChangePoint", "Difference", "漲跌", "漲跌點數"
            ))
            chg_v = parse_float(change_raw) if change_raw is not None else 0.0
            previous_close = parse_float(value_for(latest, (
                "PreviousClose", "PrevClose", "YesterdayClose", "PreviousIndex", "前收指數", "昨收指數"
            )))
            if previous_close <= 0:
                prior_rows = [pair for pair in dated_rows if pair[0] < row_date]
                if prior_rows:
                    previous = max(prior_rows, key=lambda pair: pair[0])[1]
                    previous_close = parse_float(value_for(previous, (
                        "Close", "ClosingIndex", "CloseIndex", "IndexValue", "Index", "收市指數", "收盤指數"
                    )))
            if change_raw is None and previous_close > 0:
                chg_v = close_v - previous_close
            sign_raw = value_for(latest, ("ChangeSign", "Sign", "UpDown", "漲跌(+/-)"))
            if sign_raw is not None:
                chg_v = apply_reported_sign(chg_v, sign_raw)
            pct_raw = value_for(latest, ("ChangePercent", "ChangePct", "ChangePercentage", "漲跌幅度(%)", "漲跌幅"))
            pct_v = parse_float(pct_raw) if pct_raw is not None else (
                chg_v / previous_close * 100.0 if previous_close > 0 else 0.0
            )
            if pct_raw is not None and sign_raw is not None:
                pct_v = apply_reported_sign(pct_v, sign_raw)
            if close_v > 0:
                tpex_res.update({
                    "date": row_date,
                    "valid": True,
                    "close": round(close_v, 2),
                    "change": round(chg_v, 2),
                    "changePct": round(pct_v, 2),
                })

    if not tpex_res["valid"]:
        summary = get_json(
            "https://www.tpex.org.tw/www/zh-tw/afterTrading/indexSummary",
            params={"date": trade_dt.strftime("%Y/%m/%d"), "response": "json"},
            sleep_after=0.5,
        )
        if isinstance(summary, dict):
            summary_tables = summary.get("tables") or [summary]
            for table in summary_tables:
                rows = table.get("data") or table.get("aaData") or []
                for row in rows:
                    if row and "櫃買指數" in str(row[0]):
                        close_v = parse_float(row[1]) if len(row) > 1 else 0.0
                        chg_v = parse_float(row[2]) if len(row) > 2 else 0.0
                        pct_v = parse_float(row[3]) if len(row) > 3 else 0.0
                        if close_v > 0:
                            tpex_res.update({
                                "date": date_str,
                                "valid": True,
                                "close": round(close_v, 2),
                                "change": round(chg_v, 2),
                                "changePct": round(pct_v, 2),
                            })
                            break
                if tpex_res["valid"]:
                    break

    # 2. 櫃買市場成交金額 OpenAPI
    mkt_list = get_json("https://www.tpex.org.tw/openapi/v1/tpex_mainboard_daily_close_quotes", sleep_after=0.5)
    if isinstance(mkt_list, list) and mkt_list:
        day_rows = [
            r for r in mkt_list
            if str(r.get("Date", "")).strip() == tpex_roc_date
        ]
        total_amt = sum(parse_float(r.get("TransactionAmount")) for r in day_rows)
        if total_amt > 0:
            tpex_res["turnoverYi"] = round(total_amt / 1e8, 2)

    # 3. 上櫃三大法人買賣金額彙總 (TPEx OpenAPI tpex_3insti_summary)
    tpex_inst_list = get_json("https://www.tpex.org.tw/openapi/v1/tpex_3insti_summary", sleep_after=0.6)
    if isinstance(tpex_inst_list, list) and tpex_inst_list:
        for item in tpex_inst_list:
            if not isinstance(item, dict):
                continue
            if str(item.get("Date", "")).strip() != tpex_roc_date:
                continue
            name, raw_ntd = _extract_name_and_diff_from_dict(item)
            net_yi = round(raw_ntd / 1e8, 2)
            if "外資及陸資" in name and "合計" in name:
                tpex_res["foreign"] = net_yi
            elif "外資及陸資(不含" in name and tpex_res["foreign"] == 0.0:
                tpex_res["foreign"] = net_yi
            elif name == "投信" or ("投信" in name and "合計" not in name):
                tpex_res["trust"] = net_yi
            elif "自營商" in name and "合計" in name:
                tpex_res["dealer"] = net_yi
            elif "三大法人合計" in name or (name == "合計"):
                tpex_res["instTotal"] = net_yi

    if tpex_res["instTotal"] == 0.0 and (tpex_res["foreign"] != 0.0 or tpex_res["trust"] != 0.0):
        tpex_res["instTotal"] = round(tpex_res["foreign"] + tpex_res["trust"] + tpex_res["dealer"], 2)

    print(
        f"[INFO] TPEx: close={tpex_res['close']}, foreign={tpex_res['foreign']}, "
        f"trust={tpex_res['trust']}, dealer={tpex_res['dealer']}, instTotal={tpex_res['instTotal']} Yi"
    )
    return tpex_res


def fetch_taifex_data(date_str):
    """
    抓取期交所三大法人期貨未平倉、台指期/微台日盤與夜盤(盤後)行情、小台/微台散戶多空比與選擇權 P/C Ratio
    """
    dt_curr = datetime.strptime(date_str, "%Y-%m-%d")
    slash_date = dt_curr.strftime("%Y/%m/%d")
    prev_1d = (dt_curr - timedelta(days=4)).strftime("%Y/%m/%d")
    next_1d = (dt_curr + timedelta(days=4)).strftime("%Y/%m/%d")
    start_14d = (dt_curr - timedelta(days=14)).strftime("%Y/%m/%d")
    start_55d = (dt_curr - timedelta(days=55)).strftime("%Y/%m/%d")

    fut_res = {
        "txClose": 0,
        "txChange": 0,
        "txChangePct": 0.0,
        "txNightClose": 0,
        "txNightChange": 0,
        "txNightChangePct": 0.0,
        "tmfClose": 0,
        "tmfChange": 0,
        "tmfChangePct": 0.0,
        "tmfNightClose": 0,
        "tmfNightChange": 0,
        "tmfNightChangePct": 0.0,
        "txTotalOI": 0,
        "mtxTotalOI": 0,
        "tmfTotalOI": 0,
        "foreignTxOI": 0,
        "foreignTxDiff": 0,
        "trustTxOI": 0,
        "trustTxDiff": 0,
        "dealerTxOI": 0,
        "dealerTxDiff": 0,
        "foreignMtxOI": 0,
        "trustMtxOI": 0,
        "dealerMtxOI": 0,
        "foreignTmfOI": 0,
        "trustTmfOI": 0,
        "dealerTmfOI": 0,
        "retailMtxRatio": 0.0,
        "retailTmfRatio": 0.0,
        "pcrRatio": 100.0,
    }

    # --- 1. 三大法人期貨未平倉 (一次抓近 55 天區間以取得前一日與歷史比較基準) ---
    oi_rows = post_csv_rows(
        "https://www.taifex.com.tw/cht/3/futContractsDateDown",
        {"queryStartDate": start_55d, "queryEndDate": slash_date, "commodityId": ""},
    )
    foreign_tx_oi_by_date = {}
    trust_tx_oi_by_date = {}
    dealer_tx_oi_by_date = {}
    if len(oi_rows) >= 2:
        for r in oi_rows[1:]:
            if len(r) < 14:
                continue
            r_date_raw = r[0].replace("/", "-")
            parts = r_date_raw.split("-")
            if len(parts) == 3:
                r_date = f"{int(parts[0]):04d}-{int(parts[1]):02d}-{int(parts[2]):02d}"
            else:
                r_date = r_date_raw
            prod = r[1]
            identity = r[2]
            trade_net = parse_int(r[7])
            net_oi = parse_int(r[13])

            if prod == "臺股期貨":
                if "外資" in identity:
                    foreign_tx_oi_by_date[r_date] = net_oi
                elif "投信" in identity:
                    trust_tx_oi_by_date[r_date] = net_oi
                elif "自營商" in identity:
                    dealer_tx_oi_by_date[r_date] = net_oi

            if r_date == date_str:
                if prod == "臺股期貨":
                    if "外資" in identity:
                        fut_res["foreignTxOI"] = net_oi
                        fut_res["foreignTxDiff"] = trade_net
                    elif "投信" in identity:
                        fut_res["trustTxOI"] = net_oi
                        fut_res["trustTxDiff"] = trade_net
                    elif "自營商" in identity:
                        fut_res["dealerTxOI"] = net_oi
                        fut_res["dealerTxDiff"] = trade_net
                elif prod == "小型臺指期貨":
                    if "外資" in identity:
                        fut_res["foreignMtxOI"] = net_oi
                    elif "投信" in identity:
                        fut_res["trustMtxOI"] = net_oi
                    elif "自營商" in identity:
                        fut_res["dealerMtxOI"] = net_oi
                elif prod == "微型臺指期貨":
                    if "外資" in identity:
                        fut_res["foreignTmfOI"] = net_oi
                    elif "投信" in identity:
                        fut_res["trustTmfOI"] = net_oi
                    elif "自營商" in identity:
                        fut_res["dealerTmfOI"] = net_oi

        prev_tx_dates = sorted(d for d in foreign_tx_oi_by_date if d < date_str)
        if prev_tx_dates:
            prev_d = prev_tx_dates[-1]
            fut_res["foreignTxDiff"] = fut_res["foreignTxOI"] - foreign_tx_oi_by_date[prev_d]
            if prev_d in trust_tx_oi_by_date:
                fut_res["trustTxDiff"] = fut_res["trustTxOI"] - trust_tx_oi_by_date[prev_d]
            if prev_d in dealer_tx_oi_by_date:
                fut_res["dealerTxDiff"] = fut_res["dealerTxOI"] - dealer_tx_oi_by_date[prev_d]
            print(
                f"[INFO] TAIFEX TX OI daily change ({prev_d} -> {date_str}): "
                f"foreign={fut_res['foreignTxOI']} - ({foreign_tx_oi_by_date[prev_d]}) = {fut_res['foreignTxDiff']:+d}"
            )
    else:
        oi_data = get_json(
            "https://openapi.taifex.com.tw/v1/MarketDataOfMajorInstitutionalTradersDetailsOfFuturesContractsBytheDate",
            sleep_after=0.6,
        )
        if isinstance(oi_data, list):
            for r in oi_data:
                code = str(r.get("ContractCode", "")).strip()
                identity = str(r.get("Item", "")).strip()
                net_oi = parse_int(r.get("OpenInterestNetVolume"))
                net_diff = parse_int(r.get("TradingNetVolume"))
                if code == "TX":
                    if "外資" in identity:
                        fut_res["foreignTxOI"] = net_oi
                        fut_res["foreignTxDiff"] = net_diff
                    elif "投信" in identity:
                        fut_res["trustTxOI"] = net_oi
                        fut_res["trustTxDiff"] = net_diff
                    elif "自營商" in identity:
                        fut_res["dealerTxOI"] = net_oi
                        fut_res["dealerTxDiff"] = net_diff
                elif code == "MTX":
                    if "外資" in identity:
                        fut_res["foreignMtxOI"] = net_oi
                    elif "投信" in identity:
                        fut_res["trustMtxOI"] = net_oi
                    elif "自營商" in identity:
                        fut_res["dealerMtxOI"] = net_oi
                elif code == "TMF":
                    if "外資" in identity:
                        fut_res["foreignTmfOI"] = net_oi
                    elif "投信" in identity:
                        fut_res["trustTmfOI"] = net_oi
                    elif "自營商" in identity:
                        fut_res["dealerTmfOI"] = net_oi

    # --- 2. 台指期/小台/微台日盤(一般)與夜盤(盤後)行情 ---
    for cid in ("TX", "MTX", "TMF"):
        fut_rows = post_csv_rows(
            "https://www.taifex.com.tw/cht/3/futDataDown",
            {
                "down_type": "1",
                "queryStartDate": prev_1d,
                "queryEndDate": next_1d,
                "commodity_id": cid,
            },
        )
        if len(fut_rows) >= 2:
            headers = fut_rows[0]
            idx_date = 0
            idx_contract = next((i for i, h in enumerate(headers) if "契約" in h and "未沖銷" not in h), 1)
            idx_month = next((i for i, h in enumerate(headers) if "到期月份" in h), 2)
            idx_close = next((i for i, h in enumerate(headers) if "收盤價" in h), 6)
            idx_chg = next((i for i, h in enumerate(headers) if "漲跌價" in h), 7)
            idx_pct = next((i for i, h in enumerate(headers) if "漲跌%" in h), 8)
            idx_oi = next((i for i, h in enumerate(headers) if "未沖銷契約數" in h), 11)
            idx_sess = next((i for i, h in enumerate(headers) if "交易時段" in h), len(headers) - 1)

            def norm_d(s):
                ps = s.replace("/", "-").split("-")
                return f"{int(ps[0]):04d}-{int(ps[1]):02d}-{int(ps[2]):02d}" if len(ps) == 3 else s

            regular_rows = [
                r for r in fut_rows[1:]
                if len(r) > idx_oi
                and norm_d(r[idx_date]) == date_str
                and r[idx_contract] == cid
                and (idx_sess >= len(r) or r[idx_sess] in ("一般", ""))
                and "/" not in r[idx_month]
            ]
            night_rows = [
                r for r in fut_rows[1:]
                if len(r) > idx_close
                and r[idx_contract] == cid
                and (idx_sess < len(r) and r[idx_sess] == "盤後")
                and "/" not in r[idx_month]
                and parse_int(r[idx_close]) > 0
            ]

            total_oi = sum(parse_int(r[idx_oi]) for r in regular_rows)
            if cid == "TX":
                fut_res["txTotalOI"] = total_oi
                if regular_rows:
                    front = regular_rows[0]
                    c_val = parse_int(front[idx_close])
                    d_val = parse_int(front[idx_chg])
                    p_val = parse_float(front[idx_pct])
                    if p_val == 0.0 and (c_val - d_val) > 0:
                        p_val = round(d_val / (c_val - d_val) * 100.0, 2)
                    fut_res["txClose"] = c_val
                    fut_res["txChange"] = d_val
                    fut_res["txChangePct"] = round(p_val, 2)
                if night_rows:
                    latest_nd = max(norm_d(r[idx_date]) for r in night_rows)
                    n_front = [r for r in night_rows if norm_d(r[idx_date]) == latest_nd][0]
                    nc = parse_int(n_front[idx_close])
                    nd = parse_int(n_front[idx_chg])
                    np_val = parse_float(n_front[idx_pct])
                    if np_val == 0.0 and (nc - nd) > 0:
                        np_val = round(nd / (nc - nd) * 100.0, 2)
                    fut_res["txNightClose"] = nc
                    fut_res["txNightChange"] = nd
                    fut_res["txNightChangePct"] = round(np_val, 2)
            elif cid == "MTX":
                fut_res["mtxTotalOI"] = total_oi
            elif cid == "TMF":
                fut_res["tmfTotalOI"] = total_oi
                if regular_rows:
                    front = regular_rows[0]
                    c_val = parse_int(front[idx_close])
                    d_val = parse_int(front[idx_chg])
                    p_val = parse_float(front[idx_pct])
                    if p_val == 0.0 and (c_val - d_val) > 0:
                        p_val = round(d_val / (c_val - d_val) * 100.0, 2)
                    fut_res["tmfClose"] = c_val
                    fut_res["tmfChange"] = d_val
                    fut_res["tmfChangePct"] = round(p_val, 2)
                if night_rows:
                    latest_nd = max(norm_d(r[idx_date]) for r in night_rows)
                    n_front = [r for r in night_rows if norm_d(r[idx_date]) == latest_nd][0]
                    nc = parse_int(n_front[idx_close])
                    nd = parse_int(n_front[idx_chg])
                    np_val = parse_float(n_front[idx_pct])
                    if np_val == 0.0 and (nc - nd) > 0:
                        np_val = round(nd / (nc - nd) * 100.0, 2)
                    fut_res["tmfNightClose"] = nc
                    fut_res["tmfNightChange"] = nd
                    fut_res["tmfNightChangePct"] = round(np_val, 2)

    if fut_res["txClose"] == 0:
        daily_fut = get_json("https://openapi.taifex.com.tw/v1/DailyMarketReportFut", sleep_after=0.5)
        if isinstance(daily_fut, list):
            tx_rows = [
                r for r in daily_fut
                if str(r.get("Contract", "")).strip() == "TX"
                and "/" not in str(r.get("ContractMonth(Week)", ""))
            ]
            if tx_rows:
                front = tx_rows[0]
                close_p = parse_int(front.get("Close"))
                chg_p = parse_int(front.get("Change"))
                prev_p = close_p - chg_p
                fut_res["txClose"] = close_p
                fut_res["txChange"] = chg_p
                fut_res["txChangePct"] = round(chg_p / prev_p * 100.0, 2) if prev_p > 0 else 0.0

    if fut_res["mtxTotalOI"] > 0:
        retail_mtx_net = -(fut_res["foreignMtxOI"] + fut_res["trustMtxOI"] + fut_res["dealerMtxOI"])
        fut_res["retailMtxRatio"] = round(retail_mtx_net / fut_res["mtxTotalOI"] * 100.0, 2)
    if fut_res["tmfTotalOI"] > 0:
        retail_tmf_net = -(fut_res["foreignTmfOI"] + fut_res["trustTmfOI"] + fut_res["dealerTmfOI"])
        fut_res["retailTmfRatio"] = round(retail_tmf_net / fut_res["tmfTotalOI"] * 100.0, 2)

    pcr_rows = post_csv_rows(
        "https://www.taifex.com.tw/cht/3/pcRatioDown",
        {"queryStartDate": start_14d, "queryEndDate": slash_date},
    )
    if len(pcr_rows) >= 2:
        target_row = pcr_rows[-1]
        for r in pcr_rows[1:]:
            if r[0].replace("-", "/") == slash_date:
                target_row = r
                break
        if len(target_row) >= 7:
            fut_res["pcrRatio"] = round(parse_float(target_row[6], 100.0), 2)
    else:
        pcr_data = get_json("https://openapi.taifex.com.tw/v1/PutCallRatio", sleep_after=0.5)
        if isinstance(pcr_data, list) and pcr_data:
            latest_pcr = pcr_data[-1]
            fut_res["pcrRatio"] = round(parse_float(latest_pcr.get("PutCallRatio"), 100.0), 2)

    print(
        f"[INFO] TAIFEX: TX={fut_res['txClose']} ({fut_res['txChange']:+d}), "
        f"NightTX={fut_res['txNightClose']} ({fut_res['txNightChange']:+d}), "
        f"ForeignOI={fut_res['foreignTxOI']}, TrustOI={fut_res['trustTxOI']}, PCR={fut_res['pcrRatio']}%"
    )
    return fut_res, foreign_tx_oi_by_date


def fetch_yahoo_market_data():
    """從 Yahoo Finance 取得加權分時走勢與全球主要指數/匯率"""
    intraday_points = []
    twii = get_json(
        "https://query1.finance.yahoo.com/v8/finance/chart/%5ETWII",
        params={"interval": "5m", "range": "1d"},
        sleep_after=0.4,
    )
    if twii and twii.get("chart", {}).get("result"):
        res0 = twii["chart"]["result"][0]
        timestamps = res0.get("timestamp", [])
        closes = res0.get("indicators", {}).get("quote", [{}])[0].get("close", [])
        vols = res0.get("indicators", {}).get("quote", [{}])[0].get("volume", [])
        for ts, c, v in zip(timestamps, closes, vols):
            if c is not None:
                dt_str = datetime.fromtimestamp(ts, tz=TST).strftime("%H:%M")
                intraday_points.append({
                    "time": dt_str,
                    "price": round(float(c), 2),
                    "vol": int(v or 0),
                })

    global_symbols = [
        ("^DJI", "道瓊工業指數", "美股"),
        ("^IXIC", "那斯達克綜合", "美股"),
        ("^GSPC", "S&P 500 指數", "美股"),
        ("^SOX", "費城半導體", "美股"),
        ("TSM", "台積電 ADR", "ADR"),
        ("^N225", "日經 225", "亞股"),
        ("^KS11", "韓國綜合指數", "亞股"),
        ("^VIX", "VIX 恐慌指數", "波動率"),
        ("TWD=X", "美元 / 新台幣", "匯率"),
        ("JPY=X", "美元 / 日圓", "匯率"),
    ]
    global_markets = []
    for sym, label, cat in global_symbols:
        data = get_json(
            f"https://query1.finance.yahoo.com/v8/finance/chart/{sym}",
            params={"interval": "1d", "range": "5d"},
            sleep_after=0.3,
        )
        if not data or not data.get("chart", {}).get("result"):
            continue
        r0 = data["chart"]["result"][0]
        meta = r0.get("meta", {})
        closes = [round(float(x), 2) for x in r0.get("indicators", {}).get("quote", [{}])[0].get("close", []) if x is not None]
        if not closes:
            continue
        price = round(float(meta.get("regularMarketPrice", closes[-1])), 2)
        prev = round(float(meta.get("chartPreviousClose", closes[-2] if len(closes) >= 2 else price)), 2)
        chg = round(price - prev, 2)
        pct = round((chg / prev * 100.0), 2) if prev > 0 else 0.0
        global_markets.append({
            "symbol": sym,
            "name": label,
            "category": cat,
            "price": price,
            "change": chg,
            "changePct": pct,
            "sparkline": closes[-5:],
        })

    return intraday_points, global_markets


def ensure_30d_macro_series(db, date_str, margin, futures, foreign_tx_oi_by_date):
    """
    維護最近 35 個交易日的融資融券餘額與外資台指期未平倉紀錄，
    若不足 31 個交易日則自動向證交所回補歷史 MI_MARGN，並同步保存融券張數供備援使用。
    """
    series_map = {item["date"]: item for item in db.get("macroSeries", []) if item.get("date")}
    margin_date = margin.get("date") or date_str
    if margin.get("available") and margin.get("marginBalanceYi", 0) > 0:
        margin_row = series_map.setdefault(margin_date, {"date": margin_date})
        margin_row.update({
            "marginBalanceYi": margin["marginBalanceYi"],
            "marginChangeYi": margin["marginChangeYi"],
            "shortBalanceLots": parse_int(margin.get("shortBalanceLots", margin_row.get("shortBalanceLots", 0))),
            "shortChangeLots": parse_int(margin.get("shortChangeLots", margin_row.get("shortChangeLots", 0))),
        })
    today_row = series_map.setdefault(date_str, {"date": date_str})
    today_row["foreignTxOI"] = futures["foreignTxOI"]

    for d_key, oi_val in foreign_tx_oi_by_date.items():
        if d_key in series_map:
            series_map[d_key]["foreignTxOI"] = oi_val

    valid_margin_dates = {
        d for d, row in series_map.items() if parse_float(row.get("marginBalanceYi")) > 0
    }
    if len(valid_margin_dates) < 31:
        dt_cursor = datetime.strptime(date_str, "%Y-%m-%d")
        checked = 0
        while len(valid_margin_dates) < 31 and checked < 55:
            dt_cursor -= timedelta(days=1)
            checked += 1
            if dt_cursor.weekday() >= 5:
                continue
            d_str = dt_cursor.strftime("%Y-%m-%d")
            if d_str in valid_margin_dates:
                continue
            ymd_hist = dt_cursor.strftime("%Y%m%d")
            m_hist = fetch_twse_margin(ymd_hist)
            if m_hist.get("marginBalanceYi", 0) > 0:
                series_map[d_str] = {
                    "date": d_str,
                    "marginBalanceYi": m_hist["marginBalanceYi"],
                    "marginChangeYi": m_hist["marginChangeYi"],
                    "shortBalanceLots": parse_int(m_hist.get("shortBalanceLots")),
                    "shortChangeLots": parse_int(m_hist.get("shortChangeLots")),
                    "foreignTxOI": foreign_tx_oi_by_date.get(d_str, 0),
                }
                valid_margin_dates.add(d_str)
                print(f"[INFO] Backfilled margin for {d_str}: {m_hist['marginBalanceYi']} Yi")

    sorted_series = [series_map[d] for d in sorted(series_map.keys())[-35:]]
    prev_oi_rows = [m for m in sorted_series if m["date"] < date_str and m.get("foreignTxOI", 0) != 0]
    if prev_oi_rows and futures.get("foreignTxOI", 0) != 0:
        futures["foreignTxDiff"] = futures["foreignTxOI"] - prev_oi_rows[-1]["foreignTxOI"]
    return sorted_series


def _discover_gemini_models(api_key):
    """
    先向 Google API 查詢此金鑰目前真正可用的模型清單（支援 generateContent），
    徹底避免寫死模型名稱造成 404 NotFound。
    """
    headers = {"x-goog-api-key": api_key}
    discovered = []
    try:
        resp = SESSION.get(
            "https://generativelanguage.googleapis.com/v1beta/models",
            headers=headers,
            timeout=15,
        )
        if resp.status_code == 200:
            models = resp.json().get("models", [])
            for m in models:
                name = str(m.get("name", "")).replace("models/", "")
                methods = m.get("supportedGenerationMethods", [])
                if "generateContent" in methods and "gemini" in name.lower():
                    if not any(x in name.lower() for x in ("embedding", "vision", "image", "tts", "audio", "robotics", "computer-use")):
                        discovered.append(name)
            print(f"[INFO] Discovered live Gemini models: {discovered[:12]}")
        else:
            print(f"[WARN] ListModels returned HTTP {resp.status_code}: {resp.text[:200]}")
    except Exception as e:
        print(f"[WARN] ListModels failed: {e}")

    preferred_order = [
        "gemini-2.5-flash",
        "gemini-2.5-flash-lite",
        "gemini-2.0-flash",
        "gemini-flash-latest",
        "gemini-3-flash-preview",
        "gemini-2.0-flash-lite",
        "gemini-pro-latest",
    ]
    ordered = []
    for p in preferred_order:
        if p in discovered and p not in ordered:
            ordered.append(p)
    for d in discovered:
        if "flash" in d and d not in ordered:
            ordered.append(d)
    for d in discovered:
        if d not in ordered:
            ordered.append(d)

    return ordered if ordered else ["gemini-2.5-flash", "gemini-2.0-flash", "gemini-flash-latest"]


def _parse_gemini_response_text(raw_txt):
    """
    彈性解析 Gemini 回傳文字：支援標準 JSON、Markdown 包裹 JSON 與純文字自動分段。
    """
    cleaned = re.sub(r"^```(?:json)?\s*|\s*```$", "", raw_txt.strip())
    m = re.search(r"\{[\s\S]*\}", cleaned)
    if m:
        try:
            obj = json.loads(m.group(0))
            if isinstance(obj, dict):
                h = str(obj.get("headline") or obj.get("title") or obj.get("summary") or "").strip()
                s = str(obj.get("sectorFocus") or obj.get("sectors") or obj.get("focus") or "").strip()
                a = str(obj.get("actionPlan") or obj.get("advice") or obj.get("plan") or "").strip()
                if h and a:
                    return {"headline": h, "sectorFocus": s, "actionPlan": a}
                if a or h:
                    txt = a or h
                    return {"headline": txt[:42], "sectorFocus": s, "actionPlan": txt}
        except Exception:
            pass

    plain = re.sub(r'[\{\}\[\]"`]', "", cleaned).strip()
    if len(plain) >= 15:
        sentences = [seg.strip() for seg in re.split(r"[。\n]+", plain) if seg.strip()]
        headline = sentences[0][:42] if sentences else plain[:42]
        sector_focus = sentences[1][:75] if len(sentences) >= 3 else ""
        action_plan = "。".join(sentences[1:] if len(sentences) >= 2 else sentences)[:140] + "。"
        return {"headline": headline, "sectorFocus": sector_focus, "actionPlan": action_plan}

    return None


def _generate_gemini_daily_notes(date_str, context_payload):
    """
    若 GitHub Secrets 有設定 GEMINI_API_KEY，每日自動探索可用 Gemini 模型並生成盤後深度點評。
    針對 Gemini 2.5 系列關閉冗長思考 (thinkingBudget=0) 確保 2 秒內穩定輸出完整 JSON。
    """
    api_key = os.environ.get("GEMINI_API_KEY", "").strip()
    if not api_key:
        print("[INFO] GEMINI_API_KEY not set in environment; using built-in dynamic engine.")
        return None

    print(f"[INFO] GEMINI_API_KEY detected (length={len(api_key)}, prefix={api_key[:4]}...).")
    models_to_try = _discover_gemini_models(api_key)

    prompt = (
        f"你是專業台股籌碼與衍生性商品分析師。請根據以下 {date_str} 的官方盤後數據，"
        "撰寫給投資人的「明日注意事項」，必須緊扣今日實際數字、類股與指標股，不可寫空泛套話。"
        "請只輸出一個合法的 JSON 物件（不要加 markdown 標記），包含 3 個欄位："
        '{"headline": "一句話點出今日盤勢核心特徵與明日主軸（35字內）", '
        '"sectorFocus": "點名今日最強類股與外資/投信主要買賣超個股動向（55字內）", '
        '"actionPlan": "給出明日開盤具體觀察重點、強弱分界與風險提醒（65字內）"}。\n'
        f"今日數據：{json.dumps(context_payload, ensure_ascii=False)}"
    )

    headers = {
        "Content-Type": "application/json",
        "x-goog-api-key": api_key,
    }

    for model_name in models_to_try[:5]:
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{model_name}:generateContent"
        configs_to_try = []
        if "2.5" in model_name:
            configs_to_try.append({"temperature": 0.65, "maxOutputTokens": 1200, "thinkingConfig": {"thinkingBudget": 0}})
        configs_to_try.append({"temperature": 0.65, "maxOutputTokens": 2048})

        for gen_cfg in configs_to_try:
            body = {
                "contents": [{"parts": [{"text": prompt}]}],
                "generationConfig": gen_cfg,
            }
            try:
                resp = SESSION.post(url, headers=headers, json=body, timeout=45)
                if resp.status_code == 200:
                    resp_json = resp.json()
                    candidates = resp_json.get("candidates") or []
                    if candidates:
                        parts = candidates[0].get("content", {}).get("parts", [])
                        text_parts = [str(p.get("text", "")) for p in parts if not p.get("thought")]
                        if not text_parts:
                            text_parts = [str(p.get("text", "")) for p in parts]
                        raw_txt = "".join(text_parts).strip()
                        print(f"[INFO] Gemini ({model_name}) raw response ({len(raw_txt)} chars): {raw_txt[:160]}")
                        parsed = _parse_gemini_response_text(raw_txt)
                        if parsed:
                            parsed["model"] = model_name
                            print(f"[INFO] Successfully parsed AI daily notes via {model_name} for {date_str}!")
                            return parsed
                        else:
                            print(f"[WARN] Gemini ({model_name}) returned unparseable empty text.")
                else:
                    err_snippet = resp.text[:250].replace("\n", " ")
                    print(f"[WARN] Gemini API ({model_name}) returned HTTP {resp.status_code}: {err_snippet}")
                    if resp.status_code != 400:
                        break
            except Exception as e:
                print(f"[WARN] Gemini API ({model_name}) exception: {e}")

    print("[WARN] All Gemini models failed; falling back to built-in dynamic engine.")
    return None


def build_tomorrow_brief(
    date_str,
    taiex,
    inst,
    margin,
    futures,
    breadth,
    sectors,
    macro_series,
    global_markets,
    top_foreign_buy=None,
    top_foreign_sell=None,
    top_trust_buy=None,
    top_trust_sell=None,
):
    """
    依據當日大盤量價、三大法人、期貨日夜盤、散戶多空比、強弱類股、法人買賣超個股與融資變化，
    每日動態生成不重複的「明日注意事項」完整解析。
    """
    top_foreign_buy = top_foreign_buy or []
    top_foreign_sell = top_foreign_sell or []
    top_trust_buy = top_trust_buy or []
    top_trust_sell = top_trust_sell or []

    score = 0.0
    score += max(-25.0, min(25.0, taiex["changePct"] * 12.0))
    score += max(-30.0, min(30.0, inst["total"] * 0.10))
    score += max(-12.0, min(12.0, futures["foreignTxDiff"] / 500.0))
    score += max(-8.0, min(8.0, (futures["foreignTxOI"] + 60000) / 5000.0))

    night_pct = futures.get("tmfNightChangePct") or futures.get("txNightChangePct") or 0.0
    tsm = next((g for g in global_markets if g.get("symbol") == "TSM"), None)
    if night_pct != 0.0:
        score += max(-15.0, min(15.0, night_pct * 12.0))
    elif tsm:
        score += max(-12.0, min(12.0, tsm.get("changePct", 0.0) * 5.0))

    total_b = (breadth["adv"] + breadth["dec"]) or 1
    adv_ratio = breadth["adv"] / total_b
    score += (adv_ratio - 0.5) * 20.0

    final_score = int(round(max(-100, min(100, score))))
    if final_score >= 10:
        regime = "順風"
    elif final_score <= -10:
        regime = "逆風"
    else:
        regime = "盤整"

    mmdd = date_str[5:].replace("-", "/")
    chg_pts = taiex.get("change", 0.0)
    turnover = taiex.get("turnoverYi", 0.0)
    basis = round(futures["txClose"] - taiex["close"], 1) if futures.get("txClose", 0) > 0 else 0.0

    day_desc = f"加權{'收漲' if chg_pts >= 0 else '收跌'} {abs(chg_pts):.0f} 點（成交值 {turnover:,.0f} 億元）"

    night_chg = futures.get("tmfNightChange") or futures.get("txNightChange") or 0
    night_pct_val = futures.get("tmfNightChangePct") or futures.get("txNightChangePct") or 0.0
    if night_chg != 0:
        night_desc = f"夜盤{'續強' if night_chg > 0 else '拉回'} {night_chg:+d} 點（{night_pct_val:+.2f}%）"
    elif tsm and tsm.get("changePct", 0) != 0:
        night_desc = f"台積電 ADR {tsm.get('changePct', 0):+.2f}%"
    else:
        night_desc = f"期貨{'正價差' if basis >= 0 else '逆價差'} {basis:+.1f} 點"

    sorted_secs = sorted(sectors or [], key=lambda s: s.get("changePct", 0.0), reverse=True)
    top_secs = [s for s in sorted_secs if s.get("changePct", 0.0) > 0][:2]
    weak_secs = [s for s in reversed(sorted_secs) if s.get("changePct", 0.0) < 0][:2]

    top_sec_str = "、".join(f"{s['name']}({s['changePct']:+.2f}%)" for s in top_secs) if top_secs else "權值電子股"
    weak_sec_str = "、".join(f"{s['name']}({s['changePct']:+.2f}%)" for s in weak_secs) if weak_secs else "部分傳產族群"

    f_buy_names = "、".join(f"{s['name']}({s['foreignNet']:+,d}張)" for s in top_foreign_buy[:2]) if top_foreign_buy else "無"
    t_buy_names = "、".join(f"{s['name']}({s['trustNet']:+,d}張)" for s in top_trust_buy[:2]) if top_trust_buy else "無"
    f_sell_names = "、".join(f"{s['name']}({s['foreignNet']:+,d}張)" for s in top_foreign_sell[:2]) if top_foreign_sell else "無"

    prev_records = [m for m in macro_series if m["date"] < date_str and m.get("foreignTxOI", 0) != 0]
    prev_fut = prev_records[-1] if prev_records else None
    prev_date_short = prev_fut["date"][5:].replace("-", "/") if prev_fut else "前日"
    prev_oi = prev_fut["foreignTxOI"] if prev_fut else (futures["foreignTxOI"] - futures["foreignTxDiff"])
    oi_delta = futures["foreignTxOI"] - prev_oi

    if futures["foreignTxOI"] < 0:
        oi_action = "空單減少" if oi_delta >= 0 else "空單增加"
        oi_abs = abs(oi_delta)
        oi_good = oi_delta >= 0
    else:
        oi_action = "多單增加" if oi_delta >= 0 else "多單減少"
        oi_abs = abs(oi_delta)
        oi_good = oi_delta >= 0

    margin_date = margin.get("date") or date_str
    margin_mmdd = margin_date[5:].replace("-", "/")
    margin_valid = [
        m for m in macro_series
        if m["date"] <= margin_date and parse_float(m.get("marginBalanceYi")) > 0
    ]
    base_30 = margin_valid[-31] if len(margin_valid) >= 31 else (margin_valid[0] if margin_valid else None)
    if base_30 and base_30["date"] != margin_date:
        m30_start_short = base_30["date"][5:].replace("-", "/")
        m30_diff = round(margin["marginBalanceYi"] - base_30["marginBalanceYi"], 2)
        m30_count = len(margin_valid) - 1
    else:
        m30_start_short = margin_mmdd
        m30_diff = margin["marginChangeYi"]
        m30_count = 1

    ai_notes = _generate_gemini_daily_notes(
        date_str,
        {
            "taiex": taiex,
            "institutions": inst,
            "futures": {
                "foreignTxOI": futures["foreignTxOI"],
                "oiDelta": oi_delta,
                "nightChange": night_chg,
                "retailMtxRatio": futures.get("retailMtxRatio"),
                "retailTmfRatio": futures.get("retailTmfRatio"),
                "pcrRatio": futures.get("pcrRatio"),
            },
            "breadth": breadth,
            "margin": {"balance": margin["marginBalanceYi"], "dailyChange": margin["marginChangeYi"], "m30Diff": m30_diff},
            "topSectors": top_secs,
            "weakSectors": weak_secs,
            "topForeignBuy": top_foreign_buy[:3],
            "topTrustBuy": top_trust_buy[:3],
            "topForeignSell": top_foreign_sell[:3],
        },
    )

    breadth_weak = breadth["dec"] > breadth["adv"]
    if ai_notes:
        tactical_hint = f"{day_desc}、{night_desc} — {ai_notes['headline']}"
        sector_focus = ai_notes.get("sectorFocus") or f"資金聚焦 {top_sec_str}；外資買超 {f_buy_names}、投信買超 {t_buy_names}"
        action_plan = ai_notes["actionPlan"]
    else:
        if chg_pts >= 0 and breadth_weak:
            structure_tag = f"上漲 {breadth['adv']} 家、下跌 {breadth['dec']} 家（拉積盤／權值撐盤）"
        elif chg_pts >= 0 and not breadth_weak:
            structure_tag = f"上漲 {breadth['adv']} 家多於下跌 {breadth['dec']} 家（中小型股同步轉強）"
        elif chg_pts < 0 and breadth_weak:
            structure_tag = f"下跌 {breadth['dec']} 家居多（盤面賣壓擴散）"
        else:
            structure_tag = f"指數回檔但仍有 {breadth['adv']} 家收紅（個股抗跌輪動）"

        tactical_hint = f"{day_desc}、{night_desc}，{structure_tag}"

        sector_focus = (
            f"資金熱點集中於 {top_sec_str}（弱勢族群：{weak_sec_str}）；"
            f"外資買超指標 {f_buy_names}、投信加碼 {t_buy_names}，外資調節 {f_sell_names}"
        )

        retail_tmf = futures.get("retailTmfRatio", 0.0)
        pcr = futures.get("pcrRatio", 100.0)
        tips = []
        if chg_pts >= 0 and breadth_weak:
            tips.append(f"指數強於個股，若明日開高切勿盲目追價，觀察 {top_secs[0]['name'] if top_secs else '權值股'} 能否帶動漲家數回升")
        elif chg_pts >= 0 and not breadth_weak:
            tips.append(f"盤面呈現普漲結構，明日沿五日線偏多操作，留意 {top_secs[0]['name'] if top_secs else '主流族群'} 續航力")
        elif chg_pts < 0 and night_chg > 0:
            tips.append(f"日盤回檔但夜盤反彈 {night_chg:+d} 點，明日開盤先看能否站回今日開盤價與量能是否跟上")
        else:
            tips.append(f"短線空方佔優，明日開盤先觀望 {weak_secs[0]['name'] if weak_secs else '弱勢族群'} 止跌訊號，保留現金水位")

        if inst["foreign"] > 50 and oi_delta > 0:
            tips.append(f"外資現貨買超 {inst['foreign']:+.2f} 億且期貨空單減 {oi_abs:,d} 口，土洋偏多共振，逢回可留意法人買超股")
        elif inst["foreign"] > 0 and inst["trust"] < 0:
            tips.append(f"外資買超但投信調節 {inst['trust']:+.2f} 億（土洋對作），操作避開投信結帳賣壓股")
        elif inst["foreign"] < -50 and oi_delta < 0:
            tips.append(f"外資期現貨同步偏空（空單增 {oi_abs:,d} 口），反彈宜減碼勿急於抄底")
        else:
            tips.append(f"微台散戶多空比 {retail_tmf:+.1f}%、選擇權 P/C Ratio {pcr:.1f}%，留意盤中期現貨價差（{basis:+.1f} 點）變化")

        action_plan = "；".join(tips) + "。"

    brief = {
        "dateShort": mmdd,
        "score": final_score,
        "regime": regime,
        "tacticalHint": tactical_hint,
        "prevDateShort": prev_date_short,
        "oiAction": oi_action,
        "oiDeltaAbs": oi_abs,
        "oiGood": oi_good,
        "m30Count": m30_count,
        "m30StartShort": m30_start_short,
        "m30EndShort": margin_mmdd,
        "m30Diff": m30_diff,
        "sectorFocus": sector_focus,
        "actionPlan": action_plan,
        "aiPowered": bool(ai_notes),
        "aiModel": ai_notes.get("model", "") if isinstance(ai_notes, dict) else "",
    }
    return final_score, regime, tactical_hint, brief


def load_existing_data():
    if os.path.exists(DATA_FILE):
        try:
            with open(DATA_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    return {"latestDate": "", "updatedAt": "", "dates": [], "macroSeries": [], "history": {}, "globalMarkets": []}


def main():
    now_tst = datetime.now(TST)
    print(f"[START] TWStockRadar data sync at {now_tst.strftime('%Y-%m-%d %H:%M:%S')} TST")

    ymd, date_str, mi_data = find_latest_twse_mi_index(now_tst)
    if not mi_data:
        print("[ERROR] Unable to fetch TWSE MI_INDEX. Aborting without overwriting data.json.")
        return

    db = load_existing_data()
    industry_map = fetch_company_industry_map()
    parsed = parse_twse_mi_index(mi_data, industry_map)
    enrich_etf_close_prices(ymd, parsed["allClosePrices"])
    inst = fetch_twse_institutions(ymd, all_close_prices=parsed.get("allClosePrices"))
    fetch_twse_stock_institutions(ymd, parsed["stocks"], parsed.get("allClosePrices"), inst)
    margin = fetch_latest_available_twse_margin(ymd, db.get("macroSeries", []), db.get("history", {}))
    tpex = fetch_tpex_data(date_str)
    futures, foreign_tx_oi_by_date = fetch_taifex_data(date_str)
    intraday, global_markets = fetch_yahoo_market_data()

    liquid_stocks = [s for s in parsed["stocks"].values() if s["volumeLots"] >= 800]
    top_gainers = sorted(liquid_stocks, key=lambda x: x["changePct"], reverse=True)[:8]
    top_losers = sorted(liquid_stocks, key=lambda x: x["changePct"])[:8]
    top_foreign_buy = sorted(liquid_stocks, key=lambda x: x["foreignNet"], reverse=True)[:8]
    top_foreign_sell = sorted(liquid_stocks, key=lambda x: x["foreignNet"])[:8]
    top_trust_buy = sorted(liquid_stocks, key=lambda x: x["trustNet"], reverse=True)[:8]
    top_trust_sell = sorted(liquid_stocks, key=lambda x: x["trustNet"])[:8]

    macro_series = ensure_30d_macro_series(db, date_str, margin, futures, foreign_tx_oi_by_date)
    score, regime, ai_summary, tomorrow_brief = build_tomorrow_brief(
        date_str,
        parsed["taiex"],
        inst,
        margin,
        futures,
        parsed["breadth"],
        parsed["sectors"],
        macro_series,
        global_markets,
        top_foreign_buy=top_foreign_buy,
        top_foreign_sell=top_foreign_sell,
        top_trust_buy=top_trust_buy,
        top_trust_sell=top_trust_sell,
    )

    history = db.get("history", {})

    day_payload = {
        "date": date_str,
        "score": score,
        "regime": regime,
        "aiSummary": ai_summary,
        "tomorrowBrief": tomorrow_brief,
        "taiex": parsed["taiex"],
        "tpex": tpex,
        "institutions": inst,
        "margin": margin,
        "futures": futures,
        "breadth": parsed["breadth"],
        "sectors": parsed["sectors"],
        "intraday": intraday,
        "topGainers": top_gainers,
        "topLosers": top_losers,
        "topForeignBuy": top_foreign_buy,
        "topForeignSell": top_foreign_sell,
        "topTrustBuy": top_trust_buy,
        "topTrustSell": top_trust_sell,
        "stocks": parsed["stocks"],
    }

    history[date_str] = day_payload

    sorted_dates = sorted(history.keys(), reverse=True)[:MAX_HISTORY_DAYS]
    trimmed_history = {d: history[d] for d in sorted_dates}

    output = {
        "latestDate": sorted_dates[0],
        "updatedAt": now_tst.strftime("%Y-%m-%d %H:%M:%S CST"),
        "dates": sorted_dates,
        "macroSeries": macro_series,
        "globalMarkets": global_markets if global_markets else db.get("globalMarkets", []),
        "history": trimmed_history,
    }

    with open(DATA_FILE, "w", encoding="utf-8") as f:
        json.dump(output, f, ensure_ascii=False, separators=(",", ":"))

    print(f"[DONE] Saved {DATA_FILE} (latestDate={output['latestDate']}, macroDays={len(macro_series)}, stocks={len(parsed['stocks'])})")


if __name__ == "__main__":
    main()
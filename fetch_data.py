#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
台股雷達 TWStockRadar — 官方盤後數據自動抓取與整合腳本 (v12 修正headline句尾截斷與智慧標點收尾版)
資料來源：
1. 臺灣證券交易所 (TWSE OpenAPI / RWD JSON：含 BFI82U 全市場三大法人買賣金額統計 + T86 個股明細)
2. 證券櫃檯買賣中心 (TPEx OpenAPI / DailyTrade JSON)
3. 臺灣期貨交易所 (TAIFEX OpenAPI + 官方 CSV 雙軌備援，含台指期/小台/微台三大法人未平倉、散戶多空比、選擇權 P/C Ratio)
4. 公開全市場三大法人備援 (鉅亨網 cnyes / HiStock / 聚財網 Wearn — 僅於 BFI82U 異常或尚未更新時降級備援)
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


def describe_foreign_tx_oi_change(foreign_oi, oi_diff):
    """
    統一外資台指期未平倉單日增減的語意與方向：
    - foreign_oi: 今日未平倉淨口數 (負值代表淨空單)
    - oi_diff: 今日未平倉淨口數 - 前一交易日未平倉淨口數 (+代表偏多增倉/空單回補, -代表偏空增空/多單減碼)
    """
    oi_abs = abs(int(oi_diff))
    oi_good = int(oi_diff) >= 0
    if int(foreign_oi) < 0:
        oi_action = "空單減少" if oi_good else "空單增加"
    else:
        oi_action = "多單增加" if oi_good else "多單減少"
    return oi_action, oi_abs, oi_good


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

    all_securities = {}
    for t in tables:
        if "每日收盤行情" in t.get("title", ""):
            for r in t.get("data", []):
                s_code = str(r[0]).strip()
                s_name = str(r[1]).strip()
                if not s_code or not s_code.isalnum():
                    continue
                s_vol_shares = parse_float(r[2])
                s_turnover_ntd = parse_float(r[4])
                s_close = parse_float(r[8])
                if s_close <= 0:
                    continue
                s_sign = str(r[9])
                s_diff = apply_reported_sign(r[10], s_sign)
                s_prev = s_close - s_diff
                s_pct = round((s_diff / s_prev * 100.0), 2) if s_prev > 0 else 0.0
                s_sector = "ETF" if s_code.startswith("00") else industry_map.get(s_code, "其他業")
                all_securities[s_code] = {
                    "code": s_code,
                    "name": s_name,
                    "sector": s_sector,
                    "isEtf": s_code.startswith("00"),
                    "close": round(s_close, 2),
                    "change": round(s_diff, 2),
                    "changePct": s_pct,
                    "volumeLots": int(round(s_vol_shares / 1000.0)),
                    "turnoverYi": round(s_turnover_ntd / 1e8, 2),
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

    stock_turnover_yi = round(total_stock_turnover / 1e8, 2)
    return {
        "allClosePrices": all_close_prices,
        "taiex": {
            "close": taiex_close,
            "change": taiex_change,
            "changePct": taiex_pct,
            "turnoverYi": total_turnover_yi,
            "stockTurnoverYi": stock_turnover_yi,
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
    透過 MI_INDEX (type=0099P) 與 STOCK_DAY_ALL 補齊所有 00 開頭 ETF 收盤價。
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


def _contains_prompt_leak(text):
    """偵測模型提示詞、指令殘留或內部檢查字眼。"""
    if not text:
        return False
    patterns = [
        r"final check",
        r"no markdown",
        r"let's ensure",
        r"請只輸出一個合法的\s*json",
        r"不要加\s*markdown",
        r"ensure_ascii",
        r"```json",
        r"```",
        r"\bjson\b",
    ]
    lowered = str(text).lower()
    return any(re.search(pat, lowered, flags=re.I) for pat in patterns)


def _parse_twse_bfi_rows(json_obj):
    """
    解析 TWSE BFI82U 報表列，回傳各身分買賣差額與原始合計 (單位：元)。
    自動清除半形與全形空白，依 fields 動態定位「買賣差額」欄位，
    並要求外資（不含自營）、投信、自營商自行買賣、自營商避險等核心列皆成功解析才視為有效。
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

    candidate_blocks = []
    if isinstance(json_obj.get("data"), list) and json_obj["data"]:
        candidate_blocks.append((json_obj.get("fields", []), json_obj["data"]))
    if isinstance(json_obj.get("tables"), list):
        for tbl in json_obj["tables"]:
            if isinstance(tbl, dict) and isinstance(tbl.get("data"), list) and tbl["data"]:
                candidate_blocks.append((tbl.get("fields", []), tbl["data"]))

    if not candidate_blocks:
        return out

    seen_keys = set()
    for fields, rows in candidate_blocks:
        diff_idx = 3
        if isinstance(fields, list) and fields:
            for idx, col_name in enumerate(fields):
                if "買賣差額" in re.sub(r"\s+", "", str(col_name)):
                    diff_idx = idx
                    break
        for r in rows:
            if not r or len(r) <= diff_idx:
                continue
            name = re.sub(r"\s+", "", str(r[0]))
            raw_ntd = parse_float(r[diff_idx])
            if "外資及陸資(不含外資自營商)" in name or "外資及陸資（不含外資自營商）" in name:
                out["foreignMain"] = raw_ntd
                seen_keys.add("foreignMain")
            elif "外資自營商" in name:
                out["foreignDealer"] = raw_ntd
                seen_keys.add("foreignDealer")
            elif name == "投信" or (
                "投信" in name
                and "合計" not in name
                and "外資" not in name
                and "自營" not in name
            ):
                if "trust" in seen_keys and out["trust"] != raw_ntd:
                    print(f"[WARN] BFI82U duplicate trust row '{name}': {out['trust']:,.0f} -> {raw_ntd:,.0f}")
                out["trust"] = raw_ntd
                seen_keys.add("trust")
            elif "自營商(自行買賣)" in name or "自營商（自行買賣）" in name:
                out["dealerSelf"] = raw_ntd
                seen_keys.add("dealerSelf")
            elif "自營商(避險)" in name or "自營商（避險）" in name:
                out["dealerHedge"] = raw_ntd
                seen_keys.add("dealerHedge")
            elif name == "合計" or ("合計" in name and "外資" not in name and "自營" not in name and "三大法人" not in name):
                out["rawTotal"] = raw_ntd
                seen_keys.add("rawTotal")

    required_keys = {"foreignMain", "trust", "dealerSelf", "dealerHedge"}
    out["ok"] = required_keys.issubset(seen_keys)
    if not out["ok"] and seen_keys:
        missing = sorted(required_keys - seen_keys)
        print(f"[WARN] TWSE BFI82U missing required rows {missing}; treating parse as incomplete.")
    return out


def _fetch_t86_table(ymd):
    """抓取證交所個股三大法人買賣超日報 (T86)，回傳 (fields, rows) 供後續共用避免重複請求。"""
    url = "https://www.twse.com.tw/rwd/zh/fund/T86"
    data = get_json(url, params={"response": "json", "date": ymd, "selectType": "ALL"}, sleep_after=0.8)
    return _extract_twse_fields_and_rows(data)


def _pick_first_numeric(row_dict, keys):
    for k in keys:
        if k in row_dict and row_dict[k] is not None and str(row_dict[k]).strip() not in ("", "--", "---"):
            return parse_float(row_dict[k]), True
    return 0.0, False


def _fetch_cnyes_institutions(ymd):
    """【全市場三法人備援 A】鉅亨網全市場三大法人買賣超 (回傳單位：億元，含外資、投信、自營商)"""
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

        f_raw, has_f = _pick_first_numeric(row, ("foreignNetBuySell", "qfiiNetBuySell", "foreignNet", "foreign"))
        if not has_f and ("foreignBuy" in row or "qfiiBuy" in row):
            fb, _ = _pick_first_numeric(row, ("foreignBuy", "qfiiBuy"))
            fs, _ = _pick_first_numeric(row, ("foreignSell", "qfiiSell"))
            f_raw = fb - fs

        t_raw, has_t = _pick_first_numeric(row, ("investTrustNetBuySell", "itcNetBuySell", "trustNet", "trust"))
        if not has_t and ("investTrustBuy" in row or "itcBuy" in row):
            tb, _ = _pick_first_numeric(row, ("investTrustBuy", "itcBuy"))
            ts, _ = _pick_first_numeric(row, ("investTrustSell", "itcSell"))
            t_raw = tb - ts

        d_raw, has_d = _pick_first_numeric(row, ("dealerNetBuySell", "dealerNet", "dealer"))
        if not has_d and "dealerBuy" in row:
            db, _ = _pick_first_numeric(row, ("dealerBuy",))
            ds, _ = _pick_first_numeric(row, ("dealerSell",))
            d_raw = db - ds

        tot_raw, has_tot = _pick_first_numeric(row, ("totalNetBuySell", "totalNet", "total"))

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
        raw_sum = tot_raw if (has_tot and tot_raw != 0.0) else (f_raw + t_raw + d_raw)
        tot_yi = round(raw_sum / scale, 2)
        if any(x != 0.0 for x in (f_yi, t_yi, d_yi)):
            return {"foreign": f_yi, "trust": t_yi, "dealer": d_yi, "total": tot_yi, "source": "cnyes"}
    return None


def _fetch_histock_institutions(ymd):
    """【全市場三法人備援 B】HiStock 嗨投資全市場三大法人買賣超 (回傳單位：億元)"""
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
            if len(cells) >= 5 and (cells[0].startswith(date_slash) or cells[0].startswith(date_md)):
                f_yi = round(parse_float(cells[1]), 2)
                t_yi = round(parse_float(cells[2]), 2)
                d_yi = round(parse_float(cells[3]), 2)
                raw_tot = parse_float(cells[4])
                tot_yi = round(raw_tot, 2) if cells[4] not in ("", "--", "---") else round(f_yi + t_yi + d_yi, 2)
                if any(x != 0.0 for x in (f_yi, t_yi, d_yi)):
                    return {"foreign": f_yi, "trust": t_yi, "dealer": d_yi, "total": tot_yi, "source": "HiStock"}
    except Exception as e:
        print(f"[WARN] HiStock institutions lookup failed ({ymd}): {e}")
    return None


def fetch_wearn_institutions(ymd):
    """【全市場三法人備援 C】讀取聚財網三大法人日表 (Big5/CP950 解碼，回傳單位：億元)"""
    dt_obj = datetime.strptime(ymd, "%Y%m%d")
    roc_date = f"{dt_obj.year - 1911}/{dt_obj.month:02d}/{dt_obj.day:02d}"
    url = "https://stock.wearn.com/fundthree.asp"
    try:
        resp = SESSION.get(url, headers={"Referer": "https://stock.wearn.com/"}, timeout=15, verify=False)
        if resp.status_code != 200 or not resp.content:
            return None
        page_text = resp.content.decode("cp950", errors="replace")
        for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", page_text, flags=re.S | re.I):
            cells = [
                re.sub(r"\s+", "", html.unescape(re.sub(r"<[^>]+>", "", cell)))
                for cell in re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", tr, flags=re.S | re.I)
            ]
            if len(cells) >= 5 and cells[0].startswith(roc_date):
                t_raw = parse_float(cells[1])
                d_raw = parse_float(cells[2])
                f_raw = parse_float(cells[3])
                tot_raw = parse_float(cells[4])
                scale = 1e8 if max(abs(t_raw), abs(d_raw), abs(f_raw), abs(tot_raw)) > 1e6 else 1.0
                t_yi = round(t_raw / scale, 2)
                d_yi = round(d_raw / scale, 2)
                f_yi = round(f_raw / scale, 2)
                raw_sum = tot_raw if cells[4] not in ("", "--", "---") else (f_raw + t_raw + d_raw)
                tot_yi = round(raw_sum / scale, 2)
                if any(x != 0.0 for x in (f_yi, t_yi, d_yi)):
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
    抓取集中市場三大法人買賣金額統計：
    1. 第一順位（官方完整全市場口徑）：證交所 BFI82U 已包含一般交易、盤後定價、鉅額交易與零股交易，
       不再重複累加 BFIAUU 或 TWT44U-T86 差額。先以原始「元」加總再除以 1e8，避免 0.01 億四捨五入誤差。
    2. 第二順位（備援降級）：僅在 BFI82U 多次重試仍未更新或異常時，改用鉅亨網 / HiStock / 聚財網全市場彙總，
       並標註資料來源與日期，避免混用不同口徑計算合計。
    """
    formatted_date = f"{ymd[:4]}-{ymd[4:6]}-{ymd[6:8]}" if len(ymd) == 8 else ymd
    res = {
        "date": formatted_date,
        "dataSource": "init",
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

    reg = {"ok": False}
    for attempt in range(2):
        reg_data = get_json(
            "https://www.twse.com.tw/rwd/zh/fund/BFI82U",
            params={"response": "json", "dayDate": ymd, "type": "day"},
            retries=2,
            sleep_after=0.9,
        )
        reg = _parse_twse_bfi_rows(reg_data)
        if reg["ok"]:
            print(
                f"[DEBUG] BFI82U raw NTD ({ymd}): foreignMain={reg['foreignMain']:,.0f}, "
                f"foreignDealer={reg['foreignDealer']:,.0f}, trust={reg['trust']:,.0f}, "
                f"dealerSelf={reg['dealerSelf']:,.0f}, dealerHedge={reg['dealerHedge']:,.0f}, "
                f"rawTotal={reg['rawTotal']:,.0f}"
            )
            break
        time.sleep(1.0)

    t86_fields, t86_rows = _fetch_t86_table(ymd)
    res["_t86Fields"] = t86_fields
    res["_t86Rows"] = t86_rows

    if reg["ok"]:
        total_foreign = reg["foreignMain"] + reg["foreignDealer"]
        total_trust = reg["trust"]
        total_dealer = reg["dealerSelf"] + reg["dealerHedge"]
        calculated_total_ntd = total_foreign + total_trust + total_dealer

        raw_total_ntd = reg["rawTotal"]
        if raw_total_ntd != 0.0:
            diff_ntd = abs(raw_total_ntd - calculated_total_ntd)
            if diff_ntd > 1_000_000:
                print(
                    f"[WARN] Institutional total mismatch on {formatted_date}: "
                    f"rawTotal={raw_total_ntd:,.0f} vs sum={calculated_total_ntd:,.0f} "
                    f"(diff={raw_total_ntd - calculated_total_ntd:+,.0f} NTD); keeping official BFI82U rawTotal."
                )
        else:
            raw_total_ntd = calculated_total_ntd

        res["foreignMain"] = round(reg["foreignMain"] / 1e8, 2)
        res["foreignDealer"] = round(reg["foreignDealer"] / 1e8, 2)
        res["foreign"] = round(total_foreign / 1e8, 2)
        res["trust"] = round(total_trust / 1e8, 2)
        res["dealerSelf"] = round(reg["dealerSelf"] / 1e8, 2)
        res["dealerHedge"] = round(reg["dealerHedge"] / 1e8, 2)
        res["dealer"] = round(total_dealer / 1e8, 2)
        res["total"] = round(raw_total_ntd / 1e8, 2)
        res["dataSource"] = "TWSE_BFI82U"
        res["_reconcileSource"] = "TWSE_BFI82U"
    else:
        pub_inst = _fetch_public_full_market_institutions(ymd)
        if pub_inst:
            f_val = round(parse_float(pub_inst["foreign"]), 2)
            t_val = round(parse_float(pub_inst["trust"]), 2)
            d_val = round(parse_float(pub_inst["dealer"]), 2)
            tot_val = round(parse_float(pub_inst.get("total", f_val + t_val + d_val)), 2)
            res["foreign"] = f_val
            res["foreignMain"] = f_val
            res["trust"] = t_val
            res["dealer"] = d_val
            res["dealerSelf"] = d_val
            res["total"] = tot_val
            res["dataSource"] = f"Fallback_{pub_inst['source']}"
            res["_reconcileSource"] = f"Fallback_{pub_inst['source']}"
            print(f"[WARN] TWSE BFI82U unavailable for {ymd}; recovered via {res['_reconcileSource']}.")
        else:
            res["dataSource"] = "Unavailable_SafeZero"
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
    取得最新已公布的集中市場融資融券報告
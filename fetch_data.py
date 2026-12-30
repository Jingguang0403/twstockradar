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


_LEGACY_TLS_HOSTS = (
    "www.twse.com.tw",
    "openapi.twse.com.tw",
    "www.tpex.org.tw",
    "www.taifex.com.tw",
    "openapi.taifex.com.tw",
    "histock.tw",
    "stock.wearn.com",
)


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
for _host in _LEGACY_TLS_HOSTS:
    SESSION.mount(f"https://{_host}", LegacySSLAdapter())
SESSION.headers.update({
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "zh-TW,zh;q=0.9,en-US;q=0.8,en;q=0.7",
})


def _should_verify_tls(url):
    return not any(host in str(url) for host in _LEGACY_TLS_HOSTS)


def get_json(url, params=None, headers=None, retries=3, sleep_after=1.0):
    verify_tls = _should_verify_tls(url)
    for attempt in range(retries):
        try:
            resp = SESSION.get(url, params=params, headers=headers, timeout=20, verify=verify_tls)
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
    sign_text = html.unescape(re.sub(r"<[^>]+>", "", str(sign_raw or ""))).strip()
    negative = any(mark in sign_text for mark in ("-", "−", "－", "負", "▼", "跌"))
    positive = any(mark in sign_text for mark in ("+", "正", "▲", "漲"))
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
    """往回搜尋最近一個有收盤資料的交易日 (最多回溯 20 天以涵蓋春節長假)"""
    for offset in range(20):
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

    stock_turnover_yi = round(total_stock_turnover / 1e8, 2)
    return {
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


def fetch_twse_institutions(ymd):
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


def fetch_twse_stock_institutions(ymd, stocks, inst_summary=None):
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
        "instAvailable": False,
    }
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

    target_tpex_date = tpex_res["date"] if tpex_res["valid"] and tpex_res["date"] else date_str
    target_tpex_dt = datetime.strptime(target_tpex_date, "%Y-%m-%d")
    target_roc_date = f"{target_tpex_dt.year - 1911:03d}{target_tpex_dt.month:02d}{target_tpex_dt.day:02d}"

    mkt_list = get_json("https://www.tpex.org.tw/openapi/v1/tpex_mainboard_daily_close_quotes", sleep_after=0.5)
    if isinstance(mkt_list, list) and mkt_list:
        day_rows = [
            r for r in mkt_list
            if str(r.get("Date", "")).strip() == target_roc_date
        ]
        if not day_rows and target_roc_date != tpex_roc_date:
            day_rows = [
                r for r in mkt_list
                if str(r.get("Date", "")).strip() == tpex_roc_date
            ]
        total_amt = sum(parse_float(r.get("TransactionAmount")) for r in day_rows)
        if total_amt > 0:
            tpex_res["turnoverYi"] = round(total_amt / 1e8, 2)

    tpex_inst_list = get_json("https://www.tpex.org.tw/openapi/v1/tpex_3insti_summary", sleep_after=0.6)
    if isinstance(tpex_inst_list, list) and tpex_inst_list:
        f_total, f_main, f_dlr = None, 0.0, 0.0
        d_total, d_self, d_hedge = None, 0.0, 0.0
        inst_roc_date = target_roc_date
        if not any(isinstance(i, dict) and str(i.get("Date", "")).strip() == inst_roc_date for i in tpex_inst_list):
            inst_roc_date = tpex_roc_date
        inst_matched = False
        for item in tpex_inst_list:
            if not isinstance(item, dict):
                continue
            if str(item.get("Date", "")).strip() != inst_roc_date:
                continue
            inst_matched = True
            raw_name, raw_ntd = _extract_name_and_diff_from_dict(item)
            name = re.sub(r"\s+", "", raw_name)
            net_yi = round(raw_ntd / 1e8, 2)
            if "外資及陸資" in name and "合計" in name:
                f_total = net_yi
            elif "外資及陸資(不含" in name or "外資及陸資（不含" in name:
                f_main = net_yi
            elif "外資自營商" in name:
                f_dlr = net_yi
            elif name == "投信" or ("投信" in name and "合計" not in name):
                tpex_res["trust"] = net_yi
            elif "自營商" in name and "合計" in name:
                d_total = net_yi
            elif "自營商(自行" in name or "自營商（自行" in name:
                d_self = net_yi
            elif "自營商(避險" in name or "自營商（避險" in name:
                d_hedge = net_yi
            elif "三大法人合計" in name or name == "合計":
                tpex_res["instTotal"] = net_yi

        tpex_res["foreign"] = f_total if f_total is not None else round(f_main + f_dlr, 2)
        tpex_res["dealer"] = d_total if d_total is not None else round(d_self + d_hedge, 2)
        tpex_res["instAvailable"] = inst_matched

    if tpex_res["instTotal"] == 0.0 and (
        tpex_res["foreign"] != 0.0 or tpex_res["trust"] != 0.0 or tpex_res["dealer"] != 0.0
    ):
        tpex_res["instTotal"] = round(tpex_res["foreign"] + tpex_res["trust"] + tpex_res["dealer"], 2)

    print(
        f"[INFO] TPEx: close={tpex_res['close']}, foreign={tpex_res['foreign']}, "
        f"trust={tpex_res['trust']}, dealer={tpex_res['dealer']}, instTotal={tpex_res['instTotal']} Yi"
    )
    return tpex_res


def _resolve_active_front_contract(fut_rows, date_str, cid, idx_date, idx_contract, idx_month, idx_close, idx_chg, idx_pct, idx_sess):
    """
    解析近月活躍合約日盤收盤與漲跌（修正每月第 3 個星期三結算日換月時，舊合約收盤價為 '-' 或跨合約相減導致漲跌失真的問題）：
    1. 過濾出當日一般交易時段、非跨月價差單、且收盤價 > 0 的合約，並依到期月份升冪排列取最近月合約。
    2. 比對同一到期月份合約在前一交易日一般盤的收盤價；若期交所報表漲跌欄出現異常/跨合約跳空，改以同合約同月收盤價差計算。
    """
    def norm_d(s):
        ps = s.replace("/", "-").split("-")
        return f"{int(ps[0]):04d}-{int(ps[1]):02d}-{int(ps[2]):02d}" if len(ps) == 3 else s

    regular_all = [
        r for r in fut_rows[1:]
        if len(r) > idx_close
        and r[idx_contract] == cid
        and (idx_sess >= len(r) or r[idx_sess] in ("一般", ""))
        and "/" not in r[idx_month]
        and parse_int(r[idx_close]) > 0
    ]
    today_rows = [r for r in regular_all if norm_d(r[idx_date]) == date_str]
    if not today_rows:
        return 0, 0, 0.0, ""

    today_rows.sort(key=lambda r: r[idx_month].strip())
    front = today_rows[0]
    front_month = front[idx_month].strip()
    c_val = parse_int(front[idx_close])
    d_val = parse_int(front[idx_chg])
    p_val = parse_float(front[idx_pct])

    same_month_prev = [
        r for r in regular_all
        if norm_d(r[idx_date]) < date_str and r[idx_month].strip() == front_month
    ]
    if same_month_prev:
        same_month_prev.sort(key=lambda r: norm_d(r[idx_date]))
        prev_close = parse_int(same_month_prev[-1][idx_close])
        if prev_close > 0:
            expected_diff = c_val - prev_close
            if d_val == 0 and expected_diff != 0:
                d_val = expected_diff
                p_val = round(d_val / prev_close * 100.0, 2)
            elif abs(d_val - expected_diff) > 400 and prev_close > 0 and abs(expected_diff) < c_val * 0.12:
                print(
                    f"[WARN] {cid} ({front_month}) reported change {d_val:+d} diverges sharply from same-month diff "
                    f"{expected_diff:+d} (prev={prev_close}, curr={c_val}); correcting to same-month diff."
                )
                d_val = expected_diff
                p_val = round(d_val / prev_close * 100.0, 2)

    if p_val == 0.0 and (c_val - d_val) > 0:
        p_val = round(d_val / (c_val - d_val) * 100.0, 2)

    return c_val, d_val, round(p_val, 2), front_month


def fetch_taifex_data(date_str):
    """
    抓取期交所三大法人期貨未平倉、台指期/微台日盤與夜盤(盤後)行情、小台/微台散戶多空比與選擇權 P/C Ratio
    """
    dt_curr = datetime.strptime(date_str, "%Y-%m-%d")
    slash_date = dt_curr.strftime("%Y/%m/%d")
    prev_1d = (dt_curr - timedelta(days=5)).strftime("%Y/%m/%d")
    next_1d = (dt_curr + timedelta(days=4)).strftime("%Y/%m/%d")
    start_14d = (dt_curr - timedelta(days=14)).strftime("%Y/%m/%d")
    start_55d = (dt_curr - timedelta(days=55)).strftime("%Y/%m/%d")

    is_third_wednesday = (dt_curr.weekday() == 2 and 15 <= dt_curr.day <= 21)

    fut_res = {
        "date": date_str,
        "dayDate": date_str,
        "txContractMonth": "",
        "txNightContractMonth": "",
        "txClose": 0,
        "txChange": 0,
        "txChangePct": 0.0,
        "isSettlementDay": is_third_wednesday,
        "nextFrontContractMonth": "",
        "txNightDate": "",
        "txNightSessionLabel": "",
        "txNightIsPriorSession": False,
        "txNightClose": 0,
        "txNightChange": 0,
        "txNightChangePct": 0.0,
        "tmfContractMonth": "",
        "tmfNightContractMonth": "",
        "tmfClose": 0,
        "tmfChange": 0,
        "tmfChangePct": 0.0,
        "tmfNightDate": "",
        "tmfNightClose": 0,
        "tmfNightChange": 0,
        "tmfNightChangePct": 0.0,
        "txTotalOI": 0,
        "mtxTotalOI": 0,
        "tmfTotalOI": 0,
        "oiAvailable": False,
        "foreignTxOI": 0,
        "foreignTxDiff": 0,
        "foreignTxOiAction": "",
        "foreignTxOiDeltaAbs": 0,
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

    oi_rows = post_csv_rows(
        "https://www.taifex.com.tw/cht/3/futContractsDateDown",
        {"queryStartDate": start_55d, "queryEndDate": slash_date, "commodityId": ""},
    )
    foreign_tx_oi_by_date = {}
    trust_tx_oi_by_date = {}
    dealer_tx_oi_by_date = {}
    has_today_tx_oi = False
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
                        has_today_tx_oi = True
                    elif "投信" in identity:
                        fut_res["trustTxOI"] = net_oi
                    elif "自營商" in identity:
                        fut_res["dealerTxOI"] = net_oi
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

        fut_res["oiAvailable"] = has_today_tx_oi
        prev_tx_dates = sorted(d for d in foreign_tx_oi_by_date if d < date_str)
        if has_today_tx_oi and prev_tx_dates:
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
        elif not has_today_tx_oi:
            print(f"[WARN] TAIFEX institutional OI for {date_str} not yet published in CSV.")
    else:
        oi_data = get_json(
            "https://openapi.taifex.com.tw/v1/MarketDataOfMajorInstitutionalTradersDetailsOfFuturesContractsBytheDate",
            sleep_after=0.6,
        )
        if isinstance(oi_data, list):
            ymd_compact = dt_curr.strftime("%Y%m%d")
            for r in oi_data:
                row_d = re.sub(r"\D", "", str(r.get("Date", "")))
                if row_d and row_d != ymd_compact:
                    continue
                code = str(r.get("ContractCode", "")).strip()
                identity = str(r.get("Item", "")).strip()
                net_oi = parse_int(r.get("OpenInterestNetVolume"))
                net_diff = parse_int(r.get("TradingNetVolume"))
                if code == "TX":
                    if "外資" in identity:
                        fut_res["foreignTxOI"] = net_oi
                        fut_res["foreignTxDiff"] = net_diff
                        fut_res["oiAvailable"] = True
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

    oi_action, oi_abs, _ = describe_foreign_tx_oi_change(fut_res["foreignTxOI"], fut_res["foreignTxDiff"])
    fut_res["foreignTxOiAction"] = oi_action
    fut_res["foreignTxOiDeltaAbs"] = oi_abs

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
            idx_vol = next((i for i, h in enumerate(headers) if "成交量" in h and "價差" not in h), 9)
            idx_oi = next((i for i, h in enumerate(headers) if "未沖銷契約數" in h), 11)
            idx_sess = next((i for i, h in enumerate(headers) if "交易時段" in h), len(headers) - 1)

            def norm_d(s):
                ps = s.replace("/", "-").split("-")
                return f"{int(ps[0]):04d}-{int(ps[1]):02d}-{int(ps[2]):02d}" if len(ps) == 3 else s

            regular_oi_rows = [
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
                and (idx_vol >= len(r) or parse_int(r[idx_vol]) > 0)
            ]

            total_oi = sum(parse_int(r[idx_oi]) for r in regular_oi_rows)
            if cid == "TX":
                fut_res["txTotalOI"] = total_oi
                c_val, d_val, p_val, f_month = _resolve_active_front_contract(
                    fut_rows, date_str, cid, idx_date, idx_contract, idx_month, idx_close, idx_chg, idx_pct, idx_sess
                )
                fut_res["txContractMonth"] = f_month
                fut_res["txClose"] = c_val
                fut_res["txChange"] = d_val
                fut_res["txChangePct"] = p_val
                if is_third_wednesday and f_month == dt_curr.strftime("%Y%m"):
                    fut_res["isSettlementDay"] = True
                    today_months = sorted({
                        r[idx_month].strip() for r in regular_oi_rows
                        if r[idx_month].strip() > f_month
                    })
                    if today_months:
                        fut_res["nextFrontContractMonth"] = today_months[0]

                if night_rows:
                    post_close_dates = sorted({norm_d(r[idx_date]) for r in night_rows if norm_d(r[idx_date]) > date_str})
                    prior_dates = sorted({norm_d(r[idx_date]) for r in night_rows if norm_d(r[idx_date]) <= date_str})
                    latest_nd = post_close_dates[0] if post_close_dates else (prior_dates[-1] if prior_dates else "")
                    n_candidates = sorted(
                        [r for r in night_rows if norm_d(r[idx_date]) == latest_nd],
                        key=lambda r: (
                            -(parse_int(r[idx_vol]) if idx_vol < len(r) else 0),
                            r[idx_month].strip(),
                        ),
                    )
                    n_front = n_candidates[0]
                    nc = parse_int(n_front[idx_close])
                    nd = parse_int(n_front[idx_chg])
                    np_val = parse_float(n_front[idx_pct])
                    if np_val == 0.0 and (nc - nd) > 0:
                        np_val = round(nd / (nc - nd) * 100.0, 2)
                    if c_val <= 0 or abs(nc - c_val) / float(c_val) <= 0.15:
                        fut_res["txNightDate"] = latest_nd
                        try:
                            _nd_dt = datetime.strptime(latest_nd, "%Y-%m-%d")
                            _prev_d = (_nd_dt - timedelta(days=1)).strftime("%m/%d")
                            _is_prior = latest_nd <= date_str
                            fut_res["txNightIsPriorSession"] = _is_prior
                            fut_res["txNightSessionLabel"] = (
                                f"至 {latest_nd[5:].replace('-', '/')} 05:00 收盤（前一晚 {_prev_d} 盤後夜盤）"
                                if _is_prior
                                else f"至 {latest_nd[5:].replace('-', '/')} 05:00 收盤（{date_str[5:].replace('-', '/')} 盤後夜盤）"
                            )
                        except Exception:
                            fut_res["txNightIsPriorSession"] = latest_nd <= date_str
                            fut_res["txNightSessionLabel"] = f"至 {latest_nd[5:].replace('-', '/')} 05:00 收盤（盤後夜盤）"
                        fut_res["txNightContractMonth"] = n_front[idx_month].strip()
                        fut_res["txNightClose"] = nc
                        fut_res["txNightChange"] = nd
                        fut_res["txNightChangePct"] = round(np_val, 2)
                    else:
                        print(f"[WARN] Ignored outlier TX night close {nc} vs day close {c_val}")
            elif cid == "MTX":
                fut_res["mtxTotalOI"] = total_oi
            elif cid == "TMF":
                fut_res["tmfTotalOI"] = total_oi
                c_val, d_val, p_val, tmf_month = _resolve_active_front_contract(
                    fut_rows, date_str, cid, idx_date, idx_contract, idx_month, idx_close, idx_chg, idx_pct, idx_sess
                )
                fut_res["tmfContractMonth"] = tmf_month
                fut_res["tmfClose"] = c_val
                fut_res["tmfChange"] = d_val
                fut_res["tmfChangePct"] = p_val

                if night_rows:
                    post_close_dates = sorted({norm_d(r[idx_date]) for r in night_rows if norm_d(r[idx_date]) > date_str})
                    prior_dates = sorted({norm_d(r[idx_date]) for r in night_rows if norm_d(r[idx_date]) <= date_str})
                    latest_nd = post_close_dates[0] if post_close_dates else (prior_dates[-1] if prior_dates else "")
                    n_candidates = sorted(
                        [r for r in night_rows if norm_d(r[idx_date]) == latest_nd],
                        key=lambda r: (
                            -(parse_int(r[idx_vol]) if idx_vol < len(r) else 0),
                            r[idx_month].strip(),
                        ),
                    )
                    n_front = n_candidates[0]
                    nc = parse_int(n_front[idx_close])
                    nd = parse_int(n_front[idx_chg])
                    np_val = parse_float(n_front[idx_pct])
                    if np_val == 0.0 and (nc - nd) > 0:
                        np_val = round(nd / (nc - nd) * 100.0, 2)
                    if c_val <= 0 or abs(nc - c_val) / float(c_val) <= 0.15:
                        fut_res["tmfNightDate"] = latest_nd
                        fut_res["tmfNightContractMonth"] = n_front[idx_month].strip()
                        fut_res["tmfNightClose"] = nc
                        fut_res["tmfNightChange"] = nd
                        fut_res["tmfNightChangePct"] = round(np_val, 2)
                    else:
                        print(f"[WARN] Ignored outlier TMF night close {nc} vs day close {c_val}")

    if fut_res["txClose"] == 0:
        daily_fut = get_json("https://openapi.taifex.com.tw/v1/DailyMarketReportFut", sleep_after=0.5)
        if isinstance(daily_fut, list):
            tx_rows = [
                r for r in daily_fut
                if str(r.get("Contract", "")).strip() == "TX"
                and "/" not in str(r.get("ContractMonth(Week)", ""))
                and parse_int(r.get("Close")) > 0
            ]
            tx_rows.sort(key=lambda r: str(r.get("ContractMonth(Week)", "")).strip())
            if tx_rows:
                front = tx_rows[0]
                close_p = parse_int(front.get("Close"))
                chg_p = parse_int(front.get("Change"))
                prev_p = close_p - chg_p
                fut_res["txContractMonth"] = str(front.get("ContractMonth(Week)", "")).strip()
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
        f"[INFO] TAIFEX: TX({fut_res['txContractMonth']})={fut_res['txClose']} ({fut_res['txChange']:+d}, {fut_res['txChangePct']:+.2f}%), "
        f"NightTX[{fut_res['txNightDate']}]={fut_res['txNightClose']} ({fut_res['txNightChange']:+d}), "
        f"ForeignOI={fut_res['foreignTxOI']} ({fut_res['foreignTxDiff']:+d} / {fut_res['foreignTxOiAction']} {fut_res['foreignTxOiDeltaAbs']}), "
        f"PCR={fut_res['pcrRatio']}%"
    )
    return fut_res, foreign_tx_oi_by_date


def _ensure_close_point(pts, expected_close):
    """若收盤後分時最後一點早於 13:30，補上證交所官方收盤點避免尾盤落差"""
    if not isinstance(pts, list) or not pts or expected_close <= 0:
        return pts
    if pts[-1].get("time", "") < "13:30":
        last_px = parse_float(pts[-1].get("price"))
        if last_px > 0 and abs(last_px - expected_close) / expected_close <= 0.02:
            pts.append({
                "time": "13:30",
                "price": round(float(expected_close), 2),
                "vol": 0,
            })
    return pts


def _is_intraday_valid(pts, expected_close, is_current_day=False):
    if not isinstance(pts, list) or not pts:
        return False
    if not is_current_day and len(pts) < 45:
        return False
    last_px = parse_float(pts[-1].get("price"))
    if expected_close > 0 and last_px > 0:
        if abs(last_px - expected_close) / expected_close > 0.008:
            return False
    return True


def fetch_yahoo_market_data(target_date_str):
    """從 Yahoo Finance 取得近一個月各交易日加權分時走勢與全球主要指數/匯率"""
    intraday_by_date = {}
    day_range_by_date = {}
    twii = get_json(
        "https://query1.finance.yahoo.com/v8/finance/chart/%5ETWII",
        params={"interval": "5m", "range": "1mo"},
        sleep_after=0.4,
    )
    if twii and twii.get("chart", {}).get("result"):
        res0 = twii["chart"]["result"][0]
        meta0 = res0.get("meta", {})
        timestamps = res0.get("timestamp", [])
        quote0 = res0.get("indicators", {}).get("quote", [{}])[0]
        closes = quote0.get("close", [])
        lows = quote0.get("low", [])
        highs = quote0.get("high", [])
        vols = quote0.get("volume", [])

        lows_by_date = {}
        highs_by_date = {}
        seen_by_date = {}

        for ts, c, lo, hi, v in zip(timestamps, closes, lows, highs, vols):
            dt_tst = datetime.fromtimestamp(ts, tz=TST)
            d_str = dt_tst.strftime("%Y-%m-%d")
            hm_str = dt_tst.strftime("%H:%M")
            if hm_str < "08:55" or hm_str > "13:35":
                continue
            if lo is not None and float(lo) > 0:
                lows_by_date.setdefault(d_str, []).append(float(lo))
            if hi is not None and float(hi) > 0:
                highs_by_date.setdefault(d_str, []).append(float(hi))
            if c is not None:
                seen = seen_by_date.setdefault(d_str, set())
                if hm_str in seen:
                    continue
                seen.add(hm_str)
                intraday_by_date.setdefault(d_str, []).append({
                    "time": hm_str,
                    "price": round(float(c), 2),
                    "vol": int(v or 0),
                })

        for d_str, pts in intraday_by_date.items():
            pts.sort(key=lambda p: p["time"])
            d_lows = list(lows_by_date.get(d_str, []))
            d_highs = list(highs_by_date.get(d_str, []))
            if d_str == target_date_str:
                reg_ts = meta0.get("regularMarketTime")
                reg_is_target = bool(
                    reg_ts and datetime.fromtimestamp(reg_ts, tz=TST).strftime("%Y-%m-%d") == target_date_str
                )
                if reg_is_target:
                    if meta0.get("regularMarketDayLow"):
                        d_lows.append(float(meta0["regularMarketDayLow"]))
                    if meta0.get("regularMarketDayHigh"):
                        d_highs.append(float(meta0["regularMarketDayHigh"]))
            day_range_by_date[d_str] = {
                "dayLow": round(min(d_lows), 2) if d_lows else None,
                "dayHigh": round(max(d_highs), 2) if d_highs else None,
                "source": "Yahoo_5m_1mo",
            }

    intraday_points = intraday_by_date.get(target_date_str, [])
    target_day_range = day_range_by_date.get(
        target_date_str, {"dayLow": None, "dayHigh": None, "source": "Yahoo_5m_1mo"}
    )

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
        ts_list = r0.get("timestamp", [])
        raw_closes = r0.get("indicators", {}).get("quote", [{}])[0].get("close", [])
        valid_bars = [(ts, round(float(x), 4)) for ts, x in zip(ts_list, raw_closes) if x is not None]
        if not valid_bars:
            continue
        price = round(float(meta.get("regularMarketPrice", valid_bars[-1][1])), 2)

        gmtoffset = int(meta.get("gmtoffset", 0) or 0)
        mkt_tz = timezone(timedelta(seconds=gmtoffset))
        reg_ts = meta.get("regularMarketTime")
        last_bar_ts, last_bar_px = valid_bars[-1]
        reg_same_day = False
        if reg_ts:
            reg_date = datetime.fromtimestamp(reg_ts, tz=mkt_tz).date()
            last_bar_date = datetime.fromtimestamp(last_bar_ts, tz=mkt_tz).date()
            reg_same_day = (reg_date <= last_bar_date)
        elif abs(price - last_bar_px) < 1e-4:
            reg_same_day = True

        spark_closes = [round(px, 2) for _, px in valid_bars]
        if reg_same_day:
            spark_closes[-1] = price
            prev = round(float(valid_bars[-2][1]), 2) if len(valid_bars) >= 2 else round(
                float(meta.get("previousClose") or meta.get("chartPreviousClose") or price), 2
            )
        else:
            prev = round(float(last_bar_px), 2)
            spark_closes.append(price)

        sparkline = spark_closes[-5:]
        chg = round(price - prev, 2)
        pct = round((chg / prev * 100.0), 2) if prev > 0 else 0.0
        first_5d = round(float(sparkline[0]), 2) if sparkline else price
        chg_5d = round(price - first_5d, 2)
        pct_5d = round((chg_5d / first_5d * 100.0), 2) if first_5d > 0 else 0.0
        global_markets.append({
            "symbol": sym,
            "name": label,
            "category": cat,
            "latestClose": price,
            "price": price,
            "dailyChange": chg,
            "dailyChangePct": pct,
            "change": chg,
            "changePct": pct,
            "fiveDayChange": chg_5d,
            "fiveDayChangePct": pct_5d,
            "sparkline": sparkline,
        })

    return intraday_points, global_markets, target_day_range, intraday_by_date, day_range_by_date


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
    if futures.get("oiAvailable", futures.get("foreignTxOI", 0) != 0):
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
        oi_action, oi_abs, _ = describe_foreign_tx_oi_change(futures["foreignTxOI"], futures["foreignTxDiff"])
        futures["foreignTxOiAction"] = oi_action
        futures["foreignTxOiDeltaAbs"] = oi_abs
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
        "gemini-3-flash-preview",
        "gemini-2.5-flash",
        "gemini-flash-latest",
        "gemini-2.0-flash",
        "gemini-3.1-flash-lite-preview",
        "gemini-3.1-flash-lite",
        "gemini-2.5-flash-lite",
        "gemini-flash-lite-latest",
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


def _sanitize_ai_field(val, max_len=240):
    """清理欄位文字並攔截模型提示詞/指令外洩；若含洩漏字眼則回傳空字串。"""
    if not val:
        return ""
    txt = str(val).strip()
    if _contains_prompt_leak(txt):
        return ""
    txt = re.sub(r"^[\-*•]+\s*", "", txt).strip()
    if len(txt) > max_len:
        cut_region = txt[:max_len]
        m_punc = re.search(r"[。！？；，、](?!.*[。！？；，、])", cut_region)
        if m_punc and m_punc.end() >= int(max_len * 0.6):
            txt = cut_region[: m_punc.end()].rstrip("，、；")
        else:
            txt = cut_region.rstrip()
    txt = re.sub(r"[與和及或跟並而但且於向對把被讓使將從到在的了著過與跟與]$", "", txt).strip()
    if txt and txt[-1] not in ("。", "！", "？", ".", "!", "?"):
        txt += "。"
    return txt


def _parse_gemini_response_text(raw_txt):
    """
    嚴格解析 Gemini 回傳文字：優先提取合法 JSON 物件並過濾提示詞外洩；
    若 JSON 缺漏或含內部指令文字，回傳 None 以安全退回內建規則引擎。
    """
    if not raw_txt or _contains_prompt_leak(raw_txt):
        return None

    cleaned = re.sub(r"^```(?:json)?\s*|\s*```$", "", raw_txt.strip(), flags=re.I)
    m = re.search(r"\{[\s\S]*\}", cleaned)
    if not m:
        return None

    try:
        obj = json.loads(m.group(0))
    except Exception:
        return None

    if not isinstance(obj, dict):
        return None

    h = _sanitize_ai_field(obj.get("headline") or obj.get("title") or obj.get("summary") or "", 80)
    s = _sanitize_ai_field(obj.get("sectorFocus") or obj.get("sectors") or obj.get("focus") or "", 160)
    a = _sanitize_ai_field(obj.get("actionPlan") or obj.get("advice") or obj.get("plan") or "", 240)

    if not h or not a:
        return None

    return {"headline": h, "sectorFocus": s, "actionPlan": a}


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
        "注意區分「小台散戶多空比(MTX)」與「微台散戶多空比(TMF)」，切勿張冠李戴；"
        "引用散戶多空比與 Put/Call Ratio (PCR) 時務必帶上「%」單位（請參考 retailSummary 與 pcrSummary）；"
        "三大法人買賣超方向請嚴格以 instSummary 為準（負數為賣超、正數為買超），切勿將賣超寫成買超；"
        "外資期貨淨口數變化請以 oiSummary 為準。"
        "請只輸出一個合法的 JSON 物件（不要加 markdown 標記），包含 3 個欄位："
        '{"headline": "1句話完整點出今日盤勢核心與明日主軸，以句號收尾，不可在連接詞或半句中斷", '
        '"sectorFocus": "1～2句話完整點名今日強弱類股與外資、投信主要買賣超個股動向，以句號收尾", '
        '"actionPlan": "1～2句話完整給出明日開盤觀察重點、強弱分界與風險提醒，務必寫完整句並以句號收尾"}。\n'
        f"今日數據：{json.dumps(context_payload, ensure_ascii=False)}"
    )

    headers = {
        "Content-Type": "application/json",
        "x-goog-api-key": api_key,
    }

    for model_name in models_to_try[:6]:
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{model_name}:generateContent"
        configs_to_try = []
        if "2.5" in model_name:
            configs_to_try.append({
                "temperature": 0.35,
                "maxOutputTokens": 4096,
                "responseMimeType": "application/json",
                "thinkingConfig": {"thinkingBudget": 0},
            })
        configs_to_try.append({
            "temperature": 0.35,
            "maxOutputTokens": 4096,
            "responseMimeType": "application/json",
        })

        for gen_cfg in configs_to_try:
            body = {
                "contents": [{"parts": [{"text": prompt}]}],
                "generationConfig": gen_cfg,
            }
            try:
                resp = SESSION.post(url, headers=headers, json=body, timeout=20)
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
    prev_history=None,
):
    """
    依據領先籌碼（盤後夜盤/ADR、外資期貨變化與均線乖離、散戶反向多空比、選擇權 PCR 相對乖離）
    搭配當日現貨結構（法人與漲跌家數），計算「明日風向溫度計」與「今日盤勢體質」。
    """
    top_foreign_buy = top_foreign_buy or []
    top_foreign_sell = top_foreign_sell or []
    top_trust_buy = top_trust_buy or []
    top_trust_sell = top_trust_sell or []
    prev_history = prev_history or {}

    def _clamp(v, lo, hi):
        return max(lo, min(hi, float(v)))

    has_tx_night = futures.get("txNightClose", 0) > 0
    has_tmf_night = futures.get("tmfNightClose", 0) > 0
    if has_tx_night:
        night_chg = futures.get("txNightChange", 0)
        night_pct_val = futures.get("txNightChangePct", 0.0)
        night_date = futures.get("txNightDate") or ""
        night_prod = "台指期夜盤"
    elif has_tmf_night:
        night_chg = futures.get("tmfNightChange", 0)
        night_pct_val = futures.get("tmfNightChangePct", 0.0)
        night_date = futures.get("tmfNightDate") or ""
        night_prod = "微台夜盤"
    else:
        night_chg = 0
        night_pct_val = 0.0
        night_date = ""
        night_prod = "台指期夜盤"

    is_prior_night = (night_date <= date_str) if night_date else bool(futures.get("txNightIsPriorSession", False))
    tsm = next((g for g in global_markets if g.get("symbol") == "TSM"), None)
    basis = round(futures["txClose"] - taiex["close"], 1) if futures.get("txClose", 0) > 0 else 0.0
    basis_pct = (basis / taiex["close"] * 100.0) if taiex.get("close", 0) > 0 else 0.0

    # 1. 領先動能 (±40)：優先採盤後最新夜盤；尚未收盤則以台積電 ADR + 期現貨價差估算
    if (has_tx_night or has_tmf_night) and not is_prior_night:
        lead_score = _clamp(night_pct_val * 22.0, -40.0, 40.0)
        lead_source = "night"
        lead_label = "盤後夜盤"
        lead_detail = f"{night_chg:+d} 點 ({night_pct_val:+.2f}%)"
    elif tsm:
        tsm_pct = parse_float(tsm.get("changePct", 0.0))
        lead_score = _clamp(tsm_pct * 8.0, -28.0, 28.0) + _clamp(basis_pct * 15.0, -12.0, 12.0)
        lead_source = "adr"
        lead_label = "ADR/價差"
        lead_detail = f"TSM {tsm_pct:+.2f}% / 價差 {basis:+.0f}"
    else:
        lead_score = _clamp(basis_pct * 20.0, -20.0, 20.0)
        lead_source = "basis"
        lead_label = "期現價差"
        lead_detail = f"{basis:+.0f} 點 ({basis_pct:+.2f}%)"

    # 2. 外資期貨籌碼 (±25)：單日增減 (±15) + 相對近 10 日均線乖離 (±10，避免結構性淨空單永久偏空)
    oi_delta_raw = int(futures.get("foreignTxDiff", 0))
    f_diff_score = _clamp(oi_delta_raw / 350.0, -15.0, 15.0)
    oi_hist = [
        parse_float(m.get("foreignTxOI"))
        for m in macro_series
        if m.get("date", "") <= date_str and parse_float(m.get("foreignTxOI")) != 0
    ][-10:]
    curr_f_oi = parse_float(futures.get("foreignTxOI"))
    oi_ma10 = (sum(oi_hist) / len(oi_hist)) if oi_hist else curr_f_oi
    f_ma_score = _clamp((curr_f_oi - oi_ma10) / 1000.0, -10.0, 10.0)
    fut_score = f_diff_score + f_ma_score

    # 3. 散戶反向指標 (±10)：溫和逆向思考，避免多頭市場永久扣分
    r_mtx = parse_float(futures.get("retailMtxRatio", 0.0))
    r_tmf = parse_float(futures.get("retailTmfRatio", 0.0))
    if r_mtx != 0.0 and r_tmf != 0.0:
        avg_retail = r_mtx * 0.6 + r_tmf * 0.4
    else:
        avg_retail = r_mtx if r_mtx != 0.0 else r_tmf
    retail_score = _clamp(-avg_retail * 0.25, -10.0, 10.0)

    # 4. 選擇權 PCR 相對近 5 日非結算日均值乖離 (±8)，結算日歸 0
    pcr_curr = parse_float(futures.get("pcrRatio", 0.0))
    if futures.get("isSettlementDay"):
        pcr_score = 0.0
        pcr_detail = f"{pcr_curr:.1f}% (結算日中立)"
    else:
        prior_pcrs = []
        for pd in sorted(k for k in prev_history.keys() if k < date_str)[-7:]:
            pf = (prev_history.get(pd) or {}).get("futures") or {}
            if not pf.get("isSettlementDay") and parse_float(pf.get("pcrRatio")) > 0:
                prior_pcrs.append(parse_float(pf.get("pcrRatio")))
        prior_pcrs = prior_pcrs[-5:]
        pcr_ma5 = (sum(prior_pcrs) / len(prior_pcrs)) if prior_pcrs else pcr_curr
        pcr_score = _clamp((pcr_curr - pcr_ma5) * 0.35, -8.0, 8.0) if pcr_curr > 0 else 0.0
        pcr_detail = f"{pcr_curr:.1f}% (均 {pcr_ma5:.1f}%)"

    # 5. 當日現貨結構輔助確認 (±17)：三大法人 (±10) + 漲跌家數比 (±7)
    total_b = (breadth["adv"] + breadth["dec"]) or 1
    adv_ratio = breadth["adv"] / total_b
    inst_score = _clamp(inst["total"] * 0.03, -10.0, 10.0)
    breadth_score = (adv_ratio - 0.5) * 14.0
    spot_flow_score = inst_score + breadth_score

    raw_score = lead_score + fut_score + retail_score + pcr_score + spot_flow_score
    final_score = int(round(_clamp(raw_score, -100.0, 100.0)))
    if final_score >= 12:
        regime = "順風"
    elif final_score <= -12:
        regime = "逆風"
    else:
        regime = "盤整"

    # 同步計算「今日收盤體質」（同步指標，僅供對照）
    spot_raw = (
        _clamp(taiex["changePct"] * 15.0, -40.0, 40.0)
        + _clamp(inst["total"] * 0.08, -35.0, 35.0)
        + (adv_ratio - 0.5) * 50.0
    )
    spot_score = int(round(_clamp(spot_raw, -100.0, 100.0)))
    if spot_score >= 15:
        spot_regime = "偏多"
    elif spot_score <= -15:
        spot_regime = "偏空"
    else:
        spot_regime = "震盪"

    score_breakdown = [
        {"key": "lead", "label": lead_label, "score": round(lead_score, 1), "detail": lead_detail},
        {"key": "fut", "label": "外資期貨", "score": round(fut_score, 1), "detail": f"日變 {oi_delta_raw:+d} / 均差 {curr_f_oi - oi_ma10:+.0f}"},
        {"key": "retail", "label": "散戶反向", "score": round(retail_score, 1), "detail": f"加權多空比 {avg_retail:+.1f}%"},
        {"key": "pcr", "label": "PCR 乖離", "score": round(pcr_score, 1), "detail": pcr_detail},
        {"key": "flow", "label": "現貨結構", "score": round(spot_flow_score, 1), "detail": f"法人 {inst['total']:+.0f}億 / 漲 {adv_ratio*100:.0f}%"},
    ]

    mmdd = date_str[5:].replace("-", "/")
    chg_pts = taiex.get("change", 0.0)
    turnover = taiex.get("turnoverYi", 0.0)

    day_desc = f"加權{'收漲' if chg_pts >= 0 else '收跌'} {abs(chg_pts):.0f} 點（成交值 {turnover:,.0f} 億元）"

    if (has_tx_night or has_tmf_night) and not is_prior_night:
        night_mmdd = night_date[5:].replace("-", "/") if len(night_date) >= 10 else ""
        night_label = f"至 {night_mmdd} 05:00 收盤（{mmdd} 盤後{night_prod}）" if night_mmdd else f"盤後{night_prod}"
        if night_chg > 0:
            night_desc = f"{night_label}走揚 {night_chg:+d} 點（{night_pct_val:+.2f}%）"
        elif night_chg < 0:
            night_desc = f"{night_label}拉回 {night_chg:+d} 點（{night_pct_val:+.2f}%）"
        else:
            night_desc = f"{night_label}平盤作收"
    elif tsm and tsm.get("changePct", 0) != 0:
        night_desc = f"台積電 ADR {tsm.get('changePct', 0):+.2f}%"
    elif has_tx_night or has_tmf_night:
        night_mmdd = night_date[5:].replace("-", "/") if len(night_date) >= 10 else ""
        night_label = f"至 {night_mmdd} 05:00 收盤（前一晚盤後{night_prod}）" if night_mmdd else f"前一晚{night_prod}"
        night_desc = f"{night_label}{'走揚' if night_chg >= 0 else '拉回'} {night_chg:+d} 點（{night_pct_val:+.2f}%）"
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
    oi_delta = int(futures["foreignTxDiff"])
    oi_action, oi_abs, oi_good = describe_foreign_tx_oi_change(futures["foreignTxOI"], oi_delta)

    margin_date = margin.get("date") or date_str
    margin_mmdd = margin_date[5:].replace("-", "/")
    margin_valid = [
        m for m in macro_series
        if m["date"] <= margin_date and parse_float(m.get("marginBalanceYi")) > 0
    ]
    margin_window = margin_valid[-31:]
    base_30 = margin_window[0] if margin_window else None
    m30_anomaly = False
    m30_status = "ok"
    m30_label = ""
    if base_30 and base_30["date"] != margin_date:
        m30_start_short = base_30["date"][5:].replace("-", "/")
        curr_m_val = parse_float(margin.get("marginBalanceYi"))
        base_m_val = parse_float(base_30.get("marginBalanceYi"))
        raw_m_diff = round(curr_m_val - base_m_val, 2)
        if curr_m_val <= 0 or base_m_val <= 0 or abs(raw_m_diff) > 50000.0:
            m30_anomaly = True
            m30_status = "anomaly"
            m30_label = "資料異常／無法計算"
            m30_diff = None
            print(f"[WARN] Margin 30d diff anomaly detected ({base_30['date']}={base_m_val} -> {margin_date}={curr_m_val}, diff={raw_m_diff}); marking as data anomaly.")
        else:
            m30_diff = raw_m_diff
            m30_status = "ok"
            m30_label = f"{m30_diff:+.2f} 億"
        m30_count = len(margin_window) - 1
    else:
        m30_start_short = margin_mmdd
        m30_diff = margin["marginChangeYi"]
        m30_status = "single_day"
        m30_label = f"{m30_diff:+.2f} 億"
        m30_count = 1

    retail_mtx = futures.get("retailMtxRatio", 0.0)
    retail_tmf = futures.get("retailTmfRatio", 0.0)
    retail_sentiment_text = f"小台 {retail_mtx:+.1f}% / 微台 {retail_tmf:+.1f}%"

    def _fmt_bs(label, val):
        return f"{label}{'買超' if val >= 0 else '賣超'} {abs(val):.2f} 億"

    inst_summary_text = (
        f"{_fmt_bs('外資', inst['foreign'])}、{_fmt_bs('投信', inst['trust'])}、"
        f"{_fmt_bs('自營商', inst['dealer'])}，{_fmt_bs('三大法人合計', inst['total'])}"
    )

    pcr_val = futures.get("pcrRatio")
    pcr_summary_text = f"選擇權 Put/Call Ratio {float(pcr_val):.2f}%" if pcr_val is not None else "選擇權 Put/Call Ratio 暫缺"

    ai_notes = _generate_gemini_daily_notes(
        date_str,
        {
            "taiex": taiex,
            "institutions": {**inst, "instSummary": inst_summary_text},
            "futures": {
                "foreignTxOI": futures["foreignTxOI"],
                "foreignTxDiff": oi_delta,
                "oiSummary": f"較 {prev_date_short} {oi_action} {oi_abs:,d} 口（淨口數單日變化 {oi_delta:+d} 口）",
                "nightSession": night_desc,
                "retailMtxRatio_小台散戶多空比": f"{retail_mtx:+.2f}%",
                "retailTmfRatio_微台散戶多空比": f"{retail_tmf:+.2f}%",
                "retailSummary": f"小台散戶多空比 {retail_mtx:+.2f}%、微台散戶多空比 {retail_tmf:+.2f}%",
                "pcrRatio": f"{float(pcr_val):.2f}%" if pcr_val is not None else None,
                "pcrSummary": pcr_summary_text,
            },
            "breadth": breadth,
            "thermometer": {
                "tomorrowScore": final_score,
                "tomorrowRegime": regime,
                "leadSource": lead_source,
                "todaySpotScore": spot_score,
                "todaySpotRegime": spot_regime,
                "breakdown": score_breakdown,
            },
            "dataProvenance": {
                "spotAndInstDate": date_str,
                "futuresDayDate": futures.get("dayDate") or date_str,
                "futuresNightDate": futures.get("txNightDate") or futures.get("tmfNightDate") or "",
                "marginDate": margin_date,
            },
            "margin": {
                "date": margin_date,
                "balance": margin["marginBalanceYi"],
                "dailyChange": margin["marginChangeYi"],
                "windowStartShort": m30_start_short,
                "windowEndShort": margin_mmdd,
                "windowDays": m30_count,
                "windowDiff": m30_diff,
                "anomaly": m30_anomaly,
                "status": m30_status,
                "displayText": m30_label,
            },
            "topSectors": top_secs,
            "weakSectors": weak_secs,
            "topForeignBuy": top_foreign_buy[:3],
            "topTrustBuy": top_trust_buy[:3],
            "topForeignSell": top_foreign_sell[:3],
        },
    )

    breadth_weak = breadth["dec"] > breadth["adv"]
    if ai_notes:
        tactical_hint = f"{day_desc}、{night_desc}；{ai_notes['headline']}"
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
            tips.append(f"散戶多空比（{retail_sentiment_text}）、選擇權 P/C Ratio {pcr:.1f}%，留意盤中期現貨價差（{basis:+.1f} 點）變化")

        action_plan = "；".join(tips) + "。"

    brief = {
        "dateShort": mmdd,
        "score": final_score,
        "regime": regime,
        "spotScore": spot_score,
        "spotRegime": spot_regime,
        "leadSource": lead_source,
        "scoreBreakdown": score_breakdown,
        "tacticalHint": tactical_hint,
        "prevDateShort": prev_date_short,
        "oiDiff": oi_delta,
        "oiAction": oi_action,
        "oiDeltaAbs": oi_abs,
        "oiGood": oi_good,
        "retailMtxRatio": retail_mtx,
        "retailTmfRatio": retail_tmf,
        "retailSentimentText": retail_sentiment_text,
        "m30Count": m30_count,
        "m30StartShort": m30_start_short,
        "m30EndShort": margin_mmdd,
        "m30Diff": m30_diff,
        "m30Anomaly": m30_anomaly,
        "m30Status": m30_status,
        "m30DisplayText": m30_label,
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
    inst = fetch_twse_institutions(ymd)
    fetch_twse_stock_institutions(ymd, parsed["stocks"], inst)
    margin = fetch_latest_available_twse_margin(ymd, db.get("macroSeries", []), db.get("history", {}))
    tpex = fetch_tpex_data(date_str)
    prev_day_rec = (db.get("history") or {}).get(date_str) or {}
    prev_tpex = prev_day_rec.get("tpex") or {}
    same_tpex_date = prev_tpex.get("date") == (tpex.get("date") or date_str)
    if same_tpex_date and (
        tpex.get("instTotal", 0.0) == 0.0
        and tpex.get("foreign", 0.0) == 0.0
        and tpex.get("trust", 0.0) == 0.0
    ):
        if prev_tpex.get("instTotal", 0.0) != 0.0 or prev_tpex.get("foreign", 0.0) != 0.0:
            for k in ("foreign", "trust", "dealer", "instTotal"):
                tpex[k] = prev_tpex.get(k, 0.0)
            tpex["instAvailable"] = True
            print(f"[INFO] Preserved previously synced TPEx institutional data for {date_str}.")
    if same_tpex_date and tpex.get("turnoverYi", 0.0) == 0.0 and prev_tpex.get("turnoverYi", 0.0) > 0:
        tpex["turnoverYi"] = prev_tpex["turnoverYi"]
        print(f"[INFO] Preserved previously synced TPEx turnover for {date_str}: {tpex['turnoverYi']} Yi.")

    has_t86_net = any(
        s["foreignNet"] != 0 or s["trustNet"] != 0 or s["dealerNet"] != 0
        for s in parsed["stocks"].values()
    )
    if not has_t86_net and prev_day_rec.get("stocks"):
        prev_stocks = prev_day_rec["stocks"]
        if any(
            ps.get("foreignNet", 0) != 0 or ps.get("trustNet", 0) != 0
            for ps in prev_stocks.values()
        ):
            for code, st in parsed["stocks"].items():
                ps = prev_stocks.get(code)
                if ps:
                    st["foreignNet"] = ps.get("foreignNet", 0)
                    st["trustNet"] = ps.get("trustNet", 0)
                    st["dealerNet"] = ps.get("dealerNet", 0)
                    st["totalInstNet"] = ps.get("totalInstNet", 0)
            print(f"[INFO] Preserved previously synced T86 stock chip data for {date_str}.")

    futures, foreign_tx_oi_by_date = fetch_taifex_data(date_str)
    intraday, global_markets, day_range, intraday_by_date, day_range_by_date = fetch_yahoo_market_data(date_str)
    _ensure_close_point(intraday, parse_float(parsed["taiex"].get("close")))
    if isinstance(day_range, dict):
        if day_range.get("dayLow") is not None:
            parsed["taiex"]["dayLow"] = day_range["dayLow"]
        if day_range.get("dayHigh") is not None:
            parsed["taiex"]["dayHigh"] = day_range["dayHigh"]
        parsed["taiex"]["dayRangeSource"] = day_range.get("source", "")

    liquid_stocks = [s for s in parsed["stocks"].values() if s["volumeLots"] >= 800]
    top_gainers = sorted(liquid_stocks, key=lambda x: x["changePct"], reverse=True)[:8]
    top_losers = sorted(liquid_stocks, key=lambda x: x["changePct"])[:8]
    top_foreign_buy = sorted(liquid_stocks, key=lambda x: x["foreignNet"], reverse=True)[:8]
    top_foreign_sell = sorted(liquid_stocks, key=lambda x: x["foreignNet"])[:8]
    top_trust_buy = sorted(liquid_stocks, key=lambda x: x["trustNet"], reverse=True)[:8]
    top_trust_sell = sorted(liquid_stocks, key=lambda x: x["trustNet"])[:8]

    macro_series = ensure_30d_macro_series(db, date_str, margin, futures, foreign_tx_oi_by_date)
    history = db.get("history", {})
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
        prev_history=history,
    )

    block_dates = {
        "taiex": parsed.get("taiex", {}).get("date") or date_str,
        "tpex": tpex.get("date") or date_str,
        "institutions": inst.get("date") or date_str,
        "margin": margin.get("date") or date_str,
        "futuresDay": futures.get("dayDate") or date_str,
        "futuresNight": futures.get("txNightDate") or futures.get("tmfNightDate") or "",
        "stocks": date_str,
        "tomorrowBrief": date_str,
    }

    day_payload = {
        "date": date_str,
        "blockDates": block_dates,
        "score": score,
        "regime": regime,
        "spotScore": tomorrow_brief.get("spotScore", 0),
        "spotRegime": tomorrow_brief.get("spotRegime", "震盪"),
        "leadSource": tomorrow_brief.get("leadSource", "night"),
        "scoreBreakdown": tomorrow_brief.get("scoreBreakdown", []),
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

    for hist_d, hist_day in trimmed_history.items():
        if hist_d == date_str:
            continue
        hist_taiex = hist_day.get("taiex") or {}
        expected_close = parse_float(hist_taiex.get("close"))
        existing_pts = hist_day.get("intraday") or []
        if _is_intraday_valid(existing_pts, expected_close, is_current_day=False):
            _ensure_close_point(existing_pts, expected_close)
            continue
        cand_pts = intraday_by_date.get(hist_d) or []
        if not cand_pts:
            continue
        cand_valid = _is_intraday_valid(cand_pts, expected_close, is_current_day=False)
        cand_better = (
            len(cand_pts) > len(existing_pts)
            and expected_close > 0
            and abs(cand_pts[-1]["price"] - expected_close) / expected_close <= 0.015
        )
        if cand_valid or cand_better:
            _ensure_close_point(cand_pts, expected_close)
            hist_day["intraday"] = cand_pts
            cand_rng = day_range_by_date.get(hist_d) or {}
            if cand_rng.get("dayLow") is not None:
                hist_taiex["dayLow"] = cand_rng["dayLow"]
            if cand_rng.get("dayHigh") is not None:
                hist_taiex["dayHigh"] = cand_rng["dayHigh"]
            hist_taiex["dayRangeSource"] = cand_rng.get("source", "Yahoo_5m_1mo")
            print(
                f"[INFO] Repaired historical TAIEX intraday for {hist_d}: "
                f"{len(existing_pts)} -> {len(cand_pts)} pts"
            )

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

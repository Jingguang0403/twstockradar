# 台股雷達 TWStockRadar — 全自動每日官方數據版

這是一套**免伺服器費用、無登入註冊、無贊助廣告**的台股籌碼與資金流向儀表板。
透過 **GitHub Actions** 每個交易日自動向證交所（TWSE）、櫃買中心（TPEx）、期交所（TAIFEX）與 Yahoo Finance 抓取官方最新數據並寫入 `data.json`，再由 **GitHub Pages** 自動發布更新。

---

## 包含檔案說明

1. `index.html`：純淨版台股雷達前端網頁（自動讀取 `data.json`，支援搜尋全市場上市個股、點擊類股篩選與本地自選股雷達）。
2. `fetch_data.py`：官方盤後數據爬蟲腳本（自動尋找最新交易日、整合三大法人買賣超、融資融券、外資期貨未平倉、選擇權 P/C Ratio、21 大類股與國際股市）。
3. `.github/workflows/update_data.yml`：每日自動排程設定檔（週一至週五台灣時間 `15:30`、`16:30`、`21:30`、`05:30` 自動執行更新）。
4. `data.json`：初始基準資料檔（部署完成當下即可正常顯示畫面）。

---

## 5 分鐘免費部署教學（使用 GitHub）

### 步驟 1：建立 GitHub 儲存庫 (Repository)
1. 登入 [GitHub](https://github.com/)（若無帳號可免費註冊）。
2. 點擊右上角 **`+`** -> **`New repository`**。
3. 輸入專案名稱（例如 `twstockradar`），選擇 **Public**，點擊 **`Create repository`**。

### 步驟 2：上傳本壓縮包內的所有檔案
1. 在新建的 Repository 頁面點擊 **`uploading an existing file`**。
2. 將解壓縮後的所有檔案與資料夾（包含 `index.html`、`fetch_data.py`、`data.json`、`README.md` 以及隱藏資料夾 `.github`）全部拖曳上傳。
   > **注意**：若使用網頁直接拖曳上傳，請確認 `.github/workflows/update_data.yml` 有完整上傳；或直接在 GitHub 網頁點 `Add file` -> `Create new file`，檔名輸入 `.github/workflows/update_data.yml` 貼上內容即可。
3. 點擊下方 **`Commit changes`**。

### 步驟 3：開啟 GitHub Actions 自動寫入權限
1. 進入專案上方的 **`Settings`** -> 左側選單 **`Actions`** -> **`General`**。
2. 滑動到最下方的 **Workflow permissions**，勾選 **`Read and write permissions`**，並點擊 **`Save`**。

### 步驟 4：立即手動測試抓取今日最新資料
1. 點擊專案上方的 **`Actions`** 分頁。
2. 點擊左側 **`Daily Taiwan Stock Chip Data Sync`** -> 右側 **`Run workflow`** -> 綠色按鈕 **`Run workflow`**。
3. 等待約 30 秒變為綠色勾勾後，`data.json` 就會自動更新為最新官方盤後數據！之後每個交易日都會在排程時間全自動執行。

### 步驟 5：開啟 GitHub Pages 產生專屬網址
1. 進入專案上方的 **`Settings`** -> 左側選單 **`Pages`**。
2. 在 **Branch** 下拉選單選擇 **`main`**（資料夾選 `/ (root)`），點擊 **`Save`**。
3. 等待約 1 分鐘重新整理頁面，上方就會出現你的專屬網站網址（例如 `https://你的帳號.github.io/twstockradar/`），手機與電腦都能隨時開啟查看每日自動更新的台股雷達！

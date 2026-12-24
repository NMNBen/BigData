"""
Tải bộ dữ liệu thật "Used Cars Dataset" (Craigslist, ~426k tin, ~1.4GB sau giải nén) từ Kaggle
và giải nén vehicles.csv vào thư mục data/. Không cần tài khoản Kaggle, chỉ dùng thư viện chuẩn.

  python scripts/download_data.py
"""
import os
import shutil
import sys
import urllib.request
import zipfile

URL = "https://www.kaggle.com/api/v1/datasets/download/austinreese/craigslist-carstrucks-data"
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DOWNLOAD_DIR = os.path.join(ROOT, "data", "kaggle_download")
ZIP_PATH = os.path.join(DOWNLOAD_DIR, "craigslist-carstrucks-data.zip")
CSV_PATH = os.path.join(ROOT, "data", "vehicles.csv")


def download():
    os.makedirs(DOWNLOAD_DIR, exist_ok=True)
    print(f"Đang tải {URL}")
    with urllib.request.urlopen(URL) as resp, open(ZIP_PATH, "wb") as out:
        total = int(resp.headers.get("Content-Length", 0))
        done = 0
        while chunk := resp.read(1 << 20):
            out.write(chunk)
            done += len(chunk)
            if total:
                print(f"\r  {done / 1e6:,.0f} / {total / 1e6:,.0f} MB ({100 * done / total:.0f}%)", end="", flush=True)
    print()


def main():
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    if os.path.exists(CSV_PATH):
        print(f"Đã có {CSV_PATH}, bỏ qua.")
        return
    if not (os.path.exists(ZIP_PATH) and zipfile.is_zipfile(ZIP_PATH)):
        download()
    print("Đang giải nén vehicles.csv ...")
    with zipfile.ZipFile(ZIP_PATH) as z, z.open("vehicles.csv") as src, open(CSV_PATH, "wb") as dst:
        shutil.copyfileobj(src, dst, 1 << 20)
    print(f"Xong: {CSV_PATH} ({os.path.getsize(CSV_PATH) / 1e9:.2f} GB)")


if __name__ == "__main__":
    main()

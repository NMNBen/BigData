"""
Backend REST API cho web "Car Price Insight".

- Đọc kết quả pipeline trên HDFS (Spark SQL, MapReduce, mô hình MLlib) bằng Spark local,
  giữ trong bộ nhớ để trả về nhanh.
- Dự đoán giá bằng PipelineModel (Spark MLlib) đã huấn luyện.
- Theo dõi cụm Hadoop qua REST API của NameNode (JMX, WebHDFS) và ResourceManager.

Chạy: uvicorn server:app --app-dir web --host 0.0.0.0 --port 8080
"""
import json
import math
import os
import sys
import threading
import time
import urllib.request
from contextlib import asynccontextmanager
from typing import Optional

import pandas as pd
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "spark"))
from common import (CATEGORICAL_FEATURES, LABELS_VI, MR_PRICESTATS_COLUMNS,  # noqa: E402
                    MR_TOPMODELS_COLUMNS, PATHS)

NN_HTTP = os.environ.get("NAMENODE_HTTP", "http://master:9870")
RM_HTTP = os.environ.get("RESOURCEMANAGER_HTTP", "http://master:8088")
CLEAN_COLUMNS = ["manufacturer", "model", "year", "odometer", "price", "state", "seller_type", "condition",
                 "type", "cylinders", "fuel", "transmission", "drive", "title_status", "paint_color"]
# Thông số kỹ thuật tự điền theo dòng xe (cấu hình phổ biến nhất trong dữ liệu)
SPEC_COLUMNS = ["type", "cylinders_cat", "fuel", "transmission", "drive"]
MODEL_FILES = ["metrics", "feature_importance", "predictions_sample", "options", "model_options"]
ODOMETER_GRID = list(range(0, 250001, 25000))


# ----------------------------------------------------------------------------- tiện ích
def http_json(url, timeout=3):
    try:
        with urllib.request.urlopen(url, timeout=timeout) as r:
            return json.load(r)
    except Exception:
        return None


def hdfs_list(path):
    data = http_json(f"{NN_HTTP}/webhdfs/v1{path}?op=LISTSTATUS")
    if not data:
        return []
    return [s["pathSuffix"] for s in data["FileStatuses"]["FileStatus"] if s["type"] == "DIRECTORY"]


def records(df):
    """DataFrame -> list[dict] JSON-safe (NaN -> null)."""
    if df is None:
        return None
    return json.loads(df.to_json(orient="records", force_ascii=False))


# ----------------------------------------------------------------------------- kho dữ liệu
class Store:
    """Nạp mọi kết quả từ HDFS vào bộ nhớ; nạp lại khi người dùng bấm 'Tải lại'."""

    def __init__(self):
        self.lock = threading.RLock()
        self.spark = None
        self.status = "loading"
        self.error = None
        self.loaded_at = None
        self.load_seconds = None
        self.data = {}
        self.model = None

    def _spark(self):
        if self.spark is None:
            from pyspark.sql import SparkSession
            self.spark = (SparkSession.builder.master("local[2]").appName("CarSales-WebAPI")
                          .config("spark.driver.memory", "1g")
                          .config("spark.ui.enabled", "false")
                          .config("spark.ui.showConsoleProgress", "false")
                          .config("spark.sql.shuffle.partitions", "4")
                          .getOrCreate())
            self.spark.sparkContext.setLogLevel("ERROR")
        return self.spark

    def _parquet(self, path, columns=None):
        try:
            df = self._spark().read.parquet(path)
            return (df.select(*columns) if columns else df).toPandas()
        except Exception:
            return None

    def _tsv(self, path, columns, numeric):
        try:
            df = self._spark().read.option("sep", "\t").csv(path).toDF(*columns).toPandas()
        except Exception:
            return None
        for c in numeric:
            df[c] = pd.to_numeric(df[c], errors="coerce")
        return df

    def load(self):
        t0 = time.time()
        with self.lock:
            self.status, self.error = "loading", None
        try:
            d = {"analytics": {}}
            for name in hdfs_list("/carsales/analytics"):
                d["analytics"][name] = self._parquet(f"{PATHS['analytics']}/{name}")
            d["mr_stats"] = self._tsv(f"{PATHS['mr']}/price_stats", MR_PRICESTATS_COLUMNS,
                                      ("listings", "avg_price", "min_price", "max_price"))
            d["mr_top"] = self._tsv(f"{PATHS['mr']}/top_models", MR_TOPMODELS_COLUMNS,
                                    ("rank", "listings", "manufacturer_total"))
            for name in MODEL_FILES:
                d[name] = self._parquet(f"{PATHS['models']}/{name}")
            # Thí nghiệm đổi seed (spark/evaluate_seeds.py) — có thể chưa chạy
            d["seed_eval"] = self._parquet(f"{PATHS['models'].rsplit('/', 1)[0]}/experiments/seed_eval")
            clean = self._parquet(PATHS["clean_parquet"], CLEAN_COLUMNS)
            if clean is not None:  # cùng quy tắc với add_model_features()
                clean["cylinders_cat"] = clean["cylinders"].map(
                    lambda v: "unknown" if pd.isna(v) else str(int(float(v))))
            d["clean"] = clean
            model = None
            try:
                from pyspark.ml import PipelineModel
                self._spark()
                model = PipelineModel.load(f"{PATHS['models']}/best_model")
            except Exception:
                pass
            with self.lock:
                self.data, self.model = d, model
                self.loaded_at = time.time()
                self.load_seconds = round(time.time() - t0, 1)
                self.status = "ready" if d["analytics"] else "empty"
        except Exception as e:  # lỗi kết nối HDFS, ...
            with self.lock:
                self.status, self.error = "error", str(e)

    def reload_async(self):
        threading.Thread(target=self.load, daemon=True).start()

    def get(self, key):
        with self.lock:
            return self.data.get(key)


store = Store()


@asynccontextmanager
async def lifespan(_app):
    store.reload_async()  # nạp nền: server trả lời ngay, giao diện hiển thị trạng thái "đang tải"
    yield


app = FastAPI(title="Car Price Insight API", version="1.0", lifespan=lifespan)


def require_ready():
    if store.status == "loading":
        raise HTTPException(503, "Hệ thống đang nạp dữ liệu từ HDFS, vui lòng thử lại sau vài giây.")
    if store.status == "error":
        raise HTTPException(503, f"Không đọc được dữ liệu từ HDFS: {store.error}")


# ----------------------------------------------------------------------------- API
@app.get("/api/health")
def health():
    a = store.get("analytics") or {}
    return {
        "status": store.status, "error": store.error,
        "loaded_at": store.loaded_at, "load_seconds": store.load_seconds,
        "has": {"analytics": bool(a), "mapreduce": store.get("mr_stats") is not None,
                "model": store.model is not None},
    }


@app.post("/api/reload")
def reload_data():
    if store.status != "loading":
        store.reload_async()
    return {"status": "loading"}


@app.get("/api/analytics")
def analytics():
    require_ready()
    return {name: records(df) for name, df in (store.get("analytics") or {}).items()}


@app.get("/api/mapreduce")
def mapreduce():
    require_ready()
    return {"price_stats": records(store.get("mr_stats")), "top_models": records(store.get("mr_top"))}


@app.get("/api/model")
def model_info():
    require_ready()
    return {k: records(store.get(k)) for k in ("metrics", "feature_importance", "predictions_sample", "seed_eval")}


@app.get("/api/options")
def options():
    require_ready()
    opts, mopts = store.get("options"), store.get("model_options")
    if opts is None or mopts is None:
        raise HTTPException(404, "Chưa có mô hình. Hãy chạy bước train của pipeline.")
    out = {}
    for col, g in opts.groupby("column"):
        g = g.sort_values("listings", ascending=False)
        out[col] = [{"value": v, "listings": int(n)} for v, n in zip(g["value"], g["listings"])]
    models = {}
    for manu, g in mopts.sort_values("listings", ascending=False).groupby("manufacturer", sort=False):
        models[manu] = [{"value": v, "listings": int(n)} for v, n in zip(g["model"], g["listings"])]
    ov = (store.get("analytics") or {}).get("overview")
    year_min, year_max = (int(ov["min_year"][0]), int(ov["max_year"][0])) if ov is not None else (1990, 2026)
    return {"options": out, "models": models, "year_min": year_min, "year_max": year_max}


@app.get("/api/profile")
def profile(manufacturer: str, model: str = "other"):
    """Cấu hình phổ biến nhất của một hãng/dòng xe — để form tự điền thông số hợp lý."""
    require_ready()
    clean = store.get("clean")
    if clean is None:
        raise HTTPException(404, "Chưa có dữ liệu sạch.")
    sub = clean[clean["manufacturer"] == manufacturer]
    if model != "other" and (clean["model"] == model).any():
        by_model = sub[sub["model"] == model]
        if len(by_model) >= 5:
            sub = by_model
    if not len(sub):
        raise HTTPException(404, f"Không có dữ liệu cho hãng '{manufacturer}'.")
    out = {"count": int(len(sub)), "year": int(sub["year"].median()),
           "odometer": int(round(sub["odometer"].median(), -3))}
    for c in SPEC_COLUMNS:
        vc = sub[c].dropna()
        vc = vc[vc != "unknown"].value_counts()
        if len(vc):
            out[c] = vc.index[0]
    return out


class PredictIn(BaseModel):
    manufacturer: str
    model: str
    year: int = Field(ge=1900, le=2100)
    odometer: float = Field(ge=0, le=1_000_000)
    condition: str
    cylinders_cat: str
    fuel: str
    transmission: str
    drive: str
    type: str
    paint_color: str
    state: str
    title_status: str
    seller_type: Optional[str] = "unknown"


@app.post("/api/predict")
def predict(req: PredictIn):
    require_ready()
    if store.model is None:
        raise HTTPException(503, "Chưa có mô hình dự đoán. Hãy chạy bước train của pipeline.")
    opts, mopts = store.get("options"), store.get("model_options")

    # Kiểm tra giá trị hợp lệ (ngăn lỗi đầu vào)
    for col in [c for c in CATEGORICAL_FEATURES if c != "model_top"]:
        valid = set(opts.loc[opts["column"] == col, "value"])
        if valid and getattr(req, col) not in valid:
            raise HTTPException(422, f"Giá trị '{getattr(req, col)}' không hợp lệ cho trường {LABELS_VI.get(col, col)}.")
    known = mopts[(mopts["manufacturer"] == req.manufacturer) & (mopts["model"] == req.model)]
    model_top = req.model if len(known) else "other"

    base = req.model_dump()
    base.pop("model")
    base["model_top"] = model_top
    grid = sorted(set(ODOMETER_GRID + [float(req.odometer)]))
    rows = pd.DataFrame([dict(base, odometer=float(o)) for o in grid])[CATEGORICAL_FEATURES + ["year", "odometer"]]

    with store.lock:
        spark = store._spark()
        out = store.model.transform(spark.createDataFrame(rows)).select("odometer", "log_pred").collect()
    curve = sorted(({"odometer": r["odometer"], "price": round(math.expm1(r["log_pred"]))} for r in out),
                   key=lambda p: p["odometer"])
    price = next(p["price"] for p in curve if p["odometer"] == float(req.odometer))

    metrics = store.get("metrics")
    best = metrics[metrics["is_best"]].iloc[0] if metrics is not None else None
    mae = float(best["mae"]) if best is not None else None

    # Tin rao tương tự trong dữ liệu thật
    similar = None
    clean = store.get("clean")
    if clean is not None:
        m = (clean["manufacturer"] == req.manufacturer) & clean["year"].between(req.year - 1, req.year + 1)
        if model_top != "other":
            m &= clean["model"] == req.model
        sub = clean[m]
        if len(sub):
            nearest = (sub.assign(diff=(sub["odometer"] - req.odometer).abs())
                          .nsmallest(6, "diff").drop(columns="diff"))
            similar = {
                "count": int(len(sub)),
                "median": float(sub["price"].median()),
                "p25": float(sub["price"].quantile(0.25)),
                "p75": float(sub["price"].quantile(0.75)),
                "avg_odometer": float(sub["odometer"].mean()),
                "examples": records(nearest),
            }

    return {
        "price": price,
        "low": max(0, round(price - mae)) if mae else None,
        "high": round(price + mae) if mae else None,
        "mae": mae,
        "model_name": best["model"] if best is not None else None,
        "model_used": model_top,
        "curve": curve,
        "similar": similar,
    }


@app.get("/api/cluster")
def cluster():
    out = {"namenode": None, "datanodes": [], "yarn": None, "nodemanagers": [], "apps": [], "hdfs_dirs": []}
    fs = http_json(f"{NN_HTTP}/jmx?qry=Hadoop:service=NameNode,name=FSNamesystemState")
    if fs and fs.get("beans"):
        b = fs["beans"][0]
        out["namenode"] = {k: b.get(k) for k in ("NumLiveDataNodes", "NumDeadDataNodes", "CapacityTotal",
                                                  "CapacityUsed", "CapacityRemaining", "BlocksTotal",
                                                  "FilesTotal", "UnderReplicatedBlocks", "FSState")}
    info = http_json(f"{NN_HTTP}/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo")
    if info and info.get("beans"):
        b = info["beans"][0]
        out["namenode"] = dict(out["namenode"] or {}, Version=b.get("Version", "").split(",")[0],
                               Safemode=b.get("Safemode") or "OFF")
        for name, n in json.loads(b.get("LiveNodes") or "{}").items():
            out["datanodes"].append({"name": name.split(":")[0], "state": n.get("adminState"),
                                     "used": n.get("usedSpace"), "capacity": n.get("capacity"),
                                     "blocks": n.get("numBlocks"), "last_contact": n.get("lastContact")})
    m = http_json(f"{RM_HTTP}/ws/v1/cluster/metrics")
    if m:
        out["yarn"] = m.get("clusterMetrics")
    nodes = http_json(f"{RM_HTTP}/ws/v1/cluster/nodes")
    if nodes and nodes.get("nodes"):
        for n in nodes["nodes"].get("node", []):
            out["nodemanagers"].append({k: n.get(k) for k in ("nodeHostName", "state", "numContainers",
                                                               "usedMemoryMB", "availMemoryMB",
                                                               "usedVirtualCores", "availableVirtualCores")})
    apps = http_json(f"{RM_HTTP}/ws/v1/cluster/apps")
    if apps and apps.get("apps"):
        lst = sorted(apps["apps"]["app"], key=lambda a: a["startedTime"], reverse=True)[:20]
        out["apps"] = [{k: a.get(k) for k in ("id", "name", "applicationType", "state", "finalStatus",
                                              "startedTime", "elapsedTime")} for a in lst]
    for path, label in [("/carsales/raw", "Dữ liệu thô (CSV)"), ("/carsales/clean/parquet", "Dữ liệu sạch (Parquet)"),
                        ("/carsales/clean/tsv", "Dữ liệu sạch (TSV cho MapReduce)"),
                        ("/carsales/mr", "Kết quả MapReduce"), ("/carsales/analytics", "Kết quả Spark SQL"),
                        ("/carsales/models", "Mô hình học máy")]:
        s = http_json(f"{NN_HTTP}/webhdfs/v1{path}?op=GETCONTENTSUMMARY")
        if s and "ContentSummary" in s:
            cs = s["ContentSummary"]
            out["hdfs_dirs"].append({"path": path, "label": label, "files": cs["fileCount"],
                                     "length": cs["length"], "consumed": cs["spaceConsumed"]})
    return out


# ----------------------------------------------------------------------------- giao diện
STATIC = os.path.join(HERE, "static")
app.mount("/static", StaticFiles(directory=STATIC), name="static")


@app.get("/", include_in_schema=False)
def index():
    return FileResponse(os.path.join(STATIC, "index.html"))

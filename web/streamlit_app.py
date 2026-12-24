"""
Web dashboard (Streamlit): phân tích thị trường xe + dự đoán giá bán.
Đọc kết quả do pipeline ghi trên HDFS; theo dõi cụm Hadoop qua REST API (JMX/WebHDFS/YARN).

Chạy trong container web:  streamlit run web/app.py
"""
import json
import math
import os
import sys
import urllib.request

import pandas as pd
import plotly.express as px
import streamlit as st

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "spark"))
from common import (CATEGORICAL_FEATURES, LABELS_VI, MR_PRICESTATS_COLUMNS,  # noqa: E402
                    MR_TOPMODELS_COLUMNS, PATHS)

NN_HTTP = os.environ.get("NAMENODE_HTTP", "http://master:9870")
RM_HTTP = os.environ.get("RESOURCEMANAGER_HTTP", "http://master:8088")
PUBLIC_HOST = os.environ.get("PUBLIC_HOST", "localhost")
NO_DATA = "Chưa có dữ liệu. Hãy chạy pipeline: `docker compose exec client bash scripts/run_pipeline.sh all`"

st.set_page_config(page_title="Car Sales Big Data", page_icon="🚗", layout="wide")


# ----------------------------------------------------------------------------- helpers
@st.cache_resource(show_spinner="Đang khởi động Spark ...")
def get_spark():
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.master("local[2]").appName("CarSales-Web")
             .config("spark.driver.memory", "1g")
             .config("spark.ui.enabled", "false")
             .config("spark.ui.showConsoleProgress", "false")
             .config("spark.sql.shuffle.partitions", "4")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


@st.cache_data(ttl=300, show_spinner=False)
def load_parquet(path):
    try:
        return get_spark().read.parquet(path).toPandas()
    except Exception:  # thư mục chưa tồn tại
        return None


@st.cache_data(ttl=300, show_spinner=False)
def load_tsv(path, columns, numeric=()):
    try:
        df = get_spark().read.option("sep", "\t").csv(path).toDF(*columns).toPandas()
    except Exception:
        return None
    for c in numeric:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    return df


@st.cache_resource(show_spinner="Đang tải mô hình từ HDFS ...")
def load_model():
    from pyspark.ml import PipelineModel
    get_spark()
    try:
        return PipelineModel.load(f"{PATHS['models']}/best_model")
    except Exception:
        return None


def http_json(url):
    try:
        with urllib.request.urlopen(url, timeout=3) as r:
            return json.load(r)
    except Exception:
        return None


def usd(x):
    return "–" if x is None or (isinstance(x, float) and math.isnan(x)) else f"${x:,.0f}"


def label(c):
    return LABELS_VI.get(c, c)


def fmt_bytes(n):
    for unit in ["B", "KB", "MB", "GB", "TB"]:
        if n < 1024:
            return f"{n:,.1f} {unit}"
        n /= 1024
    return f"{n:,.1f} PB"


# ----------------------------------------------------------------------------- pages
def page_overview():
    st.title("🚗 Hệ thống phân tích dữ liệu bán xe & dự đoán giá bán")
    st.caption("Apache Hadoop (HDFS · YARN · MapReduce) + Apache Spark (Spark SQL · MLlib) + Streamlit")

    ov = load_parquet(f"{PATHS['analytics']}/overview")
    if ov is not None and len(ov):
        r = ov.iloc[0]
        c = st.columns(5)
        c[0].metric("Tin rao bán (sau làm sạch)", f"{int(r['listings']):,}")
        c[1].metric("Giá trung bình", usd(r["avg_price"]))
        c[2].metric("Giá trung vị", usd(r["median_price"]))
        c[3].metric("Số hãng xe", int(r["manufacturers"]))
        c[4].metric("Số dặm trung bình", f"{r['avg_odometer']:,.0f} mi")
    else:
        st.info(NO_DATA)

    st.subheader("🖥️ Trạng thái cụm Hadoop")
    nn = http_json(f"{NN_HTTP}/jmx?qry=Hadoop:service=NameNode,name=FSNamesystemState")
    rm = http_json(f"{RM_HTTP}/ws/v1/cluster/metrics")
    c = st.columns(6)
    if nn and nn.get("beans"):
        b = nn["beans"][0]
        c[0].metric("DataNode đang sống", b.get("NumLiveDataNodes", "?"), delta=f"{b.get('NumDeadDataNodes', 0)} chết",
                    delta_color="inverse")
        c[1].metric("HDFS đã dùng", fmt_bytes(b.get("CapacityUsed", 0)))
        c[2].metric("HDFS tổng dung lượng", fmt_bytes(b.get("CapacityTotal", 0)))
        c[3].metric("Tổng số block", f"{b.get('BlocksTotal', 0):,}")
    else:
        c[0].warning("Không kết nối được NameNode")
    if rm and "clusterMetrics" in rm:
        m = rm["clusterMetrics"]
        c[4].metric("NodeManager hoạt động", m.get("activeNodes", "?"))
        c[5].metric("Job YARN đã chạy xong", m.get("appsCompleted", "?"),
                    delta=f"{m.get('appsRunning', 0)} đang chạy")
    else:
        c[4].warning("Không kết nối được ResourceManager")

    st.markdown(
        f"🔗 [HDFS NameNode UI](http://{PUBLIC_HOST}:9870) · [YARN ResourceManager UI](http://{PUBLIC_HOST}:8088) · "
        f"[MapReduce JobHistory](http://{PUBLIC_HOST}:19888)")

    left, right = st.columns(2)
    with left:
        st.markdown("**📁 Dữ liệu trên HDFS**")
        rows = []
        for name, path in [("Dữ liệu thô (CSV)", "/carsales/raw"), ("Dữ liệu sạch (Parquet)", "/carsales/clean/parquet"),
                           ("Dữ liệu sạch (TSV cho MapReduce)", "/carsales/clean/tsv"),
                           ("Kết quả MapReduce", "/carsales/mr"), ("Kết quả Spark SQL", "/carsales/analytics"),
                           ("Mô hình ML", "/carsales/models")]:
            s = http_json(f"{NN_HTTP}/webhdfs/v1{path}?op=GETCONTENTSUMMARY")
            if s and "ContentSummary" in s:
                cs = s["ContentSummary"]
                rows.append({"Thư mục": path, "Nội dung": name, "Số file": cs["fileCount"],
                             "Kích thước": fmt_bytes(cs["length"]),
                             "Dung lượng thực (x replication)": fmt_bytes(cs["spaceConsumed"])})
        if rows:
            st.dataframe(pd.DataFrame(rows), hide_index=True, use_container_width=True)
        else:
            st.info("Chưa có dữ liệu trên HDFS")
    with right:
        st.markdown("**🧹 Quá trình làm sạch dữ liệu (ETL)**")
        etl = load_parquet(f"{PATHS['analytics']}/etl_report")
        if etl is not None:
            etl = etl.sort_values("step")
            st.plotly_chart(px.funnel(etl, x="rows", y="step", labels={"rows": "Số dòng", "step": ""}),
                            use_container_width=True)
        else:
            st.info(NO_DATA)

    st.markdown("**⚙️ Các job gần đây trên YARN**")
    apps = http_json(f"{RM_HTTP}/ws/v1/cluster/apps?limit=50")
    if apps and apps.get("apps"):
        df = pd.DataFrame(apps["apps"]["app"])
        df = df.sort_values("startedTime", ascending=False).head(15)
        df["Thời gian chạy (s)"] = (df["elapsedTime"] / 1000).round(1)
        df["Bắt đầu"] = pd.to_datetime(df["startedTime"], unit="ms")
        st.dataframe(df[["id", "name", "applicationType", "state", "finalStatus", "Bắt đầu", "Thời gian chạy (s)"]],
                     hide_index=True, use_container_width=True)
    else:
        st.caption("Chưa có job nào.")


def page_market():
    st.title("📊 Phân tích thị trường xe cũ (Spark SQL)")
    A = PATHS["analytics"]
    tabs = st.tabs(["Hãng xe", "Năm SX & khấu hao", "Đặc điểm xe", "Theo bang", "Phân phối giá"])

    with tabs[0]:
        df = load_parquet(f"{A}/by_manufacturer")
        if df is None:
            st.info(NO_DATA)
        else:
            n = st.slider("Số hãng hiển thị", 5, min(40, len(df)), min(20, len(df)))
            top = df.sort_values("listings", ascending=False).head(n)
            c1, c2 = st.columns(2)
            c1.plotly_chart(px.bar(top, x="manufacturer", y="listings", title="Số tin rao bán theo hãng",
                                   labels={"manufacturer": "Hãng", "listings": "Số tin"}), use_container_width=True)
            c2.plotly_chart(px.bar(top.sort_values("median_price", ascending=False), x="manufacturer", y="median_price",
                                   color="avg_age", title="Giá trung vị theo hãng (màu = tuổi xe TB)",
                                   labels={"manufacturer": "Hãng", "median_price": "Giá trung vị ($)",
                                           "avg_age": "Tuổi TB"}), use_container_width=True)
            tm = load_parquet(f"{A}/top_models")
            if tm is not None:
                tm["name"] = tm["manufacturer"] + " " + tm["model"]
                st.plotly_chart(px.bar(tm.head(20), x="listings", y="name", orientation="h", color="avg_price",
                                       title="Top 20 dòng xe được rao bán nhiều nhất",
                                       labels={"listings": "Số tin", "name": "", "avg_price": "Giá TB ($)"})
                                .update_layout(yaxis={"categoryorder": "total ascending"}, height=550),
                                use_container_width=True)
            bt = load_parquet(f"{A}/brand_type_matrix")
            if bt is not None:
                pv = bt.pivot_table(index="manufacturer", columns="type", values="avg_price")
                st.plotly_chart(px.imshow(pv, aspect="auto", color_continuous_scale="Blues",
                                          title="Giá trung bình theo Hãng × Kiểu dáng ($)",
                                          labels={"color": "Giá TB"}), use_container_width=True)

    with tabs[1]:
        yr = load_parquet(f"{A}/by_year")
        dep = load_parquet(f"{A}/depreciation_by_brand")
        if yr is None:
            st.info(NO_DATA)
        else:
            c1, c2 = st.columns(2)
            c1.plotly_chart(px.line(yr, x="year", y=["avg_price", "median_price"], markers=True,
                                    title="Giá theo năm sản xuất",
                                    labels={"year": "Năm SX", "value": "Giá ($)", "variable": ""}),
                            use_container_width=True)
            c2.plotly_chart(px.bar(yr, x="year", y="listings", title="Số tin rao bán theo năm sản xuất",
                                   labels={"year": "Năm SX", "listings": "Số tin"}), use_container_width=True)
            if dep is not None:
                st.plotly_chart(px.line(dep, x="car_age", y="avg_price", color="manufacturer", markers=True,
                                        title="Đường cong khấu hao: giá TB theo tuổi xe (8 hãng phổ biến)",
                                        labels={"car_age": "Tuổi xe (năm)", "avg_price": "Giá TB ($)",
                                                "manufacturer": "Hãng"}), use_container_width=True)
            odo = load_parquet(f"{A}/by_odometer")
            if odo is not None:
                st.plotly_chart(px.bar(odo, x="odometer_k", y="avg_price", title="Giá TB theo số dặm đã đi",
                                       labels={"odometer_k": "Số dặm (nghìn)", "avg_price": "Giá TB ($)"}),
                                use_container_width=True)
            corr = load_parquet(f"{A}/correlation")
            if corr is not None:
                r = corr.iloc[0]
                c = st.columns(4)
                c[0].metric("Tương quan giá – năm SX", r["price_vs_year"])
                c[1].metric("Tương quan giá – số dặm", r["price_vs_odometer"])
                c[2].metric("Tương quan giá – tuổi xe", r["price_vs_age"])
                c[3].metric("Tương quan số dặm – tuổi xe", r["odometer_vs_age"])

    with tabs[2]:
        cols = ["seller_type", "condition", "fuel", "type", "transmission", "drive", "title_status", "paint_color",
                "cylinders"]
        choice = st.selectbox("Thuộc tính", cols, format_func=label)
        df = load_parquet(f"{A}/by_{choice}")
        if df is None:
            st.info(NO_DATA)
        else:
            c1, c2 = st.columns(2)
            c1.plotly_chart(px.pie(df, names="value", values="listings", hole=0.45,
                                   title=f"Tỉ lệ tin rao theo {label(choice).lower()}"), use_container_width=True)
            c2.plotly_chart(px.bar(df.sort_values("median_price", ascending=False), x="value", y="median_price",
                                   title=f"Giá trung vị theo {label(choice).lower()}",
                                   labels={"value": label(choice), "median_price": "Giá trung vị ($)"}),
                            use_container_width=True)

    with tabs[3]:
        df = load_parquet(f"{A}/by_state")
        if df is None:
            st.info(NO_DATA)
        else:
            metric = st.radio("Chỉ số", ["listings", "avg_price"], horizontal=True,
                              format_func=lambda m: "Số tin rao" if m == "listings" else "Giá trung bình")
            st.plotly_chart(px.choropleth(df, locations="state", locationmode="USA-states", scope="usa",
                                          color=metric, color_continuous_scale="Viridis", hover_data=list(df.columns),
                                          title="Bản đồ thị trường xe theo bang"), use_container_width=True)
            st.dataframe(df, hide_index=True, use_container_width=True)

    with tabs[4]:
        df = load_parquet(f"{A}/price_histogram")
        if df is None:
            st.info(NO_DATA)
        else:
            st.plotly_chart(px.bar(df, x="price_bin", y="listings", title="Phân phối giá bán (bước 2.500$)",
                                   labels={"price_bin": "Giá ($)", "listings": "Số tin"}), use_container_width=True)


def page_mapreduce():
    st.title("🗂️ Kết quả các job MapReduce (Java)")
    st.markdown("""
- **PriceStatsJob**: 1 lần đọc dữ liệu → thống kê *count / avg / min / max* theo nhiều chiều.
  Dùng **custom Writable** (`PriceStatsWritable`), **Combiner**, **2 reducer**, **Counters**.
- **TopModelsJob**: Top-N dòng xe phổ biến nhất theo từng hãng (combiner gộp số đếm ngay trên node map).
""")
    stats = load_tsv(f"{PATHS['mr']}/price_stats", MR_PRICESTATS_COLUMNS,
                     numeric=("listings", "avg_price", "min_price", "max_price"))
    if stats is None:
        st.info(NO_DATA)
        return
    dims = sorted(stats["dimension"].unique())
    dim = st.selectbox("Chiều phân tích", dims, format_func=label,
                       index=dims.index("manufacturer") if "manufacturer" in dims else 0)
    df = stats[stats["dimension"] == dim].copy()
    order_by_value = dim in ("year", "odometer_bucket", "age_bucket", "price_bucket", "cylinders")
    df = df.sort_values("value" if order_by_value else "listings", ascending=order_by_value)
    if len(df) > 40 and not order_by_value:
        df = df.head(40)
    c1, c2 = st.columns(2)
    c1.plotly_chart(px.bar(df, x="value", y="listings", title=f"Số tin theo {label(dim).lower()}",
                           labels={"value": label(dim), "listings": "Số tin"}), use_container_width=True)
    c2.plotly_chart(px.bar(df, x="value", y="avg_price", error_y=None,
                           title=f"Giá trung bình theo {label(dim).lower()}",
                           labels={"value": label(dim), "avg_price": "Giá TB ($)"}), use_container_width=True)
    st.dataframe(df.drop(columns=["dimension"]), hide_index=True, use_container_width=True)

    st.subheader("🏆 Top dòng xe của từng hãng")
    top = load_tsv(f"{PATHS['mr']}/top_models", MR_TOPMODELS_COLUMNS,
                   numeric=("rank", "listings", "manufacturer_total"))
    if top is not None:
        manus = top.groupby("manufacturer")["manufacturer_total"].max().sort_values(ascending=False).index.tolist()
        m = st.selectbox("Hãng xe", manus)
        sub = top[top["manufacturer"] == m].sort_values("rank")
        sub["share_%"] = (100 * sub["listings"] / sub["manufacturer_total"]).round(1)
        st.plotly_chart(px.bar(sub, x="model", y="listings", text="share_%",
                               title=f"Top dòng xe của {m} (nhãn = % trong hãng)",
                               labels={"model": "Dòng xe", "listings": "Số tin"}), use_container_width=True)


def page_model():
    st.title("🤖 Mô hình dự đoán giá (Spark MLlib)")
    M = PATHS["models"]
    metrics = load_parquet(f"{M}/metrics")
    if metrics is None:
        st.info(NO_DATA)
        return
    best = metrics[metrics["is_best"]].iloc[0]
    st.success(f"Mô hình tốt nhất: **{best['model']}**: R² = {best['r2']:.3f}, MAE = {usd(best['mae'])}, "
               f"sai số tương đối TB (MAPE) = {best['mape'] * 100:.1f}%")
    show = metrics[["model", "r2", "rmse", "mae", "mape", "train_seconds", "is_best"]].copy()
    show["mape"] = (show["mape"] * 100).round(1)
    show = show.rename(columns={"model": "Mô hình", "r2": "R²", "rmse": "RMSE ($)", "mae": "MAE ($)",
                                "mape": "MAPE (%)", "train_seconds": "Thời gian train (s)", "is_best": "Tốt nhất"})
    st.dataframe(show.round(3), hide_index=True, use_container_width=True)

    c1, c2 = st.columns(2)
    c1.plotly_chart(px.bar(metrics, x="model", y="r2", title="So sánh R² (càng cao càng tốt)",
                           labels={"model": "", "r2": "R²"}), use_container_width=True)
    c2.plotly_chart(px.bar(metrics, x="model", y="mae", title="So sánh MAE ($, càng thấp càng tốt)",
                           labels={"model": "", "mae": "MAE ($)"}), use_container_width=True)

    fi = load_parquet(f"{M}/feature_importance")
    pred = load_parquet(f"{M}/predictions_sample")
    c1, c2 = st.columns(2)
    if fi is not None:
        fi["feature_vi"] = fi["feature"].map(label)
        c1.plotly_chart(px.bar(fi.sort_values("importance"), x="importance", y="feature_vi", orientation="h",
                               title=f"Mức độ ảnh hưởng của thuộc tính ({fi['model'].iloc[0]})",
                               labels={"importance": "Importance", "feature_vi": ""}), use_container_width=True)
    if pred is not None:
        lim = float(pred[["price", "pred_price"]].quantile(0.99).max())
        fig = px.scatter(pred, x="price", y="pred_price", opacity=0.35, hover_data=["manufacturer", "year", "odometer"],
                         title="Giá thật vs giá dự đoán (tập test)",
                         labels={"price": "Giá thật ($)", "pred_price": "Giá dự đoán ($)"})
        fig.add_shape(type="line", x0=0, y0=0, x1=lim, y1=lim, line={"dash": "dash", "color": "red"})
        fig.update_xaxes(range=[0, lim])
        fig.update_yaxes(range=[0, lim])
        c2.plotly_chart(fig, use_container_width=True)


def page_predict():
    st.title("💰 Dự đoán giá bán xe")
    model = load_model()
    opts = load_parquet(f"{PATHS['models']}/options")
    mopts = load_parquet(f"{PATHS['models']}/model_options")
    metrics = load_parquet(f"{PATHS['models']}/metrics")
    if model is None or opts is None or mopts is None:
        st.info(NO_DATA)
        return

    def choices(col, default=None):
        vals = opts[opts["column"] == col].sort_values("listings", ascending=False)["value"].tolist()
        idx = vals.index(default) if default in vals else 0
        return vals, idx

    c1, c2 = st.columns(2)
    manus, mi = choices("manufacturer", "toyota")
    manufacturer = c1.selectbox("Hãng xe", manus, index=mi)
    models = mopts[mopts["manufacturer"] == manufacturer].sort_values("listings", ascending=False)["model"].tolist()
    model_top = c2.selectbox("Dòng xe", models + ["other"], help="'other' = dòng xe ít phổ biến")

    ov = load_parquet(f"{PATHS['analytics']}/overview")
    min_year, max_year = (int(ov["min_year"].iloc[0]), int(ov["max_year"].iloc[0])) if ov is not None else (1990, 2026)

    with st.form("predict"):
        c = st.columns(4)
        year = c[0].slider("Năm sản xuất", min_year, max_year, min(max(2018, min_year), max_year))
        odometer = c[1].number_input("Số dặm đã đi (mile)", 0, 400000, 60000, step=5000)
        vals, i = choices("condition", "good")
        condition = c[2].selectbox("Tình trạng", vals, index=i)
        vals, i = choices("seller_type", "dealer")
        seller = c[3].selectbox("Người bán", vals, index=i, help="dealer = đại lý, owner = chủ xe tự bán")
        c = st.columns(4)
        vals, i = choices("fuel", "gas")
        fuel = c[0].selectbox("Nhiên liệu", vals, index=i)
        vals, i = choices("transmission", "automatic")
        transmission = c[1].selectbox("Hộp số", vals, index=i)
        vals, i = choices("drive")
        drive = c[2].selectbox("Dẫn động", vals, index=i)
        vals, i = choices("cylinders_cat")
        cylinders = c[3].selectbox("Số xi-lanh", vals, index=i)
        c = st.columns(4)
        vals, i = choices("type")
        car_type = c[0].selectbox("Kiểu dáng", vals, index=i)
        vals, i = choices("paint_color")
        paint = c[1].selectbox("Màu sơn", vals, index=i)
        vals, i = choices("title_status", "clean")
        title = c[2].selectbox("Giấy tờ (title)", vals, index=i)
        vals, i = choices("state", "ca")
        state = c[3].selectbox("Bang", vals, index=i)
        submitted = st.form_submit_button("🔮 Dự đoán giá", type="primary", use_container_width=True)

    if not submitted:
        return
    row = {"manufacturer": manufacturer, "model_top": model_top, "condition": condition, "cylinders_cat": cylinders,
           "fuel": fuel, "title_status": title, "transmission": transmission, "drive": drive, "type": car_type,
           "paint_color": paint, "state": state, "seller_type": seller,
           "year": int(year), "odometer": float(odometer)}
    spark = get_spark()
    sdf = spark.createDataFrame(pd.DataFrame([row])[CATEGORICAL_FEATURES + ["year", "odometer"]])
    log_pred = model.transform(sdf).select("log_pred").first()[0]
    price = math.expm1(log_pred)

    mae = float(metrics[metrics["is_best"]]["mae"].iloc[0]) if metrics is not None else None
    c1, c2, c3 = st.columns(3)
    c1.metric("Giá dự đoán", usd(price))
    if mae:
        c2.metric("Khoảng tham khảo (± MAE)", f"{usd(max(0, price - mae))} – {usd(price + mae)}")

    # So sánh với các tin rao tương tự trong dữ liệu
    from pyspark.sql import functions as F
    clean = spark.read.parquet(PATHS["clean_parquet"])
    cond = (F.col("manufacturer") == manufacturer) & F.col("year").between(year - 1, year + 1)
    if model_top != "other":
        cond = cond & (F.col("model") == model_top)
    similar = clean.filter(cond).agg(F.count("*").alias("n"), F.expr("percentile_approx(price, 0.5)").alias("median"),
                                     F.avg("odometer").alias("odo")).first()
    if similar["n"]:
        c3.metric("Giá trung vị của xe tương tự", usd(similar["median"]),
                  help=f"{similar['n']:,} tin rao cùng hãng/dòng, năm {year - 1}–{year + 1}, "
                       f"số dặm TB {similar['odo']:,.0f}")
    st.caption(f"Xe tương tự: {similar['n']:,} tin rao cùng hãng, cùng dòng, năm sản xuất ±1.")


PAGES = {
    "🏠 Tổng quan & cụm Hadoop": page_overview,
    "📊 Phân tích thị trường": page_market,
    "🗂️ Kết quả MapReduce": page_mapreduce,
    "🤖 Mô hình dự đoán": page_model,
    "💰 Dự đoán giá xe": page_predict,
}

with st.sidebar:
    st.header("🚗 Car Sales Analytics")
    page = st.radio("Chức năng", list(PAGES))
    st.divider()
    if st.button("🔄 Tải lại dữ liệu"):
        st.cache_data.clear()
        st.cache_resource.clear()
        st.rerun()
    st.caption("Big Data · VKU")

PAGES[page]()

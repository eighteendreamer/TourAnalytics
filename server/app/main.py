# -*- coding: utf-8 -*-
"""
旅游大数据可视化后端 API (FastAPI)
===================================
- 运行环境: 远端容器 conda(PyTorch) python, 监听 0.0.0.0:8081(已映射到宿主机)
- 数据来源: MySQL tour_analytics 库的 ADS 层结果表
- 前端: 本地浏览器通过 http://localhost:8081/api/... 跨域访问

启动(容器内 server/app 目录):
  /opt/software/conda/envs/PyTorch/bin/python -m uvicorn main:app --host 0.0.0.0 --port 8081
"""

import os
import pymysql
from pymysql.cursors import DictCursor
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles

# ---- MySQL 连接配置(可用环境变量覆盖) ----
DB = dict(
    host=os.getenv("TOUR_DB_HOST", "localhost"),
    port=int(os.getenv("TOUR_DB_PORT", "3306")),
    user=os.getenv("TOUR_DB_USER", "root"),
    password=os.getenv("TOUR_DB_PASSWORD", "qwer4321"),
    database=os.getenv("TOUR_DB_NAME", "tour_analytics"),
    charset="utf8mb4",
)

# 允许访问的 ADS 表白名单(防止任意表名注入)
ADS_TABLES = {
    "province_flow": "ads_province_flow",
    "month_trend": "ads_month_trend",
    "spot_type_dist": "ads_spot_type_dist",
    "spot_top": "ads_spot_top",
    "sentiment_dist": "ads_sentiment_dist",
    "age_consume": "ads_age_consume",
    "travel_mode_dist": "ads_travel_mode_dist",
    "weekday_flow": "ads_weekday_flow",
    "consume_level_dist": "ads_consume_level_dist",
    "year_overview": "ads_year_overview",
}

app = FastAPI(title="TourAnalytics API", version="1.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


def query(sql, args=None):
    """执行查询, 返回 list[dict]。每次请求建立短连接(看板低并发, 足够)。"""
    conn = pymysql.connect(cursorclass=DictCursor, **DB)
    try:
        with conn.cursor() as cur:
            cur.execute(sql, args or ())
            return cur.fetchall()
    finally:
        conn.close()


@app.get("/api/health")
def health():
    try:
        query("select 1")
        return {"status": "ok", "db": DB["database"]}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"DB error: {e}")


@app.get("/api/tables")
def list_tables():
    """返回可用的数据集 key 列表。"""
    return {"datasets": list(ADS_TABLES.keys())}


@app.get("/api/kpi")
def kpi():
    """首页 KPI 汇总指标。"""
    rows = query("""
        select
            sum(visitor_cnt)                                   as total_visitors,
            round(sum(total_consume), 2)                       as total_consume,
            round(sum(visitor_cnt * avg_satisfaction)
                  / sum(visitor_cnt), 2)                       as avg_satisfaction,
            min(year)                                          as year_start,
            max(year)                                          as year_end
        from ads_year_overview
    """)
    k = rows[0] if rows else {}
    prov = query("select count(*) as c from ads_province_flow")
    k["province_count"] = prov[0]["c"] if prov else 0
    return k


@app.get("/api/ads/{dataset}")
def get_dataset(dataset: str):
    """按数据集 key 返回对应 ADS 表全部数据。"""
    table = ADS_TABLES.get(dataset)
    if not table:
        raise HTTPException(status_code=404, detail=f"未知数据集: {dataset}")
    return query(f"select * from {table}")


# ---- 托管前端静态页面 ----
# 默认指向项目内 fronted 目录(相对 main.py: ../../fronted), 可用环境变量覆盖。
# 必须在所有 /api 路由之后挂载到 "/", 这样 API 优先匹配, 其余路径走前端。
FRONTEND_DIR = os.path.abspath(
    os.getenv("TOUR_FRONTEND_DIR",
              os.path.join(os.path.dirname(__file__), "..", "..", "fronted"))
)
if os.path.isdir(FRONTEND_DIR):
    app.mount("/", StaticFiles(directory=FRONTEND_DIR, html=True), name="frontend")
    print(f"[frontend] 已挂载前端目录: {FRONTEND_DIR}  ->  http://localhost:8081/")
else:
    print(f"[frontend] 未找到前端目录: {FRONTEND_DIR} (仅提供 API)")


# 直接 python main.py 启动(IDE 运行按钮亦可); 等价于:
#   python -m uvicorn main:app --host 0.0.0.0 --port 8081
if __name__ == "__main__":
    import uvicorn
    port = int(os.getenv("TOUR_API_PORT", "8081"))
    print(f"启动中... 浏览器打开  http://localhost:{port}/")
    uvicorn.run(app, host="0.0.0.0", port=port)

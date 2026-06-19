# -*- coding: utf-8 -*-
"""
旅游大数据 Hive 分层数仓构建 + ADS 导出 MySQL（路线B / 步骤3 数据存储+管理）
================================================================================
分层:
  ODS  ods_tour_detail   清洗后全量明细, 按 year 分区
  DWD  dwd_tour_fact      明细事实表(去重文本, 标准化), 按 year, month 分区
  DWS  dws_*              主题轻聚合宽表(省份/时间/景点/游客画像)
  ADS  ads_*              面向可视化的应用指标, 同时落 Hive 并导出 MySQL

数据流:
  清洗Parquet → ODS(Hive) → DWD(Hive) → DWS(Hive) → ADS(Hive) → MySQL → 可视化

环境(本容器已验证):
  Hive metastore : thrift://localhost:9083 (版本 3.1.3)
  Hive warehouse : hdfs://localhost:8020/user/hive/warehouse
  MySQL          : localhost:3306  root/qwer4321

运行(容器内):
  spark-submit --master local[*] build_warehouse.py
  或直接: /opt/software/conda/envs/PyTorch/bin/python build_warehouse.py
可选参数:
  --clean-parquet <路径>  清洗后 Parquet 目录(默认 项目/data/clean/parquet)
  --skip-mysql            只建 Hive 数仓, 不导出 MySQL
"""

import os
import argparse
import socket
import subprocess
import time
from pyspark.sql import SparkSession, functions as F

# ----------------------------------------------------------------------------
# 路径与连接配置
# ----------------------------------------------------------------------------
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.abspath(os.path.join(SCRIPT_DIR, os.pardir, os.pardir))
DEFAULT_CLEAN_PARQUET = os.path.join(PROJECT_ROOT, "data", "clean", "parquet")

HIVE_DB = "tour_db"
HIVE_METASTORE_URIS = "thrift://localhost:9083"
HIVE_WAREHOUSE = "hdfs://localhost:8020/user/hive/warehouse"
HIVE_METASTORE_VERSION = "3.1.3"
HIVE_METASTORE_JARS_PATH = "file:///opt/software/hive/lib/*"

MYSQL_HOST = "localhost"
MYSQL_PORT = 3306
MYSQL_DB = "tour_analytics"
MYSQL_USER = "root"
MYSQL_PASSWORD = "qwer4321"
MYSQL_DRIVER = "com.mysql.cj.jdbc.Driver"


def parse_args():
    p = argparse.ArgumentParser(description="Hive 分层数仓构建 + ADS 导出 MySQL")
    p.add_argument("--clean-parquet", default=DEFAULT_CLEAN_PARQUET,
                   help="清洗后 Parquet 目录(本地路径自动补 file://)")
    p.add_argument("--skip-mysql", action="store_true", help="跳过 ADS 导出 MySQL")
    return p.parse_args()


def to_uri(path):
    """不带 scheme 的本地路径补成 file:// 绝对路径(容器默认 FS 是 HDFS)。"""
    if "://" in path:
        return path
    return "file://" + os.path.abspath(path)


def _port_open(host, port, timeout=2):
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.settimeout(timeout)
    try:
        s.connect((host, int(port)))
        return True
    except OSError:
        return False
    finally:
        s.close()


def ensure_metastore(host="localhost", port=9083, wait=120):
    """运行前确保 Hive Metastore 服务在线; 不在线则后台启动并等待就绪。
    注: metastore 服务(RunJar HiveMetaStore)在 Java11 下可正常启动,
        与不可用的 hive CLI 不同。"""
    if _port_open(host, port):
        print(f"[metastore] 已在运行 ({host}:{port})")
        return
    print(f"[metastore] 未检测到 {host}:{port}, 正在后台启动 hive --service metastore ...")
    subprocess.Popen(
        "nohup /opt/software/hive/bin/hive --service metastore "
        "> /tmp/hive_metastore.log 2>&1 &",
        shell=True,
    )
    waited = 0
    while waited < wait:
        time.sleep(3)
        waited += 3
        if _port_open(host, port):
            print(f"[metastore] 启动成功 (等待 {waited}s)")
            return
    raise RuntimeError(
        f"[metastore] {wait}s 内未就绪, 请检查 /tmp/hive_metastore.log")


def build_spark():
    return (
        SparkSession.builder
        .appName("TourAnalytics-Warehouse")
        .config("spark.sql.warehouse.dir", HIVE_WAREHOUSE)
        .config("hive.metastore.uris", HIVE_METASTORE_URIS)
        .config("spark.sql.hive.metastore.version", HIVE_METASTORE_VERSION)
        .config("spark.sql.hive.metastore.jars", "path")
        .config("spark.sql.hive.metastore.jars.path", HIVE_METASTORE_JARS_PATH)
        .config("spark.sql.session.timeZone", "Asia/Shanghai")
        # 动态分区
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("hive.exec.dynamic.partition", "true")
        .config("hive.exec.dynamic.partition.mode", "nonstrict")
        .enableHiveSupport()
        .getOrCreate()
    )


def mysql_url():
    return (f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DB}"
            f"?createDatabaseIfNotExist=true&useSSL=false&allowPublicKeyRetrieval=true"
            f"&useUnicode=true&characterEncoding=utf8&serverTimezone=Asia/Shanghai")


def save_hive(df, table, partition_cols=None):
    """写入 Hive 托管表(Parquet)。partition_cols 指定则分区存储。"""
    writer = df.write.mode("overwrite").format("hive").option("fileFormat", "parquet")
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    writer.saveAsTable(f"{HIVE_DB}.{table}")
    print(f"  [Hive] {HIVE_DB}.{table}  写入完成"
          + (f"  分区:{partition_cols}" if partition_cols else ""))


def export_mysql(df, table):
    """ADS 表导出到 MySQL(整表覆盖)。"""
    (df.write
       .mode("overwrite")
       .format("jdbc")
       .option("url", mysql_url())
       .option("dbtable", table)
       .option("user", MYSQL_USER)
       .option("password", MYSQL_PASSWORD)
       .option("driver", MYSQL_DRIVER)
       .option("truncate", "false")
       .save())
    print(f"  [MySQL] {MYSQL_DB}.{table}  导出完成")


# ============================================================================
# 各层构建
# ============================================================================
def build_ods(spark, clean_uri):
    """ODS: 清洗明细全量, 按 year 分区。"""
    print("== 构建 ODS 层 ==")
    df = spark.read.parquet(clean_uri)
    # year 作为分区列需放最后; saveAsTable(partitionBy) 会自动处理
    save_hive(df, "ods_tour_detail", partition_cols=["year"])
    return spark.table(f"{HIVE_DB}.ods_tour_detail")


def build_dwd(spark):
    """DWD: 明细事实表, 去掉重文本字段(spot_intro), 按 year, month 分区。"""
    print("== 构建 DWD 层 ==")
    ods = spark.table(f"{HIVE_DB}.ods_tour_detail")
    dwd = ods.select(
        "tourist_id", "age", "age_group", "gender", "source_region",
        "duration_days", "is_zero_duration", "travel_mode", "spot_count",
        "consumption", "daily_per_capita", "consume_level", "is_per_capita_outlier",
        "spot_name", "spot_type", "ticket_price", "spot_location", "province",
        "spot_sales", "travel_date", "quarter", "day",
        "weekday", "weekday_name", "is_weekend", "year_month",
        "satisfaction", "is_score_valid", "sentiment",
        "year", "month",
    )
    save_hive(dwd, "dwd_tour_fact", partition_cols=["year", "month"])
    return spark.table(f"{HIVE_DB}.dwd_tour_fact")


def build_dws(spark):
    """DWS: 主题轻聚合宽表。"""
    print("== 构建 DWS 层 ==")
    dwd = spark.table(f"{HIVE_DB}.dwd_tour_fact")
    dwd.createOrReplaceTempView("dwd")

    # 省份主题(年×省)
    dws_province = spark.sql("""
        select year, province,
               count(*)                         as visitor_cnt,
               round(sum(consumption),2)        as total_consume,
               round(avg(daily_per_capita),2)   as avg_per_capita,
               round(avg(satisfaction),2)       as avg_satisfaction,
               round(avg(ticket_price),2)       as avg_ticket
        from dwd group by year, province
    """)
    save_hive(dws_province, "dws_province_da")

    # 时间主题(年×月)
    dws_time = spark.sql("""
        select year, month, year_month,
               count(*)                         as visitor_cnt,
               round(sum(consumption),2)        as total_consume,
               round(avg(daily_per_capita),2)   as avg_per_capita,
               round(avg(satisfaction),2)       as avg_satisfaction
        from dwd group by year, month, year_month
    """)
    save_hive(dws_time, "dws_time_da")

    # 景点主题(年×景点)
    dws_spot = spark.sql("""
        select year, spot_name, spot_type, province,
               count(*)                         as visitor_cnt,
               round(avg(ticket_price),2)       as avg_ticket,
               max(spot_sales)                  as spot_sales,
               round(avg(satisfaction),2)       as avg_satisfaction
        from dwd group by year, spot_name, spot_type, province
    """)
    save_hive(dws_spot, "dws_spot_da")

    # 游客画像主题(年×年龄段×性别×旅游方式)
    dws_user = spark.sql("""
        select year, age_group, gender, travel_mode,
               count(*)                         as visitor_cnt,
               round(avg(daily_per_capita),2)   as avg_per_capita,
               round(avg(satisfaction),2)       as avg_satisfaction
        from dwd group by year, age_group, gender, travel_mode
    """)
    save_hive(dws_user, "dws_user_da")


def build_ads(spark):
    """ADS: 面向可视化的应用指标(全量口径)。返回 {表名: df} 供导出 MySQL。"""
    print("== 构建 ADS 层 ==")
    dwd = spark.table(f"{HIVE_DB}.dwd_tour_fact")
    dwd.createOrReplaceTempView("dwd")
    ads = {}

    # 1. 各省客流/消费/满意度(地图)
    ads["ads_province_flow"] = spark.sql("""
        select province,
               count(*)                       as visitor_cnt,
               round(sum(consumption),2)      as total_consume,
               round(avg(daily_per_capita),2) as avg_per_capita,
               round(avg(satisfaction),2)     as avg_satisfaction
        from dwd group by province order by visitor_cnt desc
    """)

    # 2. 月度趋势(折线)
    ads["ads_month_trend"] = spark.sql("""
        select year_month,
               count(*)                       as visitor_cnt,
               round(sum(consumption),2)      as total_consume,
               round(avg(satisfaction),2)     as avg_satisfaction
        from dwd group by year_month order by year_month
    """)

    # 3. 景点类型分布(饼)
    ads["ads_spot_type_dist"] = spark.sql("""
        select spot_type,
               count(*)                       as visitor_cnt,
               round(avg(satisfaction),2)     as avg_satisfaction
        from dwd group by spot_type order by visitor_cnt desc
    """)

    # 4. 热门景点 TOP20(柱)
    ads["ads_spot_top"] = spark.sql("""
        select spot_name, province, spot_type,
               count(*)                       as visitor_cnt,
               round(avg(satisfaction),2)     as avg_satisfaction
        from dwd group by spot_name, province, spot_type
        order by visitor_cnt desc limit 20
    """)

    # 5. 评论情感分布(饼)
    total = dwd.count()
    ads["ads_sentiment_dist"] = (
        spark.sql("""
            select sentiment, count(*) as cnt
            from dwd group by sentiment
        """).withColumn("pct", F.round(F.col("cnt") / F.lit(total) * 100, 2))
    )

    # 6. 年龄段消费与满意度(柱)
    ads["ads_age_consume"] = spark.sql("""
        select age_group,
               count(*)                       as visitor_cnt,
               round(avg(daily_per_capita),2) as avg_per_capita,
               round(avg(satisfaction),2)     as avg_satisfaction
        from dwd group by age_group order by visitor_cnt desc
    """)

    # 7. 旅游方式分布(饼/柱)
    ads["ads_travel_mode_dist"] = spark.sql("""
        select travel_mode,
               count(*)                       as visitor_cnt,
               round(avg(consumption),2)      as avg_consume,
               round(avg(satisfaction),2)     as avg_satisfaction
        from dwd group by travel_mode order by visitor_cnt desc
    """)

    # 8. 星期客流分布(柱)
    ads["ads_weekday_flow"] = spark.sql("""
        select weekday, weekday_name,
               count(*)                       as visitor_cnt,
               round(avg(consumption),2)      as avg_consume
        from dwd group by weekday, weekday_name order by weekday
    """)

    # 9. 消费分档分布(饼)
    ads["ads_consume_level_dist"] = (
        spark.sql("""
            select consume_level, count(*) as cnt
            from dwd group by consume_level
        """).withColumn("pct", F.round(F.col("cnt") / F.lit(total) * 100, 2))
    )

    # 10. 年度总览(KPI)
    ads["ads_year_overview"] = spark.sql("""
        select year,
               count(*)                       as visitor_cnt,
               round(sum(consumption),2)      as total_consume,
               round(avg(daily_per_capita),2) as avg_per_capita,
               round(avg(satisfaction),2)     as avg_satisfaction
        from dwd group by year order by year
    """)

    # 落 Hive
    for name, df in ads.items():
        save_hive(df, name)
    return ads


def main():
    args = parse_args()
    clean_uri = to_uri(args.clean_parquet)

    # 运行前确保 Hive Metastore 在线
    ensure_metastore()

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    print("=" * 60)
    print("Hive 分层数仓构建")
    print(f"清洗Parquet: {clean_uri}")
    print(f"Hive 库    : {HIVE_DB}")
    print("=" * 60)

    spark.sql(f"create database if not exists {HIVE_DB}")

    build_ods(spark, clean_uri)
    build_dwd(spark)
    build_dws(spark)
    ads = build_ads(spark)

    # ---- ADS 导出 MySQL ----
    if not args.skip_mysql:
        print("== 导出 ADS 到 MySQL ==")
        for name, df in ads.items():
            export_mysql(df, name)

    # ---- 汇总报告 ----
    print("-" * 60)
    print("数仓构建报告")
    print("-" * 60)
    for layer_tbl in ["ods_tour_detail", "dwd_tour_fact",
                      "dws_province_da", "dws_time_da", "dws_spot_da", "dws_user_da"]:
        cnt = spark.table(f"{HIVE_DB}.{layer_tbl}").count()
        print(f"  {HIVE_DB}.{layer_tbl:<18}: {cnt} 行")
    print("  ADS 表: " + ", ".join(ads.keys()))
    print("-" * 60)
    print("ODS 分区:")
    spark.sql(f"show partitions {HIVE_DB}.ods_tour_detail").show(truncate=False)

    spark.stop()
    print("=" * 60)
    print("数仓构建完成")
    print("=" * 60)


if __name__ == "__main__":
    main()

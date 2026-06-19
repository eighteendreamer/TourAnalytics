# -*- coding: utf-8 -*-
"""
旅游大数据清洗脚本（PySpark / 路线B）
=====================================
输入: data/lvyoudataset.csv  (GBK 编码, 136327 行 x 26 列)
输出:
  - data/clean/parquet/   清洗后 Parquet（列式，供 Hive 建表/导入）
  - data/clean/csv/       清洗后 UTF-8 CSV（备查）
  - 控制台打印清洗报告

清洗策略（按确认的方案）:
  P1 星期: 中文(星期一~星期日) 统一映射为数字 1~7，派生中文名与周末标记
  P2 年龄段: 放弃原脏字段，按年龄重新分箱（统一口径）
  P3 满意度评分: 仅保留 0.8~5 为有效，越界值置空 + is_score_valid 标记位（方案a）
  P4 年份: 默认全部保留（2020~2026）
  P5 游玩时长=0: 打 is_zero_duration 标记，保留
  P6 离群值: 人均日消费用 IQR 识别，仅打 is_per_capita_outlier 标记，保留
  P7 日期/年月: travel_date 转 DateType，year_month 重算为 yyyy-MM
  其它: 中文列名转英文（兼容 Hive），全字段去重兜底

一键启动(代码在本地, Spark 在 Docker):
  直接在本地运行即可, 脚本会自动把自己和数据送进容器、调用 spark-submit、
  再把清洗结果(Parquet + CSV)拉回本地:
      python clean_spark.py

  可选参数:
      python clean_spark.py --container bigdata-major
"""

import os
import sys
import argparse
import subprocess

# PySpark 仅在容器内(spark-submit 注入)可用; 本地编排模式无需 pyspark
try:
    from pyspark.sql import SparkSession, functions as F
    from pyspark.sql import types as T
    HAS_PYSPARK = True
except ImportError:
    HAS_PYSPARK = False

# ----------------------------------------------------------------------------
# 路径配置（默认基于脚本位置定位项目根目录；可被命令行参数覆盖）
# ----------------------------------------------------------------------------
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.abspath(os.path.join(SCRIPT_DIR, os.pardir, os.pardir))

DEFAULT_INPUT_CSV = os.path.join(PROJECT_ROOT, "data", "lvyoudataset.csv")
DEFAULT_OUT_PARQUET = os.path.join(PROJECT_ROOT, "data", "clean", "parquet")
DEFAULT_OUT_CSV = os.path.join(PROJECT_ROOT, "data", "clean", "csv")

# ----------------------------------------------------------------------------
# 容器运行配置（本地编排模式使用）
# ----------------------------------------------------------------------------
DEFAULT_CONTAINER = "bigdata-major"
CONTAINER_WORKDIR = "/tmp/tour"
SPARK_SUBMIT = "/opt/software/spark/bin/spark-submit"
HDFS_BIN = "/opt/software/hadoop/bin/hdfs"
# Spark eventLog 目录(spark-defaults.conf 中配置), 运行前需确保其在 HDFS 上存在
SPARK_EVENTLOG_DIR = "/spark-logs"


def parse_args():
    p = argparse.ArgumentParser(description="旅游数据 PySpark 清洗(一键启动)")
    p.add_argument("--input", default=DEFAULT_INPUT_CSV, help="输入 CSV 路径(GBK)")
    p.add_argument("--output-parquet", default=DEFAULT_OUT_PARQUET, help="Parquet 输出目录")
    p.add_argument("--output-csv", default=DEFAULT_OUT_CSV, help="CSV 输出目录")
    p.add_argument("--container", default=DEFAULT_CONTAINER, help="运行 Spark 的 Docker 容器名")
    p.add_argument("--in-container", action="store_true",
                   help="内部标记: 表示已在容器内由 spark-submit 调起，执行真正清洗")
    return p.parse_args()

# ----------------------------------------------------------------------------
# 中文列名 -> 英文列名 映射（对齐后续 Hive 建表）
# ----------------------------------------------------------------------------
COLUMN_MAP = {
    "游客编号": "tourist_id",
    "游客年龄": "age",
    "游客性别": "gender",
    "来源地": "source_region",
    "游玩时长（天）": "duration_days",
    "旅游方式": "travel_mode",
    "景点数量": "spot_count",
    "消费金额（元）": "consumption",
    "景点名称": "spot_name",
    "景点类型": "spot_type",
    "景点门票价格（元）": "ticket_price",
    "景点所在地": "spot_location",
    "省份": "province",
    "游玩日期": "travel_date",
    "景区简介": "spot_intro",
    "景区销量": "spot_sales",
    "年份": "year",
    "月份": "month",
    "季度": "quarter",
    "星期": "weekday",
    "人均日消费": "daily_per_capita",
    "年龄段": "age_group",       # 将被重建
    "满意度评分": "satisfaction",
    "评论情感倾向": "sentiment",
    "年月": "year_month",        # 将被重算
    "日": "day",
}

# 中文星期 -> 数字映射
WEEKDAY_CN_TO_NUM = {
    "星期一": 1, "星期二": 2, "星期三": 3, "星期四": 4,
    "星期五": 5, "星期六": 6, "星期日": 7, "星期天": 7,
}
WEEKDAY_NUM_TO_CN = {
    1: "周一", 2: "周二", 3: "周三", 4: "周四",
    5: "周五", 6: "周六", 7: "周日",
}


def build_spark():
    return (
        SparkSession.builder
        .appName("TourAnalytics-Clean")
        .config("spark.sql.session.timeZone", "Asia/Shanghai")
        .config("spark.sql.parquet.writeLegacyFormat", "true")
        .getOrCreate()
    )


def load_raw(spark, input_csv):
    """读取 GBK 编码 CSV，全部按 string 读入，后续显式转型。"""
    df = (
        spark.read
        .option("header", "true")
        .option("encoding", "GBK")
        .option("multiLine", "true")     # 景区简介可能含换行
        .option("quote", '"')
        .option("escape", '"')
        .option("inferSchema", "false")
        .csv(input_csv)
    )
    # 中文列名 -> 英文列名
    for cn, en in COLUMN_MAP.items():
        if cn in df.columns:
            df = df.withColumnRenamed(cn, en)
    return df


def cast_types(df):
    """字段显式转型。"""
    int_cols = ["tourist_id", "age", "duration_days", "spot_count",
                "spot_sales", "year", "month", "quarter", "day"]
    double_cols = ["consumption", "ticket_price", "daily_per_capita", "satisfaction"]

    for c in int_cols:
        df = df.withColumn(c, F.col(c).cast(T.IntegerType()))
    for c in double_cols:
        df = df.withColumn(c, F.col(c).cast(T.DoubleType()))

    # 去除文本字段首尾空白
    str_cols = ["gender", "source_region", "travel_mode", "spot_name",
                "spot_type", "spot_location", "province", "spot_intro", "sentiment"]
    for c in str_cols:
        df = df.withColumn(c, F.trim(F.col(c)))
    return df


def clean_weekday(df):
    """P1: 中文星期 -> 数字 1~7，派生中文名与周末标记。"""
    mapping = F.create_map([F.lit(x) for kv in WEEKDAY_CN_TO_NUM.items() for x in kv])
    # 若 weekday 命中中文映射则取映射值，否则按原数字字符串转 int
    df = df.withColumn(
        "weekday",
        F.coalesce(mapping[F.col("weekday")], F.col("weekday").cast(T.IntegerType()))
    )
    name_map = F.create_map([F.lit(x) for kv in WEEKDAY_NUM_TO_CN.items() for x in kv])
    df = df.withColumn("weekday_name", name_map[F.col("weekday")])
    df = df.withColumn(
        "is_weekend",
        F.when(F.col("weekday").isin(6, 7), F.lit(1)).otherwise(F.lit(0))
    )
    return df


def rebuild_age_group(df):
    """P2: 按年龄重建年龄段，统一口径。"""
    age = F.col("age")
    df = df.withColumn(
        "age_group",
        F.when(age < 18, "少年")
         .when((age >= 18) & (age <= 29), "青年")
         .when((age >= 30) & (age <= 44), "中青年")
         .when((age >= 45) & (age <= 59), "中年")
         .when(age >= 60, "老年")
         .otherwise(None)
    )
    return df


def clean_satisfaction(df):
    """P3: 满意度仅保留 0.8~5，越界置空并打标记（方案a）。"""
    valid = (F.col("satisfaction") >= 0.8) & (F.col("satisfaction") <= 5.0)
    df = df.withColumn("is_score_valid", F.when(valid, F.lit(1)).otherwise(F.lit(0)))
    df = df.withColumn("satisfaction", F.when(valid, F.col("satisfaction")).otherwise(F.lit(None)))
    return df


def clean_dates(df):
    """P7: travel_date 转 DateType，year_month 重算 yyyy-MM。"""
    # 原格式 yyyy/M/d
    df = df.withColumn("travel_date", F.to_date(F.col("travel_date"), "yyyy/M/d"))
    df = df.withColumn("year_month", F.date_format(F.col("travel_date"), "yyyy-MM"))
    return df


def flag_outliers(df):
    """P5/P6: 0天行程标记；人均日消费 IQR 离群标记（保留数据）。"""
    df = df.withColumn(
        "is_zero_duration",
        F.when(F.col("duration_days") == 0, F.lit(1)).otherwise(F.lit(0))
    )
    q1, q3 = df.approxQuantile("daily_per_capita", [0.25, 0.75], 0.01)
    iqr = q3 - q1
    upper = q3 + 1.5 * iqr
    lower = q1 - 1.5 * iqr
    df = df.withColumn(
        "is_per_capita_outlier",
        F.when((F.col("daily_per_capita") > upper) | (F.col("daily_per_capita") < lower),
               F.lit(1)).otherwise(F.lit(0))
    )
    return df, (q1, q3, lower, upper)


def add_consume_level(df):
    """派生消费分档：按人均日消费三分位 低/中/高。"""
    p33, p66 = df.approxQuantile("daily_per_capita", [0.33, 0.66], 0.01)
    df = df.withColumn(
        "consume_level",
        F.when(F.col("daily_per_capita") <= p33, "低")
         .when(F.col("daily_per_capita") <= p66, "中")
         .otherwise("高")
    )
    return df, (p33, p66)


# 输出列顺序（对齐 Hive 表结构）
FINAL_COLUMNS = [
    "tourist_id", "age", "age_group", "gender", "source_region",
    "duration_days", "is_zero_duration", "travel_mode", "spot_count",
    "consumption", "daily_per_capita", "consume_level", "is_per_capita_outlier",
    "spot_name", "spot_type", "ticket_price", "spot_location", "province",
    "spot_sales", "spot_intro",
    "travel_date", "year", "month", "quarter", "day",
    "weekday", "weekday_name", "is_weekend", "year_month",
    "satisfaction", "is_score_valid", "sentiment",
]


def to_uri(path):
    """把不带 scheme 的本地路径规范化为 file:// 绝对路径。
    容器内 Spark 默认 FS 为 HDFS, 不加 file:// 会被当成 HDFS 路径。
    已带 scheme(file://, hdfs://, s3://...)的路径原样返回。"""
    if "://" in path:
        return path
    return "file://" + os.path.abspath(path)


def add_bom_to_local_csv(csv_uri, final_name="clean_data.csv"):
    """后处理本地 file:// 输出的 CSV:
    1) 给 part 文件加 UTF-8 BOM(utf-8-sig), 使 Excel 双击不乱码;
    2) 把 Spark 默认的 part-xxxxx.csv 重命名为干净的 final_name;
    3) 清理 _SUCCESS 及 .crc 等附属文件, 目录内只保留一个 csv。
    非本地路径(HDFS 等)直接跳过, 不影响下游 Hive/Spark 使用。"""
    import glob
    if not csv_uri.startswith("file://"):
        return
    local_dir = csv_uri[len("file://"):]
    bom = b"\xef\xbb\xbf"

    parts = glob.glob(os.path.join(local_dir, "part-*.csv"))
    for part in parts:
        # 加 BOM
        with open(part, "rb") as f:
            data = f.read()
        if not data.startswith(bom):
            data = bom + data
        with open(part, "wb") as f:
            f.write(data)

    # 清理附属文件(_SUCCESS / .crc / 隐藏文件)
    for junk in glob.glob(os.path.join(local_dir, "*")):
        base = os.path.basename(junk)
        if base.startswith(".") or base == "_SUCCESS" or base.endswith(".crc"):
            os.remove(junk)

    # 重命名唯一的 part 文件为干净名称
    parts = glob.glob(os.path.join(local_dir, "part-*.csv"))
    if len(parts) == 1:
        dst = os.path.join(local_dir, final_name)
        if os.path.exists(dst):
            os.remove(dst)
        os.rename(parts[0], dst)
        print(f"[CSV] 已生成: {dst}")
    else:
        print(f"[CSV] part 文件数={len(parts)}, 跳过重命名(仅在单文件时重命名)")


def run_cleaning(args):
    """在容器内(spark-submit / 直接用 pyspark)执行的真正清洗逻辑。"""
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    # 规范化路径: 本地路径补 file:// 前缀, 避免被 Spark 当作 HDFS 路径
    input_uri = to_uri(args.input)
    parquet_uri = to_uri(args.output_parquet)
    csv_uri = to_uri(args.output_csv)

    print("=" * 60)
    print("旅游数据清洗开始")
    print(f"输入   : {input_uri}")
    print(f"Parquet: {parquet_uri}")
    print(f"CSV    : {csv_uri}")
    print("=" * 60)

    raw = load_raw(spark, input_uri)
    raw_count = raw.count()
    print(f"[读取] 原始行数: {raw_count}")

    df = cast_types(raw)
    df = clean_weekday(df)
    df = rebuild_age_group(df)
    df = clean_satisfaction(df)
    df = clean_dates(df)
    df, iqr_info = flag_outliers(df)
    df, lvl_info = add_consume_level(df)

    # 去重兜底（按业务主键 tourist_id）
    before_dedup = df.count()
    df = df.dropDuplicates(["tourist_id"])
    after_dedup = df.count()

    # 选定最终列与顺序
    df = df.select(*FINAL_COLUMNS)
    df = df.cache()
    final_count = df.count()

    # ---------------- 清洗报告 ----------------
    invalid_score = df.filter(F.col("is_score_valid") == 0).count()
    zero_dur = df.filter(F.col("is_zero_duration") == 1).count()
    outlier = df.filter(F.col("is_per_capita_outlier") == 1).count()
    null_date = df.filter(F.col("travel_date").isNull()).count()
    null_agegrp = df.filter(F.col("age_group").isNull()).count()

    print("-" * 60)
    print("清洗报告")
    print("-" * 60)
    print(f"原始行数            : {raw_count}")
    print(f"去重前/后           : {before_dedup} -> {after_dedup}")
    print(f"最终输出行数        : {final_count}")
    print(f"满意度越界(已置空)  : {invalid_score}")
    print(f"0天行程(已标记)     : {zero_dur}")
    print(f"人均日消费离群(标记): {outlier}  [IQR下界={iqr_info[2]:.2f} 上界={iqr_info[3]:.2f}]")
    print(f"消费分档阈值        : 低<= {lvl_info[0]:.2f} <中<= {lvl_info[1]:.2f} <高")
    print(f"日期解析失败(null)  : {null_date}")
    print(f"年龄段为空          : {null_agegrp}")
    print("-" * 60)
    print("清洗后 Schema:")
    df.printSchema()
    print("样例数据:")
    df.show(5, truncate=20)

    # ---------------- 落地输出 ----------------
    # 13万行数据量不大, 合并分区避免产生大量碎片小文件(默认 shuffle=200)
    print(f"[写出] Parquet -> {parquet_uri}")
    df.coalesce(4).write.mode("overwrite").parquet(parquet_uri)

    print(f"[写出] CSV(UTF-8) -> {csv_uri}")
    (df.coalesce(1)
       .write.mode("overwrite")
       .option("header", "true")
       .option("encoding", "UTF-8")
       .csv(csv_uri))

    # 给备查 CSV 加 UTF-8 BOM, 使 Excel 双击能正确按 UTF-8 解码(避免中文乱码)
    # 仅对本地 file:// 输出生效; HDFS 等远程输出跳过
    add_bom_to_local_csv(csv_uri)

    print("=" * 60)
    print("清洗完成")
    print("=" * 60)

    df.unpersist()
    spark.stop()


# ----------------------------------------------------------------------------
# 本地编排模式: 把脚本+数据送进容器, spark-submit 运行, 再把结果拉回本地
# ----------------------------------------------------------------------------
def _run(cmd):
    print(">>", " ".join(cmd))
    subprocess.run(cmd, check=True)


def orchestrate(args):
    container = args.container
    workdir = CONTAINER_WORKDIR
    c_script = f"{workdir}/clean_spark.py"
    c_input = f"{workdir}/lvyoudataset.csv"
    c_parquet = f"{workdir}/clean/parquet"
    c_csv = f"{workdir}/clean/csv"
    this_file = os.path.abspath(__file__)

    print("=" * 60)
    print(f"本地编排模式 -> 容器 [{container}]")
    print("=" * 60)

    print("==== 1/4 准备容器工作目录 ====")
    _run(["docker", "exec", container, "bash", "-lc", f"rm -rf {workdir} && mkdir -p {workdir}"])
    # 确保 Spark eventLog 的 HDFS 目录存在(mkdir -p 幂等, 已存在不会报错)
    _run(["docker", "exec", container, "bash", "-lc",
          f"{HDFS_BIN} dfs -mkdir -p {SPARK_EVENTLOG_DIR}"])

    print("==== 2/4 拷贝脚本与数据进容器 ====")
    _run(["docker", "cp", this_file, f"{container}:{c_script}"])
    _run(["docker", "cp", args.input, f"{container}:{c_input}"])

    print("==== 3/4 spark-submit 运行清洗 ====")
    # eventLog 目录已在步骤1确保存在, 直接复用容器默认配置
    submit = (
        f"cd {workdir} && "
        f"{SPARK_SUBMIT} --master 'local[*]' "
        f"clean_spark.py --in-container "
        f"--input file://{c_input} "
        f"--output-parquet file://{c_parquet} "
        f"--output-csv file://{c_csv}"
    )
    _run(["docker", "exec", container, "bash", "-lc", submit])

    print("==== 4/4 拷回清洗结果到本地 ====")
    local_out = os.path.dirname(os.path.normpath(args.output_parquet))
    if os.path.isdir(local_out):
        import shutil
        shutil.rmtree(local_out)
    os.makedirs(local_out, exist_ok=True)
    _run(["docker", "cp", f"{container}:{c_parquet}", os.path.join(local_out, "parquet")])
    _run(["docker", "cp", f"{container}:{c_csv}", os.path.join(local_out, "csv")])

    print("=" * 60)
    print(f"完成! 清洗结果已拷回: {local_out}")
    print("=" * 60)


def main():
    args = parse_args()
    # 容器内由 spark-submit 调起(可 import pyspark) -> 执行清洗
    # 本地直接运行(无 pyspark) -> 进入编排模式, 委托给容器
    if args.in_container or HAS_PYSPARK:
        if not HAS_PYSPARK:
            sys.exit("[错误] 容器内未找到 pyspark, 请确认通过 spark-submit 启动。")
        run_cleaning(args)
    else:
        orchestrate(args)


if __name__ == "__main__":
    main()

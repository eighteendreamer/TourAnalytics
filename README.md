# TourAnalytics 旅游大数据分析与可视化平台

TourAnalytics 是一个面向旅游行为数据的离线数仓分析与可视化项目。项目以原始旅游 CSV 数据为输入，使用 PySpark 完成数据清洗，使用 Hive 构建 ODS、DWD、DWS、ADS 分层数仓，将面向展示的 ADS 指标导出到 MySQL，再由 FastAPI 提供接口，最终通过 ECharts 大屏展示客流、消费、满意度、景点热度、游客画像等分析结果。

![TourAnalytics 可视化大屏](images/image.png)

## 项目概览

### 核心能力

- 对原始旅游明细数据进行标准化清洗、类型转换、派生字段计算和异常标记。
- 基于 Spark + Hive 构建离线数仓，形成明细层、主题汇总层和应用指标层。
- 将 ADS 层结果同步到 MySQL，便于后端 API 低延迟查询。
- 使用 FastAPI 提供统一数据接口，并托管静态前端页面。
- 使用 ECharts 构建可视化大屏，包括地图、趋势图、柱状图、饼图、KPI 卡片等。

### 技术栈

| 层级 | 技术/组件 | 说明 |
|---|---|---|
| 数据源 | CSV | `data/lvyoudataset.csv`，GBK 编码，约 13.6 万行、26 列 |
| 数据清洗 | PySpark | 字段转换、异常标记、分箱、去重、Parquet/CSV 输出 |
| 数据仓库 | Spark SQL + Hive | ODS/DWD/DWS/ADS 分层建模，Hive Metastore 管理元数据 |
| 存储 | HDFS + Parquet | Hive warehouse 使用 HDFS，数仓表主要以 Parquet 存储 |
| 应用库 | MySQL | 存储 ADS 展示指标，库名 `tour_analytics` |
| 后端 | FastAPI + PyMySQL | 提供 `/api/*` 数据接口，默认端口 `8081` |
| 前端 | HTML + CSS + JavaScript + ECharts | 旅游数据可视化大屏 |
| 运行环境 | Docker 容器 `bigdata-major` | 集成 Spark、Hive、Hadoop、MySQL、Python 环境 |

## 目录结构

```text
TourAnalytics/
├── data/
│   ├── lvyoudataset.csv              # 原始旅游数据，GBK 编码
│   └── clean/
│       ├── parquet/                  # Spark 清洗后的 Parquet 数据
│       └── csv/                      # Spark 清洗后的 CSV 备查数据
├── docs/
│   └── 容器操作总结.md                # 大数据容器环境与操作记录
├── fronted/
│   ├── index.html                    # 可视化大屏页面
│   ├── css/style.css                 # 页面样式
│   └── js/dashboard.js               # ECharts 图表渲染与接口调用
└── server/
    ├── app/
    │   ├── main.py                   # FastAPI 后端入口
    │   ├── requirements.txt          # 后端依赖
    │   └── start.sh                  # 容器内后端启动脚本
    └── Data_processing/
        ├── clean_spark.py            # PySpark 数据清洗脚本
        └── build_warehouse.py        # Hive 数仓构建与 MySQL 导出脚本
```

> 注：前端目录名当前为 `fronted`，后端静态托管逻辑也按该目录名查找。

## 系统架构

```mermaid
flowchart LR
    A["原始 CSV<br/>data/lvyoudataset.csv"] --> B["PySpark 数据清洗<br/>clean_spark.py"]
    B --> C1["清洗结果 Parquet<br/>data/clean/parquet"]
    B --> C2["清洗结果 CSV<br/>data/clean/csv"]
    C1 --> D["Hive ODS 层<br/>ods_tour_detail"]
    D --> E["Hive DWD 层<br/>dwd_tour_fact"]
    E --> F["Hive DWS 层<br/>主题轻聚合宽表"]
    F --> G["Hive ADS 层<br/>可视化指标表"]
    E --> G
    G --> H["MySQL<br/>tour_analytics"]
    H --> I["FastAPI 后端<br/>server/app/main.py"]
    I --> J["ECharts 可视化大屏<br/>fronted/index.html"]
```

系统采用典型的离线数仓 + 在线查询展示架构：

1. **离线加工链路**：通过 Spark 读取原始 CSV，清洗后写入 Parquet，再构建 Hive 分层数仓。
2. **应用指标链路**：ADS 层沉淀面向前端展示的聚合指标，并同步到 MySQL。
3. **服务展示链路**：FastAPI 查询 MySQL 中的 ADS 表，通过 REST API 提供给 ECharts 前端。
4. **静态资源托管**：FastAPI 同时托管 `fronted/` 目录，浏览器访问 `http://localhost:8081/` 即可打开大屏。

## 数据处理流程

### 1. 原始数据输入

原始数据位于：

```text
data/lvyoudataset.csv
```

字段包括游客编号、游客年龄、游客性别、来源地、游玩时长、旅游方式、景点数量、消费金额、景点名称、景点类型、景点所在地、省份、游玩日期、景区销量、年份、月份、星期、人均日消费、年龄段、满意度评分、评论情感倾向等。

### 2. Spark 清洗

清洗脚本：

```text
server/Data_processing/clean_spark.py
```

主要处理逻辑：

| 处理项 | 说明 |
|---|---|
| 编码读取 | 原始 CSV 使用 GBK 编码读取 |
| 字段命名 | 中文字段名转换为英文名，兼容 Hive 建表 |
| 类型转换 | 年龄、日期、消费金额、满意度等字段转换为数值或日期类型 |
| 星期标准化 | 中文星期映射为 `1~7`，并派生 `weekday_name`、`is_weekend` |
| 年龄段重建 | 根据年龄重新生成 `age_group` |
| 满意度清洗 | 仅保留 `0.8~5.0` 有效值，越界置空并用 `is_score_valid` 标记 |
| 日期重算 | `travel_date` 转为 DateType，`year_month` 重算为 `yyyy-MM` |
| 异常标记 | 标记 `duration_days=0` 和人均日消费 IQR 离群值 |
| 消费分档 | 根据人均日消费分位数生成低/中/高消费档 |
| 去重 | 按 `tourist_id` 去重 |

清洗后核心字段：

```text
tourist_id, age, age_group, gender, source_region,
duration_days, is_zero_duration, travel_mode, spot_count,
consumption, daily_per_capita, consume_level, is_per_capita_outlier,
spot_name, spot_type, ticket_price, spot_location, province,
spot_sales, spot_intro, travel_date, year, month, quarter, day,
weekday, weekday_name, is_weekend, year_month,
satisfaction, is_score_valid, sentiment
```

输出路径：

```text
data/clean/parquet/
data/clean/csv/
```

### 3. Hive 分层数仓构建

数仓脚本：

```text
server/Data_processing/build_warehouse.py
```

数据流：

```text
清洗 Parquet -> ODS -> DWD -> DWS -> ADS -> MySQL -> FastAPI -> 前端大屏
```

#### ODS 层

| 表名 | 说明 | 分区 |
|---|---|---|
| `tour_db.ods_tour_detail` | 清洗后的全量旅游明细数据 | `year` |

ODS 层保留清洗后的全字段明细，作为数仓明细源头。

#### DWD 层

| 表名 | 说明 | 分区 |
|---|---|---|
| `tour_db.dwd_tour_fact` | 标准化旅游明细事实表 | `year, month` |

DWD 层去掉较重的文本字段 `spot_intro`，保留用于分析的事实字段和维度字段。

#### DWS 层

| 表名 | 主题 | 统计粒度 | 指标 |
|---|---|---|---|
| `tour_db.dws_province_da` | 省份主题 | 年 × 省份 | 客流、总消费、人均消费、满意度、门票均价 |
| `tour_db.dws_time_da` | 时间主题 | 年 × 月 | 客流、总消费、人均消费、满意度 |
| `tour_db.dws_spot_da` | 景点主题 | 年 × 景点 | 客流、门票均价、销量、满意度 |
| `tour_db.dws_user_da` | 游客画像主题 | 年 × 年龄段 × 性别 × 旅游方式 | 客流、人均消费、满意度 |

#### ADS 层

ADS 层面向可视化展示，既写入 Hive，也导出到 MySQL。

| MySQL/Hive 表名 | API 数据集 key | 用途 |
|---|---|---|
| `ads_province_flow` | `province_flow` | 各省客流、消费、满意度地图 |
| `ads_month_trend` | `month_trend` | 月度客流、消费、满意度趋势 |
| `ads_spot_type_dist` | `spot_type_dist` | 景点类型分布 |
| `ads_spot_top` | `spot_top` | 热门景点 TOP20 |
| `ads_sentiment_dist` | `sentiment_dist` | 评论情感倾向分布 |
| `ads_age_consume` | `age_consume` | 年龄段客流、消费、满意度 |
| `ads_travel_mode_dist` | `travel_mode_dist` | 旅游方式分布 |
| `ads_weekday_flow` | `weekday_flow` | 星期客流分布 |
| `ads_consume_level_dist` | `consume_level_dist` | 消费档位分布 |
| `ads_year_overview` | `year_overview` | 年度总览 KPI |

## 后端 API

后端入口：

```text
server/app/main.py
```

默认监听：

```text
http://localhost:8081
```

### 数据库配置

后端默认连接 MySQL：

| 配置项 | 默认值 | 环境变量 |
|---|---|---|
| Host | `localhost` | `TOUR_DB_HOST` |
| Port | `3306` | `TOUR_DB_PORT` |
| User | `root` | `TOUR_DB_USER` |
| Password | `qwer4321` | `TOUR_DB_PASSWORD` |
| Database | `tour_analytics` | `TOUR_DB_NAME` |

### 接口列表

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/api/health` | 健康检查，并验证 MySQL 连接 |
| GET | `/api/tables` | 返回可访问的数据集 key |
| GET | `/api/kpi` | 返回首页 KPI 汇总指标 |
| GET | `/api/ads/{dataset}` | 返回指定 ADS 数据集全部数据 |

示例：

```bash
curl http://localhost:8081/api/health
curl http://localhost:8081/api/tables
curl http://localhost:8081/api/kpi
curl http://localhost:8081/api/ads/province_flow
```

后端使用 `ADS_TABLES` 白名单映射数据集 key 与真实表名，避免任意表名注入。

## 前端可视化

前端入口：

```text
fronted/index.html
```

图表逻辑：

```text
fronted/js/dashboard.js
```

前端默认通过同源相对路径访问接口：

```javascript
const API_BASE = "";
```

如果前端单独部署、后端部署在其他地址，可将其改为：

```javascript
const API_BASE = "http://localhost:8081";
```

### 页面图表

| 模块 | 图表类型 | 数据接口 |
|---|---|---|
| KPI 指标卡 | 数值卡片 | `/api/kpi` |
| 各省客流分布 | 中国地图 | `/api/ads/province_flow` |
| 月度客流与消费趋势 | 柱线组合图 | `/api/ads/month_trend` |
| 景点类型分布 | 饼图 | `/api/ads/spot_type_dist` |
| 评论情感倾向 | 玫瑰图 | `/api/ads/sentiment_dist` |
| 旅游方式分布 | 饼图 | `/api/ads/travel_mode_dist` |
| 热门景点 TOP10 | 横向柱状图 | `/api/ads/spot_top` |
| 年龄段消费与满意度 | 柱线组合图 | `/api/ads/age_consume` |
| 星期客流分布 | 柱状图 | `/api/ads/weekday_flow` |
| 消费分档占比 | 玫瑰图 | `/api/ads/consume_level_dist` |
| 年度总览趋势 | 柱线组合图 | `/api/ads/year_overview` |

## 运行说明

### 环境要求

项目依赖大数据容器环境，已验证环境如下：

| 组件 | 版本/位置 |
|---|---|
| Docker 容器 | `bigdata-major` |
| Spark | `/opt/software/spark` |
| Hive | 3.1.3，`/opt/software/hive` |
| Hadoop/HDFS | `hdfs://localhost:8020` |
| Hive Metastore | `thrift://localhost:9083` |
| MySQL | `localhost:3306`，`root/qwer4321` |
| Python | `/opt/software/conda/envs/PyTorch/bin/python` |

### 1. 数据清洗

在宿主机项目目录运行：

```bash
python server/Data_processing/clean_spark.py --container bigdata-major
```

脚本会自动完成：

1. 将清洗脚本和原始 CSV 拷贝到容器。
2. 在容器内通过 `spark-submit` 执行清洗。
3. 将清洗后的 Parquet 和 CSV 结果拷回本地 `data/clean/`。

也可以在容器内直接运行：

```bash
/opt/software/spark/bin/spark-submit \
  --master local[*] \
  server/Data_processing/clean_spark.py \
  --in-container \
  --input file:///path/to/lvyoudataset.csv \
  --output-parquet file:///path/to/clean/parquet \
  --output-csv file:///path/to/clean/csv
```

### 2. 构建数仓并导出 MySQL

在容器内运行：

```bash
/opt/software/spark/bin/spark-submit \
  --master local[*] \
  server/Data_processing/build_warehouse.py
```

只构建 Hive 数仓、不导出 MySQL：

```bash
/opt/software/spark/bin/spark-submit \
  --master local[*] \
  server/Data_processing/build_warehouse.py \
  --skip-mysql
```

指定清洗后的 Parquet 路径：

```bash
/opt/software/spark/bin/spark-submit \
  --master local[*] \
  server/Data_processing/build_warehouse.py \
  --clean-parquet /path/to/data/clean/parquet
```

脚本会自动检查 Hive Metastore `9083` 端口；若未启动，会尝试执行：

```bash
nohup /opt/software/hive/bin/hive --service metastore > /tmp/hive_metastore.log 2>&1 &
```

### 3. 启动后端服务

在容器内进入后端目录：

```bash
cd server/app
bash start.sh
```

或手动启动：

```bash
/opt/software/conda/envs/PyTorch/bin/python \
  -m uvicorn main:app \
  --host 0.0.0.0 \
  --port 8081
```

如果是本地 Python 环境，可先安装依赖：

```bash
pip install -r server/app/requirements.txt
```

然后运行：

```bash
cd server/app
python main.py
```

### 4. 访问前端大屏

后端启动后，浏览器访问：

```text
http://localhost:8081/
```

如果只想访问 API：

```text
http://localhost:8081/api/health
```

## 完整执行流程

```mermaid
sequenceDiagram
    participant User as 用户/调度者
    participant Clean as clean_spark.py
    participant Spark as Spark
    participant Hive as Hive 数仓
    participant MySQL as MySQL ADS库
    participant API as FastAPI
    participant Web as ECharts 前端

    User->>Clean: 执行数据清洗脚本
    Clean->>Spark: 读取 GBK CSV 并执行清洗逻辑
    Spark-->>Clean: 输出 Parquet / CSV
    User->>Spark: 执行 build_warehouse.py
    Spark->>Hive: 写入 ODS 清洗明细层
    Spark->>Hive: 构建 DWD 标准事实层
    Spark->>Hive: 构建 DWS 主题汇总层
    Spark->>Hive: 构建 ADS 应用指标层
    Spark->>MySQL: JDBC 覆盖写入 ADS 表
    User->>API: 启动 FastAPI 服务
    Web->>API: 请求 /api/kpi 和 /api/ads/{dataset}
    API->>MySQL: 查询 ADS 表
    MySQL-->>API: 返回聚合指标
    API-->>Web: 返回 JSON
    Web-->>User: 渲染可视化大屏
```

## 关键配置

### Spark/Hive 配置

`build_warehouse.py` 中的核心配置：

```text
HIVE_DB = "tour_db"
HIVE_METASTORE_URIS = "thrift://localhost:9083"
HIVE_WAREHOUSE = "hdfs://localhost:8020/user/hive/warehouse"
HIVE_METASTORE_VERSION = "3.1.3"
HIVE_METASTORE_JARS_PATH = "file:///opt/software/hive/lib/*"
```

### MySQL 配置

```text
MYSQL_HOST = "localhost"
MYSQL_PORT = 3306
MYSQL_DB = "tour_analytics"
MYSQL_USER = "root"
MYSQL_PASSWORD = "qwer4321"
```

### 后端环境变量

生产或不同机器部署时，建议使用环境变量覆盖数据库配置：

```bash
export TOUR_DB_HOST=localhost
export TOUR_DB_PORT=3306
export TOUR_DB_USER=root
export TOUR_DB_PASSWORD=qwer4321
export TOUR_DB_NAME=tour_analytics
export TOUR_API_PORT=8081
export TOUR_FRONTEND_DIR=/path/to/TourAnalytics/fronted
```

## 常见问题与排查

### 1. Spark 报 eventLog 目录不存在

现象：SparkContext 初始化失败，提示 `/spark-logs` 不存在。

处理：

```bash
/opt/software/hadoop/bin/hdfs dfs -mkdir -p /spark-logs
```

清洗脚本的容器编排模式已经包含该步骤。

### 2. 本地路径被 Spark 当成 HDFS 路径

容器内默认文件系统可能是 HDFS。如果传入普通本地路径，Spark 可能解析成 `hdfs://...`。

处理：使用 `file://` 前缀，项目脚本中的 `to_uri()` 已自动处理普通本地路径。

### 3. Hive CLI 在 Java 11 下不可用

Hive 3.1.3 的 CLI 在 Java 11 环境可能出现类加载错误。项目不依赖 Hive CLI，而是通过 Spark SQL + Hive Metastore Thrift 服务操作 Hive。

### 4. 后端健康检查失败

访问：

```bash
curl http://localhost:8081/api/health
```

如果返回 DB error，请检查：

- MySQL 是否启动。
- `tour_analytics` 库是否存在。
- ADS 表是否已经由 `build_warehouse.py` 导出。
- 后端数据库环境变量是否正确。

### 5. 前端地图或图表不显示

排查顺序：

1. 确认后端服务已启动并可访问 `/api/health`。
2. 确认 `/api/kpi` 和 `/api/ads/province_flow` 有数据。
3. 确认浏览器能访问 ECharts CDN。
4. 确认浏览器能访问中国地图 GeoJSON 地址：`https://geo.datav.aliyun.com/areas_v3/bound/100000_full.json`。

## 开发说明

### 后端新增 ADS 接口

如需新增可视化指标，一般按以下步骤：

1. 在 `build_warehouse.py` 的 `build_ads()` 中新增 ADS DataFrame。
2. 写入 Hive，并通过现有导出逻辑同步到 MySQL。
3. 在 `server/app/main.py` 的 `ADS_TABLES` 中增加数据集 key 到表名的映射。
4. 在 `fronted/js/dashboard.js` 中新增接口调用和 ECharts 渲染逻辑。
5. 在 `fronted/index.html` 中增加图表容器。

### 数据口径变更

清洗口径主要集中在：

```text
server/Data_processing/clean_spark.py
```

数仓指标口径主要集中在：

```text
server/Data_processing/build_warehouse.py
```

如果修改清洗字段、派生字段或 ADS 指标，需要重新执行：

```text
清洗 -> 构建数仓 -> 导出 MySQL -> 刷新前端
```

## 项目当前状态

- 已包含原始 CSV 数据与清洗后的 Parquet/CSV 结果。
- 已实现 Spark 清洗脚本。
- 已实现 Hive ODS/DWD/DWS/ADS 分层构建脚本。
- 已实现 ADS 到 MySQL 的导出逻辑。
- 已实现 FastAPI 后端接口与前端静态资源托管。
- 已实现 ECharts 可视化大屏。

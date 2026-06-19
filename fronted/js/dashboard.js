/* 旅游大数据可视化大屏 - 数据对接与图表渲染 */

// 后端 API 基址: 后端已托管本前端, 同源访问用相对路径即可(留空)。
// 若前端单独部署、后端在别处, 改成完整地址如 "http://localhost:8081"
const API_BASE = "";
// 中国地图 GeoJSON(省级, 名称为 "云南省" 等全称, 与数据一致)
const CHINA_GEOJSON = "https://geo.datav.aliyun.com/areas_v3/bound/100000_full.json";

const COLORS = ["#36cfff", "#ffd666", "#5ad8a6", "#ff7875", "#9d7bff",
  "#73d13d", "#ff9c6e", "#69c0ff", "#ffc53d", "#b37feb"];

const charts = {};
function initChart(id) {
  const c = echarts.init(document.getElementById(id), null, { renderer: "canvas" });
  charts[id] = c;
  return c;
}
window.addEventListener("resize", () => Object.values(charts).forEach(c => c.resize()));

async function getJSON(path) {
  const res = await fetch(API_BASE + path);
  if (!res.ok) throw new Error(path + " -> " + res.status);
  return res.json();
}

const baseGrid = { left: 50, right: 24, top: 30, bottom: 40 };
const axisStyle = {
  axisLine: { lineStyle: { color: "#3a5e8c" } },
  axisLabel: { color: "#9fc0e8" },
  splitLine: { lineStyle: { color: "rgba(80,120,180,0.15)" } },
};
const tooltip = { trigger: "axis", axisPointer: { type: "shadow" } };

function fmtNum(n) {
  if (n == null) return "-";
  n = Number(n);
  if (n >= 1e8) return (n / 1e8).toFixed(2) + "亿";
  if (n >= 1e4) return (n / 1e4).toFixed(1) + "万";
  return n.toLocaleString();
}

/* ---------- KPI ---------- */
async function loadKPI() {
  const k = await getJSON("/api/kpi");
  document.getElementById("kpiVisitors").textContent = fmtNum(k.total_visitors);
  document.getElementById("kpiConsume").textContent = fmtNum(k.total_consume);
  document.getElementById("kpiSat").textContent = k.avg_satisfaction ?? "-";
  document.getElementById("kpiProv").textContent = k.province_count ?? "-";
  document.getElementById("kpiYears").textContent =
    (k.year_start ?? "?") + " - " + (k.year_end ?? "?");
}

/* ---------- 省份地图 ---------- */
async function loadMap() {
  const geo = await fetch(CHINA_GEOJSON).then(r => r.json());
  echarts.registerMap("china", geo);
  const rows = await getJSON("/api/ads/province_flow");
  const data = rows.map(r => ({ name: r.province, value: r.visitor_cnt }));
  const max = Math.max(...data.map(d => d.value));
  const c = initChart("chartMap");
  c.setOption({
    tooltip: {
      trigger: "item",
      formatter: p => `${p.name}<br/>客流: ${fmtNum(p.value || 0)} 人次`,
    },
    visualMap: {
      min: 0, max,
      left: 20, bottom: 20,
      text: ["高", "低"],
      inRange: { color: ["#0a3d62", "#36cfff", "#ffd666"] },
      textStyle: { color: "#9fc0e8" },
      calculable: true,
    },
    series: [{
      name: "客流", type: "map", map: "china", roam: true,
      label: { show: false },
      emphasis: { label: { show: true, color: "#fff" }, itemStyle: { areaColor: "#ff9c6e" } },
      itemStyle: { borderColor: "rgba(120,180,255,0.4)", areaColor: "#0c2a4d" },
      data,
    }],
  });
}

/* ---------- 月度趋势 ---------- */
async function loadMonth() {
  const rows = await getJSON("/api/ads/month_trend");
  const x = rows.map(r => r.year_month);
  const c = initChart("chartMonth");
  c.setOption({
    tooltip,
    legend: { data: ["客流", "消费"], textStyle: { color: "#9fc0e8" }, right: 10 },
    grid: baseGrid,
    xAxis: { type: "category", data: x, ...axisStyle, axisLabel: { color: "#9fc0e8", rotate: 45, fontSize: 10 } },
    yAxis: [
      { type: "value", name: "客流", ...axisStyle },
      { type: "value", name: "消费", ...axisStyle, splitLine: { show: false } },
    ],
    series: [
      { name: "客流", type: "bar", data: rows.map(r => r.visitor_cnt), itemStyle: { color: "#36cfff" } },
      { name: "消费", type: "line", yAxisIndex: 1, smooth: true, data: rows.map(r => r.total_consume), itemStyle: { color: "#ffd666" } },
    ],
  });
}

/* ---------- 通用饼图 ---------- */
function pie(id, rows, nameKey, valKey, rose) {
  const c = initChart(id);
  c.setOption({
    tooltip: { trigger: "item", formatter: "{b}: {c} ({d}%)" },
    legend: { bottom: 0, textStyle: { color: "#9fc0e8" }, type: "scroll" },
    color: COLORS,
    series: [{
      type: "pie",
      radius: rose ? ["20%", "65%"] : ["40%", "65%"],
      center: ["50%", "45%"],
      roseType: rose ? "radius" : false,
      label: { color: "#cfe2ff", formatter: "{b}\n{d}%" },
      data: rows.map(r => ({ name: r[nameKey], value: r[valKey] })),
    }],
  });
}

async function loadSpotType() {
  pie("chartSpotType", await getJSON("/api/ads/spot_type_dist"), "spot_type", "visitor_cnt");
}
async function loadSentiment() {
  const map = { Positive: "正面", Neutral: "中性", Negative: "负面" };
  const rows = (await getJSON("/api/ads/sentiment_dist")).map(r => ({ name: map[r.sentiment] || r.sentiment, value: r.cnt }));
  pie("chartSentiment", rows, "name", "value", true);
}
async function loadTravelMode() {
  pie("chartTravelMode", await getJSON("/api/ads/travel_mode_dist"), "travel_mode", "visitor_cnt");
}
async function loadConsumeLevel() {
  pie("chartConsumeLevel", await getJSON("/api/ads/consume_level_dist"), "consume_level", "cnt", true);
}

/* ---------- 热门景点 TOP10 ---------- */
async function loadSpotTop() {
  let rows = await getJSON("/api/ads/spot_top");
  rows = rows.sort((a, b) => a.visitor_cnt - b.visitor_cnt).slice(-10);
  const c = initChart("chartSpotTop");
  c.setOption({
    tooltip,
    grid: { ...baseGrid, left: 130 },
    xAxis: { type: "value", ...axisStyle },
    yAxis: { type: "category", data: rows.map(r => r.spot_name), ...axisStyle },
    series: [{
      type: "bar",
      data: rows.map(r => r.visitor_cnt),
      itemStyle: {
        color: new echarts.graphic.LinearGradient(0, 0, 1, 0, [
          { offset: 0, color: "#0a3d62" }, { offset: 1, color: "#36cfff" }]),
        borderRadius: [0, 6, 6, 0],
      },
      label: { show: true, position: "right", color: "#cfe2ff" },
    }],
  });
}

/* ---------- 年龄段 ---------- */
async function loadAge() {
  const rows = await getJSON("/api/ads/age_consume");
  const c = initChart("chartAge");
  c.setOption({
    tooltip,
    legend: { data: ["客流", "人均消费", "满意度"], textStyle: { color: "#9fc0e8" }, right: 10, top: 0 },
    grid: baseGrid,
    xAxis: { type: "category", data: rows.map(r => r.age_group), ...axisStyle },
    yAxis: [
      { type: "value", name: "人次/元", ...axisStyle },
      { type: "value", name: "满意度", min: 0, max: 5, ...axisStyle, splitLine: { show: false } },
    ],
    series: [
      { name: "客流", type: "bar", data: rows.map(r => r.visitor_cnt), itemStyle: { color: "#36cfff" } },
      { name: "人均消费", type: "bar", data: rows.map(r => r.avg_per_capita), itemStyle: { color: "#5ad8a6" } },
      { name: "满意度", type: "line", yAxisIndex: 1, smooth: true, data: rows.map(r => r.avg_satisfaction), itemStyle: { color: "#ffd666" } },
    ],
  });
}

/* ---------- 星期 ---------- */
async function loadWeekday() {
  const rows = await getJSON("/api/ads/weekday_flow");
  const c = initChart("chartWeekday");
  c.setOption({
    tooltip,
    grid: baseGrid,
    xAxis: { type: "category", data: rows.map(r => r.weekday_name), ...axisStyle },
    yAxis: { type: "value", ...axisStyle },
    series: [{
      type: "bar", data: rows.map(r => r.visitor_cnt),
      itemStyle: {
        color: new echarts.graphic.LinearGradient(0, 0, 0, 1, [
          { offset: 0, color: "#ffd666" }, { offset: 1, color: "#0a3d62" }]),
        borderRadius: [6, 6, 0, 0],
      },
    }],
  });
}

/* ---------- 年度总览 ---------- */
async function loadYear() {
  const rows = await getJSON("/api/ads/year_overview");
  const c = initChart("chartYear");
  c.setOption({
    tooltip,
    legend: { data: ["客流", "总消费", "满意度"], textStyle: { color: "#9fc0e8" }, right: 10 },
    grid: baseGrid,
    xAxis: { type: "category", data: rows.map(r => r.year), ...axisStyle },
    yAxis: [
      { type: "value", name: "客流/消费", ...axisStyle },
      { type: "value", name: "满意度", min: 0, max: 5, ...axisStyle, splitLine: { show: false } },
    ],
    series: [
      { name: "客流", type: "bar", data: rows.map(r => r.visitor_cnt), itemStyle: { color: "#36cfff" } },
      { name: "总消费", type: "line", smooth: true, data: rows.map(r => r.total_consume), itemStyle: { color: "#5ad8a6" } },
      { name: "满意度", type: "line", yAxisIndex: 1, smooth: true, data: rows.map(r => r.avg_satisfaction), itemStyle: { color: "#ffd666" } },
    ],
  });
}

/* ---------- 启动 ---------- */
async function main() {
  const footer = document.getElementById("footer");
  try {
    await Promise.all([
      loadKPI(), loadMap(), loadMonth(), loadSpotType(), loadSentiment(),
      loadTravelMode(), loadSpotTop(), loadAge(), loadWeekday(),
      loadConsumeLevel(), loadYear(),
    ]);
    footer.textContent = "数据来源: MySQL tour_analytics (ADS层) · 更新于 " + new Date().toLocaleString();
  } catch (e) {
    footer.textContent = "加载失败: " + e.message + "  (请确认后端 " + API_BASE + " 已启动且 MySQL 可访问)";
    footer.style.color = "#ff7875";
  }
}
main();

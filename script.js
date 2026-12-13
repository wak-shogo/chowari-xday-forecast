const APP_VERSION = "20261213-v2.1";
const SYNODIC_MONTH = 29.53058867;
const YEAR_CYCLE_DAYS = 365.2425;
const COMPARE_PALETTE = [
  "#0e7490",
  "#e05a2b",
  "#2563eb",
  "#059669",
  "#d97706",
  "#7c3aed",
  "#db2777",
  "#475569",
  "#0d9488",
  "#b45309",
  "#4f46e5",
  "#be123c",
];

const state = {
  catalog: null,
  overview: null,
  payloadCache: new Map(),
  view: "now",
  shipId: null,
  speciesId: null,
  aggregateSpeciesId: null,
  compareSpecies: null,
  currentPayload: null,
  surfaceGeom: null,
  annualGeoms: {},
};

const $ = (id) => document.getElementById(id);

function setText(id, text) {
  const el = $(id);
  if (el) el.textContent = text;
}

function clamp(v, lo, hi) {
  return Math.max(lo, Math.min(hi, v));
}

function fmtDate(iso) {
  if (!iso) return "-";
  const [, m, d] = iso.split("-");
  return `${Number(m)}/${Number(d)}`;
}

function fmtPct(v) {
  if (v == null || Number.isNaN(v)) return "-";
  return `${(v * 100).toFixed(1)}%`;
}

function fmtSignedPct(v) {
  if (v == null || Number.isNaN(v)) return "-";
  const sign = v > 0 ? "+" : "";
  return `${sign}${v.toFixed(0)}%`;
}

function fmtNum(v, unit = "") {
  if (v == null || Number.isNaN(v)) return "-";
  const rounded = v >= 10 ? Math.round(v) : Number(v.toFixed(1));
  return `${rounded}${unit}`;
}

function phaseLabel(dayOfYear) {
  const d = new Date(2025, 0, clamp(Math.round(dayOfYear), 1, 365));
  return `${d.getMonth() + 1}/${d.getDate()}`;
}

function dayOfYearFromIso(iso) {
  const [y, m, d] = iso.split("-").map(Number);
  const dt = Date.UTC(y, m - 1, d);
  const start = Date.UTC(y, 0, 1);
  return Math.floor((dt - start) / 86400000) + 1;
}

function seaTempForDayOfYear(payload, dayOfYear) {
  const preds = payload?.predictions;
  if (!preds?.length) return null;
  const target = clamp(Math.round(dayOfYear), 1, 365);
  let best = null;
  let bestDist = Infinity;
  for (let i = 0; i < preds.length; i += 1) {
    const doy = dayOfYearFromIso(preds[i].date);
    const rawDiff = Math.abs(doy - target);
    const dist = Math.min(rawDiff, 365 - rawDiff);
    if (dist < bestDist) {
      bestDist = dist;
      best = preds[i];
      if (dist === 0) break;
    }
  }
  return best ? Number(best.seaTemp) : null;
}

function tideLabel(moonAge) {
  const m = ((moonAge % SYNODIC_MONTH) + SYNODIC_MONTH) % SYNODIC_MONTH;
  if (m <= 2.2 || (m >= 13.3 && m <= 16.8) || m >= 28.0) return "大潮";
  if (m <= 5.8 || (m >= 11.2 && m < 13.3) || (m > 16.8 && m <= 20.5) || (m >= 25.5 && m < 28.0)) return "中潮";
  if ((m > 5.8 && m <= 9.2) || (m > 20.5 && m <= 23.8)) return "小潮";
  return "長潮・若潮";
}

function heatColor(ratio) {
  const r = clamp(ratio, 0, 1);
  // Deep navy -> teal -> warm amber -> coral red
  const stops = [
    [15, 45, 82],
    [14, 116, 144],
    [56, 178, 172],
    [245, 196, 81],
    [224, 90, 43],
  ];
  const pos = r * (stops.length - 1);
  const idx = Math.min(stops.length - 2, Math.floor(pos));
  const t = pos - idx;
  const c0 = stops[idx];
  const c1 = stops[idx + 1];
  const R = Math.round(c0[0] + (c1[0] - c0[0]) * t);
  const G = Math.round(c0[1] + (c1[1] - c0[1]) * t);
  const B = Math.round(c0[2] + (c1[2] - c0[2]) * t);
  return `rgb(${R},${G},${B})`;
}

/* ==================== v2 Model Inference (100% Parity with Python) ==================== */
function buildRawVec(airTemp, seaTemp, moonAge, dayOfYear, seaTempDelta7 = 0) {
  const yAng = 2 * Math.PI * ((dayOfYear - 1) / YEAR_CYCLE_DAYS);
  const mAng = 2 * Math.PI * ((((moonAge % SYNODIC_MONTH) + SYNODIC_MONTH) % SYNODIC_MONTH) / SYNODIC_MONTH);
  return [
    seaTemp,
    airTemp,
    seaTempDelta7,
    airTemp - seaTemp,
    Math.sin(yAng),
    Math.cos(yAng),
    Math.sin(2 * yAng),
    Math.cos(2 * yAng),
    Math.sin(mAng),
    Math.cos(mAng),
    Math.sin(2 * mAng),
    Math.cos(2 * mAng),
  ];
}

function evalTree(tree, x) {
  let node = 0;
  while (tree.l[node] !== -1) {
    const f = tree.f[node];
    node = x[f] <= tree.t[node] ? tree.l[node] : tree.r[node];
  }
  return tree.v[node];
}

function evalGbr(gbr, x) {
  let acc = gbr.init;
  const lr = gbr.lr;
  const trees = gbr.trees;
  for (let i = 0; i < trees.length; i += 1) {
    acc += lr * evalTree(trees[i], x);
  }
  return acc;
}

function rbfPredict(zq, Zt, yt, bw) {
  const inv = 0.5 / (bw * bw);
  let wsum = 0;
  let ysum = 0;
  const d = zq.length;
  for (let i = 0; i < Zt.length; i += 1) {
    const row = Zt[i];
    let dist2 = 0;
    for (let j = 0; j < d; j += 1) {
      const diff = zq[j] - row[j];
      dist2 += diff * diff;
    }
    const w = Math.exp(-dist2 * inv);
    wsum += w;
    ysum += w * yt[i];
  }
  if (wsum <= 1e-12) {
    let s = 0;
    for (let i = 0; i < yt.length; i += 1) s += yt[i];
    return yt.length ? s / yt.length : 0;
  }
  return ysum / wsum;
}

function predictSingleV2(rawVec, model) {
  const zq = new Array(rawVec.length);
  for (let i = 0; i < rawVec.length; i += 1) {
    zq[i] = ((rawVec[i] - model.mu[i]) / model.sd[i]) * model.weights[i];
  }
  const k = model.kernel;
  const bw = model.bw;
  const alpha = model.alpha;
  const kMinLoc = rbfPredict(zq, k.locZ, k.locMin, bw);
  const kMaxLoc = rbfPredict(zq, k.locZ, k.locMax, bw);
  const kMinSp = rbfPredict(zq, k.spZ, k.spMin, bw * 1.1);
  const kMaxSp = rbfPredict(zq, k.spZ, k.spMax, bw * 1.1);

  let pMin = Math.max(0, Math.expm1(alpha * kMinLoc + (1 - alpha) * kMinSp));
  let pMax = Math.max(0, Math.expm1(alpha * kMaxLoc + (1 - alpha) * kMaxSp));

  if (model.gbrWeight > 0 && model.gbrMax && model.gbrMin) {
    const gMin = Math.max(0, Math.expm1(evalGbr(model.gbrMin, rawVec)));
    const gMax = Math.max(0, Math.expm1(evalGbr(model.gbrMax, rawVec)));
    pMin = (1 - model.gbrWeight) * pMin + model.gbrWeight * gMin;
    pMax = (1 - model.gbrWeight) * pMax + model.gbrWeight * gMax;
  }
  pMin = clamp(pMin, 0, model.ceilingMin);
  pMax = clamp(pMax, 0, model.ceilingMax);
  pMin = Math.min(pMin, pMax);
  return { predictedMin: pMin, predictedMax: pMax };
}

function predictPayloadV2(raw, payload) {
  const vec = buildRawVec(raw.airTemp, raw.seaTemp, raw.moonAge, raw.dayOfYear, raw.seaTempDelta7 || 0);
  let pred;
  if (payload.scope?.mode === "aggregate" && payload.aggregate?.memberModels?.length) {
    const models = payload.aggregate.memberModels;
    let sMin = 0;
    let sMax = 0;
    for (const m of models) {
      const r = predictSingleV2(vec, m);
      sMin += r.predictedMin;
      sMax += r.predictedMax;
    }
    pred = { predictedMin: sMin / models.length, predictedMax: sMax / models.length };
  } else {
    pred = predictSingleV2(vec, payload.model);
  }
  const prob = estimateXDayProb(pred.predictedMax, payload.xDayModel);
  return { ...pred, probability: prob };
}

function normalCdf(x) {
  const sign = x < 0 ? -1 : 1;
  const z = Math.abs(x) / Math.SQRT2;
  const t = 1 / (1 + 0.3275911 * z);
  const a1 = 0.254829592;
  const a2 = -0.284496736;
  const a3 = 1.421413741;
  const a4 = -1.453152027;
  const a5 = 1.061405429;
  const erf = 1 - ((((a5 * t + a4) * t + a3) * t + a2) * t + a1) * t * Math.exp(-z * z);
  return 0.5 * (1 + sign * erf);
}

function estimateXDayProb(predictedMax, xDayModel) {
  if (!xDayModel || !xDayModel.maximaSamples?.length) return 0;
  const sigma = Math.max(0.5, xDayModel.maxSigma || 1);
  const samples = xDayModel.maximaSamples;
  let sum = 0;
  for (let i = 0; i < samples.length; i += 1) {
    sum += 1 - normalCdf((samples[i] - predictedMax) / sigma);
  }
  return clamp(sum / samples.length, 0, 1);
}

/* ==================== Mini Heatmap Renderer (Used in Now & Compare Cards) ==================== */
function drawMiniHeatmap(canvas, hm, unit, refSeaTemp = null) {
  const ctx = canvas.getContext("2d");
  const W = canvas.width;
  const H = canvas.height;
  ctx.clearRect(0, 0, W, H);
  ctx.fillStyle = "#0b2239";
  ctx.fillRect(0, 0, W, H);

  if (!hm || !hm.values?.length) return;
  const rows = hm.values.length;
  const cols = hm.values[0].length;
  const padL = 34;
  const padR = 8;
  const padT = 8;
  const padB = 20;
  const plotW = W - padL - padR;
  const plotH = H - padT - padB;
  const cw = plotW / cols;
  const ch = plotH / rows;
  const span = Math.max(0.01, hm.max - hm.min);

  for (let r = 0; r < rows; r += 1) {
    // seaTemp high at top, low at bottom
    const y = padT + (rows - 1 - r) * ch;
    for (let c = 0; c < cols; c += 1) {
      const val = hm.values[r][c];
      const ratio = (val - hm.min) / span;
      ctx.fillStyle = heatColor(ratio);
      ctx.fillRect(padL + c * cw, y, Math.ceil(cw + 0.5), Math.ceil(ch + 0.5));
    }
  }

  // Reference horizontal line for current season sea temperature
  if (refSeaTemp != null && hm.seaAxis?.length >= 2) {
    const seaLo = hm.seaAxis[0];
    const seaHi = hm.seaAxis[hm.seaAxis.length - 1];
    if (refSeaTemp >= seaLo && refSeaTemp <= seaHi) {
      const ratioY = (refSeaTemp - seaLo) / Math.max(0.1, seaHi - seaLo);
      const yLine = padT + (1 - ratioY) * plotH;
      ctx.save();
      ctx.strokeStyle = "rgba(255, 255, 255, 0.92)";
      ctx.lineWidth = 1.4;
      ctx.setLineDash([4, 3]);
      ctx.beginPath();
      ctx.moveTo(padL, yLine);
      ctx.lineTo(padL + plotW, yLine);
      ctx.stroke();
      ctx.setLineDash([]);
      const lbl = `今 ${refSeaTemp.toFixed(1)}℃`;
      ctx.font = "bold 9.5px sans-serif";
      const tw = ctx.measureText(lbl).width + 8;
      const ly = clamp(yLine - 8, padT + 2, padT + plotH - 16);
      ctx.fillStyle = "rgba(11, 34, 57, 0.82)";
      ctx.fillRect(padL + 3, ly, tw, 14);
      ctx.fillStyle = "#7dd3fc";
      ctx.textAlign = "left";
      ctx.textBaseline = "middle";
      ctx.fillText(lbl, padL + 7, ly + 7);
      ctx.restore();
    }
  }

  // Axis labels
  ctx.fillStyle = "#cbd5e1";
  ctx.font = "10px sans-serif";
  ctx.textAlign = "right";
  ctx.textBaseline = "middle";
  ctx.fillText(`${hm.seaAxis[rows - 1].toFixed(0)}℃`, padL - 4, padT + 6);
  ctx.fillText(`${hm.seaAxis[Math.floor(rows / 2)].toFixed(0)}℃`, padL - 4, padT + plotH / 2);
  ctx.fillText(`${hm.seaAxis[0].toFixed(0)}℃`, padL - 4, padT + plotH - 4);

  ctx.textAlign = "center";
  ctx.textBaseline = "top";
  ctx.fillText("新月(0)", padL + 16, padT + plotH + 4);
  ctx.fillText("小潮", padL + plotW * 0.25, padT + plotH + 4);
  ctx.fillText("満月(15)", padL + plotW * 0.5, padT + plotH + 4);
  ctx.fillText("小潮", padL + plotW * 0.75, padT + plotH + 4);
  ctx.fillText("29日", padL + plotW - 14, padT + plotH + 4);

  // Max value badge inside top-right
  ctx.fillStyle = "rgba(11, 34, 57, 0.72)";
  ctx.fillRect(W - 76, padT + 3, 66, 16);
  ctx.fillStyle = "#fff";
  ctx.textAlign = "right";
  ctx.textBaseline = "middle";
  ctx.fillText(`最大 ${fmtNum(hm.max, unit)}`, W - 13, padT + 11);
}

/* ==================== Overview Card Builder ==================== */
function createOverviewCard(item, mode = "now") {
  const card = document.createElement("article");
  card.className = "ov-card";
  const s = item.summary;
  const rText = item.eval?.corr != null ? `r=${item.eval.corr.toFixed(2)}` : "r=-";
  const maeText = item.eval?.maxMae != null ? `MAE ${item.eval.maxMae.toFixed(1)}${item.unit}` : "";

  card.innerHTML = `
    <div class="ov-head">
      <div>
        <h3 class="ov-title">${mode === "compare" ? item.shipName : `${item.shipName} / ${item.species}`}</h3>
        <div class="ov-sub">${mode === "compare" ? `${item.species} ・ 釣行${item.tripDays}日` : `釣行${item.tripDays}日 ・ 旬: ${s.peakMonthLabel}`}</div>
      </div>
      <span class="area-badge">${item.area}</span>
    </div>
    <div class="ov-near">
      <span>直近14日ピーク (${fmtDate(item.near14.peakDate)})</span>
      <strong>${fmtNum(item.near14.peakMin)}〜${fmtNum(item.near14.peakMax, item.unit)}</strong>
      <span class="season-pill">旬度 ${Math.round(item.near14.seasonRatio * 100)}%</span>
    </div>
    <div class="mini-hm-wrap">
      <canvas width="320" height="146"></canvas>
    </div>
    <div class="chip-row">
      <span class="info-chip">水温 ${s.bestSeaTempRange[0]}〜${s.bestSeaTempRange[1]}℃</span>
      <span class="info-chip good">得意: ${s.bestTide.tide} (${fmtSignedPct(s.bestTide.diffPct)})</span>
      <span class="info-chip weak">苦手: ${s.weakTide.tide} (${fmtSignedPct(s.weakTide.diffPct)})</span>
    </div>
    <div class="ov-foot">
      <span>年間Xデー候補: ${fmtDate(item.xDayPeak.date)} (${fmtNum(item.xDayPeak.predictedMax, item.unit)})</span>
      <span>${rText} / ${maeText}</span>
    </div>
  `;

  const canvas = card.querySelector("canvas");
  drawMiniHeatmap(canvas, item.heatmap, item.unit, item.currentSeaTemp);

  card.addEventListener("click", () => {
    openShipDetail(item.shipId, item.speciesId);
  });
  return card;
}

/* ==================== TAB 1: いま狙い目 ==================== */
function setupNowFilters() {
  const areaSel = $("nowAreaSelect");
  const spSel = $("nowSpeciesSelect");
  areaSel.innerHTML = `<option value="ALL">すべてのエリア</option>` +
    state.overview.areas.map((a) => `<option value="${a}">${a}</option>`).join("");
  spSel.innerHTML = `<option value="ALL">すべての魚種</option>` +
    state.overview.speciesList.map((sp) => `<option value="${sp}">${sp}</option>`).join("");

  const onChange = () => renderNowView();
  areaSel.addEventListener("change", onChange);
  spSel.addEventListener("change", onChange);
  $("nowSortSelect").addEventListener("change", onChange);
}

function renderNowView() {
  const area = $("nowAreaSelect").value || "ALL";
  const sp = $("nowSpeciesSelect").value || "ALL";
  const sortKey = $("nowSortSelect").value || "season";

  let items = state.overview.items.filter((it) => {
    if (area !== "ALL" && it.area !== area) return false;
    if (sp !== "ALL" && it.species !== sp) return false;
    return true;
  });

  if (sortKey === "season") {
    items.sort((a, b) => b.near14.seasonRatio - a.near14.seasonRatio || b.near14.probSum - a.near14.probSum);
  } else if (sortKey === "prob") {
    items.sort((a, b) => b.near14.probSum - a.near14.probSum || b.near14.peakMax - a.near14.peakMax);
  } else if (sortKey === "max") {
    items.sort((a, b) => b.near14.peakMax - a.near14.peakMax);
  } else if (sortKey === "corr") {
    items.sort((a, b) => (b.eval?.corr ?? -9) - (a.eval?.corr ?? -9));
  }

  setText("nowCountMeta", `${items.length}件を表示`);
  const grid = $("nowGrid");
  grid.innerHTML = "";
  for (const it of items) {
    grid.appendChild(createOverviewCard(it, "now"));
  }
}

/* ==================== TAB 2: 船宿比較 ==================== */
function setupCompareSelector() {
  const counts = new Map();
  for (const it of state.overview.items) {
    counts.set(it.species, (counts.get(it.species) || 0) + 1);
  }
  const sortedSpecies = [...counts.entries()].sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0], "ja"));
  const sel = $("compareSpeciesSelect");
  sel.innerHTML = sortedSpecies
    .map(([sp, cnt]) => `<option value="${sp}">${sp}（${cnt}船宿）</option>`)
    .join("");

  if (!state.compareSpecies || !counts.has(state.compareSpecies)) {
    state.compareSpecies = counts.has("フグ") ? "フグ" : sortedSpecies[0]?.[0];
  }
  sel.value = state.compareSpecies;
  sel.addEventListener("change", () => {
    state.compareSpecies = sel.value;
    renderCompareView();
    syncUrl();
  });
}

function drawMultiLineChart(canvas, seriesList, options) {
  const ctx = canvas.getContext("2d");
  const W = canvas.width;
  const H = canvas.height;
  ctx.clearRect(0, 0, W, H);
  ctx.fillStyle = "#ffffff";
  ctx.fillRect(0, 0, W, H);

  if (!seriesList.length) return;
  const padL = 46;
  const padR = 16;
  const padT = 18;
  const padB = 34;
  const plotW = W - padL - padR;
  const plotH = H - padT - padB;

  let xMin = Infinity;
  let xMax = -Infinity;
  let yMax = 1;
  for (const s of seriesList) {
    for (const pt of s.points) {
      if (pt.x < xMin) xMin = pt.x;
      if (pt.x > xMax) xMax = pt.x;
      if (pt.max > yMax) yMax = pt.max;
    }
  }
  if (options.fixedX) {
    xMin = options.fixedX[0];
    xMax = options.fixedX[1];
  }
  const xSpan = Math.max(0.1, xMax - xMin);
  yMax *= 1.12;

  const toX = (x) => padL + ((x - xMin) / xSpan) * plotW;
  const toY = (y) => padT + plotH - (y / yMax) * plotH;

  // Tide bands for moon chart
  if (options.tideBands) {
    const bands = [
      [0, 2.2, "rgba(224,90,43,0.08)", "大潮"],
      [5.8, 9.2, "rgba(14,116,144,0.07)", "小潮"],
      [13.3, 16.8, "rgba(224,90,43,0.08)", "大潮"],
      [20.5, 23.8, "rgba(14,116,144,0.07)", "小潮"],
      [28.0, 29.53, "rgba(224,90,43,0.08)", ""],
    ];
    for (const [a, b, color, label] of bands) {
      const xa = toX(a);
      const xb = toX(b);
      ctx.fillStyle = color;
      ctx.fillRect(xa, padT, xb - xa, plotH);
      if (label) {
        ctx.fillStyle = "#64748b";
        ctx.font = "10px sans-serif";
        ctx.textAlign = "center";
        ctx.fillText(label, (xa + xb) / 2, padT + 11);
      }
    }
  }

  // Grid
  ctx.strokeStyle = "#e2e8f0";
  ctx.lineWidth = 1;
  ctx.fillStyle = "#64748b";
  ctx.font = "11px sans-serif";
  ctx.textAlign = "right";
  ctx.textBaseline = "middle";
  for (let i = 0; i <= 4; i += 1) {
    const val = (yMax * i) / 4;
    const y = toY(val);
    ctx.beginPath();
    ctx.moveTo(padL, y);
    ctx.lineTo(W - padR, y);
    ctx.stroke();
    ctx.fillText(fmtNum(val), padL - 6, y);
  }

  // X ticks
  ctx.textAlign = "center";
  ctx.textBaseline = "top";
  const ticks = 6;
  for (let i = 0; i <= ticks; i += 1) {
    const xVal = xMin + (xSpan * i) / ticks;
    const x = toX(xVal);
    ctx.fillText(`${xVal.toFixed(0)}${options.xUnit || ""}`, x, padT + plotH + 8);
  }

  // Lines
  seriesList.forEach((s, idx) => {
    const color = COMPARE_PALETTE[idx % COMPARE_PALETTE.length];
    ctx.strokeStyle = color;
    ctx.lineWidth = 2.4;
    ctx.beginPath();
    s.points.forEach((pt, i) => {
      const x = toX(pt.x);
      const y = toY(pt.max);
      if (i === 0) ctx.moveTo(x, y);
      else ctx.lineTo(x, y);
    });
    ctx.stroke();
  });

  // Reference vertical line (e.g., current season sea temp)
  if (options.refX && options.refX.value != null && options.refX.value >= xMin && options.refX.value <= xMax) {
    const rx = toX(options.refX.value);
    ctx.save();
    ctx.strokeStyle = "#0b2239";
    ctx.lineWidth = 1.6;
    ctx.setLineDash([5, 4]);
    ctx.beginPath();
    ctx.moveTo(rx, padT);
    ctx.lineTo(rx, padT + plotH);
    ctx.stroke();
    ctx.setLineDash([]);
    const lbl = options.refX.label;
    ctx.font = "bold 11px sans-serif";
    const tw = ctx.measureText(lbl).width + 10;
    const lx = clamp(rx - tw / 2, padL + 2, W - padR - tw - 2);
    ctx.fillStyle = "rgba(11, 34, 57, 0.88)";
    ctx.fillRect(lx, padT + 2, tw, 18);
    ctx.fillStyle = "#7dd3fc";
    ctx.textAlign = "left";
    ctx.textBaseline = "middle";
    ctx.fillText(lbl, lx + 5, padT + 11);
    ctx.restore();
  }
}

function renderCompareView() {
  const sp = state.compareSpecies;
  const items = state.overview.items
    .filter((it) => it.species === sp)
    .sort((a, b) => b.tripDays - a.tripDays);

  setText("compareTitle", `「${sp}」船宿別モデル & 条件マップ比較`);
  setText("compareMeta", `${items.length}船宿の専用モデルを比較中`);

  const grid = $("compareHeatmapGrid");
  grid.innerHTML = "";
  for (const it of items) {
    grid.appendChild(createOverviewCard(it, "compare"));
  }

  const seaSeries = items.map((it) => ({ name: it.shipName, points: it.seaCurve }));
  const moonSeries = items.map((it) => ({ name: it.shipName, points: it.moonCurve }));
  const curTemps = items.map((it) => it.currentSeaTemp).filter((v) => v != null);
  const avgCurTemp = curTemps.length ? curTemps.reduce((a, b) => a + b, 0) / curTemps.length : null;
  drawMultiLineChart($("compareSeaChart"), seaSeries, {
    xUnit: "℃",
    refX: avgCurTemp != null ? { value: avgCurTemp, label: `今の水温目安 ${avgCurTemp.toFixed(1)}℃` } : null,
  });
  drawMultiLineChart($("compareMoonChart"), moonSeries, { xUnit: "日", fixedX: [0, SYNODIC_MONTH], tideBands: true });

  const legendHtml = items
    .map(
      (it, i) =>
        `<span class="legend-item"><span class="legend-swatch" style="background:${COMPARE_PALETTE[i % COMPARE_PALETTE.length]}"></span>${it.shipName}</span>`
    )
    .join("");
  $("compareLegendSea").innerHTML = legendHtml;
  $("compareLegendMoon").innerHTML = legendHtml;

  const tbody = $("compareTable").querySelector("tbody");
  tbody.innerHTML = "";
  for (const it of items) {
    const s = it.summary;
    const tr = document.createElement("tr");
    const rTxt = it.eval?.corr != null ? it.eval.corr.toFixed(2) : "-";
    const maeTxt = it.eval?.maxMae != null ? `${it.eval.maxMae.toFixed(1)}${it.unit}` : "-";
    tr.innerHTML = `
      <td><strong>${it.shipName}</strong></td>
      <td>${it.area}</td>
      <td>${it.tripDays}日</td>
      <td>${s.bestSeaTempRange[0]}〜${s.bestSeaTempRange[1]}℃</td>
      <td>${s.bestTide.tide} (${fmtSignedPct(s.bestTide.diffPct)})</td>
      <td>${s.weakTide.tide} (${fmtSignedPct(s.weakTide.diffPct)})</td>
      <td>${s.peakMonthLabel}</td>
      <td>r=${rTxt} / ${maeTxt}</td>
    `;
    tr.addEventListener("click", () => openShipDetail(it.shipId, it.speciesId));
    tbody.appendChild(tr);
  }
}

/* ==================== TAB 3 & 4: Detail View (Ship / Aggregate) ==================== */
function populateShipSelect() {
  const sel = $("shipSelect");
  sel.innerHTML = state.catalog.ships
    .map((s) => `<option value="${s.id}">${s.name}（${s.area || ""}・${s.species.length}種）</option>`)
    .join("");
  if (!state.shipId || !state.catalog.ships.some((s) => s.id === state.shipId)) {
    state.shipId = state.catalog.ships[0]?.id;
  }
  sel.value = state.shipId;
}

function populateSpeciesSelect() {
  const sel = $("speciesSelect");
  if (state.view === "aggregate") {
    const list = state.catalog.aggregateSpecies;
    sel.innerHTML = list
      .map((sp) => `<option value="${sp.id}">${sp.label}（${sp.shipCount}船宿 / ${sp.tripDays}日）</option>`)
      .join("");
    if (!state.aggregateSpeciesId || !list.some((x) => x.id === state.aggregateSpeciesId)) {
      state.aggregateSpeciesId = list[0]?.id;
    }
    sel.value = state.aggregateSpeciesId;
  } else {
    const ship = state.catalog.ships.find((s) => s.id === state.shipId) || state.catalog.ships[0];
    if (!ship) return;
    sel.innerHTML = ship.species
      .map((sp) => `<option value="${sp.id}">${sp.label}（${sp.tripDays}日）</option>`)
      .join("");
    if (!state.speciesId || !ship.species.some((x) => x.id === state.speciesId)) {
      state.speciesId = ship.species[0]?.id;
    }
    sel.value = state.speciesId;
  }
}

async function fetchPayload(file) {
  if (state.payloadCache.has(file)) return state.payloadCache.get(file);
  const res = await fetch(`./${file}?v=${APP_VERSION}`);
  if (!res.ok) throw new Error(`Failed to load ${file}`);
  const json = await res.json();
  state.payloadCache.set(file, json);
  return json;
}

async function loadCurrentDetail() {
  let file = null;
  if (state.view === "aggregate") {
    const sp = state.catalog.aggregateSpecies.find((x) => x.id === state.aggregateSpeciesId);
    file = sp?.file;
  } else {
    const ship = state.catalog.ships.find((s) => s.id === state.shipId);
    const sp = ship?.species.find((x) => x.id === state.speciesId);
    file = sp?.file;
  }
  if (!file) return;
  const payload = await fetchPayload(file);
  state.currentPayload = payload;
  renderDetail(payload);
}

function renderInsightsCards(payload) {
  const s = payload.insights?.summary;
  const unit = payload.species.unit;
  const container = $("insightsCards");
  if (!s) {
    container.innerHTML = "";
    return;
  }
  container.innerHTML = `
    <article class="insight-card">
      <span class="insight-kicker">釣れる水温帯</span>
      <div class="insight-value">${s.bestSeaTempRange[0]}〜${s.bestSeaTempRange[1]}℃</div>
      <div class="insight-note">${s.seaNote}</div>
    </article>
    <article class="insight-card">
      <span class="insight-kicker">効く潮・弱い潮</span>
      <div class="insight-value">${s.bestTide.tide} (${fmtSignedPct(s.bestTide.diffPct)})</div>
      <div class="insight-note">釣れにくい傾向: ${s.weakTide.tide} (${fmtSignedPct(s.weakTide.diffPct)})</div>
    </article>
    <article class="insight-card">
      <span class="insight-kicker">水温7日変化の傾向</span>
      <div class="insight-value">${s.tempTrend.headline}</div>
      <div class="insight-note">${s.tempTrend.note}</div>
    </article>
    <article class="insight-card">
      <span class="insight-kicker">旬とXデー最有力</span>
      <div class="insight-value">${s.peakMonthLabel} / ${fmtDate(payload.xDayPeak.date)}</div>
      <div class="insight-note">予測上限 ${fmtNum(payload.xDayPeak.predictedMax, unit)} (Xデー確率 ${fmtPct(payload.xDayPeak.probability)})</div>
    </article>
  `;
}

function draw1DSeaCurve(payload, dayOfYear = null) {
  const canvas = $("seaCurveChart");
  const ctx = canvas.getContext("2d");
  const W = canvas.width;
  const H = canvas.height;
  ctx.clearRect(0, 0, W, H);
  ctx.fillStyle = "#fff";
  ctx.fillRect(0, 0, W, H);

  const curve = payload.insights?.curves?.seaTemp || [];
  const scatter = payload.insights?.curves?.seaScatter || [];
  const bestRange = payload.insights?.summary?.bestSeaTempRange;
  if (!curve.length) return;

  const doy = dayOfYear != null ? dayOfYear : (Number($("yearSlider")?.value) || payload.simulatorContext?.dayOfYear || 180);
  const normalSea = seaTempForDayOfYear(payload, doy);
  setText(
    "seaCurveMeta",
    `最適 ${bestRange[0]}〜${bestRange[1]}℃${normalSea != null ? ` / ${phaseLabel(doy)}平年 ${normalSea.toFixed(1)}℃` : ""}`
  );

  const padL = 42, padR = 14, padT = 22, padB = 30;
  const plotW = W - padL - padR;
  const plotH = H - padT - padB;
  const xMin = curve[0].x;
  const xMax = curve[curve.length - 1].x;
  const xSpan = Math.max(0.5, xMax - xMin);
  let yMax = Math.max(...curve.map((p) => p.max), ...scatter.map((p) => p.y), 1) * 1.1;

  const toX = (x) => padL + ((x - xMin) / xSpan) * plotW;
  const toY = (y) => padT + plotH - (y / yMax) * plotH;

  // Highlight best sea temp zone
  if (bestRange) {
    const xa = toX(bestRange[0]);
    const xb = toX(bestRange[1]);
    ctx.fillStyle = "rgba(224, 90, 43, 0.12)";
    ctx.fillRect(xa, padT, Math.max(4, xb - xa), plotH);
  }

  // Grid
  ctx.strokeStyle = "#e2e8f0";
  ctx.fillStyle = "#64748b";
  ctx.font = "11px sans-serif";
  ctx.textAlign = "right";
  ctx.textBaseline = "middle";
  for (let i = 0; i <= 4; i += 1) {
    const v = (yMax * i) / 4;
    const y = toY(v);
    ctx.beginPath();
    ctx.moveTo(padL, y);
    ctx.lineTo(W - padR, y);
    ctx.stroke();
    ctx.fillText(fmtNum(v), padL - 5, y);
  }

  // Scatter points
  ctx.fillStyle = "rgba(14, 116, 144, 0.28)";
  for (const pt of scatter) {
    ctx.beginPath();
    ctx.arc(toX(pt.x), toY(pt.y), 2.8, 0, Math.PI * 2);
    ctx.fill();
  }

  // Curve line
  ctx.strokeStyle = "#e05a2b";
  ctx.lineWidth = 2.8;
  ctx.beginPath();
  curve.forEach((pt, i) => {
    const x = toX(pt.x);
    const y = toY(pt.max);
    if (i === 0) ctx.moveTo(x, y);
    else ctx.lineTo(x, y);
  });
  ctx.stroke();

  // Normal sea temperature vertical line for selected dayOfYear
  if (normalSea != null && normalSea >= xMin && normalSea <= xMax) {
    const rx = toX(normalSea);
    ctx.save();
    ctx.strokeStyle = "#0b2239";
    ctx.lineWidth = 1.8;
    ctx.setLineDash([5, 3]);
    ctx.beginPath();
    ctx.moveTo(rx, padT);
    ctx.lineTo(rx, padT + plotH);
    ctx.stroke();
    ctx.setLineDash([]);
    const lbl = `${phaseLabel(doy)}平年 ${normalSea.toFixed(1)}℃`;
    ctx.font = "bold 10.5px sans-serif";
    const tw = ctx.measureText(lbl).width + 10;
    const lx = clamp(rx - tw / 2, padL + 2, W - padR - tw - 2);
    ctx.fillStyle = "rgba(11, 34, 57, 0.9)";
    ctx.fillRect(lx, 3, tw, 17);
    ctx.fillStyle = "#7dd3fc";
    ctx.textAlign = "left";
    ctx.textBaseline = "middle";
    ctx.fillText(lbl, lx + 5, 11.5);
    ctx.restore();
  }

  // X ticks
  ctx.fillStyle = "#64748b";
  ctx.textAlign = "center";
  ctx.textBaseline = "top";
  for (let i = 0; i <= 4; i += 1) {
    const xv = xMin + (xSpan * i) / 4;
    ctx.fillText(`${xv.toFixed(0)}℃`, toX(xv), padT + plotH + 7);
  }
}

function draw1DMoonCurve(payload) {
  const canvas = $("moonCurveChart");
  const ctx = canvas.getContext("2d");
  const W = canvas.width;
  const H = canvas.height;
  ctx.clearRect(0, 0, W, H);
  ctx.fillStyle = "#fff";
  ctx.fillRect(0, 0, W, H);

  const curve = payload.insights?.curves?.moonAge || [];
  const sum = payload.insights?.summary;
  if (!curve.length) return;
  setText("moonCurveMeta", `得意: ${sum.bestTide.tide} / 苦手: ${sum.weakTide.tide}`);

  const padL = 42, padR = 14, padT = 16, padB = 30;
  const plotW = W - padL - padR;
  const plotH = H - padT - padB;
  const yMax = Math.max(...curve.map((p) => p.max), 1) * 1.15;
  const toX = (x) => padL + (x / SYNODIC_MONTH) * plotW;
  const toY = (y) => padT + plotH - (y / yMax) * plotH;

  // Tide bands
  const bands = [
    [0, 2.2, "rgba(224,90,43,0.10)", "大潮"],
    [5.8, 9.2, "rgba(14,116,144,0.09)", "小潮"],
    [13.3, 16.8, "rgba(224,90,43,0.10)", "大潮"],
    [20.5, 23.8, "rgba(14,116,144,0.09)", "小潮"],
    [28.0, SYNODIC_MONTH, "rgba(224,90,43,0.10)", ""],
  ];
  for (const [a, b, col, lbl] of bands) {
    ctx.fillStyle = col;
    ctx.fillRect(toX(a), padT, toX(b) - toX(a), plotH);
    if (lbl) {
      ctx.fillStyle = "#64748b";
      ctx.font = "10px sans-serif";
      ctx.textAlign = "center";
      ctx.fillText(lbl, (toX(a) + toX(b)) / 2, padT + 10);
    }
  }

  ctx.strokeStyle = "#e2e8f0";
  ctx.fillStyle = "#64748b";
  ctx.font = "11px sans-serif";
  ctx.textAlign = "right";
  ctx.textBaseline = "middle";
  for (let i = 0; i <= 4; i += 1) {
    const v = (yMax * i) / 4;
    const y = toY(v);
    ctx.beginPath();
    ctx.moveTo(padL, y);
    ctx.lineTo(W - padR, y);
    ctx.stroke();
    ctx.fillText(fmtNum(v), padL - 5, y);
  }

  ctx.strokeStyle = "#0e7490";
  ctx.lineWidth = 2.8;
  ctx.beginPath();
  curve.forEach((pt, i) => {
    const x = toX(pt.x);
    const y = toY(pt.max);
    if (i === 0) ctx.moveTo(x, y);
    else ctx.lineTo(x, y);
  });
  ctx.stroke();

  ctx.fillStyle = "#64748b";
  ctx.textAlign = "center";
  ctx.textBaseline = "top";
  [0, 7.4, 14.8, 22.1, 29.5].forEach((m) => {
    ctx.fillText(`${m.toFixed(0)}日`, toX(m), padT + plotH + 7);
  });
}

function draw1DMonthCurve(payload) {
  const canvas = $("monthCurveChart");
  const ctx = canvas.getContext("2d");
  const W = canvas.width;
  const H = canvas.height;
  ctx.clearRect(0, 0, W, H);
  ctx.fillStyle = "#fff";
  ctx.fillRect(0, 0, W, H);

  const curve = payload.insights?.curves?.month || [];
  const sum = payload.insights?.summary;
  if (!curve.length) return;
  setText("monthCurveMeta", `ピーク: ${sum.peakMonthLabel}`);

  const padL = 42, padR = 14, padT = 16, padB = 30;
  const plotW = W - padL - padR;
  const plotH = H - padT - padB;
  const yMax = Math.max(...curve.map((p) => p.max), 1) * 1.15;
  const barW = plotW / curve.length;

  ctx.strokeStyle = "#e2e8f0";
  ctx.fillStyle = "#64748b";
  ctx.font = "11px sans-serif";
  ctx.textAlign = "right";
  ctx.textBaseline = "middle";
  for (let i = 0; i <= 4; i += 1) {
    const v = (yMax * i) / 4;
    const y = padT + plotH - (v / yMax) * plotH;
    ctx.beginPath();
    ctx.moveTo(padL, y);
    ctx.lineTo(W - padR, y);
    ctx.stroke();
    ctx.fillText(fmtNum(v), padL - 5, y);
  }

  curve.forEach((pt, idx) => {
    const x = padL + idx * barW + barW * 0.16;
    const bw = barW * 0.68;
    const bh = (pt.max / yMax) * plotH;
    const y = padT + plotH - bh;
    ctx.fillStyle = pt.month === sum.peakMonth ? "#e05a2b" : "#38bdf8";
    ctx.fillRect(x, y, bw, bh);

    ctx.fillStyle = "#475569";
    ctx.textAlign = "center";
    ctx.textBaseline = "top";
    ctx.fillText(`${pt.month}`, x + bw / 2, padT + plotH + 7);
  });
}

/* ==================== Interactive Surface Heatmap & Simulator ==================== */
function getSimInputs() {
  return {
    seaTemp: Number($("seaSlider").value),
    moonAge: Number($("moonSlider").value),
    airTemp: Number($("airSlider").value),
    dayOfYear: Number($("yearSlider").value),
    seaTempDelta7: Number($("deltaSlider").value),
  };
}

function configureSliders(payload) {
  const fr = payload.featureRanges;
  const bind = (id, cfg) => {
    const el = $(id);
    el.min = cfg.min;
    el.max = cfg.max;
    el.step = cfg.step;
    el.value = cfg.default;
  };
  bind("seaSlider", fr.seaTemp);
  bind("moonSlider", fr.moonAge);
  bind("airSlider", fr.airTemp);
  bind("deltaSlider", fr.seaTempDelta7 || { min: -2.5, max: 2.5, step: 0.1, default: 0 });

  const ys = $("yearSlider");
  ys.min = 1;
  ys.max = 365;
  ys.step = 1;
  ys.value = payload.simulatorContext?.dayOfYear || 180;
}

function drawSurfaceMap(payload) {
  const canvas = $("surfaceMap");
  const ctx = canvas.getContext("2d");
  const W = canvas.width;
  const H = canvas.height;
  ctx.clearRect(0, 0, W, H);
  ctx.fillStyle = "#0b2239";
  ctx.fillRect(0, 0, W, H);

  const inputs = getSimInputs();
  const fr = payload.featureRanges;
  const padL = 62, padR = 24, padT = 20, padB = 42;
  const plotW = W - padL - padR;
  const plotH = H - padT - padB;
  const cols = 30;
  const rows = 20;
  const seaMin = fr.seaTemp.min;
  const seaMax = fr.seaTemp.max;
  const grid = [];
  let gMin = Infinity;
  let gMax = -Infinity;

  for (let r = 0; r < rows; r += 1) {
    const st = seaMin + ((seaMax - seaMin) * r) / (rows - 1);
    const rowArr = [];
    for (let c = 0; c < cols; c += 1) {
      const ma = (SYNODIC_MONTH * c) / (cols - 1);
      const pred = predictPayloadV2({ ...inputs, seaTemp: st, moonAge: ma }, payload);
      rowArr.push(pred.predictedMax);
      if (pred.predictedMax < gMin) gMin = pred.predictedMax;
      if (pred.predictedMax > gMax) gMax = pred.predictedMax;
    }
    grid.push(rowArr);
  }

  const span = Math.max(0.01, gMax - gMin);
  const cw = plotW / cols;
  const ch = plotH / rows;
  for (let r = 0; r < rows; r += 1) {
    const y = padT + (rows - 1 - r) * ch;
    for (let c = 0; c < cols; c += 1) {
      ctx.fillStyle = heatColor((grid[r][c] - gMin) / span);
      ctx.fillRect(padL + c * cw, y, Math.ceil(cw + 0.5), Math.ceil(ch + 0.5));
    }
  }

  // Normal sea temperature horizontal line for selected dayOfYear
  const normalSea = seaTempForDayOfYear(payload, inputs.dayOfYear);
  if (normalSea != null && normalSea >= seaMin && normalSea <= seaMax) {
    const normY = padT + (1 - clamp((normalSea - seaMin) / Math.max(0.1, seaMax - seaMin), 0, 1)) * plotH;
    ctx.save();
    ctx.strokeStyle = "#7dd3fc";
    ctx.lineWidth = 2.4;
    ctx.setLineDash([8, 5]);
    ctx.beginPath();
    ctx.moveTo(padL, normY);
    ctx.lineTo(padL + plotW, normY);
    ctx.stroke();
    ctx.setLineDash([]);
    const lbl = `${phaseLabel(inputs.dayOfYear)}頃の平年水温 ${normalSea.toFixed(1)}℃`;
    ctx.font = "bold 12px sans-serif";
    const tw = ctx.measureText(lbl).width + 14;
    const ly = clamp(normY - 24, padT + 4, padT + plotH - 24);
    ctx.fillStyle = "rgba(11, 34, 57, 0.88)";
    ctx.fillRect(padL + 10, ly, tw, 22);
    ctx.strokeStyle = "rgba(125, 211, 252, 0.7)";
    ctx.lineWidth = 1;
    ctx.strokeRect(padL + 10, ly, tw, 22);
    ctx.fillStyle = "#e0f2fe";
    ctx.textAlign = "left";
    ctx.textBaseline = "middle";
    ctx.fillText(lbl, padL + 17, ly + 11);
    ctx.restore();
  }

  // Current crosshair
  const curX = padL + clamp(inputs.moonAge / SYNODIC_MONTH, 0, 1) * plotW;
  const curY = padT + (1 - clamp((inputs.seaTemp - seaMin) / Math.max(0.1, seaMax - seaMin), 0, 1)) * plotH;
  ctx.strokeStyle = "rgba(255,255,255,0.85)";
  ctx.lineWidth = 1.6;
  ctx.beginPath();
  ctx.moveTo(curX, padT);
  ctx.lineTo(curX, padT + plotH);
  ctx.moveTo(padL, curY);
  ctx.lineTo(padL + plotW, curY);
  ctx.stroke();
  ctx.fillStyle = "#ffffff";
  ctx.beginPath();
  ctx.arc(curX, curY, 5.5, 0, Math.PI * 2);
  ctx.fill();
  ctx.strokeStyle = "#0b2239";
  ctx.lineWidth = 2;
  ctx.stroke();

  // Axes
  ctx.fillStyle = "#e2e8f0";
  ctx.font = "12px sans-serif";
  ctx.textAlign = "right";
  ctx.textBaseline = "middle";
  for (let i = 0; i <= 4; i += 1) {
    const st = seaMin + ((seaMax - seaMin) * i) / 4;
    const y = padT + (1 - i / 4) * plotH;
    ctx.fillText(`${st.toFixed(1)}℃`, padL - 8, y);
  }
  ctx.textAlign = "center";
  ctx.textBaseline = "top";
  [
    [0, "新月 0日"],
    [7.4, "小潮 7.4日"],
    [14.8, "満月 14.8日"],
    [22.1, "小潮 22.1日"],
    [29.5, "29.5日"],
  ].forEach(([m, lbl]) => {
    ctx.fillText(lbl, padL + (m / SYNODIC_MONTH) * plotW, padT + plotH + 10);
  });

  state.surfaceGeom = { padL, padT, plotW, plotH, seaMin, seaMax };
  setText(
    "surfaceMeta",
    `気温 ${inputs.airTemp.toFixed(1)}℃ / 季節 ${phaseLabel(inputs.dayOfYear)} / 水温変化 ${inputs.seaTempDelta7 >= 0 ? "+" : ""}${inputs.seaTempDelta7.toFixed(1)}℃ (範囲 ${fmtNum(gMin)}〜${fmtNum(gMax, payload.species.unit)})`
  );
}

function updateSimulator(redrawSurface = false) {
  const payload = state.currentPayload;
  if (!payload) return;
  const inputs = getSimInputs();
  const unit = payload.species.unit;
  const normalSea = seaTempForDayOfYear(payload, inputs.dayOfYear);

  setText("seaValue", `${inputs.seaTemp.toFixed(1)}℃`);
  setText("moonValue", `${inputs.moonAge.toFixed(1)}日（${tideLabel(inputs.moonAge)}）`);
  setText("airValue", `${inputs.airTemp.toFixed(1)}℃`);
  setText("yearValue", `${phaseLabel(inputs.dayOfYear)}頃${normalSea != null ? `（平年 ${normalSea.toFixed(1)}℃）` : ""}`);
  setText("deltaValue", `${inputs.seaTempDelta7 >= 0 ? "+" : ""}${inputs.seaTempDelta7.toFixed(1)}℃ / 週`);

  const res = predictPayloadV2(inputs, payload);
  setText("simProbability", fmtPct(res.probability));
  setText("simMin", fmtNum(res.predictedMin, unit));
  setText("simMax", fmtNum(res.predictedMax, unit));
  setText("simHint", payload.modelMeta?.label || "専用モデル即時計算");

  if (redrawSurface) {
    drawSurfaceMap(payload);
    draw1DSeaCurve(payload, inputs.dayOfYear);
  }
}

/* ==================== Annual Charts & YY Plot ==================== */
function drawAnnualChart(canvasId, payload, mode) {
  const canvas = $(canvasId);
  const ctx = canvas.getContext("2d");
  const W = canvas.width;
  const H = canvas.height;
  ctx.clearRect(0, 0, W, H);
  ctx.fillStyle = "#fff";
  ctx.fillRect(0, 0, W, H);

  const pts = payload.predictions || [];
  if (!pts.length) return;
  const padL = 58, padR = 20, padT = 20, padB = 34;
  const plotW = W - padL - padR;
  const plotH = H - padT - padB;

  let yMax = 1;
  if (mode === "prob") {
    yMax = Math.max(...pts.map((p) => p.probability || 0), 0.02) * 1.15;
  } else if (mode === "max") {
    yMax = Math.max(...pts.map((p) => Math.max(p.predictedMax || 0, p.observedMax || 0)), 1) * 1.12;
  } else {
    yMax = Math.max(...pts.map((p) => Math.max(p.predictedMin || 0, p.observedMin || 0)), 1) * 1.12;
  }

  const toX = (i) => padL + (i / Math.max(1, pts.length - 1)) * plotW;
  const toY = (v) => padT + plotH - (v / yMax) * plotH;

  // Grid
  ctx.strokeStyle = "#e2e8f0";
  ctx.fillStyle = "#64748b";
  ctx.font = "12px sans-serif";
  ctx.textAlign = "right";
  ctx.textBaseline = "middle";
  for (let i = 0; i <= 4; i += 1) {
    const v = (yMax * i) / 4;
    const y = toY(v);
    ctx.beginPath();
    ctx.moveTo(padL, y);
    ctx.lineTo(W - padR, y);
    ctx.stroke();
    ctx.fillText(mode === "prob" ? `${(v * 100).toFixed(1)}%` : fmtNum(v), padL - 8, y);
  }

  // Month vertical dividers & labels
  ctx.textAlign = "left";
  ctx.textBaseline = "top";
  pts.forEach((p, i) => {
    if (p.date.endsWith("-01") || i === 0) {
      const x = toX(i);
      ctx.strokeStyle = "#f1f5f9";
      ctx.beginPath();
      ctx.moveTo(x, padT);
      ctx.lineTo(x, padT + plotH);
      ctx.stroke();
      ctx.fillStyle = "#64748b";
      ctx.fillText(`${Number(p.date.slice(5, 7))}月`, x + 4, padT + plotH + 8);
    }
  });

  const color = mode === "prob" ? "#e05a2b" : mode === "max" ? "#0e7490" : "#0f766e";
  const fill = mode === "prob" ? "rgba(224,90,43,0.16)" : mode === "max" ? "rgba(14,116,144,0.14)" : "rgba(15,118,110,0.14)";
  const field = mode === "prob" ? "probability" : mode === "max" ? "predictedMax" : "predictedMin";

  ctx.beginPath();
  pts.forEach((p, i) => {
    const x = toX(i);
    const y = toY(p[field] || 0);
    if (i === 0) ctx.moveTo(x, y);
    else ctx.lineTo(x, y);
  });
  ctx.strokeStyle = color;
  ctx.lineWidth = 2.4;
  ctx.stroke();

  ctx.lineTo(toX(pts.length - 1), padT + plotH);
  ctx.lineTo(toX(0), padT + plotH);
  ctx.closePath();
  ctx.fillStyle = fill;
  ctx.fill();

  // Observed points from previous year
  if (mode !== "prob") {
    const obsField = mode === "max" ? "observedMax" : "observedMin";
    ctx.fillStyle = "#e05a2b";
    pts.forEach((p, i) => {
      if (p[obsField] != null) {
        ctx.beginPath();
        ctx.arc(toX(i), toY(p[obsField]), 3.5, 0, Math.PI * 2);
        ctx.fill();
      }
    });
  }

  state.annualGeoms[canvasId] = { padL, plotW, pts, mode };
}

function drawYYChart(payload) {
  const canvas = $("yyChart");
  const ctx = canvas.getContext("2d");
  const W = canvas.width;
  const H = canvas.height;
  ctx.clearRect(0, 0, W, H);
  ctx.fillStyle = "#fff";
  ctx.fillRect(0, 0, W, H);

  const ev = payload.evaluation;
  const pts = ev?.yyPoints || [];
  const rTxt = ev?.corr != null ? `r=${ev.corr.toFixed(2)}` : "r=-";
  const r2Txt = ev?.r2 != null ? `R²=${ev.r2.toFixed(2)}` : "R²=-";
  const maeTxt = ev?.maxMae != null ? `上限MAE ${ev.maxMae.toFixed(1)}${payload.species.unit}` : "";
  setText("evaluationMeta", `${rTxt} / ${r2Txt} / ${maeTxt}（検証${pts.length}日）`);
  if (!pts.length) return;

  const padL = 56, padR = 24, padT = 20, padB = 42;
  const plotW = W - padL - padR;
  const plotH = H - padT - padB;
  const maxVal = Math.max(...pts.map((p) => Math.max(p.actualMax, p.predictedMax)), 1) * 1.1;
  const toX = (v) => padL + (v / maxVal) * plotW;
  const toY = (v) => padT + plotH - (v / maxVal) * plotH;

  ctx.strokeStyle = "#e2e8f0";
  ctx.fillStyle = "#64748b";
  ctx.font = "12px sans-serif";
  for (let i = 0; i <= 4; i += 1) {
    const v = (maxVal * i) / 4;
    const y = toY(v);
    ctx.beginPath();
    ctx.moveTo(padL, y);
    ctx.lineTo(W - padR, y);
    ctx.stroke();
    ctx.textAlign = "right";
    ctx.textBaseline = "middle";
    ctx.fillText(fmtNum(v), padL - 8, y);
    const x = toX(v);
    ctx.textAlign = "center";
    ctx.textBaseline = "top";
    ctx.fillText(fmtNum(v), x, padT + plotH + 8);
  }

  // Diagonal y = x
  ctx.strokeStyle = "#94a3b8";
  ctx.setLineDash([5, 5]);
  ctx.beginPath();
  ctx.moveTo(toX(0), toY(0));
  ctx.lineTo(toX(maxVal), toY(maxVal));
  ctx.stroke();
  ctx.setLineDash([]);

  ctx.fillStyle = "rgba(14, 116, 144, 0.72)";
  for (const p of pts) {
    ctx.beginPath();
    ctx.arc(toX(p.actualMax), toY(p.predictedMax), 4.2, 0, Math.PI * 2);
    ctx.fill();
  }

  ctx.fillStyle = "#475569";
  ctx.textAlign = "center";
  ctx.fillText(`実測上限 (${payload.species.unit})`, padL + plotW / 2, H - 14);
}

function renderObservedList(payload) {
  const sortKey = $("observedSort").value || "date";
  const unit = payload.species.unit;
  const recs = (payload.predictions || [])
    .filter((p) => p.observedDate && p.observedMax != null)
    .map((p) => ({
      date: p.observedDate,
      min: p.observedMin,
      max: p.observedMax,
      text: p.observedText || `${fmtNum(p.observedMin)}〜${fmtNum(p.observedMax, unit)}`,
    }));

  if (sortKey === "catch") recs.sort((a, b) => b.max - a.max);
  else recs.sort((a, b) => b.date.localeCompare(a.date));

  setText("observedMeta", `${recs.length}日分の前年実績`);
  const list = $("observedList");
  list.innerHTML = recs
    .slice(0, 60)
    .map(
      (r) => `
      <article class="obs-card">
        <strong>${r.date}</strong>
        <div>${r.text}</div>
      </article>`
    )
    .join("");
}

function renderRanking(payload) {
  const panel = $("rankingPanel");
  const ranking = payload.aggregate?.ranking;
  if (!ranking?.length) {
    panel.hidden = true;
    return;
  }
  panel.hidden = false;
  setText("rankingMeta", `${ranking.length}船宿`);
  $("rankingList").innerHTML = ranking
    .map(
      (r, idx) => `
      <article class="obs-card">
        <strong>${idx + 1}位 ${r.shipName}</strong>
        <div>平均上限 ${fmtNum(r.averageMax, payload.species.unit)} / 釣行 ${r.positiveDays}日</div>
      </article>`
    )
    .join("");
}

function renderDetail(payload) {
  const unit = payload.species.unit;
  const isAgg = payload.scope?.mode === "aggregate";
  setText("title", isAgg ? `${payload.species.label}（魚種統合モデル）` : `${payload.ship.name} / ${payload.species.label}`);
  setText(
    "summaryMeta",
    `学習期間 ${payload.trainingRange.from}〜${payload.trainingRange.to}（${payload.tripDays}日） ・ ${payload.modelMeta?.label || ""}`
  );
  setText("rangeLabel", `Xデー確率（${payload.forecastRange.from} 〜 ${payload.forecastRange.to}）`);
  setText("todayLabel", `基準日 ${payload.today}`);
  setText("unitLabelMax", `単位: ${unit}`);
  setText("unitLabelMin", `単位: ${unit}`);

  renderInsightsCards(payload);
  draw1DSeaCurve(payload);
  draw1DMoonCurve(payload);
  draw1DMonthCurve(payload);

  // Top days
  $("topDays").innerHTML = (payload.topDays || [])
    .map(
      (d, idx) => `
      <article class="top-card">
        <div class="rank">Xデー候補 #${idx + 1}</div>
        <div class="day">${fmtDate(d.date)}（${tideLabel(d.moonAge)}）</div>
        <div class="val">予測 ${fmtNum(d.predictedMin)}〜${fmtNum(d.predictedMax, unit)} / 確率 ${fmtPct(d.probability)}</div>
      </article>`
    )
    .join("");

  configureSliders(payload);
  updateSimulator(true);
  renderRanking(payload);
  drawAnnualChart("probChart", payload, "prob");
  drawAnnualChart("maxChart", payload, "max");
  drawAnnualChart("minChart", payload, "min");
  drawYYChart(payload);
  renderObservedList(payload);
}

/* ==================== Interactions & Navigation ==================== */
function setView(view, skipUrl = false) {
  state.view = view;
  document.querySelectorAll(".nav-tab").forEach((btn) => {
    const active = btn.dataset.view === view;
    btn.classList.toggle("is-active", active);
    btn.setAttribute("aria-selected", String(active));
  });

  $("viewNow").hidden = view !== "now";
  $("viewCompare").hidden = view !== "compare";
  $("viewDetail").hidden = view !== "ship" && view !== "aggregate";
  $("shipSelectCard").hidden = view === "aggregate";

  if (view === "now") {
    setText("title", "船宿別・魚種別 釣果予測 & 条件マップ");
    setText("summaryMeta", `${state.catalog.ships.length}船宿 / ${state.overview.items.length}モデル（過去2年学習）`);
    renderNowView();
  } else if (view === "compare") {
    setText("title", "船宿別モデル 傾向比較");
    setText("summaryMeta", `同じ魚種で船宿ごとの水温・潮回りモデルを横並び比較`);
    renderCompareView();
  } else {
    populateShipSelect();
    populateSpeciesSelect();
    loadCurrentDetail();
  }
  if (!skipUrl) syncUrl();
}

function openShipDetail(shipId, speciesId) {
  state.shipId = shipId;
  state.speciesId = speciesId;
  setView("ship");
  window.scrollTo({ top: 0, behavior: "smooth" });
}

function syncUrl() {
  const params = new URLSearchParams();
  params.set("view", state.view);
  if (state.view === "compare" && state.compareSpecies) {
    params.set("species", state.compareSpecies);
  } else if (state.view === "ship") {
    if (state.shipId) params.set("ship", state.shipId);
    if (state.speciesId) params.set("species", state.speciesId);
  } else if (state.view === "aggregate" && state.aggregateSpeciesId) {
    params.set("species", state.aggregateSpeciesId);
  }
  history.replaceState(null, "", `?${params.toString()}`);
}

function bindEvents() {
  document.querySelectorAll(".nav-tab").forEach((btn) => {
    btn.addEventListener("click", () => setView(btn.dataset.view));
  });

  $("shipSelect").addEventListener("change", () => {
    state.shipId = $("shipSelect").value;
    populateSpeciesSelect();
    loadCurrentDetail();
    syncUrl();
  });

  $("speciesSelect").addEventListener("change", () => {
    if (state.view === "aggregate") state.aggregateSpeciesId = $("speciesSelect").value;
    else state.speciesId = $("speciesSelect").value;
    loadCurrentDetail();
    syncUrl();
  });

  $("observedSort").addEventListener("change", () => {
    if (state.currentPayload) renderObservedList(state.currentPayload);
  });

  ["seaSlider", "moonSlider"].forEach((id) => {
    $(id).addEventListener("input", () => updateSimulator(true));
  });
  ["airSlider", "yearSlider", "deltaSlider"].forEach((id) => {
    $(id).addEventListener("input", () => updateSimulator(true));
  });

  // Surface map click / hover
  const sCanvas = $("surfaceMap");
  const sTip = $("surfaceTooltip");
  const handleSurface = (e, commit) => {
    const geom = state.surfaceGeom;
    const payload = state.currentPayload;
    if (!geom || !payload) return;
    const rect = sCanvas.getBoundingClientRect();
    const cx = ((e.clientX - rect.left) / rect.width) * sCanvas.width;
    const cy = ((e.clientY - rect.top) / rect.height) * sCanvas.height;
    const rx = clamp((cx - geom.padL) / geom.plotW, 0, 1);
    const ry = clamp(1 - (cy - geom.padT) / geom.plotH, 0, 1);
    const moonAge = Number((rx * SYNODIC_MONTH).toFixed(1));
    const seaTemp = Number((geom.seaMin + ry * (geom.seaMax - geom.seaMin)).toFixed(1));
    const pred = predictPayloadV2({ ...getSimInputs(), seaTemp, moonAge }, payload);
    sTip.hidden = false;
    sTip.style.left = `${Math.min(rect.width - 170, Math.max(8, e.clientX - rect.left + 12))}px`;
    sTip.style.top = `${Math.max(8, e.clientY - rect.top - 52)}px`;
    sTip.innerHTML = `水温 ${seaTemp.toFixed(1)}℃ / 月齢 ${moonAge.toFixed(1)}日 (${tideLabel(moonAge)})<br>予測 ${fmtNum(pred.predictedMin)}〜${fmtNum(pred.predictedMax, payload.species.unit)} ・ 確率 ${fmtPct(pred.probability)}`;
    if (commit) {
      $("seaSlider").value = seaTemp;
      $("moonSlider").value = moonAge;
      updateSimulator(true);
    }
  };
  sCanvas.addEventListener("mousemove", (e) => handleSurface(e, false));
  sCanvas.addEventListener("click", (e) => handleSurface(e, true));
  sCanvas.addEventListener("mouseleave", () => {
    sTip.hidden = true;
  });

  // Annual charts tooltips
  [
    ["probChart", "probTooltip"],
    ["maxChart", "maxTooltip"],
    ["minChart", "minTooltip"],
  ].forEach(([cid, tid]) => {
    const c = $(cid);
    const tip = $(tid);
    c.addEventListener("mousemove", (e) => {
      const g = state.annualGeoms[cid];
      const payload = state.currentPayload;
      if (!g || !payload) return;
      const rect = c.getBoundingClientRect();
      const x = ((e.clientX - rect.left) / rect.width) * c.width;
      const ratio = clamp((x - g.padL) / g.plotW, 0, 1);
      const idx = Math.round(ratio * (g.pts.length - 1));
      const p = g.pts[idx];
      if (!p) return;
      const unit = payload.species.unit;
      tip.hidden = false;
      tip.style.left = `${Math.max(8, e.clientX - rect.left + 12)}px`;
      tip.style.top = `14px`;
      tip.innerHTML = `<strong>${p.date}（${tideLabel(p.moonAge)}）</strong><br>予測: ${fmtNum(p.predictedMin)}〜${fmtNum(p.predictedMax, unit)} / Xデー確率 ${fmtPct(p.probability)}<br>水温 ${p.seaTemp}℃・気温 ${p.airTemp}℃${p.observedMax != null ? `<br>前年同日: ${p.observedText || fmtNum(p.observedMax, unit)}` : ""}`;
    });
    c.addEventListener("mouseleave", () => {
      tip.hidden = true;
    });
  });
}

async function main() {
  const [catRes, ovRes] = await Promise.all([
    fetch(`./data/catalog.json?v=${APP_VERSION}`),
    fetch(`./data/overview.json?v=${APP_VERSION}`),
  ]);
  state.catalog = await catRes.json();
  state.overview = await ovRes.json();

  setText("generatedAt", `最終更新: ${state.catalog.generatedAt}`);

  setupNowFilters();
  setupCompareSelector();
  bindEvents();

  const params = new URLSearchParams(window.location.search);
  const initView = params.get("view") || "now";
  if (initView === "compare") {
    if (params.get("species")) {
      state.compareSpecies = params.get("species");
      $("compareSpeciesSelect").value = state.compareSpecies;
    }
    setView("compare", true);
  } else if (initView === "ship") {
    state.shipId = params.get("ship");
    state.speciesId = params.get("species");
    setView("ship", true);
  } else if (initView === "aggregate") {
    state.aggregateSpeciesId = params.get("species");
    setView("aggregate", true);
  } else {
    setView("now", true);
  }
}

main().catch((err) => {
  console.error(err);
  setText("title", "データの読み込みに失敗しました");
});

const APP_VERSION = "20261213-v3";
const SYNODIC_MONTH = 29.53058867;
const YEAR_CYCLE_DAYS = 365.2425;
const REFERENCE_NEW_MOON = Date.UTC(2000, 0, 6, 18, 14);
const WEEKDAYS_JA = ["日", "月", "火", "水", "木", "金", "土"];

const state = {
  catalog: null,
  payloadCache: new Map(),
  mode: "ship", // "ship" | "species"
  shipId: null,
  shipSpeciesId: null,
  aggSpeciesId: null,
  currentPayload: null,
  surfaceGeom: null,
  baseYear: new Date().getFullYear(),
};

const $ = (id) => document.getElementById(id);

function setText(id, text) {
  const el = $(id);
  if (el) el.textContent = text;
}

function clamp(v, lo, hi) {
  return Math.max(lo, Math.min(hi, v));
}

function isLeapYear(year) {
  return (year % 4 === 0 && year % 100 !== 0) || year % 400 === 0;
}

function daysInYear(year) {
  return isLeapYear(year) ? 366 : 365;
}

function dayOfYearFromYmd(y, m, d) {
  const dt = Date.UTC(y, m - 1, d);
  const start = Date.UTC(y, 0, 1);
  return Math.floor((dt - start) / 86400000) + 1;
}

function dayOfYearFromIso(iso) {
  const [y, m, d] = iso.split("-").map(Number);
  return dayOfYearFromYmd(y, m, d);
}

function moonAgeForYmd(y, m, d) {
  // JST 12:00 = UTC 03:00 (matches scripts/generate_data.py)
  const utcMs = Date.UTC(y, m - 1, d, 3, 0, 0);
  const days = (utcMs - REFERENCE_NEW_MOON) / 86400000;
  return ((days % SYNODIC_MONTH) + SYNODIC_MONTH) % SYNODIC_MONTH;
}

function todayAnchor() {
  const now = new Date();
  const y = now.getFullYear();
  const m = now.getMonth() + 1;
  const d = now.getDate();
  return {
    year: y,
    dayOfYear: clamp(dayOfYearFromYmd(y, m, d), 1, 365),
    moonAge: Number(moonAgeForYmd(y, m, d).toFixed(1)),
  };
}

function phaseLabel(dayOfYear, year = state.baseYear) {
  const d = new Date(Date.UTC(year, 0, clamp(Math.round(dayOfYear), 1, daysInYear(year))));
  return `${d.getUTCMonth() + 1}/${d.getUTCDate()}`;
}

function tideLabel(moonAge) {
  const m = ((moonAge % SYNODIC_MONTH) + SYNODIC_MONTH) % SYNODIC_MONTH;
  if (m <= 2.2 || (m >= 13.3 && m <= 16.8) || m >= 28.0) return "大潮";
  if (m <= 5.8 || (m >= 11.2 && m < 13.3) || (m > 16.8 && m <= 20.5) || (m >= 25.5 && m < 28.0)) return "中潮";
  if ((m > 5.8 && m <= 9.2) || (m > 20.5 && m <= 23.8)) return "小潮";
  return "長潮・若潮";
}

function fmtPct(v) {
  if (v == null || Number.isNaN(v)) return "-";
  return `${(v * 100).toFixed(1)}%`;
}

function fmtNum(v, unit = "") {
  if (v == null || Number.isNaN(v)) return "-";
  const rounded = v >= 10 ? Math.round(v) : Number(v.toFixed(1));
  return `${rounded}${unit}`;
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

/* ==================== Calendar Date Matcher ==================== */
function findClosestCalendarDate(baseYear, targetDoy, targetMoonAge) {
  const totalDays = daysInYear(baseYear);
  const clampedTargetDoy = clamp(Math.round(targetDoy), 1, totalDays);
  const targetMoon = ((targetMoonAge % SYNODIC_MONTH) + SYNODIC_MONTH) % SYNODIC_MONTH;

  let best = null;
  let bestScore = Infinity;

  for (let doy = 1; doy <= totalDays; doy += 1) {
    const doyDiff = Math.abs(doy - clampedTargetDoy);
    if (doyDiff > 30) continue;

    const dt = new Date(Date.UTC(baseYear, 0, doy));
    const y = dt.getUTCFullYear();
    const m = dt.getUTCMonth() + 1;
    const d = dt.getUTCDate();
    const age = moonAgeForYmd(y, m, d);

    const rawMoonDiff = Math.abs(age - targetMoon);
    const moonDiff = Math.min(rawMoonDiff, SYNODIC_MONTH - rawMoonDiff);
    const score = moonDiff * 6 + doyDiff * 0.15;

    if (score < bestScore) {
      bestScore = score;
      best = {
        year: y,
        month: m,
        day: d,
        weekday: WEEKDAYS_JA[dt.getUTCDay()],
        doy,
        offsetDays: doy - clampedTargetDoy,
        actualMoonAge: age,
        moonDiff,
      };
    }
  }
  return best;
}

function seasonDefaultsForDayOfYear(payload, dayOfYear) {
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
  if (!best) return null;
  return {
    seaTemp: Number(best.seaTemp),
    airTemp: Number(best.airTemp),
    seaTempDelta7: Number(best.seaTempDelta7 ?? 0),
  };
}

/* ==================== v2 Model Inference (Exact Python Parity) ==================== */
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

function predictPayloadV2(raw, payload) {
  const vec = buildRawVec(raw.airTemp, raw.seaTemp, raw.moonAge, raw.dayOfYear, raw.seaTempDelta7 || 0);
  let pred;
  if (payload.scope?.mode === "aggregate" && payload.aggregate?.memberModels?.length) {
    const models = payload.aggregate.memberModels;
    let sMin = 0;
    let sMax = 0;
    for (let i = 0; i < models.length; i += 1) {
      const r = predictSingleV2(vec, models[i]);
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

/* ==================== Sliders & Simulator State ==================== */
function getSimInputs() {
  return {
    dayOfYear: Number($("yearSlider").value),
    moonAge: Number($("moonSlider").value),
    seaTemp: Number($("seaSlider").value),
    airTemp: Number($("airSlider").value),
    seaTempDelta7: Number($("deltaSlider").value),
  };
}

function configureSlidersToToday(payload) {
  const fr = payload.featureRanges;
  const today = todayAnchor();
  const season = seasonDefaultsForDayOfYear(payload, today.dayOfYear);

  const seaDefault = season ? season.seaTemp : fr.seaTemp.default;
  const airDefault = season ? season.airTemp : fr.airTemp.default;
  const deltaDefault = season ? season.seaTempDelta7 : (fr.seaTempDelta7?.default ?? 0);

  const setSlider = (id, min, max, step, value) => {
    const el = $(id);
    el.min = String(min);
    el.max = String(max);
    el.step = String(step);
    el.value = String(clamp(value, min, max));
  };

  setSlider("yearSlider", 1, 365, 1, today.dayOfYear);
  setSlider("moonSlider", 0, 29.5, 0.5, Math.round(today.moonAge * 2) / 2);
  setSlider("seaSlider", fr.seaTemp.min, fr.seaTemp.max, 0.2, Number(seaDefault.toFixed(1)));
  setSlider("airSlider", fr.airTemp.min, fr.airTemp.max, 0.5, Number(airDefault.toFixed(1)));

  const dRange = fr.seaTempDelta7 || { min: -3.5, max: 3.5 };
  setSlider("deltaSlider", dRange.min, dRange.max, 0.2, Number(deltaDefault.toFixed(1)));
}

/* ==================== Heatmap Renderer ==================== */
function drawSurfaceMap(payload, inputs) {
  const canvas = $("surfaceMap");
  const ctx = canvas.getContext("2d");
  const W = canvas.width;
  const H = canvas.height;
  ctx.clearRect(0, 0, W, H);
  ctx.fillStyle = "#0b2239";
  ctx.fillRect(0, 0, W, H);

  const fr = payload.featureRanges;
  const seaMin = fr.seaTemp.min;
  const seaMax = fr.seaTemp.max;
  const padL = 74;
  const padR = 96;
  const padT = 26;
  const padB = 52;
  const plotW = W - padL - padR;
  const plotH = H - padT - padB;

  const cols = 30;
  const rows = 20;
  const cw = plotW / cols;
  const ch = plotH / rows;

  const grid = [];
  let gMin = Infinity;
  let gMax = -Infinity;

  for (let r = 0; r < rows; r += 1) {
    const sea = seaMin + ((r + 0.5) / rows) * (seaMax - seaMin);
    const rowVals = [];
    for (let c = 0; c < cols; c += 1) {
      const moon = ((c + 0.5) / cols) * SYNODIC_MONTH;
      const res = predictPayloadV2(
        {
          airTemp: inputs.airTemp,
          seaTemp: sea,
          moonAge: moon,
          dayOfYear: inputs.dayOfYear,
          seaTempDelta7: inputs.seaTempDelta7,
        },
        payload
      );
      rowVals.push(res.predictedMax);
      if (res.predictedMax < gMin) gMin = res.predictedMax;
      if (res.predictedMax > gMax) gMax = res.predictedMax;
    }
    grid.push(rowVals);
  }

  const span = Math.max(0.1, gMax - gMin);
  for (let r = 0; r < rows; r += 1) {
    const y = padT + (rows - 1 - r) * ch;
    for (let c = 0; c < cols; c += 1) {
      const ratio = (grid[r][c] - gMin) / span;
      ctx.fillStyle = heatColor(ratio);
      ctx.fillRect(padL + c * cw, y, Math.ceil(cw + 0.5), Math.ceil(ch + 0.5));
    }
  }

  // Colorbar on right
  const barX = W - padR + 20;
  const barW = 16;
  for (let i = 0; i < plotH; i += 2) {
    const ratio = 1 - i / plotH;
    ctx.fillStyle = heatColor(ratio);
    ctx.fillRect(barX, padT + i, barW, 2.5);
  }
  ctx.fillStyle = "#e2e8f0";
  ctx.font = "12px sans-serif";
  ctx.textAlign = "left";
  ctx.textBaseline = "middle";
  ctx.fillText(fmtNum(gMax, payload.species.unit), barX + barW + 8, padT + 8);
  ctx.fillText(fmtNum((gMax + gMin) / 2, payload.species.unit), barX + barW + 8, padT + plotH / 2);
  ctx.fillText(fmtNum(gMin, payload.species.unit), barX + barW + 8, padT + plotH - 8);

  // Horizontal dashed line for normal sea temperature at selected dayOfYear
  const season = seasonDefaultsForDayOfYear(payload, inputs.dayOfYear);
  const normalSea = season ? season.seaTemp : null;
  if (normalSea != null && normalSea >= seaMin && normalSea <= seaMax) {
    const ratioY = (normalSea - seaMin) / Math.max(0.1, seaMax - seaMin);
    const yNorm = padT + (1 - ratioY) * plotH;
    ctx.save();
    ctx.strokeStyle = "rgba(125, 211, 252, 0.96)";
    ctx.lineWidth = 2.2;
    ctx.setLineDash([7, 5]);
    ctx.beginPath();
    ctx.moveTo(padL, yNorm);
    ctx.lineTo(padL + plotW, yNorm);
    ctx.stroke();
    ctx.setLineDash([]);

    const label = `${phaseLabel(inputs.dayOfYear)}頃の平年水温 ${normalSea.toFixed(1)}℃`;
    ctx.font = "bold 12px sans-serif";
    const tw = ctx.measureText(label).width + 16;
    const ly = clamp(yNorm - 24, padT + 6, padT + plotH - 26);
    ctx.fillStyle = "rgba(11, 34, 57, 0.88)";
    ctx.fillRect(padL + 8, ly, tw, 22);
    ctx.strokeStyle = "rgba(125, 211, 252, 0.72)";
    ctx.lineWidth = 1;
    ctx.strokeRect(padL + 8, ly, tw, 22);
    ctx.fillStyle = "#e0f2fe";
    ctx.textAlign = "left";
    ctx.textBaseline = "middle";
    ctx.fillText(label, padL + 16, ly + 11);
    ctx.restore();
  }

  // Axes ticks & labels
  ctx.fillStyle = "#cbd5e1";
  ctx.font = "12px sans-serif";
  ctx.textAlign = "right";
  ctx.textBaseline = "middle";
  for (let i = 0; i <= 4; i += 1) {
    const sea = seaMin + (i / 4) * (seaMax - seaMin);
    const y = padT + (1 - i / 4) * plotH;
    ctx.fillText(`${sea.toFixed(1)}℃`, padL - 10, y);
  }

  ctx.textAlign = "center";
  ctx.textBaseline = "top";
  const moonTicks = [
    [0, "0 新月(大潮)"],
    [7.4, "7.4 上弦(小潮)"],
    [14.8, "14.8 満月(大潮)"],
    [22.1, "22.1 下弦(小潮)"],
    [29.5, "29.5 新月"],
  ];
  for (const [m, label] of moonTicks) {
    const x = padL + (m / SYNODIC_MONTH) * plotW;
    ctx.fillText(label, x, padT + plotH + 10);
  }

  // Crosshair for current (moonAge, seaTemp)
  const cx = padL + clamp(inputs.moonAge / SYNODIC_MONTH, 0, 1) * plotW;
  const cy = padT + (1 - clamp((inputs.seaTemp - seaMin) / Math.max(0.1, seaMax - seaMin), 0, 1)) * plotH;

  ctx.strokeStyle = "rgba(255, 255, 255, 0.92)";
  ctx.lineWidth = 1.6;
  ctx.setLineDash([4, 4]);
  ctx.beginPath();
  ctx.moveTo(cx, padT);
  ctx.lineTo(cx, padT + plotH);
  ctx.moveTo(padL, cy);
  ctx.lineTo(padL + plotW, cy);
  ctx.stroke();
  ctx.setLineDash([]);

  ctx.beginPath();
  ctx.arc(cx, cy, 7.5, 0, Math.PI * 2);
  ctx.fillStyle = "#ffffff";
  ctx.fill();
  ctx.lineWidth = 2.5;
  ctx.strokeStyle = "#0b2239";
  ctx.stroke();

  const normalText = normalSea != null ? ` ・ 平年水温 ${normalSea.toFixed(1)}℃` : "";
  setText(
    "surfaceMeta",
    `時期 ${phaseLabel(inputs.dayOfYear)}頃${normalText} ・ 気温 ${inputs.airTemp.toFixed(1)}℃ ・ 7日水温変化 ${inputs.seaTempDelta7 >= 0 ? "+" : ""}${inputs.seaTempDelta7.toFixed(1)}℃`
  );

  state.surfaceGeom = { padL, padT, plotW, plotH, seaMin, seaMax };
}

function updateSimulator() {
  const payload = state.currentPayload;
  if (!payload) return;

  const inputs = getSimInputs();
  const unit = payload.species.unit;

  // Slider readouts
  setText("yearValue", `${phaseLabel(inputs.dayOfYear)}頃（年内第${Math.round(inputs.dayOfYear)}日）`);
  setText("moonValue", `月齢 ${inputs.moonAge.toFixed(1)}日（${tideLabel(inputs.moonAge)}）`);
  setText("seaValue", `${inputs.seaTemp.toFixed(1)}℃`);
  setText("airValue", `${inputs.airTemp.toFixed(1)}℃`);
  setText("deltaValue", `${inputs.seaTempDelta7 >= 0 ? "+" : ""}${inputs.seaTempDelta7.toFixed(1)}℃`);

  // Matched calendar date in opened year
  const matched = findClosestCalendarDate(state.baseYear, inputs.dayOfYear, inputs.moonAge);
  setText("matchedDateLabel", `${state.baseYear}年でこの条件に最も近い釣行候補日`);
  if (matched) {
    setText("matchedDateValue", `${matched.year}年${matched.month}月${matched.day}日（${matched.weekday}）`);
    const diffText =
      matched.offsetDays === 0
        ? "設定時期ぴったり"
        : `設定時期から${matched.offsetDays > 0 ? "+" : ""}${matched.offsetDays}日`;
    setText(
      "matchedDateSub",
      `実月齢 ${matched.actualMoonAge.toFixed(1)}日（${tideLabel(matched.actualMoonAge)}）・${diffText}`
    );
  } else {
    setText("matchedDateValue", "-");
    setText("matchedDateSub", "-");
  }

  // Model prediction
  const pred = predictPayloadV2(inputs, payload);
  setText("simMax", fmtNum(pred.predictedMax, unit));
  setText("simMin", fmtNum(pred.predictedMin, unit));
  setText("simProbability", fmtPct(pred.probability));

  drawSurfaceMap(payload, inputs);
}

/* ==================== Data Loading & Mode Switching ==================== */
async function fetchPayload(filePath) {
  if (state.payloadCache.has(filePath)) {
    return state.payloadCache.get(filePath);
  }
  const res = await fetch(`./${filePath}?v=${APP_VERSION}`);
  if (!res.ok) throw new Error(`Failed to fetch ${filePath}: ${res.status}`);
  const data = await res.json();
  state.payloadCache.set(filePath, data);
  return data;
}

function populateShipSelect() {
  const sel = $("shipSelect");
  const ships = state.catalog.ships || [];
  sel.innerHTML = ships
    .map((s) => `<option value="${s.id}">${s.name}（${s.area}）</option>`)
    .join("");
  if (!state.shipId || !ships.some((s) => s.id === state.shipId)) {
    state.shipId = ships[0]?.id || null;
  }
  if (state.shipId) sel.value = state.shipId;
}

function populateSpeciesSelect() {
  const sel = $("speciesSelect");
  if (state.mode === "species") {
    const list = state.catalog.aggregateSpecies || [];
    sel.innerHTML = list
      .map((sp) => `<option value="${sp.id}">${sp.label}（${sp.shipCount}船宿 / ${sp.tripDays}日）</option>`)
      .join("");
    if (!state.aggSpeciesId || !list.some((sp) => sp.id === state.aggSpeciesId)) {
      state.aggSpeciesId = list[0]?.id || null;
    }
    if (state.aggSpeciesId) sel.value = state.aggSpeciesId;
  } else {
    const ship = (state.catalog.ships || []).find((s) => s.id === state.shipId);
    const list = ship?.species || [];
    sel.innerHTML = list
      .map((sp) => `<option value="${sp.id}">${sp.label}（${sp.tripDays}日）</option>`)
      .join("");
    if (!state.shipSpeciesId || !list.some((sp) => sp.id === state.shipSpeciesId)) {
      state.shipSpeciesId = list[0]?.id || null;
    }
    if (state.shipSpeciesId) sel.value = state.shipSpeciesId;
  }
}

async function loadSelectedPayload() {
  let entry = null;
  if (state.mode === "species") {
    entry = (state.catalog.aggregateSpecies || []).find((sp) => sp.id === state.aggSpeciesId);
  } else {
    const ship = (state.catalog.ships || []).find((s) => s.id === state.shipId);
    entry = (ship?.species || []).find((sp) => sp.id === state.shipSpeciesId);
  }
  if (!entry) return;

  setText("surfaceMeta", "モデル読込中...");
  const payload = await fetchPayload(entry.file);
  state.currentPayload = payload;

  const isAgg = payload.scope?.mode === "aggregate";
  setText(
    "title",
    isAgg ? `${payload.species.label}（魚種統合モデル）` : `${payload.ship.name} / ${payload.species.label}`
  );
  setText(
    "mapTitle",
    isAgg
      ? `${payload.species.label} 海水温 × 月齢 予測ヒートマップ`
      : `${payload.ship.name} ${payload.species.label} 海水温 × 月齢 予測ヒートマップ`
  );
  setText(
    "summaryMeta",
    `学習期間 ${payload.trainingRange.from}〜${payload.trainingRange.to}（${payload.tripDays}日）`
  );

  configureSlidersToToday(payload);
  updateSimulator();
}

function syncUrl() {
  const params = new URLSearchParams();
  params.set("mode", state.mode);
  if (state.mode === "ship") {
    if (state.shipId) params.set("ship", state.shipId);
    if (state.shipSpeciesId) params.set("species", state.shipSpeciesId);
  } else if (state.aggSpeciesId) {
    params.set("species", state.aggSpeciesId);
  }
  history.replaceState(null, "", `?${params.toString()}`);
}

function setMode(mode, skipUrl = false) {
  state.mode = mode === "species" ? "species" : "ship";
  const isShip = state.mode === "ship";

  $("modeShipBtn").classList.toggle("is-active", isShip);
  $("modeShipBtn").setAttribute("aria-selected", String(isShip));
  $("modeSpeciesBtn").classList.toggle("is-active", !isShip);
  $("modeSpeciesBtn").setAttribute("aria-selected", String(!isShip));

  $("shipSelectCard").hidden = !isShip;
  $("selectorRow").classList.toggle("is-single", !isShip);

  if (isShip) populateShipSelect();
  populateSpeciesSelect();
  loadSelectedPayload().catch((err) => {
    console.error(err);
    setText("surfaceMeta", "モデルの読み込みに失敗しました");
  });
  if (!skipUrl) syncUrl();
}

/* ==================== Event Bindings ==================== */
function bindEvents() {
  $("modeShipBtn").addEventListener("click", () => setMode("ship"));
  $("modeSpeciesBtn").addEventListener("click", () => setMode("species"));

  $("shipSelect").addEventListener("change", () => {
    state.shipId = $("shipSelect").value;
    state.shipSpeciesId = null;
    populateSpeciesSelect();
    loadSelectedPayload().catch(console.error);
    syncUrl();
  });

  $("speciesSelect").addEventListener("change", () => {
    if (state.mode === "species") {
      state.aggSpeciesId = $("speciesSelect").value;
    } else {
      state.shipSpeciesId = $("speciesSelect").value;
    }
    loadSelectedPayload().catch(console.error);
    syncUrl();
  });

  ["yearSlider", "moonSlider", "seaSlider", "airSlider", "deltaSlider"].forEach((id) => {
    $(id).addEventListener("input", () => updateSimulator());
  });

  $("resetTodayBtn").addEventListener("click", () => {
    if (!state.currentPayload) return;
    configureSlidersToToday(state.currentPayload);
    updateSimulator();
  });

  $("snapNormalSeaBtn").addEventListener("click", () => {
    const payload = state.currentPayload;
    if (!payload) return;
    const doy = Number($("yearSlider").value);
    const season = seasonDefaultsForDayOfYear(payload, doy);
    if (!season) return;
    const fr = payload.featureRanges.seaTemp;
    $("seaSlider").value = String(clamp(Number(season.seaTemp.toFixed(1)), fr.min, fr.max));
    updateSimulator();
  });

  // Heatmap hover tooltip & tap/click sync
  const canvas = $("surfaceMap");
  const tip = $("surfaceTooltip");
  const handlePointer = (e, commit) => {
    const geom = state.surfaceGeom;
    const payload = state.currentPayload;
    if (!geom || !payload) return;

    const rect = canvas.getBoundingClientRect();
    const cx = ((e.clientX - rect.left) / rect.width) * canvas.width;
    const cy = ((e.clientY - rect.top) / rect.height) * canvas.height;
    const rx = clamp((cx - geom.padL) / geom.plotW, 0, 1);
    const ry = clamp(1 - (cy - geom.padT) / geom.plotH, 0, 1);

    const moonAge = Number((Math.round(rx * SYNODIC_MONTH * 2) / 2).toFixed(1));
    const seaTemp = Number((geom.seaMin + ry * (geom.seaMax - geom.seaMin)).toFixed(1));
    const inputs = { ...getSimInputs(), seaTemp, moonAge };
    const pred = predictPayloadV2(inputs, payload);
    const matched = findClosestCalendarDate(state.baseYear, inputs.dayOfYear, moonAge);
    const dateTxt = matched ? `${matched.month}/${matched.day}(${matched.weekday})` : "-";

    tip.hidden = false;
    tip.style.left = `${Math.min(rect.width - 190, Math.max(8, e.clientX - rect.left + 12))}px`;
    tip.style.top = `${Math.max(8, e.clientY - rect.top - 64)}px`;
    tip.innerHTML = `水温 ${seaTemp.toFixed(1)}℃ / 月齢 ${moonAge.toFixed(1)}日 (${tideLabel(moonAge)})<br>候補日 ${dateTxt} ・ 予測 ${fmtNum(pred.predictedMin)}〜${fmtNum(pred.predictedMax, payload.species.unit)} ・ 確率 ${fmtPct(pred.probability)}`;

    if (commit) {
      $("seaSlider").value = String(clamp(seaTemp, geom.seaMin, geom.seaMax));
      $("moonSlider").value = String(clamp(moonAge, 0, 29.5));
      updateSimulator();
    }
  };

  canvas.addEventListener("mousemove", (e) => handlePointer(e, false));
  canvas.addEventListener("click", (e) => handlePointer(e, true));
  canvas.addEventListener("mouseleave", () => {
    tip.hidden = true;
  });
}

async function main() {
  const res = await fetch(`./data/catalog.json?v=${APP_VERSION}`);
  if (!res.ok) throw new Error(`Failed to fetch catalog: ${res.status}`);
  state.catalog = await res.json();

  setText("generatedAt", `最終更新: ${state.catalog.generatedAt}`);
  bindEvents();

  const params = new URLSearchParams(window.location.search);
  const qMode = params.get("mode") || params.get("view");
  if (qMode === "species" || qMode === "aggregate") {
    state.aggSpeciesId = params.get("species");
    setMode("species", true);
  } else {
    state.shipId = params.get("ship");
    state.shipSpeciesId = params.get("species");
    setMode("ship", true);
  }
}

main().catch((err) => {
  console.error(err);
  setText("title", "データの読み込みに失敗しました");
});

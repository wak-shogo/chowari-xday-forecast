const APP_VERSION = "20261220-v9";
const SYNODIC_MONTH = 29.53058867;
const YEAR_CYCLE_DAYS = 365.2425;
const REFERENCE_NEW_MOON = Date.UTC(2000, 0, 6, 18, 14);
const WEEKDAYS_JA = ["日", "月", "火", "水", "木", "金", "土"];

const state = {
  catalog: null,
  payloadCache: new Map(),
  mode: "species", // default: "species" | "ship"
  shipId: null,
  shipSpeciesId: null,
  aggSpeciesId: null,
  currentPayload: null,
  surfaceGeom: null,
  lastCrosshair: null,
  bgCanvas: null,
  bgKey: null,
  rafPending: false,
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
    month: m,
    day: d,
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
  return `${(v * 100).toFixed(0)}%`;
}

function fmtNum(v, unit = "") {
  if (v == null || Number.isNaN(v)) return "-";
  const rounded = v >= 10 ? Math.round(v) : Number(v.toFixed(1));
  return `${rounded}${unit}`;
}

function heatColor(ratio) {
  const r = clamp(ratio, 0, 1);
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

/* ==================== Upcoming Calendar Date Matcher ==================== */
function findNextMatchingDate(targetDoy, targetMoonAge) {
  const today = todayAnchor();
  const clampedTargetDoy = clamp(Math.round(targetDoy), 1, 365);
  const targetMoon = ((targetMoonAge % SYNODIC_MONTH) + SYNODIC_MONTH) % SYNODIC_MONTH;

  let best = null;
  let bestScore = Infinity;

  // Search upcoming 366 days starting from today so the returned date is always upcoming (>= today)
  for (let offset = 0; offset <= 366; offset += 1) {
    const dt = new Date(Date.UTC(today.year, today.month - 1, today.day + offset));
    const y = dt.getUTCFullYear();
    const m = dt.getUTCMonth() + 1;
    const d = dt.getUTCDate();
    const doy = clamp(dayOfYearFromYmd(y, m, d), 1, 365);

    const rawDoyDiff = Math.abs(doy - clampedTargetDoy);
    const doyDiff = Math.min(rawDoyDiff, 365 - rawDoyDiff);
    if (doyDiff > 18) continue;

    const age = moonAgeForYmd(y, m, d);
    const rawMoonDiff = Math.abs(age - targetMoon);
    const moonDiff = Math.min(rawMoonDiff, SYNODIC_MONTH - rawMoonDiff);

    // Prioritize exact moon-age match, then seasonal proximity, with tiny bias toward sooner upcoming date
    const score = moonDiff * 6 + doyDiff * 0.15 + offset * 0.0005;
    if (score < bestScore) {
      bestScore = score;
      best = {
        year: y,
        month: m,
        day: d,
        weekday: WEEKDAYS_JA[dt.getUTCDay()],
        actualMoonAge: age,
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

/* ==================== v2 Model Inference ==================== */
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

function rbfPredictPair(zq, Zt, yMin, yMax, bw) {
  const inv = 0.5 / (bw * bw);
  let wsum = 0;
  let sMin = 0;
  let sMax = 0;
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
    sMin += w * yMin[i];
    sMax += w * yMax[i];
  }
  if (wsum <= 1e-12) {
    let m0 = 0;
    let m1 = 0;
    for (let i = 0; i < yMin.length; i += 1) {
      m0 += yMin[i];
      m1 += yMax[i];
    }
    const n = yMin.length || 1;
    return [m0 / n, m1 / n];
  }
  return [sMin / wsum, sMax / wsum];
}

function rbfPredictOne(zq, Zt, yt, bw) {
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
  const [kMinLoc, kMaxLoc] = rbfPredictPair(zq, k.locZ, k.locMin, k.locMax, bw);
  const [kMinSp, kMaxSp] = rbfPredictPair(zq, k.spZ, k.spMin, k.spMax, bw * 1.1);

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

function predictSingleMaxV2(rawVec, model) {
  const zq = new Array(rawVec.length);
  for (let i = 0; i < rawVec.length; i += 1) {
    zq[i] = ((rawVec[i] - model.mu[i]) / model.sd[i]) * model.weights[i];
  }
  const k = model.kernel;
  const bw = model.bw;
  const alpha = model.alpha;
  const kMaxLoc = rbfPredictOne(zq, k.locZ, k.locMax, bw);
  const kMaxSp = rbfPredictOne(zq, k.spZ, k.spMax, bw * 1.1);
  let pMax = Math.max(0, Math.expm1(alpha * kMaxLoc + (1 - alpha) * kMaxSp));
  if (model.gbrWeight > 0 && model.gbrMax) {
    const gMax = Math.max(0, Math.expm1(evalGbr(model.gbrMax, rawVec)));
    pMax = (1 - model.gbrWeight) * pMax + model.gbrWeight * gMax;
  }
  return clamp(pMax, 0, model.ceilingMax);
}

function getFastAggregateModels(payload) {
  if (payload._fastModels) return payload._fastModels;
  const all = payload.aggregate?.memberModels || [];
  if (all.length <= 16) {
    payload._fastModels = all;
    return all;
  }
  // Deterministically pick 16 evenly spaced ship models for fast heatmap rendering
  const picked = [];
  const step = all.length / 16;
  for (let i = 0; i < 16; i += 1) {
    picked.push(all[Math.floor(i * step)]);
  }
  payload._fastModels = picked;
  return picked;
}

function predictPayloadMaxFast(raw, payload) {
  const vec = buildRawVec(raw.airTemp, raw.seaTemp, raw.moonAge, raw.dayOfYear, raw.seaTempDelta7 || 0);
  let pMax;
  if (payload.scope?.mode === "aggregate" && payload.aggregate?.memberModels?.length) {
    const models = getFastAggregateModels(payload);
    let sMax = 0;
    for (let i = 0; i < models.length; i += 1) {
      sMax += predictSingleMaxV2(vec, models[i]);
    }
    pMax = sMax / models.length;
  } else {
    pMax = predictSingleMaxV2(vec, payload.model);
  }
  const doyIdx = clamp(Math.round(raw.dayOfYear), 1, 365) - 1;
  const activity = payload.seasonActivity?.[doyIdx] ?? 1.0;
  return pMax * activity;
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
  const doyIdx = clamp(Math.round(raw.dayOfYear), 1, 365) - 1;
  const activity = payload.seasonActivity?.[doyIdx] ?? 1.0;
  pred = {
    predictedMin: pred.predictedMin * activity,
    predictedMax: pred.predictedMax * activity,
  };
  const prob = estimateXDayProb(pred.predictedMax, payload.xDayModel);
  return { ...pred, probability: prob };
}

function bestMoonForSeason(payload, dayOfYear, seaTemp, airTemp, seaTempDelta7) {
  let bestMoon = 0;
  let bestVal = -Infinity;
  // Coarse 1.0-day sweep + 0.5-day local refinement around best
  for (let m = 0; m <= 29; m += 1) {
    const val = predictPayloadMaxFast({ dayOfYear, seaTemp, airTemp, moonAge: m, seaTempDelta7 }, payload);
    if (val > bestVal) {
      bestVal = val;
      bestMoon = m;
    }
  }
  for (const delta of [-0.5, 0.5]) {
    const m = clamp(bestMoon + delta, 0, 29.5);
    const val = predictPayloadMaxFast({ dayOfYear, seaTemp, airTemp, moonAge: m, seaTempDelta7 }, payload);
    if (val > bestVal) {
      bestVal = val;
      bestMoon = m;
    }
  }
  return bestMoon;
}

/* ==================== Sliders ==================== */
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

function applyBestMoonForSelectedSeason(payload) {
  const doy = Number($("yearSlider").value);
  const fr = payload.featureRanges;
  const season = seasonDefaultsForDayOfYear(payload, doy);
  const seaTemp = clamp(
    Number((season ? season.seaTemp : Number($("seaSlider").value)).toFixed(1)),
    fr.seaTemp.min,
    fr.seaTemp.max
  );
  const airTemp = clamp(
    Number((season ? season.airTemp : Number($("airSlider").value)).toFixed(1)),
    fr.airTemp.min,
    fr.airTemp.max
  );
  const dRange = fr.seaTempDelta7 || { min: -3.5, max: 3.5 };
  const delta = clamp(
    Number((season ? season.seaTempDelta7 : Number($("deltaSlider").value)).toFixed(1)),
    dRange.min,
    dRange.max
  );

  $("seaSlider").value = String(seaTemp);
  $("airSlider").value = String(airTemp);
  $("deltaSlider").value = String(delta);

  const bestMoon = bestMoonForSeason(payload, doy, seaTemp, airTemp, delta);
  $("moonSlider").value = String(bestMoon);
}

/* ==================== Connector Line (Heatmap Dot -> Date Box) ==================== */
function drawConnectorLine() {
  const svg = $("connectorSvg");
  const card = $("mapCard");
  const canvas = $("surfaceMap");
  const dateBox = $("dateBox");
  const pt = state.lastCrosshair;
  if (!svg || !card || !canvas || !dateBox || !pt) return;

  const cardRect = card.getBoundingClientRect();
  const canvasRect = canvas.getBoundingClientRect();
  const dateRect = dateBox.getBoundingClientRect();
  if (!cardRect.width || !canvasRect.width || !dateRect.width) return;

  const x1 = canvasRect.left - cardRect.left + (pt.cx / canvas.width) * canvasRect.width;
  const y1 = canvasRect.top - cardRect.top + (pt.cy / canvas.height) * canvasRect.height;

  const dateLeft = dateRect.left - cardRect.left;
  const dateRight = dateRect.right - cardRect.left;
  const x2 = clamp(x1, dateLeft + 18, dateRight - 18);
  const y2 = dateRect.top - cardRect.top - 1;

  // Gentle vertical-first elbow down from canvas bottom to date box
  const canvasBottom = canvasRect.bottom - cardRect.top;
  const c1y = Math.max(y1 + 18, canvasBottom - 2);
  const c2y = Math.min(y2 - 6, canvasBottom + 4);
  const d = `M ${x1.toFixed(1)} ${(y1 + 5).toFixed(1)} C ${x1.toFixed(1)} ${c1y.toFixed(1)}, ${x2.toFixed(1)} ${c2y.toFixed(1)}, ${x2.toFixed(1)} ${y2.toFixed(1)}`;

  svg.setAttribute("viewBox", `0 0 ${cardRect.width} ${cardRect.height}`);
  svg.innerHTML = `
    <path d="${d}" fill="none" stroke="rgba(255,255,255,0.88)" stroke-width="4" stroke-linecap="round" />
    <path d="${d}" fill="none" stroke="#0284c7" stroke-width="2" stroke-dasharray="4 3" stroke-linecap="round" />
    <polygon points="${(x2 - 4.5).toFixed(1)},${(y2 - 6).toFixed(1)} ${(x2 + 4.5).toFixed(1)},${(y2 - 6).toFixed(1)} ${x2.toFixed(1)},${(y2 + 1).toFixed(1)}" fill="#0284c7" />
  `;
}

/* ==================== Annual Fixed Color Scale ==================== */
function getAnnualColorScale(payload) {
  if (payload._annualScale) return payload._annualScale;

  const fr = payload.featureRanges;
  const seaMin = fr.seaTemp.min;
  const seaMax = fr.seaTemp.max;
  let sMin = Infinity;
  let sMax = -Infinity;

  // Include all 365 daily predictions
  const preds = payload.predictions || [];
  for (let i = 0; i < preds.length; i += 1) {
    const v = Number(preds[i].predictedMax);
    if (!Number.isNaN(v)) {
      if (v < sMin) sMin = v;
      if (v > sMax) sMax = v;
    }
  }

  // Fast sample: 6 months x 3 sea temps x 4 moon ages using predictPayloadMaxFast
  const seaSteps = 3;
  const moonSteps = 4;
  for (let m = 0; m < 6; m += 1) {
    const doy = Math.round(20 + m * 60.8);
    const season = seasonDefaultsForDayOfYear(payload, doy);
    const airTemp = season ? season.airTemp : fr.airTemp.default;
    const delta7 = season ? season.seaTempDelta7 : (fr.seaTempDelta7?.default ?? 0);
    for (let si = 0; si < seaSteps; si += 1) {
      const seaTemp = seaMin + (si / (seaSteps - 1)) * (seaMax - seaMin);
      for (let mi = 0; mi < moonSteps; mi += 1) {
        const moonAge = (mi / moonSteps) * SYNODIC_MONTH;
        const v = predictPayloadMaxFast(
          { airTemp, seaTemp, moonAge, dayOfYear: doy, seaTempDelta7: delta7 },
          payload
        );
        if (v < sMin) sMin = v;
        if (v > sMax) sMax = v;
      }
    }
  }

  if (!Number.isFinite(sMin) || !Number.isFinite(sMax)) {
    sMin = 0;
    sMax = 10;
  }
  const scale = { min: sMin, max: Math.max(sMin + 0.5, sMax) };
  payload._annualScale = scale;
  return scale;
}

/* ==================== Heatmap Renderer (Cached Background + Instant Crosshair) ==================== */
function drawSurfaceMap(payload, inputs) {
  const canvas = $("surfaceMap");
  const ctx = canvas.getContext("2d");
  const W = canvas.width;
  const H = canvas.height;

  const fr = payload.featureRanges;
  const seaMin = fr.seaTemp.min;
  const seaMax = fr.seaTemp.max;
  const padL = 86;
  const padR = 94;
  const padT = 18;
  const padB = 46;
  const plotW = W - padL - padR;
  const plotH = H - padT - padB;

  // Cache key depends ONLY on payload + (dayOfYear, airTemp, seaTempDelta7)
  // Moving moonSlider or seaSlider reuses the cached heatmap background instantly (< 1ms)
  const bgKey = `${payload.scope?.mode || "ship"}|${payload.ship?.id || "agg"}|${payload.species.id}|${inputs.dayOfYear}|${inputs.airTemp.toFixed(1)}|${inputs.seaTempDelta7.toFixed(1)}`;

  if (!state.bgCanvas) {
    state.bgCanvas = document.createElement("canvas");
    state.bgCanvas.width = W;
    state.bgCanvas.height = H;
  }

  if (state.bgKey !== bgKey) {
    const bctx = state.bgCanvas.getContext("2d");
    bctx.clearRect(0, 0, W, H);
    bctx.fillStyle = "#0b2239";
    bctx.fillRect(0, 0, W, H);

    const cols = 18;
    const rows = 12;
    const cw = plotW / cols;
    const ch = plotH / rows;

    const { min: gMin, max: gMax } = getAnnualColorScale(payload);
    const span = Math.max(0.1, gMax - gMin);

    for (let r = 0; r < rows; r += 1) {
      const sea = seaMin + ((r + 0.5) / rows) * (seaMax - seaMin);
      const y = padT + (rows - 1 - r) * ch;
      for (let c = 0; c < cols; c += 1) {
        const moon = ((c + 0.5) / cols) * SYNODIC_MONTH;
        const val = predictPayloadMaxFast(
          {
            airTemp: inputs.airTemp,
            seaTemp: sea,
            moonAge: moon,
            dayOfYear: inputs.dayOfYear,
            seaTempDelta7: inputs.seaTempDelta7,
          },
          payload
        );
        const ratio = (val - gMin) / span;
        bctx.fillStyle = heatColor(ratio);
        bctx.fillRect(padL + c * cw, y, Math.ceil(cw + 0.5), Math.ceil(ch + 0.5));
      }
    }

    // Colorbar
    const barX = W - padR + 14;
    const barW = 16;
    for (let i = 0; i < plotH; i += 2) {
      const ratio = 1 - i / plotH;
      bctx.fillStyle = heatColor(ratio);
      bctx.fillRect(barX, padT + i, barW, 2.5);
    }
    bctx.fillStyle = "#e2e8f0";
    bctx.font = "bold 18px sans-serif";
    bctx.textAlign = "left";
    bctx.textBaseline = "middle";
    bctx.fillText(fmtNum(gMax, payload.species.unit), barX + barW + 8, padT + 10);
    bctx.fillText(fmtNum((gMax + gMin) / 2, payload.species.unit), barX + barW + 8, padT + plotH / 2);
    bctx.fillText(fmtNum(gMin, payload.species.unit), barX + barW + 8, padT + plotH - 10);

    // Horizontal dashed line for normal sea temp at selected dayOfYear
    const season = seasonDefaultsForDayOfYear(payload, inputs.dayOfYear);
    const normalSea = season ? season.seaTemp : null;
    if (normalSea != null && normalSea >= seaMin && normalSea <= seaMax) {
      const ratioY = (normalSea - seaMin) / Math.max(0.1, seaMax - seaMin);
      const yNorm = padT + (1 - ratioY) * plotH;
      bctx.save();
      bctx.strokeStyle = "rgba(125, 211, 252, 0.96)";
      bctx.lineWidth = 2.6;
      bctx.setLineDash([8, 6]);
      bctx.beginPath();
      bctx.moveTo(padL, yNorm);
      bctx.lineTo(padL + plotW, yNorm);
      bctx.stroke();
      bctx.setLineDash([]);

      const label = `平年 ${normalSea.toFixed(1)}℃`;
      bctx.font = "bold 18px sans-serif";
      const tw = bctx.measureText(label).width + 18;
      const ly = clamp(yNorm - 32, padT + 6, padT + plotH - 32);
      bctx.fillStyle = "rgba(11, 34, 57, 0.88)";
      bctx.fillRect(padL + 8, ly, tw, 28);
      bctx.strokeStyle = "rgba(125, 211, 252, 0.78)";
      bctx.lineWidth = 1.4;
      bctx.strokeRect(padL + 8, ly, tw, 28);
      bctx.fillStyle = "#e0f2fe";
      bctx.textAlign = "left";
      bctx.textBaseline = "middle";
      bctx.fillText(label, padL + 17, ly + 14);
      bctx.restore();
    }

    // Y-axis ticks
    bctx.fillStyle = "#cbd5e1";
    bctx.font = "bold 18px sans-serif";
    bctx.textAlign = "right";
    bctx.textBaseline = "middle";
    for (let i = 0; i <= 4; i += 1) {
      const sea = seaMin + (i / 4) * (seaMax - seaMin);
      const y = padT + (1 - i / 4) * plotH;
      bctx.fillText(`${sea.toFixed(1)}℃`, padL - 10, y);
    }

    // X-axis ticks
    bctx.textAlign = "center";
    bctx.textBaseline = "top";
    const moonTicks = [
      [0, "0 新月"],
      [7.4, "7.4 上弦"],
      [14.8, "14.8 満月"],
      [22.1, "22.1 下弦"],
      [29.5, "29.5"],
    ];
    for (const [m, label] of moonTicks) {
      const x = padL + (m / SYNODIC_MONTH) * plotW;
      bctx.fillText(label, x, padT + plotH + 12);
    }

    state.bgKey = bgKey;
  }

  // Blit cached heatmap background
  ctx.clearRect(0, 0, W, H);
  ctx.drawImage(state.bgCanvas, 0, 0);

  // Crosshair
  const cx = padL + clamp(inputs.moonAge / SYNODIC_MONTH, 0, 1) * plotW;
  const cy = padT + (1 - clamp((inputs.seaTemp - seaMin) / Math.max(0.1, seaMax - seaMin), 0, 1)) * plotH;

  ctx.strokeStyle = "rgba(255, 255, 255, 0.92)";
  ctx.lineWidth = 2;
  ctx.setLineDash([5, 5]);
  ctx.beginPath();
  ctx.moveTo(cx, padT);
  ctx.lineTo(cx, padT + plotH);
  ctx.moveTo(padL, cy);
  ctx.lineTo(padL + plotW, cy);
  ctx.stroke();
  ctx.setLineDash([]);

  ctx.beginPath();
  ctx.arc(cx, cy, 8.5, 0, Math.PI * 2);
  ctx.fillStyle = "#ffffff";
  ctx.fill();
  ctx.lineWidth = 3;
  ctx.strokeStyle = "#0b2239";
  ctx.stroke();

  state.surfaceGeom = { padL, padT, plotW, plotH, seaMin, seaMax };
  state.lastCrosshair = { cx, cy };
}

function updateSimulator() {
  const payload = state.currentPayload;
  if (!payload) return;

  const inputs = getSimInputs();
  const unit = payload.species.unit;

  setText("yearValue", `${phaseLabel(inputs.dayOfYear)}頃`);
  setText("moonValue", `${inputs.moonAge.toFixed(1)}日 (${tideLabel(inputs.moonAge)})`);
  setText("seaValue", `${inputs.seaTemp.toFixed(1)}℃`);
  setText("airValue", `${inputs.airTemp.toFixed(1)}℃`);
  setText("deltaValue", `${inputs.seaTempDelta7 >= 0 ? "+" : ""}${inputs.seaTempDelta7.toFixed(1)}℃`);

  const matched = findNextMatchingDate(inputs.dayOfYear, inputs.moonAge);
  if (matched) {
    setText(
      "matchedDateValue",
      `該当する今後の日付: ${matched.year}/${matched.month}/${matched.day}（${matched.weekday}）`
    );
    setText("matchedDateSub", `月齢${matched.actualMoonAge.toFixed(1)}・${tideLabel(matched.actualMoonAge)}`);
  } else {
    setText("matchedDateValue", "該当する今後の日付: -");
    setText("matchedDateSub", "-");
  }

  const pred = predictPayloadV2(inputs, payload);
  setText("simRange", `${fmtNum(pred.predictedMin)}〜${fmtNum(pred.predictedMax, unit)}`);
  setText("simProbability", fmtPct(pred.probability));

  drawSurfaceMap(payload, inputs);
  requestAnimationFrame(drawConnectorLine);
}

/* ==================== Top 5 Ship Ranking ==================== */
async function renderTop5Ranking(payload) {
  const section = $("rankingSection");
  const listEl = $("rankingList");
  const speciesLabel = payload.species?.label;
  if (!speciesLabel) {
    section.hidden = true;
    return;
  }

  let ranking = payload.aggregate?.ranking;
  if (!ranking) {
    const aggEntry = (state.catalog.aggregateSpecies || []).find((sp) => sp.label === speciesLabel);
    if (aggEntry) {
      try {
        const aggPayload = await fetchPayload(aggEntry.file);
        ranking = aggPayload.aggregate?.ranking;
      } catch (err) {
        console.error(err);
      }
    }
  }

  if (!ranking?.length) {
    section.hidden = true;
    return;
  }

  const top5 = ranking.slice(0, 5);
  const currentShipId = state.mode === "ship" ? state.shipId : null;
  setText("rankingTitle", `${speciesLabel} よく釣れている船宿 トップ${top5.length}`);

  listEl.innerHTML = top5
    .map((r, idx) => {
      const isCurrent = currentShipId && r.shipId === currentShipId;
      const avgRange = `${fmtNum(r.averageMin)}〜${fmtNum(r.averageMax, r.unit || payload.species.unit)}`;
      return `
        <li class="ranking-item${isCurrent ? " is-current" : ""}" data-ship-id="${r.shipId}" data-species-label="${speciesLabel}">
          <span class="rank-badge">${idx + 1}</span>
          <span class="rank-ship">${r.shipName}</span>
          <span class="rank-stat">平均 ${avgRange}</span>
        </li>`;
    })
    .join("");

  section.hidden = false;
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
  sel.innerHTML = ships.map((s) => `<option value="${s.id}">${s.name}</option>`).join("");
  if (!state.shipId || !ships.some((s) => s.id === state.shipId)) {
    state.shipId = ships[0]?.id || null;
  }
  if (state.shipId) sel.value = state.shipId;
}

function populateSpeciesSelect() {
  const sel = $("speciesSelect");
  if (state.mode === "species") {
    const list = state.catalog.aggregateSpecies || [];
    sel.innerHTML = list.map((sp) => `<option value="${sp.id}">${sp.label}</option>`).join("");
    if (!state.aggSpeciesId || !list.some((sp) => sp.id === state.aggSpeciesId)) {
      state.aggSpeciesId = list[0]?.id || null;
    }
    if (state.aggSpeciesId) sel.value = state.aggSpeciesId;
  } else {
    const ship = (state.catalog.ships || []).find((s) => s.id === state.shipId);
    const list = ship?.species || [];
    sel.innerHTML = list.map((sp) => `<option value="${sp.id}">${sp.label}</option>`).join("");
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

  const payload = await fetchPayload(entry.file);
  state.currentPayload = payload;

  const isAgg = payload.scope?.mode === "aggregate";
  setText("title", isAgg ? payload.species.label : `${payload.ship.name} / ${payload.species.label}`);

  configureSlidersToToday(payload);
  updateSimulator();
  renderTop5Ranking(payload);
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
  state.mode = mode === "ship" ? "ship" : "species";
  const isShip = state.mode === "ship";

  $("modeShipBtn").classList.toggle("is-active", isShip);
  $("modeShipBtn").setAttribute("aria-selected", String(isShip));
  $("modeSpeciesBtn").classList.toggle("is-active", !isShip);
  $("modeSpeciesBtn").setAttribute("aria-selected", String(!isShip));

  $("shipSelectCard").hidden = !isShip;
  $("selectorRow").classList.toggle("is-single", !isShip);

  if (isShip) populateShipSelect();
  populateSpeciesSelect();
  loadSelectedPayload().catch(console.error);
  if (!skipUrl) syncUrl();
}

function openShipBySpeciesLabel(shipId, speciesLabel) {
  const ship = (state.catalog.ships || []).find((s) => s.id === shipId);
  if (!ship) return;
  const sp = (ship.species || []).find((x) => x.label === speciesLabel);
  state.shipId = ship.id;
  state.shipSpeciesId = sp ? sp.id : ship.species[0]?.id || null;
  setMode("ship");
  window.scrollTo({ top: 0, behavior: "smooth" });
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

  let pendingYearUpdate = false;
  const scheduleUpdate = (isYearChange) => {
    if (isYearChange) pendingYearUpdate = true;
    if (state.rafPending) return;
    state.rafPending = true;
    requestAnimationFrame(() => {
      state.rafPending = false;
      if (!state.currentPayload) return;
      if (pendingYearUpdate) {
        pendingYearUpdate = false;
        applyBestMoonForSelectedSeason(state.currentPayload);
      }
      updateSimulator();
    });
  };

  // Moving season slider auto-applies normal sea temp & best-catching moon age for that season
  $("yearSlider").addEventListener("input", () => scheduleUpdate(true));

  // Individual sliders update independently
  ["moonSlider", "seaSlider", "airSlider", "deltaSlider"].forEach((id) => {
    $(id).addEventListener("input", () => scheduleUpdate(false));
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

  $("rankingList").addEventListener("click", (e) => {
    const item = e.target.closest(".ranking-item");
    if (!item) return;
    openShipBySpeciesLabel(item.dataset.shipId, item.dataset.speciesLabel);
  });

  window.addEventListener("resize", () => {
    requestAnimationFrame(drawConnectorLine);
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
    const matched = findNextMatchingDate(inputs.dayOfYear, moonAge);
    const dateTxt = matched ? `${matched.year}/${matched.month}/${matched.day}(${matched.weekday})` : "-";

    tip.hidden = false;
    tip.style.left = `${Math.min(rect.width - 190, Math.max(8, e.clientX - rect.left + 12))}px`;
    tip.style.top = `${Math.max(8, e.clientY - rect.top - 58)}px`;
    tip.innerHTML = `今後の該当日 ${dateTxt}<br>水温${seaTemp.toFixed(1)}℃ / 月齢${moonAge.toFixed(1)} ・ 予測 ${fmtNum(pred.predictedMin)}〜${fmtNum(pred.predictedMax, payload.species.unit)}`;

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

  bindEvents();

  const params = new URLSearchParams(window.location.search);
  const qMode = params.get("mode") || params.get("view");
  if (qMode === "ship") {
    state.shipId = params.get("ship");
    state.shipSpeciesId = params.get("species");
    setMode("ship", true);
  } else {
    state.aggSpeciesId = params.get("species");
    setMode("species", true);
  }
}

main().catch((err) => {
  console.error(err);
  setText("title", "読み込みエラー");
});

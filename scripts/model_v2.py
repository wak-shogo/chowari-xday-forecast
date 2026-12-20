#!/usr/bin/env python3
"""
v2 船宿×魚種 専用階層ハイブリッド予測モデル & 知見抽出エンジン
- 階層型 RBF カーネル（船宿固有データ + 魚種共通プライヤー、LOO-CV 自動選定）
- 船宿×魚種 専用 GBDT（浅い決定木を軽量JSONへシリアライズ）
- 水温・月齢・季節・水温7日変化量(seaTempDelta7) による12次元特徴量
- PDP応答カーブ・自動知見サマリー・事前計算ミニヒートマップ・overview.json 出力
"""
import json
import math
from collections import Counter
from datetime import date, datetime, timedelta
from pathlib import Path

import numpy as np
from sklearn.ensemble import GradientBoostingRegressor

FEAT_KEYS = (
    "seaTemp",
    "airTemp",
    "seaTempDelta7",
    "airSeaGap",
    "yearSin",
    "yearCos",
    "yearSin2",
    "yearCos2",
    "moonSin",
    "moonCos",
    "moonSin2",
    "moonCos2",
)
FEAT_WEIGHTS = np.array([1.5, 0.7, 0.85, 0.5, 1.35, 1.35, 0.65, 0.65, 0.95, 0.95, 0.55, 0.55], dtype=float)
SYNODIC_MONTH = 29.53058867
YEAR_CYCLE_DAYS = 365.2425
MIN_GBR_ROWS = 22
MAX_KERNEL_SUPPORT = 180


def area_for_ship(ship_meta):
    loc = ship_meta.get("location", "")
    name = ship_meta.get("name", "")
    if "金沢八景" in loc or "横浜" in loc:
        return "金沢八景"
    if "鴨居" in loc or "一郎丸" in name:
        return "鴨居"
    if "佐島" in loc:
        return "佐島"
    if "腰越" in loc or "池田丸" in name:
        return "腰越"
    if "館山" in loc or "萬栄丸" in name:
        return "館山"
    return "その他"


def tide_group(moon_age):
    m = moon_age % SYNODIC_MONTH
    if m <= 2.2 or 13.3 <= m <= 16.8 or m >= 28.0:
        return "大潮"
    if m <= 5.8 or (11.2 <= m < 13.3) or (16.8 < m <= 20.5) or (25.5 <= m < 28.0):
        return "中潮"
    if (5.8 < m <= 9.2) or (20.5 < m <= 23.8):
        return "小潮"
    return "長潮・若潮"


def compute_season_activity(rows, fallback_rows=None):
    src = rows if (len(rows) >= 15 or not fallback_rows) else (list(rows) + list(fallback_rows))
    active_doys = [r["date"].timetuple().tm_yday for r in src]
    if not active_doys:
        return [1.0] * 365
    kth = 1 if len(active_doys) >= 4 else 0
    activity = []
    for doy in range(1, 366):
        dists = sorted(min(abs(doy - td), 365 - abs(doy - td)) for td in active_doys)
        d_ref = dists[kth]
        if d_ref <= 7:
            val = 1.0
        else:
            val = math.exp(-0.5 * ((d_ref - 7) / 7.0) ** 2)
            if val < 0.02:
                val = 0.0
        activity.append(round(val, 3))
    return activity


def build_raw_feature_vec(air_temp, sea_temp, moon_age, day_of_year, sea_temp_delta7=0.0):
    y_angle = 2.0 * math.pi * ((day_of_year - 1.0) / YEAR_CYCLE_DAYS)
    m_angle = 2.0 * math.pi * ((moon_age % SYNODIC_MONTH) / SYNODIC_MONTH)
    return [
        float(sea_temp),
        float(air_temp),
        float(sea_temp_delta7),
        float(air_temp - sea_temp),
        math.sin(y_angle),
        math.cos(y_angle),
        math.sin(2.0 * y_angle),
        math.cos(2.0 * y_angle),
        math.sin(m_angle),
        math.cos(m_angle),
        math.sin(2.0 * m_angle),
        math.cos(2.0 * m_angle),
    ]


def resolve_sea_temp_delta7(day, sea_temp_now, archive_map, forecast_map, climatology):
    d7 = day - timedelta(days=7)
    prev = archive_map.get(d7) or forecast_map.get(d7) or climatology.get(d7.timetuple().tm_yday)
    if prev and prev.get("sea_surface_temperature_mean") is not None:
        return round(float(sea_temp_now - prev["sea_surface_temperature_mean"]), 3)
    return 0.0


def enrich_context_rows(context):
    src = context["sourceContext"]
    amap, fmap, clim = src["archive_map"], src["forecast_map"], src["climatology"]
    enriched = []
    for row in context["rows"]:
        d = row["date"]
        delta7 = resolve_sea_temp_delta7(d, row["seaTemp"], amap, fmap, clim)
        doy = d.timetuple().tm_yday
        vec = build_raw_feature_vec(row["airTemp"], row["seaTemp"], row["moonAge"], doy, delta7)
        enriched.append({**row, "seaTempDelta7": delta7, "dayOfYear": doy, "vec": vec})
    return enriched


def _rbf_predict_matrix(Zq, Zt, yt, bw):
    diff = Zq[:, None, :] - Zt[None, :, :]
    d2 = np.sum(diff * diff, axis=2)
    K = np.exp(-0.5 * d2 / (bw * bw))
    wsum = np.sum(K, axis=1)
    fallback = float(np.mean(yt)) if len(yt) else 0.0
    return np.where(wsum > 1e-12, (K @ yt) / np.maximum(wsum, 1e-12), fallback)


def _export_tree(tree_):
    # Compact flat arrays for ultra-fast JS inference
    feat = tree_.feature.tolist()
    thr = [round(float(v), 4) for v in tree_.threshold.tolist()]
    left = tree_.children_left.tolist()
    right = tree_.children_right.tolist()
    val = [round(float(v[0][0]), 4) for v in tree_.value.tolist()]
    return {"f": feat, "t": thr, "l": left, "r": right, "v": val}


def _export_gbr(gbr):
    init_val = float(gbr.init_.constant_[0][0])
    lr = float(gbr.learning_rate)
    trees = [_export_tree(est[0].tree_) for est in gbr.estimators_]
    return {"init": round(init_val, 5), "lr": round(lr, 4), "trees": trees}


def _subsample_support(Z, y_min, y_max, max_n=MAX_KERNEL_SUPPORT):
    n = len(Z)
    if n <= max_n:
        return Z, y_min, y_max
    idx = np.linspace(0, n - 1, max_n, dtype=int)
    return Z[idx], y_min[idx], y_max[idx]


def _fit_hybrid_internal(X_tr, y_min_tr, y_max_tr, X_sp, y_min_sp, y_max_sp, seed=42):
    mu = np.mean(X_sp, axis=0)
    sd = np.std(X_sp, axis=0)
    sd[sd < 1e-6] = 1.0

    Z_tr = (X_tr - mu) / sd * FEAT_WEIGHTS
    Z_sp = (X_sp - mu) / sd * FEAT_WEIGHTS

    y_min_sp_adj = y_min_sp - float(np.mean(y_min_sp)) + float(np.mean(y_min_tr))
    y_max_sp_adj = y_max_sp - float(np.mean(y_max_sp)) + float(np.mean(y_max_tr))

    raw_max_tr = np.expm1(y_max_tr)
    best_bw, best_alpha = 1.6, 0.7
    best_loss = float("inf")

    if len(X_tr) >= 4:
        diff_tr = Z_tr[:, None, :] - Z_tr[None, :, :]
        d2_tr = np.sum(diff_tr * diff_tr, axis=2)
        for bw in (1.0, 1.5, 2.2, 3.0):
            K = np.exp(-0.5 * d2_tr / (bw * bw))
            np.fill_diagonal(K, 0.0)
            wsum = np.sum(K, axis=1)
            loc_loo = np.where(wsum > 1e-12, (K @ y_max_tr) / np.maximum(wsum, 1e-12), float(np.mean(y_max_tr)))
            sp_p = _rbf_predict_matrix(Z_tr, Z_sp, y_max_sp_adj, bw * 1.1)
            for alpha in (0.25, 0.55, 0.8, 1.0):
                pred = np.maximum(0.0, np.expm1(alpha * loc_loo + (1.0 - alpha) * sp_p))
                loss = float(np.mean(np.abs(pred - raw_max_tr)))
                if loss < best_loss:
                    best_loss = loss
                    best_bw, best_alpha = bw, alpha

    gbr_min = None
    gbr_max = None
    gbr_weight = 0.0

    if len(X_tr) >= MIN_GBR_ROWS:
        # 3-fold inner CV to select optimal gbr_weight
        n = len(X_tr)
        oof_gbr = np.zeros(n, dtype=float)
        oof_kern = np.zeros(n, dtype=float)
        order = np.arange(n)
        folds = 3
        for fold in range(folds):
            va_mask = (order % folds) == fold
            tr_mask = ~va_mask
            if np.sum(tr_mask) < 10 or np.sum(va_mask) < 2:
                continue
            g = GradientBoostingRegressor(
                n_estimators=40,
                max_depth=3,
                learning_rate=0.06,
                subsample=0.8,
                min_samples_leaf=4,
                random_state=seed + fold,
            )
            g.fit(X_tr[tr_mask], y_max_tr[tr_mask])
            oof_gbr[va_mask] = np.maximum(0.0, np.expm1(g.predict(X_tr[va_mask])))
            loc_v = _rbf_predict_matrix(Z_tr[va_mask], Z_tr[tr_mask], y_max_tr[tr_mask], best_bw)
            sp_v = _rbf_predict_matrix(Z_tr[va_mask], Z_sp, y_max_sp_adj, best_bw * 1.1)
            oof_kern[va_mask] = np.maximum(0.0, np.expm1(best_alpha * loc_v + (1.0 - best_alpha) * sp_v))

        best_w = 0.0
        best_w_loss = float("inf")
        for w in (0.0, 0.3, 0.55):
            blended = (1.0 - w) * oof_kern + w * oof_gbr
            loss = float(np.mean(np.abs(blended - raw_max_tr)))
            if loss < best_w_loss:
                best_w_loss = loss
                best_w = w
        gbr_weight = best_w

        if gbr_weight > 0.0:
            gbr_min = GradientBoostingRegressor(
                n_estimators=40,
                max_depth=3,
                learning_rate=0.06,
                subsample=0.8,
                min_samples_leaf=4,
                random_state=seed,
            ).fit(X_tr, y_min_tr)
            gbr_max = GradientBoostingRegressor(
                n_estimators=40,
                max_depth=3,
                learning_rate=0.06,
                subsample=0.8,
                min_samples_leaf=4,
                random_state=seed + 100,
            ).fit(X_tr, y_max_tr)

    Z_loc_s, ym_loc_s, yx_loc_s = _subsample_support(Z_tr, y_min_tr, y_max_tr)
    Z_sp_s, ym_sp_s, yx_sp_s = _subsample_support(Z_sp, y_min_sp_adj, y_max_sp_adj)

    return {
        "mu": mu,
        "sd": sd,
        "bw": best_bw,
        "alpha": best_alpha,
        "gbr_weight": gbr_weight,
        "Z_loc": Z_loc_s,
        "y_min_loc": ym_loc_s,
        "y_max_loc": yx_loc_s,
        "Z_sp": Z_sp_s,
        "y_min_sp": ym_sp_s,
        "y_max_sp": yx_sp_s,
        "gbr_min": gbr_min,
        "gbr_max": gbr_max,
        "ceiling_min": float(max(1.0, np.max(np.expm1(y_min_tr)) * 1.35)),
        "ceiling_max": float(max(1.0, np.max(np.expm1(y_max_tr)) * 1.35)),
    }


def predict_hybrid_batch(X_q, model):
    X_q = np.asarray(X_q, dtype=float)
    Z_q = (X_q - model["mu"]) / model["sd"] * FEAT_WEIGHTS
    bw = model["bw"]
    alpha = model["alpha"]

    k_min_loc = _rbf_predict_matrix(Z_q, model["Z_loc"], model["y_min_loc"], bw)
    k_max_loc = _rbf_predict_matrix(Z_q, model["Z_loc"], model["y_max_loc"], bw)
    k_min_sp = _rbf_predict_matrix(Z_q, model["Z_sp"], model["y_min_sp"], bw * 1.1)
    k_max_sp = _rbf_predict_matrix(Z_q, model["Z_sp"], model["y_max_sp"], bw * 1.1)

    p_min_k = np.maximum(0.0, np.expm1(alpha * k_min_loc + (1.0 - alpha) * k_min_sp))
    p_max_k = np.maximum(0.0, np.expm1(alpha * k_max_loc + (1.0 - alpha) * k_max_sp))

    w = model["gbr_weight"]
    if w > 0.0 and model["gbr_max"] is not None:
        p_min_g = np.maximum(0.0, np.expm1(model["gbr_min"].predict(X_q)))
        p_max_g = np.maximum(0.0, np.expm1(model["gbr_max"].predict(X_q)))
        p_min = (1.0 - w) * p_min_k + w * p_min_g
        p_max = (1.0 - w) * p_max_k + w * p_max_g
    else:
        p_min, p_max = p_min_k, p_max_k

    p_min = np.clip(p_min, 0.0, model["ceiling_min"])
    p_max = np.clip(p_max, 0.0, model["ceiling_max"])
    p_min = np.minimum(p_min, p_max)
    return p_min, p_max


def serialize_hybrid_model(model):
    def rlist(arr, digits=3):
        return [[round(float(v), digits) for v in row] for row in arr]

    def rvec(arr, digits=4):
        return [round(float(v), digits) for v in arr]

    return {
        "kind": "ship_hybrid_v2",
        "featureKeys": list(FEAT_KEYS),
        "weights": [round(float(v), 3) for v in FEAT_WEIGHTS.tolist()],
        "mu": rvec(model["mu"], 4),
        "sd": rvec(model["sd"], 4),
        "bw": round(float(model["bw"]), 3),
        "alpha": round(float(model["alpha"]), 3),
        "gbrWeight": round(float(model["gbr_weight"]), 3),
        "ceilingMin": round(float(model["ceiling_min"]), 2),
        "ceilingMax": round(float(model["ceiling_max"]), 2),
        "kernel": {
            "locZ": rlist(model["Z_loc"], 3),
            "locMin": rvec(model["y_min_loc"], 4),
            "locMax": rvec(model["y_max_loc"], 4),
            "spZ": rlist(model["Z_sp"], 3),
            "spMin": rvec(model["y_min_sp"], 4),
            "spMax": rvec(model["y_max_sp"], 4),
        },
        "gbrMin": _export_gbr(model["gbr_min"]) if model["gbr_min"] is not None else None,
        "gbrMax": _export_gbr(model["gbr_max"]) if model["gbr_max"] is not None else None,
    }


def compute_eval_metrics(yy_points):
    if not yy_points:
        return {"validationRows": 0, "minMae": None, "maxMae": None, "r2": None, "corr": None, "score": None, "yyPoints": []}
    a_min = np.array([p["actualMin"] for p in yy_points], dtype=float)
    p_min = np.array([p["predictedMin"] for p in yy_points], dtype=float)
    a_max = np.array([p["actualMax"] for p in yy_points], dtype=float)
    p_max = np.array([p["predictedMax"] for p in yy_points], dtype=float)
    min_mae = float(np.mean(np.abs(a_min - p_min)))
    max_mae = float(np.mean(np.abs(a_max - p_max)))
    ss_tot = float(np.sum((a_max - np.mean(a_max)) ** 2))
    ss_res = float(np.sum((a_max - p_max) ** 2))
    r2 = (1.0 - ss_res / ss_tot) if ss_tot > 1e-9 else None
    corr = float(np.corrcoef(a_max, p_max)[0, 1]) if (len(yy_points) >= 3 and np.std(a_max) > 1e-9 and np.std(p_max) > 1e-9) else None
    return {
        "validationRows": len(yy_points),
        "minMae": round(min_mae, 3),
        "maxMae": round(max_mae, 3),
        "r2": round(r2, 3) if r2 is not None else None,
        "corr": round(corr, 3) if corr is not None else None,
        "score": round(0.4 * min_mae + 0.6 * max_mae, 3),
        "yyPoints": yy_points,
    }


def extract_insights(rows, future_predictions, predict_fn, unit):
    """
    モデル応答 (PDP) から直感的な知見・1次元応答カーブ・事前計算ミニヒートマップを生成する。
    predict_fn(X_array) -> (p_min, p_max)
    """
    # Background sample for PDP marginalization (up to 32 representative points from rows)
    n_rows = len(rows)
    bg_idx = np.linspace(0, n_rows - 1, min(n_rows, 32), dtype=int)
    bg_rows = [rows[i] for i in bg_idx]
    n_bg = len(bg_rows)
    air_sea_median = float(np.median([r["airTemp"] - r["seaTemp"] for r in rows]))

    # 1. Sea temperature 1D PDP curve (single vectorized batch)
    sea_vals = [r["seaTemp"] for r in rows] + [p["seaTemp"] for p in future_predictions]
    sea_lo = math.floor(min(sea_vals) * 2) / 2.0
    sea_hi = math.ceil(max(sea_vals) * 2) / 2.0
    if sea_hi <= sea_lo:
        sea_hi = sea_lo + 4.0
    sea_grid = np.linspace(sea_lo, sea_hi, 24)
    X_sea = [
        build_raw_feature_vec(st + air_sea_median, st, b["moonAge"], b["dayOfYear"], b["seaTempDelta7"])
        for st in sea_grid
        for b in bg_rows
    ]
    p_min_s, p_max_s = predict_fn(X_sea)
    p_min_s = p_min_s.reshape(len(sea_grid), n_bg).mean(axis=1)
    p_max_s = p_max_s.reshape(len(sea_grid), n_bg).mean(axis=1)
    sea_curve = [
        {"x": round(float(st), 1), "min": round(float(pm), 2), "max": round(float(px), 2)}
        for st, pm, px in zip(sea_grid, p_min_s, p_max_s)
    ]

    # Best sea temp range (top 25% of curve)
    max_sea_y = max(pt["max"] for pt in sea_curve)
    min_sea_y = min(pt["max"] for pt in sea_curve)
    thr_sea = min_sea_y + 0.72 * (max_sea_y - min_sea_y)
    hot_seas = [pt["x"] for pt in sea_curve if pt["max"] >= thr_sea]
    best_sea_lo = min(hot_seas) if hot_seas else sea_curve[0]["x"]
    best_sea_hi = max(hot_seas) if hot_seas else sea_curve[-1]["x"]
    peak_sea_pt = max(sea_curve, key=lambda pt: pt["max"])

    # Threshold hint (rising or falling)
    low_avg = float(np.mean([pt["max"] for pt in sea_curve[:6]]))
    high_avg = float(np.mean([pt["max"] for pt in sea_curve[-6:]]))
    if high_avg > low_avg * 1.25:
        sea_note = f"{best_sea_lo:.1f}℃以上で期待値が伸びやすい高水温型"
    elif low_avg > high_avg * 1.25:
        sea_note = f"{best_sea_hi:.1f}℃以下で好調な低水温型"
    else:
        sea_note = f"{best_sea_lo:.1f}〜{best_sea_hi:.1f}℃の中間水温帯がスイートスポット"

    # 2. Moon age 1D PDP curve (single vectorized batch)
    moon_grid = np.linspace(0.0, SYNODIC_MONTH, 30)
    X_moon = [
        build_raw_feature_vec(b["airTemp"], b["seaTemp"], ma, b["dayOfYear"], b["seaTempDelta7"])
        for ma in moon_grid
        for b in bg_rows
    ]
    p_min_m, p_max_m = predict_fn(X_moon)
    p_min_m = p_min_m.reshape(len(moon_grid), n_bg).mean(axis=1)
    p_max_m = p_max_m.reshape(len(moon_grid), n_bg).mean(axis=1)
    moon_curve = []
    tide_buckets = {"大潮": [], "中潮": [], "小潮": [], "長潮・若潮": []}
    for ma, pm, px in zip(moon_grid, p_min_m, p_max_m):
        tg = tide_group(float(ma))
        tide_buckets[tg].append(float(px))
        moon_curve.append({"x": round(float(ma), 1), "min": round(float(pm), 2), "max": round(float(px), 2), "tide": tg})

    overall_moon_avg = float(np.mean([pt["max"] for pt in moon_curve])) or 1.0
    tide_stats = []
    for tg, vals in tide_buckets.items():
        avg_v = float(np.mean(vals)) if vals else overall_moon_avg
        pct = (avg_v / overall_moon_avg - 1.0) * 100.0
        tide_stats.append({"tide": tg, "avgMax": round(avg_v, 2), "diffPct": round(pct, 1)})
    tide_stats_sorted = sorted(tide_stats, key=lambda x: -x["avgMax"])
    best_tide = tide_stats_sorted[0]
    weak_tide = tide_stats_sorted[-1]

    # 3. Monthly seasonality curve (from future_predictions)
    month_buckets = {m: [] for m in range(1, 13)}
    for fp in future_predictions:
        m = int(fp["date"][5:7])
        month_buckets[m].append(fp)
    month_curve = []
    for m in range(1, 13):
        pts = month_buckets[m]
        if pts:
            month_curve.append({
                "month": m,
                "label": f"{m}月",
                "min": round(float(np.mean([p["predictedMin"] for p in pts])), 2),
                "max": round(float(np.mean([p["predictedMax"] for p in pts])), 2),
                "prob": round(float(sum(p.get("probability", 0.0) for p in pts)), 4),
            })
    peak_month = max(month_curve, key=lambda x: x["max"]) if month_curve else {"month": 1, "label": "1月", "max": 0}

    # 4. Water temperature 7-day trend effect (single batch)
    deltas = (1.2, 0.0, -1.2)
    X_trd = [
        build_raw_feature_vec(b["airTemp"], b["seaTemp"], b["moonAge"], b["dayOfYear"], d7)
        for d7 in deltas
        for b in bg_rows
    ]
    _, p_max_trd = predict_fn(X_trd)
    trd_means = p_max_trd.reshape(3, n_bg).mean(axis=1)
    base_tr = float(trd_means[1]) or 1.0
    warm_pct = round((float(trd_means[0]) / base_tr - 1.0) * 100.0, 1)
    cool_pct = round((float(trd_means[2]) / base_tr - 1.0) * 100.0, 1)
    if warm_pct >= cool_pct + 4.0:
        trend_headline = f"昇温期が好調（+{warm_pct:.0f}%）"
        trend_note = "直近1週間で水温が上がり気味の局面ほど伸びやすい傾向"
    elif cool_pct >= warm_pct + 4.0:
        trend_headline = f"降温期が好調（+{cool_pct:.0f}%）"
        trend_note = "直近1週間で水温が下がり気味の局面ほど反応が良い傾向"
    else:
        trend_headline = "水温変化の影響は穏やか"
        trend_note = "短期の昇温・降温よりも絶対水温と季節の影響が支配的"

    # 5. Precomputed 2D Heatmap (seaTemp 14 x moonAge 18, single vectorized batch)
    hm_sea = np.linspace(sea_lo, sea_hi, 14)
    hm_moon = np.linspace(0.0, SYNODIC_MONTH, 18)
    hm_bg = bg_rows[::max(1, len(bg_rows) // 8)][:8]
    n_hbg = len(hm_bg)
    X_hm = [
        build_raw_feature_vec(st + air_sea_median, st, ma, b["dayOfYear"], 0.0)
        for st in hm_sea
        for ma in hm_moon
        for b in hm_bg
    ]
    _, p_max_hm = predict_fn(X_hm)
    hm_mat = p_max_hm.reshape(len(hm_sea), len(hm_moon), n_hbg).mean(axis=2)
    hm_grid = [[round(float(v), 2) for v in row] for row in hm_mat]
    hm_min = float(np.min(hm_mat)) if hm_mat.size else 0.0
    hm_max = float(np.max(hm_mat)) if hm_mat.size else 1.0

    # Observed scatter points for seaTemp curve (up to 140 points)
    scatter_step = max(1, len(rows) // 140)
    sea_scatter = [
        {"x": round(float(r["seaTemp"]), 1), "y": round(float(r["catchMax"]), 1), "date": r["date"].isoformat()}
        for r in rows[::scatter_step]
    ]

    return {
        "summary": {
            "bestSeaTempRange": [round(best_sea_lo, 1), round(best_sea_hi, 1)],
            "peakSeaTemp": peak_sea_pt["x"],
            "peakSeaMax": peak_sea_pt["max"],
            "seaNote": sea_note,
            "bestTide": best_tide,
            "weakTide": weak_tide,
            "tideStats": tide_stats,
            "peakMonth": peak_month["month"],
            "peakMonthLabel": peak_month["label"],
            "peakMonthMax": peak_month["max"],
            "tempTrend": {
                "headline": trend_headline,
                "note": trend_note,
                "warmingPct": warm_pct,
                "coolingPct": cool_pct,
            },
        },
        "curves": {
            "seaTemp": sea_curve,
            "seaScatter": sea_scatter,
            "moonAge": moon_curve,
            "month": month_curve,
        },
        "heatmap": {
            "seaAxis": [round(float(v), 1) for v in hm_sea],
            "moonAxis": [round(float(v), 1) for v in hm_moon],
            "values": hm_grid,
            "min": round(hm_min, 2),
            "max": round(hm_max, 2),
        },
    }


def run_v2_pipeline(gd, ship_contexts, today):
    """
    gd: generate_data モジュール
    ship_contexts: スクレイピング＋気象データ取得済みの船宿コンテキスト配列
    today: datetime.date
    """
    ship_species_contexts, _ = gd.build_ship_species_contexts(ship_contexts)
    enriched_contexts = []
    by_species = {}

    for ctx in ship_species_contexts:
        rows = enrich_context_rows(ctx)
        enriched_contexts.append((ctx, rows))
        key = (ctx["speciesName"], ctx["speciesUnit"])
        by_species.setdefault(key, []).extend(rows)

    future_start = today + timedelta(days=1)
    future_end = today + timedelta(days=gd.FORECAST_DAYS)
    generated_at = datetime.now().astimezone().strftime("%Y-%m-%d %H:%M %Z")

    ship_models = {}
    ship_evals = {}
    ship_payloads_by_id = {}
    ship_catalog_map = {}
    overview_items = []
    all_payloads = []

    print(f"[v2] training dedicated hierarchical models for {len(enriched_contexts)} ship x species...", flush=True)

    for idx, (ctx, rows) in enumerate(enriched_contexts):
        ship_meta = ctx["shipMeta"]
        sp_name = ctx["speciesName"]
        sp_unit = ctx["speciesUnit"]
        sp_key = (sp_name, sp_unit)
        sp_all_rows = by_species[sp_key]

        # 1. Holdout validation (same split helper for comparability)
        tr_rows, va_rows = gd.split_rows_for_validation(rows, f"{ctx['contextKey']}:eval")
        va_ids = {id(r) for r in va_rows}
        sp_tr_rows = [r for r in sp_all_rows if id(r) not in va_ids]
        if not sp_tr_rows:
            sp_tr_rows = tr_rows

        X_tr = np.array([r["vec"] for r in tr_rows], dtype=float)
        y_min_tr = np.log1p([r["catchMin"] for r in tr_rows])
        y_max_tr = np.log1p([r["catchMax"] for r in tr_rows])
        X_sp_tr = np.array([r["vec"] for r in sp_tr_rows], dtype=float)
        y_min_sp_tr = np.log1p([r["catchMin"] for r in sp_tr_rows])
        y_max_sp_tr = np.log1p([r["catchMax"] for r in sp_tr_rows])

        eval_model = _fit_hybrid_internal(X_tr, y_min_tr, y_max_tr, X_sp_tr, y_min_sp_tr, y_max_sp_tr, seed=42 + idx)
        yy_points = []
        if va_rows:
            X_va = np.array([r["vec"] for r in va_rows], dtype=float)
            p_min_va, p_max_va = predict_hybrid_batch(X_va, eval_model)
            for r, pm, px in zip(va_rows, p_min_va, p_max_va):
                yy_points.append({
                    "date": r["date"].isoformat(),
                    "actualMin": round(float(r["catchMin"]), 2),
                    "predictedMin": round(float(pm), 2),
                    "actualMax": round(float(r["catchMax"]), 2),
                    "predictedMax": round(float(px), 2),
                })
        evaluation = compute_eval_metrics(yy_points)
        ship_evals[ctx["contextKey"]] = evaluation

        # 2. Final full-data model
        X_all = np.array([r["vec"] for r in rows], dtype=float)
        y_min_all = np.log1p([r["catchMin"] for r in rows])
        y_max_all = np.log1p([r["catchMax"] for r in rows])
        X_sp_all = np.array([r["vec"] for r in sp_all_rows], dtype=float)
        y_min_sp_all = np.log1p([r["catchMin"] for r in sp_all_rows])
        y_max_sp_all = np.log1p([r["catchMax"] for r in sp_all_rows])

        final_model = _fit_hybrid_internal(X_all, y_min_all, y_max_all, X_sp_all, y_min_sp_all, y_max_sp_all, seed=1000 + idx)
        ship_models[ctx["contextKey"]] = final_model

        # Estimate residual sigma on full training rows
        _, fit_max = predict_hybrid_batch(X_all, final_model)
        residuals = [r["catchMax"] - float(p) for r, p in zip(rows, fit_max)]
        max_sigma = round(max(0.75, math.sqrt(sum(e * e for e in residuals) / max(1, len(residuals)))), 4)

        # 3. Future 365-day predictions
        src = ctx["sourceContext"]
        amap, fmap, clim = src["archive_map"], src["forecast_map"], src["climatology"]
        observed_by_date = {r["date"]: r for r in rows}

        future_days = []
        future_vecs = []
        future_meta = []
        cur = future_start
        while cur <= future_end:
            resolved, source = gd.resolve_prediction_feature(cur, amap, fmap, clim)
            air_t = resolved["temperature_2m_mean"]
            sea_t = resolved["sea_surface_temperature_mean"]
            moon_a = gd.moon_age_for(cur)
            doy = cur.timetuple().tm_yday
            delta7 = resolve_sea_temp_delta7(cur, sea_t, amap, fmap, clim)
            future_days.append(cur)
            future_vecs.append(build_raw_feature_vec(air_t, sea_t, moon_a, doy, delta7))
            future_meta.append((air_t, sea_t, moon_a, delta7, source))
            cur += timedelta(days=1)

        f_min, f_max = predict_hybrid_batch(future_vecs, final_model)
        season_activity = compute_season_activity(rows, sp_all_rows)
        future_predictions = []
        for cur, pm, px, (air_t, sea_t, moon_a, delta7, source) in zip(future_days, f_min, f_max, future_meta):
            act = season_activity[min(365, cur.timetuple().tm_yday) - 1]
            pm_adj = float(pm) * act
            px_adj = float(px) * act
            prior_day = gd.same_day_last_year(cur)
            obs = observed_by_date.get(prior_day)
            future_predictions.append({
                "date": cur.isoformat(),
                "predictedMin": round(pm_adj, 2),
                "predictedMax": round(px_adj, 2),
                "airTemp": round(float(air_t), 2),
                "seaTemp": round(float(sea_t), 2),
                "seaTempDelta7": round(float(delta7), 2),
                "moonAge": round(float(moon_a), 2),
                "featureSource": source,
                "observedDate": prior_day.isoformat() if obs else None,
                "observedMin": round(float(obs["catchMin"]), 2) if obs else None,
                "observedMax": round(float(obs["catchMax"]), 2) if obs else None,
                "observedText": obs["catchText"] if obs else None,
            })

        maxima_samples = gd.build_xday_distribution(
            future_predictions,
            max_sigma,
            f"{ship_meta['id']}:{sp_name}:{today.isoformat()}",
        )
        peak_day = min(future_predictions, key=lambda item: (-item["predictedMax"], item["date"]))
        top_days = sorted(future_predictions, key=lambda item: (-item["predictedMax"], item["date"]))[:4]
        default_point = top_days[0] if top_days else future_predictions[0]

        # Near-term (14d / 30d) outlook for "いま狙い目" dashboard
        near14 = future_predictions[:14]
        near30 = future_predictions[:30]
        peak14 = max(near14, key=lambda p: p["predictedMax"])
        peak30 = max(near30, key=lambda p: p["predictedMax"])
        prob14 = round(sum(p.get("probability", 0.0) for p in near14), 4)
        prob30 = round(sum(p.get("probability", 0.0) for p in near30), 4)
        annual_max = peak_day["predictedMax"] or 1.0
        season_ratio_14 = round(min(1.0, peak14["predictedMax"] / annual_max), 3)

        # Insights & precomputed curves/heatmap
        insights = extract_insights(
            rows,
            future_predictions,
            lambda X_b, m=final_model: predict_hybrid_batch(X_b, m),
            sp_unit,
        )

        all_air = [r["airTemp"] for r in rows] + [p["airTemp"] for p in future_predictions]
        all_sea = [r["seaTemp"] for r in rows] + [p["seaTemp"] for p in future_predictions]
        feature_ranges = {
            "airTemp": {"min": gd.round_feature_range(all_air, 1.0, 1.0)[0], "max": gd.round_feature_range(all_air, 1.0, 1.0)[1], "step": 0.1, "default": round(default_point["airTemp"], 1)},
            "seaTemp": {"min": gd.round_feature_range(all_sea, 0.5, 0.5)[0], "max": gd.round_feature_range(all_sea, 0.5, 0.5)[1], "step": 0.1, "default": round(default_point["seaTemp"], 1)},
            "moonAge": {"min": 0, "max": round(SYNODIC_MONTH, 1), "step": 0.1, "default": round(default_point["moonAge"], 1)},
            "seaTempDelta7": {"min": -2.5, "max": 2.5, "step": 0.1, "default": round(default_point.get("seaTempDelta7", 0.0), 1)},
        }

        sp_id = gd.species_key(ship_meta["id"], sp_name)
        file_name = f"{ship_meta['id']}-{sp_id}.json"
        area = area_for_ship(ship_meta)
        serialized_model = serialize_hybrid_model(final_model)

        payload = {
            "generatedAt": generated_at,
            "today": today.isoformat(),
            "scope": {"mode": "ship", "label": "船別専用モデル"},
            "ship": {
                "id": ship_meta["id"],
                "name": ship_meta["name"],
                "area": area,
                "location": ship_meta["location"],
                "homeUrl": ship_meta["homeUrl"],
                "catchUrl": ship_meta["catchUrl"],
            },
            "species": {"id": sp_id, "label": sp_name, "unit": sp_unit},
            "trainingRange": {"from": rows[0]["date"].isoformat(), "to": rows[-1]["date"].isoformat()},
            "forecastRange": {"from": future_start.isoformat(), "to": future_end.isoformat()},
            "tripDays": len(rows),
            "positiveDays": len(ctx["positiveRows"]),
            "xDayRule": "予測上限が最も高い日",
            "xDayPeak": {
                "date": peak_day["date"],
                "predictedMax": peak_day["predictedMax"],
                "probability": peak_day["probability"],
                "unit": sp_unit,
            },
            "xDayModel": {
                "method": "monte_carlo_peak",
                "samples": gd.XDAY_MONTE_CARLO_SAMPLES,
                "maxSigma": max_sigma,
                "maximaSamples": maxima_samples,
            },
            "simulatorContext": {
                "referenceDate": default_point["date"],
                "dayOfYear": date.fromisoformat(default_point["date"]).timetuple().tm_yday,
            },
            "featureRanges": feature_ranges,
            "evaluation": evaluation,
            "modelMeta": {
                "kind": "ship_hybrid_v2",
                "label": "船宿専用 階層ハイブリッド (RBF+GBDT)",
                "localityAlpha": round(float(final_model["alpha"]), 2),
                "gbrWeight": round(float(final_model["gbr_weight"]), 2),
                "bandwidth": round(float(final_model["bw"]), 2),
            },
            "model": serialized_model,
            "seasonActivity": season_activity,
            "insights": insights,
            "topDays": top_days,
            "predictions": future_predictions,
        }
        all_payloads.append((file_name, payload))

        ship_entry = ship_catalog_map.setdefault(
            ship_meta["id"],
            {
                "id": ship_meta["id"],
                "name": ship_meta["name"],
                "area": area,
                "location": ship_meta["location"],
                "homeUrl": ship_meta["homeUrl"],
                "catchUrl": ship_meta["catchUrl"],
                "species": [],
            },
        )
        ship_entry["species"].append({
            "id": sp_id,
            "label": sp_name,
            "unit": sp_unit,
            "positiveDays": len(ctx["positiveRows"]),
            "tripDays": len(rows),
            "file": f"data/payloads/{file_name}",
        })

        # Compact overview record for instant "いま狙い目" / "船宿比較" / "マップ一覧"
        overview_items.append({
            "shipId": ship_meta["id"],
            "shipName": ship_meta["name"],
            "area": area,
            "speciesId": sp_id,
            "species": sp_name,
            "unit": sp_unit,
            "file": f"data/payloads/{file_name}",
            "tripDays": len(rows),
            "positiveDays": len(ctx["positiveRows"]),
            "avgMax": round(float(np.mean([r["catchMax"] for r in rows])), 1),
            "localityAlpha": round(float(final_model["alpha"]), 2),
            "gbrWeight": round(float(final_model["gbr_weight"]), 2),
            "eval": {
                "valRows": evaluation["validationRows"],
                "maxMae": evaluation["maxMae"],
                "r2": evaluation["r2"],
                "corr": evaluation["corr"],
            },
            "xDayPeak": payload["xDayPeak"],
            "near14": {
                "peakDate": peak14["date"],
                "peakMax": peak14["predictedMax"],
                "peakMin": peak14["predictedMin"],
                "probSum": prob14,
                "seasonRatio": season_ratio_14,
            },
            "currentSeaTemp": round(float(near14[0]["seaTemp"]), 1),
            "near30": {
                "peakDate": peak30["date"],
                "peakMax": peak30["predictedMax"],
                "probSum": prob30,
            },
            "summary": insights["summary"],
            "seaCurve": [{"x": pt["x"], "max": pt["max"]} for pt in insights["curves"]["seaTemp"]],
            "moonCurve": [{"x": pt["x"], "max": pt["max"]} for pt in insights["curves"]["moonAge"]],
            "heatmap": insights["heatmap"],
        })

    # 4. Aggregate species payloads (combining each ship's dedicated model predictions)
    print("[v2] building aggregate species payloads...", flush=True)
    grouped = {}
    for ctx, rows in enriched_contexts:
        grouped.setdefault((ctx["speciesName"], ctx["speciesUnit"]), []).append((ctx, rows))

    aggregate_catalog = []
    for (sp_name, sp_unit), items in sorted(
        grouped.items(),
        key=lambda kv: (-sum(len(c["positiveRows"]) for c, _ in kv[1]), kv[0][0]),
    ):
        all_rows = []
        ranking = []
        observed_by_date = {}
        agg_yy = []
        for ctx, rows in items:
            ranking.append(gd.build_ship_ranking_entry(ctx["shipMeta"], rows, sp_unit))
            agg_yy.extend(ship_evals[ctx["contextKey"]]["yyPoints"])
            for r in rows:
                observed_by_date.setdefault(r["date"], []).append(r)
                all_rows.append({**r, "shipId": ctx["shipMeta"]["id"], "shipName": ctx["shipMeta"]["name"]})
        if len(all_rows) < gd.MIN_VALIDATION_ROWS:
            continue
        all_rows.sort(key=lambda r: (r["date"], r["shipId"]))
        agg_eval = compute_eval_metrics(agg_yy)

        # Train ONE single ship-independent pooled model on all rows of this species
        X_agg = np.array([r["vec"] for r in all_rows], dtype=float)
        y_min_agg = np.log1p([r["catchMin"] for r in all_rows])
        y_max_agg = np.log1p([r["catchMax"] for r in all_rows])

        # Cap RBF kernel support points to 300 evenly spaced rows so JSON stays ~65KB & JS runs at 60fps
        if len(all_rows) > 300:
            k_idx = np.linspace(0, len(all_rows) - 1, 300, dtype=int)
            X_k, y_min_k, y_max_k = X_agg[k_idx], y_min_agg[k_idx], y_max_agg[k_idx]
        else:
            X_k, y_min_k, y_max_k = X_agg, y_min_agg, y_max_agg

        agg_model = _fit_hybrid_internal(X_k, y_min_k, y_max_k, X_k, y_min_k, y_max_k, seed=5000 + len(aggregate_catalog))
        # Re-fit GBDT on ALL rows (full dataset) and remove duplicate sp kernel since loc == sp
        if len(all_rows) > 300 and agg_model.get("gbr_max") is not None:
            from sklearn.ensemble import GradientBoostingRegressor
            gbr_min_full = GradientBoostingRegressor(
                n_estimators=40, max_depth=3, learning_rate=0.07,
                min_samples_leaf=max(5, len(all_rows) // 100), subsample=0.8,
                random_state=5000 + len(aggregate_catalog),
            )
            gbr_max_full = GradientBoostingRegressor(
                n_estimators=40, max_depth=3, learning_rate=0.07,
                min_samples_leaf=max(5, len(all_rows) // 100), subsample=0.8,
                random_state=5100 + len(aggregate_catalog),
            )
            gbr_min_full.fit(X_agg, y_min_agg)
            gbr_max_full.fit(X_agg, y_max_agg)
            agg_model["gbr_min"] = gbr_min_full
            agg_model["gbr_max"] = gbr_max_full
        agg_model["alpha"] = 1.0
        agg_model["Z_sp"] = agg_model["Z_loc"][:1]
        agg_model["y_min_sp"] = agg_model["y_min_loc"][:1]
        agg_model["y_max_sp"] = agg_model["y_max_loc"][:1]
        agg_model["ceiling_min"] = float(np.percentile([r["catchMin"] for r in all_rows], 98) * 1.15)
        agg_model["ceiling_max"] = float(np.percentile([r["catchMax"] for r in all_rows], 98) * 1.15)

        # Compute future 365-day predictions using the single pooled species model
        future_days = []
        cur = future_start
        while cur <= future_end:
            future_days.append(cur)
            cur += timedelta(days=1)

        # Average daily weather/seaTemp across member ships' areas
        mean_vecs = []
        mean_metas = []
        for d in future_days:
            airs, seas, d7s, srcs = [], [], [], []
            for ctx, _ in items:
                src = ctx["sourceContext"]
                amap, fmap, clim = src["archive_map"], src["forecast_map"], src["climatology"]
                resolved, source = gd.resolve_prediction_feature(d, amap, fmap, clim)
                airs.append(resolved["temperature_2m_mean"])
                seas.append(resolved["sea_surface_temperature_mean"])
                d7s.append(resolve_sea_temp_delta7(d, resolved["sea_surface_temperature_mean"], amap, fmap, clim))
                srcs.append(source)
            air_t = sum(airs) / len(airs)
            sea_t = sum(seas) / len(seas)
            delta7 = sum(d7s) / len(d7s)
            moon_a = gd.moon_age_for(d)
            doy = d.timetuple().tm_yday
            mean_vecs.append(build_raw_feature_vec(air_t, sea_t, moon_a, doy, delta7))
            mean_metas.append((air_t, sea_t, delta7, moon_a, Counter(srcs).most_common(1)[0][0]))

        agg_pm, agg_px = predict_hybrid_batch(mean_vecs, agg_model)
        agg_season_activity = compute_season_activity(all_rows)
        future_predictions = []
        for i, d in enumerate(future_days):
            act = agg_season_activity[min(365, d.timetuple().tm_yday) - 1]
            air_t, sea_t, delta7, moon_a, src_lbl = mean_metas[i]
            prior_day = gd.same_day_last_year(d)
            obs_rows = observed_by_date.get(prior_day, [])
            future_predictions.append({
                "date": d.isoformat(),
                "predictedMin": round(float(agg_pm[i]) * act, 2),
                "predictedMax": round(float(agg_px[i]) * act, 2),
                "airTemp": round(float(air_t), 2),
                "seaTemp": round(float(sea_t), 2),
                "seaTempDelta7": round(float(delta7), 2),
                "moonAge": round(float(moon_a), 2),
                "featureSource": src_lbl,
                "observedDate": prior_day.isoformat() if obs_rows else None,
                "observedMin": gd.average_rows(obs_rows, "catchMin") if obs_rows else None,
                "observedMax": gd.average_rows(obs_rows, "catchMax") if obs_rows else None,
                "observedText": gd.build_aggregate_observed_text(obs_rows, sp_unit),
                "observedShipCount": len(obs_rows),
                "shipCount": len(items),
                "probability": 0.0,
            })

        # Residual sigma from pooled single model
        _, agg_fit_max = predict_hybrid_batch(X_agg, agg_model)
        agg_res = [r["catchMax"] - float(p) for r, p in zip(all_rows, agg_fit_max)]
        max_sigma = round(max(0.75, math.sqrt(sum(e * e for e in agg_res) / max(1, len(agg_res)))), 4)

        maxima_samples = gd.build_xday_distribution(
            future_predictions,
            max_sigma,
            f"aggregate:{sp_name}:{today.isoformat()}",
        )
        peak_day = min(future_predictions, key=lambda item: (-item["predictedMax"], item["date"]))
        top_days = sorted(future_predictions, key=lambda item: (-item["predictedMax"], item["date"]))[:4]
        default_point = top_days[0] if top_days else future_predictions[0]
        ranking.sort(key=lambda item: (-item["averageMax"], -item["averageCenter"], -item["positiveDays"], item["shipName"]))

        agg_insights = extract_insights(all_rows, future_predictions, lambda X_b, m=agg_model: predict_hybrid_batch(X_b, m), sp_unit)

        all_air = [r["airTemp"] for r in all_rows] + [p["airTemp"] for p in future_predictions]
        all_sea = [r["seaTemp"] for r in all_rows] + [p["seaTemp"] for p in future_predictions]
        feature_ranges = {
            "airTemp": {"min": gd.round_feature_range(all_air, 1.0, 1.0)[0], "max": gd.round_feature_range(all_air, 1.0, 1.0)[1], "step": 0.1, "default": round(default_point["airTemp"], 1)},
            "seaTemp": {"min": gd.round_feature_range(all_sea, 0.5, 0.5)[0], "max": gd.round_feature_range(all_sea, 0.5, 0.5)[1], "step": 0.1, "default": round(default_point["seaTemp"], 1)},
            "moonAge": {"min": 0, "max": round(SYNODIC_MONTH, 1), "step": 0.1, "default": round(default_point["moonAge"], 1)},
            "seaTempDelta7": {"min": -2.5, "max": 2.5, "step": 0.1, "default": round(default_point.get("seaTempDelta7", 0.0), 1)},
        }

        sp_id = gd.species_key("aggregate", f"{sp_name}:{sp_unit}")
        file_name = f"aggregate-{sp_id}.json"
        payload = {
            "generatedAt": generated_at,
            "today": today.isoformat(),
            "scope": {"mode": "aggregate", "label": "魚種統合モデル (船宿横断)"},
            "ship": None,
            "aggregate": {
                "shipCount": len(ranking),
                "ranking": ranking,
            },
            "model": serialize_hybrid_model(agg_model),
            "species": {"id": sp_id, "label": sp_name, "unit": sp_unit},
            "trainingRange": {"from": all_rows[0]["date"].isoformat(), "to": all_rows[-1]["date"].isoformat()},
            "forecastRange": {"from": future_start.isoformat(), "to": future_end.isoformat()},
            "tripDays": len(all_rows),
            "positiveDays": sum(len(c["positiveRows"]) for c, _ in items),
            "xDayRule": "予測上限が最も高い日",
            "xDayPeak": {
                "date": peak_day["date"],
                "predictedMax": peak_day["predictedMax"],
                "probability": peak_day["probability"],
                "unit": sp_unit,
            },
            "xDayModel": {
                "method": "monte_carlo_peak",
                "samples": gd.XDAY_MONTE_CARLO_SAMPLES,
                "maxSigma": max_sigma,
                "maximaSamples": maxima_samples,
            },
            "simulatorContext": {
                "referenceDate": default_point["date"],
                "dayOfYear": date.fromisoformat(default_point["date"]).timetuple().tm_yday,
            },
            "featureRanges": feature_ranges,
            "evaluation": agg_eval,
            "modelMeta": {
                "kind": "species_pooled_v2",
                "label": f"{len(ranking)}船宿 統合単一モデル",
            },
            "seasonActivity": agg_season_activity,
            "insights": agg_insights,
            "topDays": top_days,
            "predictions": future_predictions,
        }
        all_payloads.append((file_name, payload))
        aggregate_catalog.append({
            "id": sp_id,
            "label": sp_name,
            "unit": sp_unit,
            "shipCount": len(ranking),
            "positiveDays": payload["positiveDays"],
            "tripDays": len(all_rows),
            "file": f"data/payloads/{file_name}",
        })

    for s in ship_catalog_map.values():
        s["species"].sort(key=lambda item: (-item["positiveDays"], item["label"]))
    aggregate_catalog.sort(key=lambda item: (-item["shipCount"], -item["positiveDays"], item["label"]))

    catalog = {
        "generatedAt": generated_at,
        "today": today.isoformat(),
        "version": "v2",
        "ships": sorted(ship_catalog_map.values(), key=lambda item: item["name"]),
        "aggregateSpecies": aggregate_catalog,
    }
    overview = {
        "generatedAt": generated_at,
        "today": today.isoformat(),
        "areas": sorted({item["area"] for item in overview_items}),
        "speciesList": sorted(
            list({item["species"] for item in overview_items}),
            key=lambda sp: (-sum(1 for it in overview_items if it["species"] == sp), sp),
        ),
        "items": overview_items,
    }

    gd.write_outputs(catalog, all_payloads)
    overview_path = gd.DATA_DIR / "overview.json"
    overview_path.write_text(json.dumps(overview, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    print(f"[v2] done! wrote {len(all_payloads)} payloads, catalog.json, and overview.json ({overview_path.stat().st_size // 1024} KB)", flush=True)

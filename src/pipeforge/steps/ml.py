"""Machine-learning steps (scikit-learn) with a tiny versioned model registry."""
from __future__ import annotations

import json
import os

from ..errors import ConfigError, StepError
from ..registry import step
from ..utils import now_iso


def _need_sklearn():
    try:
        import sklearn  # noqa: F401
    except ImportError as e:  # pragma: no cover
        raise StepError("ML steps need scikit-learn: pip install 'pipeforge[ml]'") from e


def _frame(ctx):
    limit = ctx.params.get("max_rows")
    df = ctx.engine.to_pandas(ctx.input(), limit=limit)
    for c in df.columns:
        if str(df[c].dtype) == "bool" or str(df[c].dtype) == "boolean":
            df[c] = df[c].astype("float")
    return df


def _features(df, wanted, exclude):
    import pandas as pd
    cols = wanted or [c for c in df.columns if c not in exclude]
    cols = [c for c in cols if not pd.api.types.is_datetime64_any_dtype(df[c])]
    num = [c for c in cols if pd.api.types.is_numeric_dtype(df[c])]
    cat = [c for c in cols if c not in num]
    return cols, num, cat


def _preprocessor(num, cat):
    from sklearn.compose import ColumnTransformer
    from sklearn.impute import SimpleImputer
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import OneHotEncoder, StandardScaler
    parts = []
    if num:
        parts.append(("num", Pipeline([("imp", SimpleImputer(strategy="median")), ("sc", StandardScaler())]), num))
    if cat:
        parts.append(("cat", Pipeline([("imp", SimpleImputer(strategy="constant", fill_value="missing")),
                                       ("oh", OneHotEncoder(handle_unknown="ignore", max_categories=30, sparse_output=False))]), cat))
    return ColumnTransformer(parts)


def _estimator(kind: str, task: str, seed: int):
    from sklearn import ensemble, linear_model
    table = {
        ("random_forest", "classification"): lambda: ensemble.RandomForestClassifier(n_estimators=120, n_jobs=-1, random_state=seed),
        ("random_forest", "regression"): lambda: ensemble.RandomForestRegressor(n_estimators=120, n_jobs=-1, random_state=seed),
        ("gradient_boosting", "classification"): lambda: ensemble.HistGradientBoostingClassifier(random_state=seed),
        ("gradient_boosting", "regression"): lambda: ensemble.HistGradientBoostingRegressor(random_state=seed),
        ("linear", "classification"): lambda: linear_model.LogisticRegression(max_iter=1000),
        ("linear", "regression"): lambda: linear_model.Ridge(),
    }
    if (kind, task) not in table:
        raise ConfigError(f"Unknown model '{kind}' (random_forest | gradient_boosting | linear)")
    return table[(kind, task)]()


@step("ml.train")
def ml_train(ctx):
    """Train + evaluate + register a model. Params: target, features (default: all other columns),
    exclude: [cols], task (auto|classification|regression), model (random_forest|gradient_boosting|linear),
    name (registry name), test_size, seed, max_rows. Output relation: the held-out test set with predictions."""
    _need_sklearn()
    import joblib
    import numpy as np
    import pandas as pd
    from sklearn import metrics as M
    from sklearn.model_selection import train_test_split
    from sklearn.pipeline import Pipeline

    p = ctx.params
    target = ctx.param("target")
    df = _frame(ctx).dropna(subset=[target])
    if len(df) < 20:
        raise StepError(f"[{ctx.step.id}] only {len(df)} rows to train on")
    feats, num, cat = _features(df, p.get("features"), set([target] + list(p.get("exclude") or [])))
    task = p.get("task", "auto")
    if task == "auto":
        task = "regression" if pd.api.types.is_float_dtype(df[target]) or df[target].nunique() > 20 else "classification"
    seed = int(p.get("seed", 42))
    X, y = df[feats], df[target]
    strat = y if task == "classification" and y.value_counts().min() >= 2 else None
    Xtr, Xte, ytr, yte = train_test_split(X, y, test_size=float(p.get("test_size", 0.2)), random_state=seed, stratify=strat)
    model = Pipeline([("prep", _preprocessor(num, cat)), ("model", _estimator(p.get("model", "random_forest"), task, seed))])
    model.fit(Xtr, ytr)
    pred = model.predict(Xte)
    if task == "classification":
        scores = {"accuracy": M.accuracy_score(yte, pred), "f1_weighted": M.f1_score(yte, pred, average="weighted")}
        if y.nunique() == 2 and hasattr(model, "predict_proba"):
            scores["roc_auc"] = M.roc_auc_score(yte, model.predict_proba(Xte)[:, 1])
    else:
        scores = {"rmse": float(np.sqrt(M.mean_squared_error(yte, pred))), "mae": M.mean_absolute_error(yte, pred),
                  "r2": M.r2_score(yte, pred)}
    scores = {k: round(float(v), 5) for k, v in scores.items()}

    name = p.get("name", ctx.step.id)
    version = ctx.store.next_model_version(name)
    mdir = os.path.join(ctx.cfg.path(ctx.cfg.models_dir), name, f"v{version}")
    os.makedirs(mdir, exist_ok=True)
    joblib.dump(model, os.path.join(mdir, "model.joblib"))
    meta = {"name": name, "version": version, "task": task, "target": target, "features": feats,
            "model": p.get("model", "random_forest"), "metrics": scores, "train_rows": len(Xtr),
            "test_rows": len(Xte), "trained_at": now_iso(), "pipeline": ctx.cfg.name, "run_id": ctx.run_id}
    with open(os.path.join(mdir, "meta.json"), "w") as f:
        json.dump(meta, f, indent=2)
    ctx.store.register_model(name, mdir, task, scores)
    out = Xte.copy()
    out[target] = yte
    out["prediction"] = pred
    ctx.engine.register(ctx.out, out.reset_index(drop=True))
    ctx.log.info(f"[{ctx.step.id}] model {name} v{version} ({task}) -> {scores}")
    return {"model": name, "version": version, **scores}


def load_model(store, name: str, version=None):
    import joblib
    rec = store.get_model(name, version)
    if not rec:
        raise StepError(f"Model '{name}'" + (f" v{version}" if version else "") + " not found in the registry")
    with open(os.path.join(rec["path"], "meta.json")) as f:
        meta = json.load(f)
    return joblib.load(os.path.join(rec["path"], "model.joblib")), meta


@step("ml.predict", cacheable=False)
def ml_predict(ctx):
    """Batch scoring with a registered model. Params: model (name), version (default latest).
    Output: the input plus `prediction` (and `prediction_proba` for binary classifiers)."""
    _need_sklearn()
    model, meta = load_model(ctx.store, ctx.param("model"), ctx.params.get("version"))
    df = _frame(ctx)
    missing = [c for c in meta["features"] if c not in df.columns]
    if missing:
        raise StepError(f"[{ctx.step.id}] input lacks model features: {missing}")
    X = df[meta["features"]]
    df["prediction"] = model.predict(X)
    if meta["task"] == "classification" and hasattr(model, "predict_proba") and len(model.classes_) == 2:
        df["prediction_proba"] = model.predict_proba(X)[:, 1]
    ctx.engine.register(ctx.out, df)
    return {"model": meta["name"], "version": meta["version"]}


@step("ml.anomaly")
def ml_anomaly(ctx):
    """Unsupervised outlier detection (Isolation Forest). Params: columns (numeric; default all numeric),
    contamination (default 0.01). Adds anomaly_score and is_anomaly."""
    _need_sklearn()
    from sklearn.ensemble import IsolationForest
    df = _frame(ctx)
    cols = ctx.params.get("columns") or list(df.select_dtypes("number").columns)
    X = df[cols].fillna(df[cols].median())
    iso = IsolationForest(contamination=float(ctx.param("contamination", 0.01)), random_state=int(ctx.param("seed", 42)))
    df["is_anomaly"] = iso.fit_predict(X) == -1
    df["anomaly_score"] = -iso.score_samples(X)
    ctx.engine.register(ctx.out, df)
    return {"anomalies": int(df["is_anomaly"].sum())}


@step("ml.cluster")
def ml_cluster(ctx):
    """K-Means segmentation. Params: columns (numeric), k (default 4). Adds `cluster`."""
    _need_sklearn()
    from sklearn.cluster import KMeans
    from sklearn.preprocessing import StandardScaler
    df = _frame(ctx)
    cols = ctx.params.get("columns") or list(df.select_dtypes("number").columns)
    X = StandardScaler().fit_transform(df[cols].fillna(df[cols].median()))
    km = KMeans(n_clusters=int(ctx.param("k", 4)), n_init=10, random_state=int(ctx.param("seed", 42)))
    df["cluster"] = km.fit_predict(X)
    ctx.engine.register(ctx.out, df)
    return {"inertia": round(float(km.inertia_), 3)}

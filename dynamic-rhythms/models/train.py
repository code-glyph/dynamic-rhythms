"""
Train Temporal GNN and calibrate conformal threshold.
Expects a preprocessed parquet/CSV with columns: county_fips, timestamp, feature columns, target (binary), severity (optional).
"""
import argparse
import json
from pathlib import Path
import sys

import numpy as np
import pandas as pd
import torch
import torch.nn as nn
from torch.utils.data import DataLoader, TensorDataset

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from models.temporal_gnn import TemporalGNN, conformal_calibrate


def build_sequences(df: pd.DataFrame, feature_cols: list[str], target_col: str, seq_len: int = 12):
    """Build (X, y) sequences per county from aligned feature table."""
    df = df.sort_values(["county_fips", "timestamp"])
    X_list, y_list = [], []
    for fips, g in df.groupby("county_fips"):
        g = g.dropna(subset=feature_cols + [target_col])
        if len(g) < seq_len + 1:
            continue
        feats = g[feature_cols].values.astype(np.float32)
        targets = g[target_col].values.astype(np.float32)
        for i in range(len(g) - seq_len):
            X_list.append(feats[i : i + seq_len])
            y_list.append(targets[i + seq_len])
    if not X_list:
        return None, None
    return np.stack(X_list), np.stack(y_list)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--data", default=str(PROJECT_ROOT / "data" / "train.parquet"), help="Train parquet")
    parser.add_argument("--model-dir", default=str(PROJECT_ROOT / "models"), help="Save checkpoint and config")
    parser.add_argument("--seq-len", type=int, default=12)
    parser.add_argument("--epochs", type=int, default=20)
    parser.add_argument("--calibration-frac", type=float, default=0.2)
    parser.add_argument("--alpha", type=float, default=0.1)
    args = parser.parse_args()

    path = Path(args.data)
    if not path.exists():
        # Create minimal synthetic data for pipeline demo
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        np.random.seed(42)
        n = 5000
        df = pd.DataFrame({
            "county_fips": np.random.choice(["48029", "48201", "22071"], n),
            "timestamp": pd.date_range("2020-01-01", periods=n, freq="6h")[:n],
            "t2m_lag0": np.random.randn(n).cumsum() * 0.5,
            "tp_lag0": np.random.rand(n) * 10,
            "target": (np.random.rand(n) > 0.9).astype(int),
            "severity": np.random.exponential(1000, n),
        })
        df.to_parquet(path)
    df = pd.read_parquet(path)
    feature_cols = [c for c in df.columns if c not in ("county_fips", "timestamp", "target", "severity") and df[c].dtype in ("float64", "float32", "int64", "int32")]
    if not feature_cols:
        feature_cols = [c for c in df.columns if "lag" in c or c.startswith("t2m") or c.startswith("tp")]
    if not feature_cols:
        feature_cols = list(df.select_dtypes(include=[np.number]).columns)
        for drop in ("target", "severity"):
            if drop in feature_cols:
                feature_cols.remove(drop)
    target_col = "target" if "target" in df.columns else df.select_dtypes(include=[np.number]).columns[-1]

    X, y = build_sequences(df, feature_cols, target_col, args.seq_len)
    if X is None:
        raise SystemExit("No sequences built; check data and feature_cols.")

    n_cal = int(len(X) * args.calibration_frac)
    X_cal, X_train = X[:n_cal], X[n_cal:]
    y_cal, y_train = y[:n_cal], y[n_cal:]

    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    model = TemporalGNN(input_dim=X.shape[2], hidden_dim=64, num_layers=2).to(device)
    opt = torch.optim.Adam(model.parameters(), lr=1e-3)
    criterion = nn.CrossEntropyLoss()

    train_loader = DataLoader(TensorDataset(torch.from_numpy(X_train), torch.from_numpy(y_train).long()), batch_size=64, shuffle=True)
    for epoch in range(args.epochs):
        model.train()
        for xi, yi in train_loader:
            xi, yi = xi.to(device), yi.to(device)
            logits, _ = model(xi)
            loss = criterion(logits, yi)
            opt.zero_grad()
            loss.backward()
            opt.step()
        if (epoch + 1) % 5 == 0:
            print(f"Epoch {epoch+1} loss: {loss.item():.4f}")

    # Conformal calibration
    model.eval()
    with torch.no_grad():
        logits_cal, _ = model(torch.from_numpy(X_cal).float().to(device))
    threshold = conformal_calibrate(logits_cal.cpu().numpy(), y_cal, alpha=args.alpha)
    print(f"Conformal threshold (alpha={args.alpha}): {threshold:.4f}")

    model_dir = Path(args.model_dir)
    model_dir.mkdir(parents=True, exist_ok=True)
    torch.save({"model_state": model.state_dict(), "threshold": threshold, "feature_cols": feature_cols, "seq_len": args.seq_len}, model_dir / "temporal_gnn.pt")
    with open(model_dir / "config.json", "w") as f:
        json.dump({"feature_cols": feature_cols, "seq_len": args.seq_len, "threshold": threshold, "alpha": args.alpha}, f, indent=2)
    print(f"Saved model and config to {model_dir}")


if __name__ == "__main__":
    main()

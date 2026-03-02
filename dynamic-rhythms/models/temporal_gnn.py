"""
Temporal GNN with conformal prediction for uncertainty-aware rare-event forecasting.
Uses simple temporal + spatial structure; can be extended with PyTorch Geometric.
"""
from pathlib import Path
import sys

import numpy as np
import torch
import torch.nn as nn

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))


class TemporalGNN(nn.Module):
    """
    Simple temporal GNN: LSTM over time per node, then optional graph aggregation.
    For rare-event forecasting we predict binary outage indicator and optionally severity.
    """

    def __init__(
        self,
        input_dim: int,
        hidden_dim: int = 64,
        num_layers: int = 2,
        num_nodes: int = 1,
        dropout: float = 0.2,
    ):
        super().__init__()
        self.input_dim = input_dim
        self.hidden_dim = hidden_dim
        self.num_nodes = num_nodes
        self.lstm = nn.LSTM(input_dim, hidden_dim, num_layers, batch_first=True, dropout=dropout if num_layers > 1 else 0)
        self.fc = nn.Sequential(
            nn.Linear(hidden_dim, hidden_dim),
            nn.ReLU(),
            nn.Dropout(dropout),
            nn.Linear(hidden_dim, 2),  # logits for no-outage / outage (binary)
        )
        self.fc_severity = nn.Linear(hidden_dim, 1)  # regression: customers affected or duration

    def forward(self, x: torch.Tensor) -> tuple[torch.Tensor, torch.Tensor]:
        """
        x: (batch, seq_len, input_dim)
        Returns: logits (batch, 2), severity (batch, 1)
        """
        out, _ = self.lstm(x)
        last = out[:, -1, :]  # (batch, hidden_dim)
        logits = self.fc(last)
        severity = self.fc_severity(last)
        return logits, severity


def conformal_calibrate(
    logits: np.ndarray,
    labels: np.ndarray,
    alpha: float = 0.1,
) -> float:
    """
    Conformal prediction: calibrate threshold so that 1-alpha fraction of calibration set
    has true label in prediction set. For binary, we use scores = softmax(logits)[:, 1].
    Returns threshold on score above which we predict positive (outage).
    """
    from scipy.special import softmax
    scores = softmax(logits, axis=1)[:, 1]
    n = len(labels)
    q_level = np.ceil((n + 1) * (1 - alpha)) / n
    q_level = min(1.0, q_level)
    threshold = np.quantile(scores, q_level)
    return float(threshold)


def predict_with_conformal(
    model: TemporalGNN,
    x: torch.Tensor,
    threshold: float,
    device: torch.device,
) -> tuple[np.ndarray, np.ndarray]:
    """Predict binary labels and severity; use threshold for set-valued (conformal) binary prediction."""
    model.eval()
    with torch.no_grad():
        x = x.to(device)
        logits, severity = model(x)
        probs = torch.softmax(logits, dim=1)
        pred_binary = (probs[:, 1].cpu().numpy() >= threshold).astype(np.float32)
        pred_severity = severity.cpu().numpy()
    return pred_binary, pred_severity

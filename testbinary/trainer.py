#!/usr/bin/env python3
"""trainer: a toy "model training" task, standing in for the D (train model)
step in the spec's canonical ML pipeline example (A -> B, C -> D). Fits a
single-variable linear regression by gradient descent on synthetic data,
using only the standard library so it runs in a bare python:3-slim image
with no pip install needed.

Run:
    python3 trainer.py [epochs] [learning_rate]   (defaults: 200, 0.01)
"""

import random
import sys


def make_synthetic_data(n=200, true_w=3.0, true_b=1.5, noise=0.5, seed=42):
    rng = random.Random(seed)
    xs = [rng.uniform(-10, 10) for _ in range(n)]
    ys = [true_w * x + true_b + rng.gauss(0, noise) for x in xs]
    return xs, ys


def train(xs, ys, epochs, lr):
    w, b = 0.0, 0.0
    n = len(xs)

    for epoch in range(epochs):
        pred = [w * x + b for x in xs]
        errors = [p - y for p, y in zip(pred, ys)]

        loss = sum(e * e for e in errors) / n
        grad_w = 2 * sum(e * x for e, x in zip(errors, xs)) / n
        grad_b = 2 * sum(errors) / n

        w -= lr * grad_w
        b -= lr * grad_b

        if epoch % max(1, epochs // 10) == 0 or epoch == epochs - 1:
            print(f"epoch {epoch:4d}  loss={loss:.4f}  w={w:.4f}  b={b:.4f}")

    return w, b


def main():
    epochs = int(sys.argv[1]) if len(sys.argv) > 1 else 200
    lr = float(sys.argv[2]) if len(sys.argv) > 2 else 0.01

    xs, ys = make_synthetic_data()
    w, b = train(xs, ys, epochs, lr)

    print(f"trainer: converged to w={w:.4f}, b={b:.4f} (true w=3.0, b=1.5)")


if __name__ == "__main__":
    main()

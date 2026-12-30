"""Capped iterative proportional fitting (raking) for C4 (approved by the owner on 30/12/2026).

Plain Python (no Spark), so it is tested in the CI and executed inside the pipeline with applyInPandas.
Cells: region i x size band j with N[i][j] companies. Targets: companies using AI per region (row) and per size
band (column). Each cell is capped at its number of companies (100 %). Rows and columns are scaled only over the
cells that are not yet saturated. Stops when every row and column is within `tol_pct` percentage points of its
target rate, or after `max_iter` rounds.
"""


def capped_ipf(n, row_target, col_target, start, max_iter=500, tol_pct=0.01):
    """n, start: dict[(i, j)] -> float. row_target: dict[i] -> float. col_target: dict[j] -> float.
    Returns (x, iterations, converged_flag). Column targets are rescaled so that both margins add up to the same
    total (the regional figures are published; the national size figures give the shape)."""
    rows = sorted({i for i, _ in n})
    cols = sorted({j for _, j in n})
    total_rows = sum(row_target.values())
    total_cols = sum(col_target.values())
    col_target = {j: v * total_rows / total_cols for j, v in col_target.items()} if total_cols else col_target
    x = {k: min(max(start[k], 0.0), n[k]) for k in n}

    def scale(keys, target):
        # Repeat because scaling can saturate new cells; saturated cells stay at their cap.
        for _ in range(len(keys) + 1):
            free = [k for k in keys if x[k] < n[k] - 1e-9]
            fixed = sum(x[k] for k in keys if k not in free)
            current = sum(x[k] for k in free)
            if not free or current <= 0:
                return
            f = (target - fixed) / current
            saturated = False
            for k in free:
                v = x[k] * f
                if v >= n[k]:
                    v, saturated = n[k], True
                x[k] = max(v, 0.0)
            if not saturated:
                return

    def worst_gap():
        gaps = []
        for i in rows:
            base = sum(n[(i, j)] for j in cols if (i, j) in n)
            if base:
                gaps.append(abs(sum(x[(i, j)] for j in cols if (i, j) in n) - row_target[i]) / base * 100)
        for j in cols:
            base = sum(n[(i, j)] for i in rows if (i, j) in n)
            if base:
                gaps.append(abs(sum(x[(i, j)] for i in rows if (i, j) in n) - col_target[j]) / base * 100)
        return max(gaps) if gaps else 0.0

    for it in range(1, max_iter + 1):
        for i in rows:
            scale([(i, j) for j in cols if (i, j) in n], row_target[i])
        for j in cols:
            scale([(i, j) for i in rows if (i, j) in n], col_target[j])
        if worst_gap() <= tol_pct:
            return x, it, True
    return x, max_iter, False

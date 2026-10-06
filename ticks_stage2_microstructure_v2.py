from __future__ import annotations

"""
Projeto Ticks — Stage 2 de Microestrutura
=========================================

Versão 2: mantém a reconstrução vetorizada de deltas e pré-filtra níveis para
snapshots presentes nos eventos BOOK_EVENT antes de agrupar por sessão.

Entrada:
    Dataset Parquet produzido por wal_to_parquet.py (WAL 2.1/2.2).

Saídas:
    derived/book_deltas/
    derived/book_features_stage2/
    derived/ofi/
    reports/stage2_summary.json
    reports/stage2_summary.csv
    reports/cross_file_continuity.csv

Objetivos:
    1. Reconstruir mudanças do livro (ADD/REMOVE/NEW_LEVEL/DELETE_LEVEL).
    2. Calcular OFI de melhor nível (Cont-Kukanov-Stoikov) e OFI multilevel.
    3. Calcular retornos futuros em horizontes fixos:
       100 ms, 250 ms, 500 ms, 1 s, 2 s, 5 s.
    4. Excluir WATCHDOG de métricas de event-rate.
    5. Validar continuidade de sequência entre arquivos/partições.
    6. Respeitar profundidade efetivamente observada.
"""

import argparse
import json
from pathlib import Path
from typing import Any, Iterable

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


BOOK_EVENT_SOURCE = 2

HORIZONS_MS = (100, 250, 500, 1000, 2000, 5000)
DEPTH_LEVELS = (1, 3, 5)


# =====================================================================
# I/O
# =====================================================================

def read_parquet_tree(root: Path, pattern: str) -> pd.DataFrame:
    files = sorted(root.glob(pattern))
    if not files:
        return pd.DataFrame()

    frames = []
    for path in files:
        frame = pd.read_parquet(path)
        frame["_source_parquet"] = str(path)
        frames.append(frame)

    return pd.concat(frames, ignore_index=True, sort=False)


def write_parquet(df: pd.DataFrame, path: Path) -> None:
    if df.empty:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pandas(df, preserve_index=False)
    pq.write_table(
        table,
        path,
        compression="zstd",
        use_dictionary=True,
        write_statistics=True,
    )


def write_partitioned(
    df: pd.DataFrame,
    root: Path,
    dataset_name: str,
    filename: str,
) -> None:
    if df.empty:
        return

    required = {"symbol", "date", "hour"}
    missing = required - set(df.columns)
    if missing:
        raise ValueError(
            f"Dataset {dataset_name} sem colunas de partição: {sorted(missing)}"
        )
    null_partitions = df[list(required)].isna().any(axis=1)
    if null_partitions.any():
        raise ValueError(
            f"Dataset {dataset_name} contém {int(null_partitions.sum())} "
            "linhas sem symbol/date/hour; a escrita particionada seria incompleta."
        )

    for (symbol, date, hour), part in df.groupby(
        ["symbol", "date", "hour"], sort=False
    ):
        dest = (
            root
            / dataset_name
            / f"symbol={symbol}"
            / f"date={date}"
            / f"hour={int(hour):02d}"
            / filename
        )
        write_parquet(part.drop(columns=["date", "hour"]), dest)


# =====================================================================
# METADADOS DE PARTIÇÃO
# =====================================================================

def infer_partition_columns(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return df

    out = df.copy()

    if "date" not in out.columns:
        # Preferência: UTC real em v2.2; fallback em timestamp do tick.
        if "capture_utc_datetime" in out.columns:
            dt = pd.to_datetime(out["capture_utc_datetime"], utc=True, errors="coerce")
        elif "reference_tick_datetime_naive" in out.columns:
            dt = pd.to_datetime(
                out["reference_tick_datetime_naive"], errors="coerce"
            )
        elif "exchange_datetime_utc" in out.columns:
            dt = pd.to_datetime(out["exchange_datetime_utc"], utc=True, errors="coerce")
        elif "exchange_datetime_naive" in out.columns:
            dt = pd.to_datetime(out["exchange_datetime_naive"], errors="coerce")
        else:
            dt = pd.Series(pd.NaT, index=out.index)

        out["date"] = dt.dt.strftime("%Y-%m-%d")
        out["hour"] = dt.dt.hour

    return out


# =====================================================================
# TEMPO CANÔNICO
# =====================================================================

def canonical_time_us(df: pd.DataFrame) -> pd.Series:
    """
    Retorna relógio de alta resolução apropriado para comparação intra-sessão.

    v2.2:
        capture_monotonic_us

    v2.1:
        ingest_monotonic_us

    O valor é usado apenas dentro da mesma session_id.
    """
    if "capture_monotonic_us" in df.columns:
        return pd.to_numeric(df["capture_monotonic_us"], errors="coerce")

    if "ingest_monotonic_us" in df.columns:
        return pd.to_numeric(df["ingest_monotonic_us"], errors="coerce")

    raise ValueError(
        "Não existe capture_monotonic_us nem ingest_monotonic_us no dataset."
    )


# =====================================================================
# CONTINUIDADE CROSS-FILE
# =====================================================================

def validate_cross_file_continuity(
    frames: list[tuple[Path, pd.DataFrame]],
    sequence_column: str,
) -> pd.DataFrame:
    """
    Valida continuidade por (symbol, session_id), ordenando os arquivos
    pelo menor timestamp/sequence observado.

    Detecta:
      - contínuo: next_first == previous_last + 1
      - gap
      - overlap/duplicação
      - troca de sessão (não é erro)
    """
    rows: list[dict[str, Any]] = []

    file_summaries = []
    for path, df in frames:
        if df.empty or sequence_column not in df.columns:
            continue

        local = df.copy()
        local["_time_us"] = canonical_time_us(local)

        for (symbol, session_id), group in local.groupby(
            ["symbol", "session_id"], sort=False
        ):
            group = group.sort_values(["_time_us", sequence_column])
            file_summaries.append(
                {
                    "path": str(path),
                    "symbol": symbol,
                    "session_id": int(session_id),
                    "first_sequence": int(group[sequence_column].iloc[0]),
                    "last_sequence": int(group[sequence_column].iloc[-1]),
                    "first_time_us": float(group["_time_us"].iloc[0]),
                    "last_time_us": float(group["_time_us"].iloc[-1]),
                    "records": int(len(group)),
                }
            )

    if not file_summaries:
        return pd.DataFrame()

    summary = pd.DataFrame(file_summaries)

    for (symbol, session_id), group in summary.groupby(
        ["symbol", "session_id"], sort=False
    ):
        group = group.sort_values(
            ["first_time_us", "first_sequence", "path"]
        ).reset_index(drop=True)

        for i in range(len(group)):
            current = group.iloc[i]

            if i == 0:
                rows.append(
                    {
                        **current.to_dict(),
                        "previous_path": None,
                        "previous_last_sequence": np.nan,
                        "expected_first_sequence": np.nan,
                        "delta_sequence": np.nan,
                        "continuity_status": "FIRST_FILE_IN_SESSION",
                    }
                )
                continue

            previous = group.iloc[i - 1]
            expected = int(previous["last_sequence"]) + 1
            first = int(current["first_sequence"])
            delta = first - expected

            if delta == 0:
                status = "CONTIGUOUS"
            elif delta > 0:
                status = "GAP"
            else:
                status = "OVERLAP_OR_DUPLICATE"

            rows.append(
                {
                    **current.to_dict(),
                    "previous_path": previous["path"],
                    "previous_last_sequence": int(previous["last_sequence"]),
                    "expected_first_sequence": expected,
                    "delta_sequence": delta,
                    "continuity_status": status,
                }
            )

    return pd.DataFrame(rows)


# =====================================================================
# BOOK EVENT FILTER
# =====================================================================

def genuine_book_events(features: pd.DataFrame) -> pd.DataFrame:
    if features.empty:
        return features
    if "source" not in features.columns:
        return features.iloc[0:0].copy()
    return features[features["source"] == BOOK_EVENT_SOURCE].copy()


# =====================================================================
# RETORNOS FUTUROS EM HORIZONTES FIXOS
# =====================================================================

def add_fixed_horizon_returns(
    features: pd.DataFrame,
    horizons_ms: Iterable[int] = HORIZONS_MS,
) -> pd.DataFrame:
    """
    Para cada snapshot, encontra o primeiro estado com timestamp >= t + horizonte.

    O relógio monotônico evita ambiguidades de timezone e mantém precisão
    intra-sessão.

    Os retornos são calculados sobre mid:
        10_000 * (mid_future / mid_t - 1)
    """
    if features.empty:
        return features

    out_parts = []

    for (symbol, session_id), group in features.groupby(
        ["symbol", "session_id"], sort=False
    ):
        g = group.copy()
        g["_time_us"] = canonical_time_us(g)
        g = g.sort_values(["_time_us", "sequence"]).reset_index(drop=False)

        times = g["_time_us"].to_numpy(dtype=np.float64)
        mids = pd.to_numeric(g["mid"], errors="coerce").to_numpy(dtype=np.float64)

        for horizon_ms in horizons_ms:
            target = times + horizon_ms * 1000.0
            idx = np.searchsorted(times, target, side="left")

            future_mid = np.full(len(g), np.nan, dtype=np.float64)
            realized_dt_ms = np.full(len(g), np.nan, dtype=np.float64)

            valid = idx < len(g)
            valid_rows = np.flatnonzero(valid)

            future_mid[valid_rows] = mids[idx[valid_rows]]
            realized_dt_ms[valid_rows] = (
                times[idx[valid_rows]] - times[valid_rows]
            ) / 1000.0

            return_bps = np.where(
                valid
                & np.isfinite(mids)
                & (mids > 0)
                & np.isfinite(future_mid),
                (future_mid / mids - 1.0) * 10_000.0,
                np.nan,
            )

            label = f"{horizon_ms}ms"
            g[f"future_mid_{label}"] = future_mid
            g[f"mid_return_{label}_bps"] = return_bps
            g[f"realized_horizon_{label}_ms"] = realized_dt_ms

        g = g.sort_values("index").set_index("index")
        out_parts.append(g.drop(columns=["_time_us"]))

    result = pd.concat(out_parts).sort_index()
    return result


# =====================================================================
# BOOK DELTAS
# =====================================================================

def _snapshot_level_map(group: pd.DataFrame) -> dict[tuple[str, float], dict[str, Any]]:
    result: dict[tuple[str, float], dict[str, Any]] = {}
    for row in group.itertuples(index=False):
        side = getattr(row, "side")
        price = float(getattr(row, "price"))
        result[(side, price)] = {
            "quantity": float(getattr(row, "quantity")),
            "level_rank": getattr(row, "level_rank", np.nan),
            "book_type": getattr(row, "book_type", np.nan),
        }
    return result


def build_book_deltas(
    levels: pd.DataFrame,
    features: pd.DataFrame,
    only_book_events: bool = True,
) -> pd.DataFrame:
    """
    Compara snapshots consecutivos por (symbol, session_id).

    Eventos:
      NEW_LEVEL     : preço inexistente -> quantidade positiva
      ADD           : quantidade aumentou no mesmo preço/lado
      REMOVE        : quantidade diminuiu no mesmo preço/lado
      DELETE_LEVEL  : preço desapareceu
      UNCHANGED     : omitido do dataset por padrão

    REMOVE não é interpretado como cancelamento individual.
    """
    if levels.empty or features.empty:
        return pd.DataFrame()

    f = features.copy()
    if only_book_events:
        f = genuine_book_events(f)

    lv = levels.copy()
    if "snapshot_sequence" not in lv.columns:
        raise ValueError("book_levels sem snapshot_sequence.")

    # Evita processar níveis órfãos. O MultiIndex executa o filtro em código
    # vetorizado, sem criar uma tupla Python para cada linha de book_levels.
    valid_snapshot_index = pd.MultiIndex.from_frame(
        f[["symbol", "session_id", "sequence"]].drop_duplicates()
    )
    level_snapshot_index = pd.MultiIndex.from_frame(
        lv[["symbol", "session_id", "snapshot_sequence"]]
        .rename(columns={"snapshot_sequence": "sequence"})
    )
    lv = lv.loc[level_snapshot_index.isin(valid_snapshot_index)].copy()

    output_parts: list[pd.DataFrame] = []

    # Index the 16M+ level rows once.  Filtering the complete frame for every
    # session turns this step into O(number_of_sessions * number_of_levels)
    # and dominated real runs.  DataFrameGroupBy keeps positional indexes and
    # materializes only the session currently being processed.
    levels_by_session = lv.groupby(
        ["symbol", "session_id"],
        sort=False,
        dropna=False,
    )

    for (symbol, session_id), fg in f.groupby(
        ["symbol", "session_id"], sort=False
    ):
        fg = fg.copy()
        # Column names beginning with "_" are renamed by DataFrame.itertuples(),
        # which makes getattr(fr, "_time_us") fail.  Use a valid namedtuple
        # field because the value is read from each tuple below.
        fg["event_time_us"] = canonical_time_us(fg)
        fg = fg.sort_values(["event_time_us", "sequence"])

        session_key = (symbol, session_id)
        if session_key in levels_by_session.groups:
            symbol_levels = levels_by_session.get_group(session_key).copy()
        else:
            continue

        # The legacy map kept the last duplicate (side, price) in a snapshot.
        # Preserve that behavior before the vectorized self-join.
        for column in ("level_rank", "book_type"):
            if column not in symbol_levels.columns:
                symbol_levels[column] = np.nan
        symbol_levels = symbol_levels.drop_duplicates(
            ["snapshot_sequence", "side", "price"],
            keep="last",
        )

        available_sequences = pd.Index(
            symbol_levels["snapshot_sequence"].unique()
        )
        fg = fg[fg["sequence"].isin(available_sequences)].copy()
        if len(fg) < 2:
            continue

        fg["previous_sequence"] = fg["sequence"].shift(1)
        pairs = fg.iloc[1:].copy()
        pairs["previous_sequence"] = pairs["previous_sequence"].astype("int64")
        pairs["_pair_id"] = np.arange(len(pairs), dtype=np.int64)

        level_columns = [
            "snapshot_sequence",
            "side",
            "price",
            "quantity",
            "level_rank",
        ]

        current = pairs[["_pair_id", "sequence"]].merge(
            symbol_levels[level_columns],
            left_on="sequence",
            right_on="snapshot_sequence",
            how="inner",
            sort=False,
        )
        current = current.rename(
            columns={
                "quantity": "new_quantity",
                "level_rank": "new_level_rank",
            }
        )[["_pair_id", "side", "price", "new_quantity", "new_level_rank"]]

        previous = pairs[["_pair_id", "previous_sequence"]].merge(
            symbol_levels[level_columns],
            left_on="previous_sequence",
            right_on="snapshot_sequence",
            how="inner",
            sort=False,
        )
        previous = previous.rename(
            columns={
                "quantity": "old_quantity",
                "level_rank": "old_level_rank",
            }
        )[["_pair_id", "side", "price", "old_quantity", "old_level_rank"]]

        changes = current.merge(
            previous,
            on=["_pair_id", "side", "price"],
            how="outer",
            sort=False,
        )

        old_missing = changes["old_quantity"].isna()
        new_missing = changes["new_quantity"].isna()
        changes["old_quantity"] = changes["old_quantity"].fillna(0.0)
        changes["new_quantity"] = changes["new_quantity"].fillna(0.0)
        changes["delta_quantity"] = (
            changes["new_quantity"] - changes["old_quantity"]
        )

        changes["event_type"] = np.select(
            [
                old_missing & ~new_missing,
                ~old_missing & new_missing,
                changes["delta_quantity"] > 0,
                changes["delta_quantity"] < 0,
            ],
            ["NEW_LEVEL", "DELETE_LEVEL", "ADD", "REMOVE"],
            default="UNCHANGED",
        )
        changes = changes[changes["event_type"] != "UNCHANGED"].copy()

        metadata_columns = [
            "_pair_id",
            "previous_sequence",
            "sequence",
            "source",
            "source_name",
            "event_time_us",
            "best_bid",
            "best_ask",
            "mid",
        ]
        metadata_columns.extend(
            column for column in ("date", "hour") if column in pairs.columns
        )
        if "book_state_hash" in pairs.columns:
            metadata_columns.append("book_state_hash")

        changes = changes.merge(
            pairs[metadata_columns],
            on="_pair_id",
            how="left",
            validate="many_to_one",
        )
        if "book_state_hash" not in changes.columns:
            changes["book_state_hash"] = np.nan

        changes["symbol"] = symbol
        changes["session_id"] = int(session_id)
        changes = changes.sort_values(
            ["_pair_id", "side", "price"],
            kind="mergesort",
        )

        output_columns = [
                    "symbol",
                    "session_id",
                    "previous_sequence",
                    "sequence",
                    "source",
                    "source_name",
                    "event_time_us",
                    "side",
                    "price",
                    "event_type",
                    "old_quantity",
                    "new_quantity",
                    "delta_quantity",
                    "old_level_rank",
                    "new_level_rank",
                    "best_bid",
                    "best_ask",
                    "mid",
                    "book_state_hash",
                ]
        output_columns.extend(
            column for column in ("date", "hour") if column in changes.columns
        )
        output_parts.append(changes[output_columns])

    if not output_parts:
        return pd.DataFrame()
    return pd.concat(output_parts, ignore_index=True, sort=False)


# =====================================================================
# OFI TOP-OF-BOOK — CONT/KUKANOV/STOIKOV
# =====================================================================

def add_classic_ofi(features: pd.DataFrame) -> pd.DataFrame:
    """
    Implementação event-by-event no melhor nível.

    e_n =
        bid contribution - ask contribution

    Bid:
      +q_b,n se P_b,n >= P_b,n-1
      -q_b,n-1 se P_b,n <= P_b,n-1

    Ask:
      -q_a,n se P_a,n <= P_a,n-1
      +q_a,n-1 se P_a,n >= P_a,n-1

    Em igualdade de preço, os termos combinam para produzir a mudança
    de quantidade no melhor nível.
    """
    if features.empty:
        return features

    out_parts = []

    for (_, _), group in features.groupby(
        ["symbol", "session_id"], sort=False
    ):
        g = group.copy()
        g["_time_us"] = canonical_time_us(g)
        g = g.sort_values(["_time_us", "sequence"])

        pb = pd.to_numeric(g["best_bid"], errors="coerce").to_numpy()
        qb = pd.to_numeric(g["best_bid_qty"], errors="coerce").to_numpy()
        pa = pd.to_numeric(g["best_ask"], errors="coerce").to_numpy()
        qa = pd.to_numeric(g["best_ask_qty"], errors="coerce").to_numpy()

        ofi = np.full(len(g), np.nan)

        for i in range(1, len(g)):
            if not all(
                np.isfinite(x)
                for x in (pb[i], qb[i], pa[i], qa[i], pb[i-1], qb[i-1], pa[i-1], qa[i-1])
            ):
                continue

            bid_term = 0.0
            ask_term = 0.0

            if pb[i] >= pb[i - 1]:
                bid_term += qb[i]
            if pb[i] <= pb[i - 1]:
                bid_term -= qb[i - 1]

            if pa[i] <= pa[i - 1]:
                ask_term -= qa[i]
            if pa[i] >= pa[i - 1]:
                ask_term += qa[i - 1]

            ofi[i] = bid_term + ask_term

        g["ofi_best_level"] = ofi
        g["ofi_best_level_cum"] = pd.Series(ofi, index=g.index).fillna(0).cumsum()

        out_parts.append(g.drop(columns=["_time_us"]))

    return pd.concat(out_parts).sort_index()


# =====================================================================
# OFI MULTILEVEL A PARTIR DOS DELTAS
# =====================================================================

def build_multilevel_ofi(
    deltas: pd.DataFrame,
    features: pd.DataFrame,
    levels_k: Iterable[int] = DEPTH_LEVELS,
) -> pd.DataFrame:
    """
    Usa delta_quantity por preço e o ranking novo/antigo.

    Sinal:
        BID: +delta_quantity
        ASK: -delta_quantity

    Um nível removido usa old_level_rank.
    Um nível presente no snapshot atual usa new_level_rank.
    """
    if deltas.empty or features.empty:
        return pd.DataFrame()

    d = deltas.copy()

    d["effective_rank"] = np.where(
        d["new_level_rank"].notna(),
        d["new_level_rank"],
        d["old_level_rank"],
    )

    d["signed_liquidity_delta"] = np.where(
        d["side"] == "BID",
        d["delta_quantity"],
        np.where(
            d["side"] == "ASK",
            -d["delta_quantity"],
            0.0,
        ),
    )

    keys = ["symbol", "session_id", "sequence"]

    partition_columns = [
        column for column in ("date", "hour") if column in features.columns
    ]
    result = (
        features[keys + partition_columns + [
            "source",
            "source_name",
            "best_bid",
            "best_ask",
            "mid",
            "imbalance_1",
            "imbalance_3",
            "imbalance_5",
        ]]
        .copy()
    )

    effective_rank = pd.to_numeric(
        d["effective_rank"],
        errors="coerce",
    )
    delta_quantity = pd.to_numeric(
        d["delta_quantity"],
        errors="coerce",
    ).fillna(0.0)
    side = d["side"].astype(str).str.upper()

    for k in levels_k:
        subset = d.loc[effective_rank <= k, keys].copy()
        subset_delta = delta_quantity.loc[subset.index]
        subset_side = side.loc[subset.index]

        value_columns = {
            f"ofi_l2_k{k}": d.loc[
                subset.index,
                "signed_liquidity_delta",
            ],
            f"adds_bid_k{k}": np.where(
                (subset_side == "BID") & (subset_delta > 0),
                subset_delta,
                0.0,
            ),
            f"removes_bid_k{k}": np.where(
                (subset_side == "BID") & (subset_delta < 0),
                -subset_delta,
                0.0,
            ),
            f"adds_ask_k{k}": np.where(
                (subset_side == "ASK") & (subset_delta > 0),
                subset_delta,
                0.0,
            ),
            f"removes_ask_k{k}": np.where(
                (subset_side == "ASK") & (subset_delta < 0),
                -subset_delta,
                0.0,
            ),
        }

        for column, values in value_columns.items():
            subset[column] = values

        agg = (
            subset.groupby(keys, sort=False, dropna=False)
            .sum(numeric_only=True)
            .reset_index()
        )

        result = result.merge(agg, on=keys, how="left")

    return result


# =====================================================================
# EVENT RATE REAL
# =====================================================================

def summarize_event_rate(features: pd.DataFrame) -> dict[str, Any]:
    events = genuine_book_events(features)
    if events.empty:
        return {
            "book_event_snapshots": 0,
            "book_event_rate_per_second": None,
            "median_book_event_interarrival_us": None,
        }

    total_duration_us = 0.0
    diffs_all = []

    for (_, _), group in events.groupby(
        ["symbol", "session_id"], sort=False
    ):
        g = group.copy()
        g["_time_us"] = canonical_time_us(g)
        g = g.sort_values(["_time_us", "sequence"])
        times = g["_time_us"].to_numpy(dtype=float)

        if len(times) >= 2:
            total_duration_us += float(times[-1] - times[0])
            diffs_all.extend(np.diff(times).tolist())

    duration_s = total_duration_us / 1_000_000.0

    return {
        "book_event_snapshots": int(len(events)),
        "book_event_rate_per_second": (
            float(len(events) / duration_s) if duration_s > 0 else None
        ),
        "median_book_event_interarrival_us": (
            float(np.median(diffs_all)) if diffs_all else None
        ),
        "watchdog_snapshots_excluded": int(
            (features["source_name"] == "WATCHDOG").sum()
            if "source_name" in features.columns
            else 0
        ),
    }


# =====================================================================
# SUMMARY / CORRELAÇÕES EM HORIZONTES FIXOS
# =====================================================================

def horizon_summary(features: pd.DataFrame, ofi: pd.DataFrame) -> dict[str, Any]:
    result: dict[str, Any] = {}

    if features.empty:
        return result

    for horizon_ms in HORIZONS_MS:
        ret_col = f"mid_return_{horizon_ms}ms_bps"
        if ret_col not in features.columns:
            continue

        data = features[
            ["symbol", "session_id", "sequence", ret_col,
             "imbalance_1", "imbalance_3", "imbalance_5",
             "microprice_offset_bps"]
        ].copy()

        if not ofi.empty:
            available = [
                c for c in (
                    "ofi_best_level",
                    "ofi_l2_k1",
                    "ofi_l2_k3",
                    "ofi_l2_k5",
                )
                if c in ofi.columns
            ]
            if available:
                data = data.merge(
                    ofi[
                        ["symbol", "session_id", "sequence"] + available
                    ],
                    on=["symbol", "session_id", "sequence"],
                    how="left",
                )

        metrics = {}
        for feature in (
            "imbalance_1",
            "imbalance_3",
            "imbalance_5",
            "microprice_offset_bps",
            "ofi_best_level",
            "ofi_l2_k1",
            "ofi_l2_k3",
            "ofi_l2_k5",
        ):
            if feature not in data.columns:
                continue

            pair = data[[feature, ret_col]].dropna()
            metrics[f"corr_{feature}"] = (
                float(pair[feature].corr(pair[ret_col]))
                if len(pair) >= 3
                else None
            )
            metrics[f"n_{feature}"] = int(len(pair))

        result[f"{horizon_ms}ms"] = metrics

    return result


# =====================================================================
# MAIN
# =====================================================================

def main() -> None:
    parser = argparse.ArgumentParser(
        description="Projeto Ticks — Stage 2 v2: deltas, OFI e horizontes fixos."
    )
    parser.add_argument(
        "--dataset",
        required=True,
        type=Path,
        help="Diretório raiz produzido por wal_to_parquet.py.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Saída. Por padrão usa o próprio diretório --dataset.",
    )
    args = parser.parse_args()

    dataset_root = args.dataset.resolve()
    output_root = (
        args.output.resolve()
        if args.output is not None
        else dataset_root
    )

    # -------------------------------------------------------------
    # Localizar Parquets
    # -------------------------------------------------------------

    feature_paths = sorted(
        dataset_root.glob("derived/book_features/**/*.parquet")
    )
    level_paths = sorted(
        dataset_root.glob("raw/book_levels/**/*.parquet")
    )

    if not feature_paths:
        raise SystemExit(
            "Nenhum Parquet em derived/book_features encontrado."
        )
    if not level_paths:
        raise SystemExit(
            "Nenhum Parquet em raw/book_levels encontrado."
        )

    # -------------------------------------------------------------
    # Ler preservando origem por arquivo
    # -------------------------------------------------------------

    feature_frames = []
    continuity_feature_frames = []

    for path in feature_paths:
        df = pd.read_parquet(path)
        df["_source_parquet"] = str(path)
        df = infer_partition_columns(df)
        feature_frames.append(df)
        continuity_feature_frames.append((path, df))

    level_frames = []
    for path in level_paths:
        df = pd.read_parquet(path)
        df["_source_parquet"] = str(path)
        df = infer_partition_columns(df)
        level_frames.append(df)

    features = pd.concat(feature_frames, ignore_index=True, sort=False)
    levels = pd.concat(level_frames, ignore_index=True, sort=False)

    # -------------------------------------------------------------
    # Ordenação canônica
    # -------------------------------------------------------------

    features["_time_us"] = canonical_time_us(features)
    features = features.sort_values(
        ["symbol", "session_id", "_time_us", "sequence"]
    ).reset_index(drop=True)
    features = features.drop(columns=["_time_us"])

    # -------------------------------------------------------------
    # Retornos em horizontes fixos
    # -------------------------------------------------------------

    stage2_features = add_fixed_horizon_returns(features)

    # -------------------------------------------------------------
    # OFI clássico
    # -------------------------------------------------------------

    stage2_features = add_classic_ofi(stage2_features)
    # Propaga as chaves de partição antes de produzir deltas e OFI. Sem isso,
    # ambos os DataFrames eram calculados, mas nenhuma partição era escrita.
    stage2_features = infer_partition_columns(stage2_features)

    # -------------------------------------------------------------
    # Deltas apenas em BOOK_EVENT genuíno
    # -------------------------------------------------------------

    deltas = build_book_deltas(
        levels=levels,
        features=stage2_features,
        only_book_events=True,
    )

    # -------------------------------------------------------------
    # OFI multilevel
    # -------------------------------------------------------------

    ofi = build_multilevel_ofi(
        deltas=deltas,
        features=genuine_book_events(stage2_features),
    )

    if not ofi.empty:
        classic_cols = stage2_features[
            ["symbol", "session_id", "sequence", "ofi_best_level"]
        ]
        ofi = ofi.merge(
            classic_cols,
            on=["symbol", "session_id", "sequence"],
            how="left",
        )

    # -------------------------------------------------------------
    # Continuidade cross-file
    # -------------------------------------------------------------

    continuity = validate_cross_file_continuity(
        continuity_feature_frames,
        sequence_column="sequence",
    )

    # -------------------------------------------------------------
    # Escrita
    # -------------------------------------------------------------

    write_partitioned(
        infer_partition_columns(stage2_features),
        output_root,
        "derived/book_features_stage2",
        "book_features_stage2.parquet",
    )

    write_partitioned(
        infer_partition_columns(deltas),
        output_root,
        "derived/book_deltas",
        "book_deltas.parquet",
    )

    write_partitioned(
        infer_partition_columns(ofi),
        output_root,
        "derived/ofi",
        "ofi.parquet",
    )

    reports_dir = output_root / "reports"
    reports_dir.mkdir(parents=True, exist_ok=True)

    continuity.to_csv(
        reports_dir / "cross_file_continuity.csv",
        index=False,
    )

    # -------------------------------------------------------------
    # Relatório
    # -------------------------------------------------------------

    event_rate = summarize_event_rate(stage2_features)
    horizons = horizon_summary(stage2_features, ofi)

    summary = {
        "stage": "Projeto Ticks Stage 2",
        "book_feature_rows": int(len(stage2_features)),
        "genuine_book_event_rows": int(
            len(genuine_book_events(stage2_features))
        ),
        "book_delta_rows": int(len(deltas)),
        "ofi_rows": int(len(ofi)),
        "symbols": sorted(
            stage2_features["symbol"].dropna().astype(str).unique().tolist()
        ),
        "sessions": int(
            stage2_features[
                ["symbol", "session_id"]
            ].drop_duplicates().shape[0]
        ),
        "event_rate": event_rate,
        "cross_file": {
            "comparisons": int(
                (continuity["continuity_status"] != "FIRST_FILE_IN_SESSION").sum()
                if not continuity.empty
                else 0
            ),
            "contiguous": int(
                (continuity["continuity_status"] == "CONTIGUOUS").sum()
                if not continuity.empty
                else 0
            ),
            "gaps": int(
                (continuity["continuity_status"] == "GAP").sum()
                if not continuity.empty
                else 0
            ),
            "overlaps": int(
                (continuity["continuity_status"] == "OVERLAP_OR_DUPLICATE").sum()
                if not continuity.empty
                else 0
            ),
        },
        "fixed_horizon_correlations": horizons,
        "methodology": {
            "book_event_source": BOOK_EVENT_SOURCE,
            "watchdog_excluded_from_event_rate": True,
            "book_deltas_only_book_event": True,
            "remove_means": (
                "observed liquidity removal; not necessarily cancellation"
            ),
            "horizons_ms": list(HORIZONS_MS),
            "ofi_levels": list(DEPTH_LEVELS),
        },
    }

    with (reports_dir / "stage2_summary.json").open(
        "w", encoding="utf-8"
    ) as f:
        json.dump(summary, f, ensure_ascii=False, indent=2)

    pd.json_normalize(summary, sep=".").to_csv(
        reports_dir / "stage2_summary.csv",
        index=False,
    )

    print("=" * 72)
    print("PROJETO TICKS — STAGE 2 CONCLUÍDO")
    print("=" * 72)
    print(f"Features Stage 2 : {len(stage2_features):,}")
    print(f"Book deltas      : {len(deltas):,}")
    print(f"OFI rows         : {len(ofi):,}")
    print(f"Símbolos         : {', '.join(summary['symbols'])}")
    print(
        "Cross-file      : "
        f"{summary['cross_file']['contiguous']} contíguos, "
        f"{summary['cross_file']['gaps']} gaps, "
        f"{summary['cross_file']['overlaps']} overlaps"
    )
    print(
        "BookEvent rate  : "
        f"{event_rate.get('book_event_rate_per_second')}"
    )
    print(f"Saída            : {output_root}")
    print("=" * 72)


if __name__ == "__main__":
    main()

from __future__ import annotations

"""
Projeto Ticks — Stage 3 Estatística
===================================

Objetivo
--------
Transformar os produtos da Stage 2 em evidência estatística organizada por
ativo, dia, horizonte e regime observável, evitando que milhões de eventos
sejam tratados ingenuamente como observações IID.

Entradas esperadas
------------------
<dataset>/
├── derived/
│   ├── book_features_stage2/**/*.parquet
│   ├── ofi/**/*.parquet
│   ├── book_deltas/**/*.parquet
│   └── tick_1s/**/*.parquet
└── reports/
    └── cross_file_continuity.csv       # opcional, porém recomendado

Saídas principais
-----------------
<output>/statistics/
├── correlations/
│   └── correlations_by_symbol_day.parquet
├── quantiles/
│   └── feature_quantiles.parquet
├── regressions/
│   └── regression_results.parquet
└── stability/
    └── temporal_stability.parquet

Relatórios auxiliares
---------------------
<output>/reports/
├── stage3_summary.json
├── stage3_summary.csv
└── stage3_feature_catalog.csv

Metodologia principal
---------------------
1. Usa somente BOOK_EVENT genuíno quando a coluna source/source_name existe.
2. Exclui books inválidos/crossed e, por padrão, locked books.
3. Cria segment_id para impedir que features rolling atravessem gaps.
4. Une book_features_stage2 + OFI por (symbol, session_id, sequence).
5. Agrega book_deltas sem carregar milhões de linhas simultaneamente.
6. Alinha tick_1s ao Book pelo segundo do reference_tick_time_msc.
7. Calcula:
   - OFI normalizado por profundidade;
   - OFI rolling em tempo físico;
   - event-rate rolling;
   - fluxo de trades por segundo;
   - pressão de liquidez observada.
8. Produz correlações Pearson/Spearman por símbolo-dia.
9. Produz análise por decis/quantis.
10. Estima regressões OLS com covariance HAC/Newey-West.
11. Aplica FDR Benjamini-Hochberg aos coeficientes testados.
12. Mede estabilidade temporal a partir da distribuição das correlações
    diárias e por hora, com bootstrap por dia.

Observações metodológicas
-------------------------
- REMOVE significa "remoção observada de liquidez", não cancelamento identificado.
- O OFI L2 da Stage 2 é um proxy multilevel baseado em deltas de liquidez,
  não uma implementação declarada como equivalente ao MLOFI canônico.
- A diferença entre horário do PC e exchange não é tratada como latência.
- Os retornos futuros da Stage 2 usam o primeiro estado observado em ou após
  o horizonte solicitado. O filtro --max-realized-multiple controla
  overshoot excessivo desse horizonte.
"""

import argparse
import json
import math
import re
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Sequence

import numpy as np
import pandas as pd


# =====================================================================
# CONSTANTES
# =====================================================================

BOOK_EVENT_SOURCE = 2

HORIZONS_MS: tuple[int, ...] = (
    100,
    250,
    500,
    1000,
    2000,
    5000,
)

ROLLING_WINDOWS_MS: tuple[int, ...] = (
    100,
    250,
    500,
    1000,
    2000,
    5000,
)

DEFAULT_QUANTILES = 10
DEFAULT_MIN_GROUP_N = 200
DEFAULT_BOOTSTRAP_REPS = 1000
DEFAULT_BOOTSTRAP_SEED = 20260820

KEYS = ["symbol", "session_id", "sequence"]


# =====================================================================
# DATA CLASSES
# =====================================================================

@dataclass(frozen=True)
class DatasetPaths:
    root: Path
    features: list[Path]
    ofi: list[Path]
    deltas: list[Path]
    tick_1s: list[Path]
    continuity: Path | None
    stage2_summary: Path


@dataclass(frozen=True)
class FilterReport:
    input_rows: int
    after_book_event: int
    after_book_valid: int
    after_crossed: int
    after_locked: int
    after_mid: int
    after_market_phase: int
    final_rows: int
    continuous_filter_applied: bool


# =====================================================================
# UTILITÁRIOS GERAIS
# =====================================================================

def finite_number(value: Any) -> bool:
    try:
        return bool(np.isfinite(float(value)))
    except (TypeError, ValueError):
        return False


def safe_float(value: Any) -> float | None:
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    return out if np.isfinite(out) else None


def safe_mean(series: pd.Series) -> float | None:
    x = pd.to_numeric(series, errors="coerce").dropna()
    return float(x.mean()) if len(x) else None


def safe_median(series: pd.Series) -> float | None:
    x = pd.to_numeric(series, errors="coerce").dropna()
    return float(x.median()) if len(x) else None


def safe_quantile(series: pd.Series, q: float) -> float | None:
    x = pd.to_numeric(series, errors="coerce").dropna()
    return float(x.quantile(q)) if len(x) else None


def safe_std(series: pd.Series) -> float | None:
    x = pd.to_numeric(series, errors="coerce").dropna()
    return float(x.std(ddof=1)) if len(x) >= 2 else None


def safe_corr(
    x: pd.Series,
    y: pd.Series,
    method: str = "pearson",
    min_n: int = 3,
) -> tuple[float | None, int]:
    pair = pd.DataFrame(
        {
            "x": pd.to_numeric(x, errors="coerce"),
            "y": pd.to_numeric(y, errors="coerce"),
        }
    ).dropna()

    n = len(pair)
    if n < min_n:
        return None, n

    if pair["x"].nunique(dropna=True) < 2:
        return None, n
    if pair["y"].nunique(dropna=True) < 2:
        return None, n

    value = pair["x"].corr(pair["y"], method=method)
    return (
        float(value) if pd.notna(value) and np.isfinite(value) else None,
        n,
    )


def parse_csv_list(text: str | None) -> list[str] | None:
    if text is None:
        return None
    values = [item.strip() for item in text.split(",") if item.strip()]
    return values or None


def normalize_path_token(value: Any) -> str:
    if value is None or (isinstance(value, float) and np.isnan(value)):
        return ""
    return Path(str(value).replace("\\", "/")).name.lower()


# =====================================================================
# DESCOBERTA / LEITURA DOS DATASETS
# =====================================================================

def discover_datasets(root: Path) -> DatasetPaths:
    if not root.is_dir():
        raise FileNotFoundError(f"Diretório do dataset inexistente: {root}")

    features = sorted(
        root.glob("derived/book_features_stage2/**/*.parquet")
    )
    ofi = sorted(root.glob("derived/ofi/**/*.parquet"))
    deltas = sorted(root.glob("derived/book_deltas/**/*.parquet"))
    tick_1s = sorted(root.glob("derived/tick_1s/**/*.parquet"))

    continuity_path = root / "reports" / "cross_file_continuity.csv"
    continuity = continuity_path if continuity_path.exists() else None
    stage2_summary = root / "reports" / "stage2_summary.json"

    # Stage 2 only writes its summary after all partitioned outputs.  Its
    # absence is therefore a reliable indication of an interrupted run; using
    # whatever partitions happen to exist would silently bias Stage 3.
    if not stage2_summary.is_file():
        raise FileNotFoundError(
            "Stage 2 incompleta: reports/stage2_summary.json não existe. "
            "Reexecute ticks_stage2_microstructure.py antes da Stage 3."
        )

    if not features:
        raise FileNotFoundError(
            "Nenhum arquivo encontrado em "
            "derived/book_features_stage2/**/*.parquet. "
            "Execute ticks_stage2_microstructure.py primeiro."
        )

    if not ofi:
        raise FileNotFoundError(
            "Nenhum arquivo encontrado em derived/ofi/**/*.parquet."
        )

    return DatasetPaths(
        root=root,
        features=features,
        ofi=ofi,
        deltas=deltas,
        tick_1s=tick_1s,
        continuity=continuity,
        stage2_summary=stage2_summary,
    )


_PARTITION_RE = re.compile(r"^(symbol|date|hour)=(.+)$", re.IGNORECASE)


def partitions_from_path(path: Path) -> dict[str, Any]:
    values: dict[str, Any] = {}
    for part in path.parts:
        match = _PARTITION_RE.match(part)
        if not match:
            continue
        key, value = match.groups()
        key = key.lower()
        if key == "hour":
            try:
                values[key] = int(value)
            except ValueError:
                values[key] = value
        else:
            values[key] = value
    return values


def inject_partitions(df: pd.DataFrame, path: Path) -> pd.DataFrame:
    out = df.copy()
    parts = partitions_from_path(path)
    for key, value in parts.items():
        if key not in out.columns:
            out[key] = value
        else:
            out[key] = out[key].fillna(value)

    out["_stage3_source_file"] = str(path)
    return out


def read_parquet_files(
    paths: Sequence[Path],
    *,
    columns: Sequence[str] | None = None,
) -> pd.DataFrame:
    frames: list[pd.DataFrame] = []

    for path in paths:
        if columns is None:
            frame = pd.read_parquet(path)
        else:
            # Alguns datasets/versões podem não possuir todas as colunas.
            # Tenta primeiro o conjunto completo; se falhar, lê tudo.
            try:
                frame = pd.read_parquet(path, columns=list(columns))
            except Exception:
                frame = pd.read_parquet(path)

        frame = inject_partitions(frame, path)
        frames.append(frame)

    if not frames:
        return pd.DataFrame()

    return pd.concat(frames, ignore_index=True, sort=False)


def write_parquet(df: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.tmp")
    try:
        df.to_parquet(
            temporary,
            index=False,
            compression="zstd",
            engine="pyarrow",
        )
        temporary.replace(path)
    except ImportError as exc:
        raise RuntimeError(
            "A escrita Parquet requer pyarrow. "
            "Instale com: pip install pyarrow"
        ) from exc
    finally:
        if temporary.exists():
            temporary.unlink()


def validate_unique_keys(
    df: pd.DataFrame,
    *,
    dataset_name: str,
) -> None:
    """Reject keys that would duplicate or ambiguously merge events."""
    missing = [column for column in KEYS if column not in df.columns]
    if missing:
        raise ValueError(
            f"Dataset {dataset_name} sem chaves necessárias: {missing}"
        )

    null_mask = df[KEYS].isna().any(axis=1)
    if null_mask.any():
        raise ValueError(
            f"Dataset {dataset_name} contém {int(null_mask.sum())} "
            "linhas com chave nula."
        )

    duplicate_mask = df.duplicated(KEYS, keep=False)
    if duplicate_mask.any():
        sample = (
            df.loc[duplicate_mask, KEYS]
            .drop_duplicates()
            .head(5)
            .to_dict(orient="records")
        )
        raise ValueError(
            f"Dataset {dataset_name} contém chaves duplicadas; "
            f"exemplos: {sample}"
        )


# =====================================================================
# TEMPO E DATA
# =====================================================================

def canonical_time_us(df: pd.DataFrame) -> pd.Series:
    """
    Relógio monotônico intra-sessão.

    Prioridade:
      v2.2 -> capture_monotonic_us
      v2.1 -> ingest_monotonic_us
      Stage 2 deltas -> event_time_us
    """
    for column in (
        "capture_monotonic_us",
        "ingest_monotonic_us",
        "event_time_us",
    ):
        if column in df.columns:
            return pd.to_numeric(df[column], errors="coerce")

    raise ValueError(
        "Dataset sem capture_monotonic_us, ingest_monotonic_us "
        "ou event_time_us."
    )


def ensure_date_hour(df: pd.DataFrame) -> pd.DataFrame:
    """
    Garante date/hour sem atribuir timezone artificial.

    A preferência é pela partição já gravada. Se não existir, usa um
    timestamp explicitamente disponível. Em último caso, usa o
    reference_tick_time_msc apenas para derivar dia/hora sem declarar UTC.
    """
    if df.empty:
        return df

    out = df.copy()

    if "date" in out.columns and out["date"].notna().any():
        if "hour" not in out.columns:
            out["hour"] = np.nan
        return out

    dt: pd.Series

    if (
        "capture_utc_datetime" in out.columns
        and out["capture_utc_datetime"].notna().any()
    ):
        dt = pd.to_datetime(
            out["capture_utc_datetime"],
            errors="coerce",
            utc=True,
        )
    elif (
        "capture_local_datetime_naive" in out.columns
        and out["capture_local_datetime_naive"].notna().any()
    ):
        dt = pd.to_datetime(
            out["capture_local_datetime_naive"],
            errors="coerce",
        )
    elif (
        "reference_tick_datetime_naive" in out.columns
        and out["reference_tick_datetime_naive"].notna().any()
    ):
        dt = pd.to_datetime(
            out["reference_tick_datetime_naive"],
            errors="coerce",
        )
    elif (
        "reference_tick_time_msc" in out.columns
        and pd.to_numeric(
            out["reference_tick_time_msc"], errors="coerce"
        ).notna().any()
    ):
        dt = pd.to_datetime(
            pd.to_numeric(
                out["reference_tick_time_msc"], errors="coerce"
            ),
            unit="ms",
            errors="coerce",
        )
    else:
        dt = pd.Series(pd.NaT, index=out.index)

    out["date"] = dt.dt.strftime("%Y-%m-%d")
    out["hour"] = dt.dt.hour
    return out


# =====================================================================
# FILTRO ANALÍTICO
# =====================================================================

def apply_analysis_filter(
    df: pd.DataFrame,
    *,
    allow_locked: bool,
    continuous_only: bool,
) -> tuple[pd.DataFrame, FilterReport]:
    work = df.copy()
    input_rows = len(work)

    # 1. Eventos genuínos do Book.
    if "source" in work.columns:
        mask = pd.to_numeric(
            work["source"], errors="coerce"
        ) == BOOK_EVENT_SOURCE
        work = work[mask].copy()
    elif "source_name" in work.columns:
        work = work[
            work["source_name"].astype(str).str.upper() == "BOOK_EVENT"
        ].copy()

    after_book_event = len(work)

    # 2. Validade econômica já calculada no decoder.
    if "book_valid" in work.columns:
        work = work[work["book_valid"].fillna(False).astype(bool)].copy()

    after_book_valid = len(work)

    # 3. Excluir crossed.
    if "is_crossed_book" in work.columns:
        work = work[
            ~work["is_crossed_book"].fillna(False).astype(bool)
        ].copy()
    elif "spread_raw" in work.columns:
        work = work[
            pd.to_numeric(work["spread_raw"], errors="coerce") >= 0
        ].copy()

    after_crossed = len(work)

    # 4. Excluir locked por padrão.
    if not allow_locked:
        if "is_locked_book" in work.columns:
            work = work[
                ~work["is_locked_book"].fillna(False).astype(bool)
            ].copy()
        elif "spread" in work.columns:
            work = work[
                pd.to_numeric(work["spread"], errors="coerce") > 0
            ].copy()

    after_locked = len(work)

    # 5. Mid precisa ser finito e positivo.
    if "mid" in work.columns:
        mid = pd.to_numeric(work["mid"], errors="coerce")
        work = work[np.isfinite(mid) & (mid > 0)].copy()

    after_mid = len(work)

    # 6. Fase contínua somente se a coluna existir.
    continuous_applied = False
    if continuous_only and "market_phase" in work.columns:
        continuous_applied = True
        work = work[
            work["market_phase"].astype(str).str.upper()
            == "CONTINUOUS"
        ].copy()

    after_market_phase = len(work)

    work["analysis_valid"] = True

    report = FilterReport(
        input_rows=input_rows,
        after_book_event=after_book_event,
        after_book_valid=after_book_valid,
        after_crossed=after_crossed,
        after_locked=after_locked,
        after_mid=after_mid,
        after_market_phase=after_market_phase,
        final_rows=len(work),
        continuous_filter_applied=continuous_applied,
    )
    return work, report


# =====================================================================
# SEGMENTAÇÃO POR GAPS
# =====================================================================

def load_bad_cross_file_targets(
    continuity_path: Path | None,
) -> set[str]:
    """
    Retorna nomes dos arquivos que iniciam um segmento após GAP/OVERLAP.
    """
    if continuity_path is None:
        return set()

    frame = pd.read_csv(continuity_path)
    if frame.empty or "continuity_status" not in frame.columns:
        return set()

    bad = frame[
        frame["continuity_status"].isin(
            ["GAP", "OVERLAP_OR_DUPLICATE"]
        )
    ]

    if "path" not in bad.columns:
        return set()

    return {
        normalize_path_token(path)
        for path in bad["path"].dropna()
    }


def assign_segment_id(
    df: pd.DataFrame,
    *,
    bad_cross_file_targets: set[str],
) -> pd.DataFrame:
    """
    Segmenta por symbol/session.

    Nova quebra quando:
      - source_event_sequence deixa de ser contígua, se disponível;
      - relógio monotônico não avança;
      - o arquivo atual foi marcado como início pós-gap cross-file.

    source_event_sequence é preferida a sequence após filtrar BOOK_EVENT,
    pois snapshots de WATCHDOG/ROTATION podem consumir sequence sem
    corresponder a um evento real de book.
    """
    if df.empty:
        return df

    parts: list[pd.DataFrame] = []

    for (symbol, session_id), group in df.groupby(
        ["symbol", "session_id"],
        sort=False,
        dropna=False,
    ):
        g = group.copy()
        g["_time_us"] = canonical_time_us(g)
        g = g.sort_values(
            ["_time_us", "sequence"],
            kind="mergesort",
        )

        break_mask = pd.Series(False, index=g.index)
        if len(g):
            break_mask.iloc[0] = True

        dt = g["_time_us"].diff()
        break_mask |= dt.le(0).fillna(False)

        seq_column = None
        if "source_event_sequence" in g.columns:
            event_seq = pd.to_numeric(
                g["source_event_sequence"], errors="coerce"
            )
            if (event_seq > 0).any():
                seq_column = "source_event_sequence"

        if seq_column is None:
            seq_column = "sequence"

        seq = pd.to_numeric(g[seq_column], errors="coerce")
        diff = seq.diff()
        valid_pair = seq.notna() & seq.shift(1).notna()
        break_mask |= (
            valid_pair
            & diff.ne(1)
        ).fillna(False)

        source_col = None
        for candidate in (
            "_source_parquet",
            "_stage3_source_file",
        ):
            if candidate in g.columns:
                source_col = candidate
                break

        if source_col and bad_cross_file_targets:
            current_tokens = g[source_col].map(normalize_path_token)
            previous_tokens = current_tokens.shift(1)

            enters_bad_file = (
                current_tokens.isin(bad_cross_file_targets)
                & current_tokens.ne(previous_tokens)
            )
            break_mask |= enters_bad_file.fillna(False)

        local_segment = break_mask.astype(int).cumsum()
        g["segment_id"] = (
            g["session_id"].astype(str)
            + ":"
            + local_segment.astype(str)
        )
        g["segment_ordinal"] = local_segment.astype("int32")

        parts.append(g.drop(columns=["_time_us"]))

    out = pd.concat(parts, ignore_index=True, sort=False)
    return out


# =====================================================================
# JUNÇÃO STAGE 2 + OFI
# =====================================================================

def merge_stage2_and_ofi(
    features: pd.DataFrame,
    ofi: pd.DataFrame,
) -> pd.DataFrame:
    if features.empty:
        return features

    if ofi.empty:
        return features.copy()

    # Evita duplicar colunas já presentes em book_features_stage2.
    candidate_columns = [
        c for c in ofi.columns
        if c not in set(KEYS)
        and c not in features.columns
        and not c.startswith("_stage3_source_file")
    ]

    # Se Stage 2 já trouxe ofi_best_level em features, preserva o valor
    # e ainda permite trazer os proxies L2.
    force_columns = [
        c for c in (
            "ofi_best_level",
            "ofi_l2_k1",
            "ofi_l2_k3",
            "ofi_l2_k5",
            "adds_bid_k1",
            "removes_bid_k1",
            "adds_ask_k1",
            "removes_ask_k1",
            "adds_bid_k3",
            "removes_bid_k3",
            "adds_ask_k3",
            "removes_ask_k3",
            "adds_bid_k5",
            "removes_bid_k5",
            "adds_ask_k5",
            "removes_ask_k5",
        )
        if c in ofi.columns and c not in candidate_columns
    ]

    cols = KEYS + sorted(set(candidate_columns + force_columns))

    right = ofi[cols]
    merged = features.merge(
        right,
        on=KEYS,
        how="left",
        suffixes=("", "_ofi"),
        validate="many_to_one",
    )

    # Resolve duplicatas forçadas, se houver.
    for base in (
        "ofi_best_level",
        "ofi_l2_k1",
        "ofi_l2_k3",
        "ofi_l2_k5",
    ):
        alt = f"{base}_ofi"
        if alt in merged.columns:
            if base in merged.columns:
                merged[base] = merged[base].combine_first(
                    merged[alt]
                )
            else:
                merged[base] = merged[alt]
            merged = merged.drop(columns=[alt])

    return merged


# =====================================================================
# AGREGAÇÃO STREAMING DOS BOOK DELTAS
# =====================================================================

def aggregate_book_deltas(
    paths: Sequence[Path],
) -> pd.DataFrame:
    """
    Lê cada arquivo de deltas separadamente e reduz milhões de linhas
    para uma linha por (symbol, session_id, sequence).

    Evita manter o dataset completo de deltas simultaneamente em memória.
    """
    if not paths:
        return pd.DataFrame()

    pieces: list[pd.DataFrame] = []

    wanted = [
        "symbol",
        "session_id",
        "sequence",
        "side",
        "event_type",
        "delta_quantity",
    ]

    for path in paths:
        try:
            df = pd.read_parquet(path, columns=wanted)
        except Exception:
            df = pd.read_parquet(path)

        if df.empty:
            continue

        required = set(wanted) - set(df.columns)
        if required:
            # Versão incompleta/inesperada: não comprometer o resto da Stage 3.
            continue

        delta = pd.to_numeric(
            df["delta_quantity"], errors="coerce"
        ).fillna(0.0)

        side = df["side"].astype(str).str.upper()
        event = df["event_type"].astype(str).str.upper()

        work = df[KEYS].copy()

        work["add_bid_total"] = np.where(
            (side == "BID") & (delta > 0),
            delta,
            0.0,
        )
        work["remove_bid_total"] = np.where(
            (side == "BID") & (delta < 0),
            -delta,
            0.0,
        )
        work["add_ask_total"] = np.where(
            (side == "ASK") & (delta > 0),
            delta,
            0.0,
        )
        work["remove_ask_total"] = np.where(
            (side == "ASK") & (delta < 0),
            -delta,
            0.0,
        )

        work["new_level_count"] = (
            event == "NEW_LEVEL"
        ).astype("int32")
        work["delete_level_count"] = (
            event == "DELETE_LEVEL"
        ).astype("int32")
        work["add_event_count"] = (
            event == "ADD"
        ).astype("int32")
        work["remove_event_count"] = (
            event == "REMOVE"
        ).astype("int32")

        agg = (
            work.groupby(KEYS, sort=False, dropna=False)
            .sum(numeric_only=True)
            .reset_index()
        )
        pieces.append(agg)

    if not pieces:
        return pd.DataFrame()

    all_agg = pd.concat(pieces, ignore_index=True, sort=False)

    out = (
        all_agg.groupby(KEYS, sort=False, dropna=False)
        .sum(numeric_only=True)
        .reset_index()
    )

    out["net_liquidity_pressure_total"] = (
        out["add_bid_total"]
        - out["remove_bid_total"]
        - out["add_ask_total"]
        + out["remove_ask_total"]
    )

    out["gross_liquidity_change_total"] = (
        out["add_bid_total"]
        + out["remove_bid_total"]
        + out["add_ask_total"]
        + out["remove_ask_total"]
    )

    return out


# =====================================================================
# TICK_1S
# =====================================================================

def prepare_tick_1s(paths: Sequence[Path]) -> pd.DataFrame:
    if not paths:
        return pd.DataFrame()

    df = read_parquet_files(paths)
    if df.empty:
        return df

    if "exchange_second" not in df.columns:
        if "exchange_datetime_naive" in df.columns:
            dt = pd.to_datetime(
                df["exchange_datetime_naive"],
                errors="coerce",
            )
            df["exchange_second"] = (
                dt.astype("int64") // 1_000_000_000
            )
        else:
            return pd.DataFrame()

    for column in (
        "signed_volume",
        "buy_volume",
        "sell_volume",
        "trade_count",
        "buy_trade_count",
        "sell_trade_count",
        "ambiguous_trade_count",
        "event_count",
        "spread_bps_mean",
    ):
        if column not in df.columns:
            df[column] = np.nan

    denominator = (
        pd.to_numeric(df["buy_trade_count"], errors="coerce").fillna(0)
        + pd.to_numeric(df["sell_trade_count"], errors="coerce").fillna(0)
    )

    numerator = (
        pd.to_numeric(df["buy_trade_count"], errors="coerce").fillna(0)
        - pd.to_numeric(df["sell_trade_count"], errors="coerce").fillna(0)
    )

    df["trade_count_imbalance_1s"] = np.where(
        denominator > 0,
        numerator / denominator,
        np.nan,
    )

    rename = {
        "signed_volume": "signed_volume_1s",
        "buy_volume": "buy_volume_1s",
        "sell_volume": "sell_volume_1s",
        "trade_count": "trade_count_1s",
        "event_count": "tick_event_count_1s",
        "spread_bps_mean": "tick_spread_bps_mean_1s",
    }
    df = df.rename(columns=rename)

    keep = [
        "symbol",
        "session_id",
        "exchange_second",
        "signed_volume_1s",
        "buy_volume_1s",
        "sell_volume_1s",
        "trade_count_1s",
        "trade_count_imbalance_1s",
        "tick_event_count_1s",
        "tick_spread_bps_mean_1s",
    ]

    keep = [c for c in keep if c in df.columns]
    out = (
        df[keep]
        .drop_duplicates(
            ["symbol", "session_id", "exchange_second"],
            keep="last",
        )
        .copy()
    )
    return out


def merge_tick_1s(
    events: pd.DataFrame,
    tick_1s: pd.DataFrame,
) -> pd.DataFrame:
    """
    Alinhamento conservador pelo mesmo segundo de exchange do reference tick.

    Não usa merge_asof por padrão para não preencher artificialmente
    segundos sem trades com dados antigos.
    """
    if events.empty or tick_1s.empty:
        return events

    if "reference_tick_time_msc" not in events.columns:
        return events

    out = events.copy()
    reference_msc = pd.to_numeric(
        out["reference_tick_time_msc"],
        errors="coerce",
    )
    out["reference_exchange_second"] = (
        reference_msc // 1000
    )

    right = tick_1s.rename(
        columns={"exchange_second": "reference_exchange_second"}
    )

    out = out.merge(
        right,
        on=[
            "symbol",
            "session_id",
            "reference_exchange_second",
        ],
        how="left",
        validate="many_to_one",
    )

    return out


# =====================================================================
# FEATURES DERIVADAS STAGE 3
# =====================================================================

def depth_total(
    df: pd.DataFrame,
    k: int,
) -> pd.Series:
    bid = pd.to_numeric(
        df.get(f"bid_depth_{k}", np.nan),
        errors="coerce",
    )
    ask = pd.to_numeric(
        df.get(f"ask_depth_{k}", np.nan),
        errors="coerce",
    )
    return bid + ask


def add_normalized_ofi(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    eps = 1e-12

    mapping = {
        "ofi_best_level": 1,
        "ofi_l2_k1": 1,
        "ofi_l2_k3": 3,
        "ofi_l2_k5": 5,
    }

    for feature, k in mapping.items():
        if feature not in out.columns:
            continue

        depth = depth_total(out, k)
        values = pd.to_numeric(
            out[feature], errors="coerce"
        )

        name = (
            "nofi_best_depth1"
            if feature == "ofi_best_level"
            else f"n{feature}_depth{k}"
        )

        out[name] = np.where(
            np.isfinite(depth) & (depth > eps),
            values / depth,
            np.nan,
        )

    return out


def rolling_sum_irregular(
    times_us: np.ndarray,
    values: np.ndarray,
    window_us: int,
) -> np.ndarray:
    """
    Rolling sum causal em tempo físico, O(n).

    Inclui eventos em:
        (t - window, t]
    """
    n = len(times_us)
    result = np.full(n, np.nan, dtype=np.float64)
    if n == 0:
        return result

    left = 0
    running = 0.0
    valid_count = 0

    vals = np.asarray(values, dtype=np.float64)
    times = np.asarray(times_us, dtype=np.float64)

    for right in range(n):
        value = vals[right]
        if np.isfinite(value):
            running += value
            valid_count += 1

        cutoff = times[right] - float(window_us)

        while left <= right and times[left] <= cutoff:
            old = vals[left]
            if np.isfinite(old):
                running -= old
                valid_count -= 1
            left += 1

        if valid_count > 0:
            result[right] = running

    return result


def rolling_count_irregular(
    times_us: np.ndarray,
    window_us: int,
) -> np.ndarray:
    n = len(times_us)
    out = np.zeros(n, dtype=np.float64)
    left = 0

    for right in range(n):
        cutoff = times_us[right] - float(window_us)
        while left <= right and times_us[left] <= cutoff:
            left += 1
        out[right] = right - left + 1

    return out


def add_rolling_features(
    df: pd.DataFrame,
    *,
    windows_ms: Iterable[int] = ROLLING_WINDOWS_MS,
) -> pd.DataFrame:
    if df.empty:
        return df

    out_parts: list[pd.DataFrame] = []

    rolling_sources = [
        c for c in (
            "ofi_best_level",
            "ofi_l2_k1",
            "ofi_l2_k3",
            "ofi_l2_k5",
            "nofi_best_depth1",
            "nofi_l2_k1_depth1",
            "nofi_l2_k3_depth3",
            "nofi_l2_k5_depth5",
            "net_liquidity_pressure_total",
        )
        if c in df.columns
    ]

    for (_, _, segment_id), group in df.groupby(
        ["symbol", "session_id", "segment_id"],
        sort=False,
        dropna=False,
    ):
        g = group.copy()
        g["_time_us"] = canonical_time_us(g)
        g = g.sort_values(
            ["_time_us", "sequence"],
            kind="mergesort",
        )

        times = g["_time_us"].to_numpy(dtype=np.float64)

        for window_ms in windows_ms:
            window_us = int(window_ms * 1000)

            for feature in rolling_sources:
                values = pd.to_numeric(
                    g[feature], errors="coerce"
                ).to_numpy(dtype=np.float64)

                g[
                    f"{feature}_roll_{window_ms}ms"
                ] = rolling_sum_irregular(
                    times,
                    values,
                    window_us,
                )

            count = rolling_count_irregular(
                times,
                window_us,
            )
            g[
                f"book_event_rate_{window_ms}ms"
            ] = (
                count / (window_ms / 1000.0)
            )

        out_parts.append(g.drop(columns=["_time_us"]))

    return pd.concat(
        out_parts,
        ignore_index=True,
        sort=False,
    )


def add_expanding_zscores(
    df: pd.DataFrame,
    columns: Sequence[str],
    *,
    min_periods: int = 50,
) -> pd.DataFrame:
    """
    Z-score causal/expanding: estatísticas usam somente passado + evento atual.
    """
    out = df.copy()

    for column in columns:
        if column not in out.columns:
            continue

        result = pd.Series(np.nan, index=out.index, dtype="float64")

        for (_, _, segment_id), idx in out.groupby(
            ["symbol", "session_id", "segment_id"],
            sort=False,
            dropna=False,
        ).groups.items():
            loc = list(idx)
            values = pd.to_numeric(
                out.loc[loc, column],
                errors="coerce",
            )

            exp_mean = values.expanding(
                min_periods=min_periods
            ).mean()

            exp_std = values.expanding(
                min_periods=min_periods
            ).std(ddof=1)

            z = (values - exp_mean) / exp_std.replace(0, np.nan)
            result.loc[loc] = z

        out[f"{column}_zexp"] = result

    return out


# =====================================================================
# HORIZON FILTER
# =====================================================================

def horizon_mask(
    df: pd.DataFrame,
    horizon_ms: int,
    *,
    max_realized_multiple: float | None,
) -> pd.Series:
    ret_col = f"mid_return_{horizon_ms}ms_bps"
    if ret_col not in df.columns:
        return pd.Series(False, index=df.index)

    mask = pd.to_numeric(
        df[ret_col], errors="coerce"
    ).notna()

    realized_col = f"realized_horizon_{horizon_ms}ms_ms"

    if (
        max_realized_multiple is not None
        and max_realized_multiple > 0
        and realized_col in df.columns
    ):
        realized = pd.to_numeric(
            df[realized_col], errors="coerce"
        )
        max_allowed = horizon_ms * max_realized_multiple
        mask &= (
            realized.notna()
            & (realized >= horizon_ms)
            & (realized <= max_allowed)
        )

    return mask


# =====================================================================
# CATÁLOGO DE FEATURES
# =====================================================================

def candidate_features(df: pd.DataFrame) -> list[str]:
    preferred = [
        # Estado
        "imbalance_1",
        "imbalance_3",
        "imbalance_5",
        "microprice_offset_bps",
        "spread_bps",

        # Fluxo instantâneo
        "ofi_best_level",
        "ofi_l2_k1",
        "ofi_l2_k3",
        "ofi_l2_k5",

        # OFI normalizado
        "nofi_best_depth1",
        "nofi_l2_k1_depth1",
        "nofi_l2_k3_depth3",
        "nofi_l2_k5_depth5",

        # Deltas de liquidez
        "net_liquidity_pressure_total",
        "gross_liquidity_change_total",
        "add_bid_total",
        "remove_bid_total",
        "add_ask_total",
        "remove_ask_total",

        # Trades
        "signed_volume_1s",
        "trade_count_imbalance_1s",
        "trade_count_1s",

        # Intensidade
        "book_event_rate_1000ms",
        "book_event_rate_5000ms",
    ]

    # Adiciona rolling OFI/NOFI sem tornar a lista dependente de versão.
    rolling_patterns = (
        "ofi_best_level_roll_",
        "ofi_l2_k3_roll_",
        "nofi_best_depth1_roll_",
        "nofi_l2_k3_depth3_roll_",
    )

    rolling = sorted(
        c for c in df.columns
        if any(c.startswith(prefix) for prefix in rolling_patterns)
    )

    features = [
        c for c in preferred + rolling
        if c in df.columns
        and pd.api.types.is_numeric_dtype(df[c])
    ]

    # Remove duplicatas mantendo ordem.
    return list(dict.fromkeys(features))


def feature_family(name: str) -> str:
    if name.startswith("imbalance_"):
        return "book_state"
    if "microprice" in name:
        return "microprice_proxy"
    if name.startswith("spread"):
        return "spread"
    if name.startswith("nofi") or name.startswith("n_ofi"):
        return "normalized_order_flow"
    if name.startswith("ofi_"):
        return "order_flow"
    if "liquidity" in name or name.startswith(
        ("add_", "remove_")
    ):
        return "liquidity_delta"
    if "signed_volume" in name or "trade_" in name:
        return "trade_flow"
    if "event_rate" in name:
        return "event_intensity"
    return "other"


# =====================================================================
# CORRELAÇÕES POR SÍMBOLO-DIA
# =====================================================================

def build_correlations(
    df: pd.DataFrame,
    features: Sequence[str],
    horizons_ms: Sequence[int],
    *,
    min_group_n: int,
    max_realized_multiple: float | None,
) -> pd.DataFrame:
    rows: list[dict[str, Any]] = []

    grouped = df.groupby(
        ["symbol", "date"],
        sort=False,
        dropna=False,
    )

    for (symbol, date), group in grouped:
        for horizon_ms in horizons_ms:
            ret_col = f"mid_return_{horizon_ms}ms_bps"
            if ret_col not in group.columns:
                continue

            valid_h = horizon_mask(
                group,
                horizon_ms,
                max_realized_multiple=max_realized_multiple,
            )
            gh = group[valid_h]

            realized_col = (
                f"realized_horizon_{horizon_ms}ms_ms"
            )

            for feature in features:
                if feature not in gh.columns:
                    continue

                pair = gh[[feature, ret_col]].copy()
                pair[feature] = pd.to_numeric(
                    pair[feature], errors="coerce"
                )
                pair[ret_col] = pd.to_numeric(
                    pair[ret_col], errors="coerce"
                )
                pair = pair.dropna()

                n = len(pair)
                if n < min_group_n:
                    continue

                pearson, _ = safe_corr(
                    pair[feature],
                    pair[ret_col],
                    method="pearson",
                    min_n=min_group_n,
                )
                spearman, _ = safe_corr(
                    pair[feature],
                    pair[ret_col],
                    method="spearman",
                    min_n=min_group_n,
                )

                realized = (
                    pd.to_numeric(
                        gh.loc[pair.index, realized_col],
                        errors="coerce",
                    )
                    if realized_col in gh.columns
                    else pd.Series(dtype=float)
                )

                rows.append(
                    {
                        "symbol": symbol,
                        "date": date,
                        "feature": feature,
                        "feature_family": feature_family(feature),
                        "horizon_ms": horizon_ms,
                        "n": n,
                        "pearson_corr": pearson,
                        "spearman_corr": spearman,
                        "feature_mean": safe_mean(pair[feature]),
                        "feature_std": safe_std(pair[feature]),
                        "return_mean_bps": safe_mean(pair[ret_col]),
                        "return_std_bps": safe_std(pair[ret_col]),
                        "realized_horizon_median_ms": (
                            safe_median(realized)
                            if len(realized)
                            else None
                        ),
                        "realized_horizon_p95_ms": (
                            safe_quantile(realized, 0.95)
                            if len(realized)
                            else None
                        ),
                    }
                )

    return pd.DataFrame(rows)


# =====================================================================
# QUANTIS / DECIS
# =====================================================================

def quantile_codes(
    series: pd.Series,
    q: int,
) -> pd.Series:
    x = pd.to_numeric(series, errors="coerce")
    valid = x.notna()

    out = pd.Series(
        pd.NA,
        index=series.index,
        dtype="Int64",
    )

    if valid.sum() < q:
        return out

    if x[valid].nunique() < 2:
        return out

    # rank(first) resolve empates de forma determinística para qcut,
    # preservando aproximadamente o mesmo número de pontos por quantil.
    ranked = x[valid].rank(method="first")

    try:
        codes = pd.qcut(
            ranked,
            q=q,
            labels=False,
            duplicates="drop",
        )
    except ValueError:
        return out

    out.loc[valid] = (
        pd.Series(codes, index=ranked.index)
        .astype("Int64")
        + 1
    )
    return out


def build_quantiles(
    df: pd.DataFrame,
    features: Sequence[str],
    horizons_ms: Sequence[int],
    *,
    q: int,
    min_group_n: int,
    max_realized_multiple: float | None,
) -> pd.DataFrame:
    rows: list[dict[str, Any]] = []

    for (symbol, date), group in df.groupby(
        ["symbol", "date"],
        sort=False,
        dropna=False,
    ):
        for feature in features:
            if feature not in group.columns:
                continue

            feature_values = pd.to_numeric(
                group[feature],
                errors="coerce",
            )

            if feature_values.notna().sum() < max(min_group_n, q):
                continue

            codes = quantile_codes(feature_values, q=q)
            if codes.notna().sum() < max(min_group_n, q):
                continue

            for horizon_ms in horizons_ms:
                ret_col = f"mid_return_{horizon_ms}ms_bps"
                if ret_col not in group.columns:
                    continue

                valid_h = horizon_mask(
                    group,
                    horizon_ms,
                    max_realized_multiple=max_realized_multiple,
                )

                tmp = pd.DataFrame(
                    {
                        "feature": feature_values,
                        "return": pd.to_numeric(
                            group[ret_col],
                            errors="coerce",
                        ),
                        "quantile": codes,
                    },
                    index=group.index,
                )

                tmp = tmp[valid_h].dropna()
                if len(tmp) < min_group_n:
                    continue

                agg_rows = []

                for quantile, qgroup in tmp.groupby(
                    "quantile",
                    sort=True,
                ):
                    n = len(qgroup)
                    if n == 0:
                        continue

                    return_std = qgroup["return"].std(ddof=1)
                    return_se = (
                        return_std / math.sqrt(n)
                        if n >= 2 and np.isfinite(return_std)
                        else np.nan
                    )

                    agg_rows.append(
                        {
                            "quantile": int(quantile),
                            "n": n,
                            "feature_mean": float(
                                qgroup["feature"].mean()
                            ),
                            "feature_median": float(
                                qgroup["feature"].median()
                            ),
                            "return_mean_bps": float(
                                qgroup["return"].mean()
                            ),
                            "return_median_bps": float(
                                qgroup["return"].median()
                            ),
                            "return_std_bps": (
                                float(return_std)
                                if np.isfinite(return_std)
                                else None
                            ),
                            "return_se_bps": (
                                float(return_se)
                                if np.isfinite(return_se)
                                else None
                            ),
                            "positive_return_rate": float(
                                (qgroup["return"] > 0).mean()
                            ),
                            "zero_return_rate": float(
                                (qgroup["return"] == 0).mean()
                            ),
                        }
                    )

                if len(agg_rows) < 2:
                    continue

                agg_df = pd.DataFrame(agg_rows).sort_values(
                    "quantile"
                )

                monotonicity, _ = safe_corr(
                    agg_df["quantile"],
                    agg_df["return_mean_bps"],
                    method="spearman",
                    min_n=2,
                )

                top_minus_bottom = (
                    float(
                        agg_df.iloc[-1]["return_mean_bps"]
                        - agg_df.iloc[0]["return_mean_bps"]
                    )
                    if len(agg_df) >= 2
                    else None
                )

                for item in agg_rows:
                    rows.append(
                        {
                            "symbol": symbol,
                            "date": date,
                            "feature": feature,
                            "feature_family": feature_family(feature),
                            "horizon_ms": horizon_ms,
                            "requested_quantiles": q,
                            "observed_quantiles": int(
                                agg_df["quantile"].nunique()
                            ),
                            **item,
                            "quantile_monotonicity_spearman": (
                                monotonicity
                            ),
                            "top_minus_bottom_return_bps": (
                                top_minus_bottom
                            ),
                        }
                    )

    return pd.DataFrame(rows)


# =====================================================================
# REGRESSÕES HAC / NEWEY-WEST
# =====================================================================

def require_statsmodels():
    try:
        import statsmodels.api as sm
        from statsmodels.stats.multitest import multipletests
    except ImportError as exc:
        raise RuntimeError(
            "Stage 3 regressions requer statsmodels. "
            "Instale com: pip install statsmodels"
        ) from exc

    return sm, multipletests


def choose_hac_lags(
    group: pd.DataFrame,
    horizon_ms: int,
) -> int:
    """
    Converte aproximadamente o horizonte físico em lags por evento.

    Limita em [1, 200] para evitar covariance excessivamente cara.
    """
    try:
        times = canonical_time_us(group)
    except ValueError:
        return 1

    times = pd.to_numeric(times, errors="coerce").dropna()
    if len(times) < 3:
        return 1

    diffs_ms = times.sort_values().diff().dropna() / 1000.0
    diffs_ms = diffs_ms[diffs_ms > 0]

    if diffs_ms.empty:
        return 1

    median_dt = float(diffs_ms.median())
    if not np.isfinite(median_dt) or median_dt <= 0:
        return 1

    lags = int(math.ceil(horizon_ms / median_dt))
    return max(1, min(200, lags))


def coefficient_standardized_beta(
    beta: float,
    x: pd.Series,
    y: pd.Series,
) -> float | None:
    sx = pd.to_numeric(x, errors="coerce").std(ddof=1)
    sy = pd.to_numeric(y, errors="coerce").std(ddof=1)

    if (
        not np.isfinite(sx)
        or not np.isfinite(sy)
        or sx <= 0
        or sy <= 0
    ):
        return None

    return float(beta * sx / sy)


def fit_hac_model(
    *,
    frame: pd.DataFrame,
    y_col: str,
    x_cols: Sequence[str],
    model_name: str,
    symbol: Any,
    date: Any,
    horizon_ms: int,
    min_group_n: int,
) -> list[dict[str, Any]]:
    sm, _ = require_statsmodels()

    columns = [y_col] + list(x_cols)
    data = frame[columns].copy()

    for c in columns:
        data[c] = pd.to_numeric(data[c], errors="coerce")

    data = data.replace([np.inf, -np.inf], np.nan).dropna()

    if len(data) < max(min_group_n, len(x_cols) + 10):
        return []

    # Remove regressores constantes.
    usable_x = [
        c for c in x_cols
        if data[c].nunique(dropna=True) >= 2
        and np.isfinite(data[c].std(ddof=1))
        and data[c].std(ddof=1) > 0
    ]

    if not usable_x:
        return []

    X = sm.add_constant(
        data[usable_x],
        has_constant="add",
    )
    y = data[y_col]

    # Evita matrizes singularmente degeneradas.
    if np.linalg.matrix_rank(X.to_numpy(dtype=float)) < X.shape[1]:
        # Em multivariado, remove colunas quase perfeitamente redundantes
        # por uma regra conservadora baseada em correlação > 0.999999.
        if len(usable_x) > 1:
            corr = data[usable_x].corr().abs()
            to_drop: set[str] = set()
            for i, c1 in enumerate(usable_x):
                if c1 in to_drop:
                    continue
                for c2 in usable_x[i + 1:]:
                    if c2 in to_drop:
                        continue
                    value = corr.loc[c1, c2]
                    if pd.notna(value) and value > 0.999999:
                        to_drop.add(c2)

            usable_x = [c for c in usable_x if c not in to_drop]
            if not usable_x:
                return []

            X = sm.add_constant(
                data[usable_x],
                has_constant="add",
            )

    hac_lags = choose_hac_lags(frame.loc[data.index], horizon_ms)

    try:
        fit = sm.OLS(y, X).fit(
            cov_type="HAC",
            cov_kwds={
                "maxlags": hac_lags,
                "use_correction": True,
            },
        )
    except Exception:
        return []

    try:
        condition_number = float(np.linalg.cond(X.to_numpy(dtype=float)))
    except Exception:
        condition_number = np.nan

    conf = fit.conf_int(alpha=0.05)

    rows: list[dict[str, Any]] = []

    for term in fit.params.index:
        beta = float(fit.params[term])

        if term == "const":
            std_beta = None
        else:
            std_beta = coefficient_standardized_beta(
                beta,
                data[term],
                y,
            )

        rows.append(
            {
                "symbol": symbol,
                "date": date,
                "horizon_ms": horizon_ms,
                "model": model_name,
                "term": term,
                "feature_family": (
                    "intercept"
                    if term == "const"
                    else feature_family(term)
                ),
                "n": int(fit.nobs),
                "hac_maxlags": hac_lags,
                "coef": beta,
                "std_beta": std_beta,
                "std_error_hac": float(fit.bse[term]),
                "t_value_hac": float(fit.tvalues[term]),
                "p_value_hac": float(fit.pvalues[term]),
                "ci95_low": float(conf.loc[term, 0]),
                "ci95_high": float(conf.loc[term, 1]),
                "r_squared": float(fit.rsquared),
                "adj_r_squared": float(fit.rsquared_adj),
                "aic": float(fit.aic),
                "bic": float(fit.bic),
                "condition_number": (
                    condition_number
                    if np.isfinite(condition_number)
                    else None
                ),
            }
        )

    return rows


def build_regressions(
    df: pd.DataFrame,
    features: Sequence[str],
    horizons_ms: Sequence[int],
    *,
    min_group_n: int,
    max_realized_multiple: float | None,
) -> pd.DataFrame:
    rows: list[dict[str, Any]] = []

    # Modelo multivariado de núcleo, limitado a variáveis interpretáveis.
    preferred_core = [
        "imbalance_1",
        "microprice_offset_bps",
        "nofi_best_depth1",
        "spread_bps",
        "book_event_rate_1000ms",
        "signed_volume_1s",
    ]
    core = [c for c in preferred_core if c in df.columns]

    for (symbol, date), group in df.groupby(
        ["symbol", "date"],
        sort=False,
        dropna=False,
    ):
        for horizon_ms in horizons_ms:
            ret_col = f"mid_return_{horizon_ms}ms_bps"
            if ret_col not in group.columns:
                continue

            valid = horizon_mask(
                group,
                horizon_ms,
                max_realized_multiple=max_realized_multiple,
            )
            gh = group[valid]

            if len(gh) < min_group_n:
                continue

            for feature in features:
                if feature not in gh.columns:
                    continue

                rows.extend(
                    fit_hac_model(
                        frame=gh,
                        y_col=ret_col,
                        x_cols=[feature],
                        model_name="univariate",
                        symbol=symbol,
                        date=date,
                        horizon_ms=horizon_ms,
                        min_group_n=min_group_n,
                    )
                )

            if len(core) >= 2:
                rows.extend(
                    fit_hac_model(
                        frame=gh,
                        y_col=ret_col,
                        x_cols=core,
                        model_name="multivariate_core",
                        symbol=symbol,
                        date=date,
                        horizon_ms=horizon_ms,
                        min_group_n=min_group_n,
                    )
                )

    result = pd.DataFrame(rows)
    if result.empty:
        return result

    # Correção por múltiplos testes apenas para coeficientes não-intercepto.
    _, multipletests = require_statsmodels()

    result["p_value_fdr_bh"] = np.nan
    test_mask = (
        result["term"] != "const"
    ) & result["p_value_hac"].notna()

    if test_mask.any():
        pvals = result.loc[
            test_mask, "p_value_hac"
        ].to_numpy(dtype=float)

        _, p_corrected, _, _ = multipletests(
            pvals,
            alpha=0.05,
            method="fdr_bh",
        )

        result.loc[
            test_mask, "p_value_fdr_bh"
        ] = p_corrected

    result["significant_fdr_5pct"] = (
        result["p_value_fdr_bh"] < 0.05
    ).fillna(False)

    return result


# =====================================================================
# ESTABILIDADE TEMPORAL
# =====================================================================

def bootstrap_mean_ci(
    values: np.ndarray,
    *,
    reps: int,
    seed: int,
) -> tuple[float | None, float | None]:
    x = np.asarray(values, dtype=float)
    x = x[np.isfinite(x)]

    if len(x) < 2 or reps <= 0:
        return None, None

    rng = np.random.default_rng(seed)
    n = len(x)

    # Vetoriza por lotes para não usar memória excessiva.
    means = np.empty(reps, dtype=float)
    batch_size = min(500, reps)

    offset = 0
    while offset < reps:
        size = min(batch_size, reps - offset)
        indices = rng.integers(
            0,
            n,
            size=(size, n),
        )
        means[offset:offset + size] = x[indices].mean(axis=1)
        offset += size

    low, high = np.quantile(means, [0.025, 0.975])
    return float(low), float(high)


def aggregate_correlation_stability(
    correlations: pd.DataFrame,
    *,
    bootstrap_reps: int,
    bootstrap_seed: int,
) -> pd.DataFrame:
    if correlations.empty:
        return pd.DataFrame()

    rows: list[dict[str, Any]] = []

    for (
        symbol,
        feature,
        horizon_ms,
    ), group in correlations.groupby(
        ["symbol", "feature", "horizon_ms"],
        sort=False,
        dropna=False,
    ):
        for metric in ("pearson_corr", "spearman_corr"):
            values = pd.to_numeric(
                group[metric],
                errors="coerce",
            ).dropna()

            if len(values) == 0:
                continue

            ci_low, ci_high = bootstrap_mean_ci(
                values.to_numpy(dtype=float),
                reps=bootstrap_reps,
                seed=(
                    bootstrap_seed
                    + int(horizon_ms)
                    + abs(hash(str(symbol) + feature)) % 100_000
                ),
            )

            positive_pct = float((values > 0).mean() * 100.0)
            negative_pct = float((values < 0).mean() * 100.0)

            rows.append(
                {
                    "scope": "symbol_daily_distribution",
                    "symbol": symbol,
                    "hour": np.nan,
                    "feature": feature,
                    "feature_family": feature_family(feature),
                    "horizon_ms": horizon_ms,
                    "correlation_metric": metric,
                    "n_periods": int(len(values)),
                    "n_observations_total": int(
                        pd.to_numeric(
                            group["n"], errors="coerce"
                        ).fillna(0).sum()
                    ),
                    "mean_corr": float(values.mean()),
                    "median_corr": float(values.median()),
                    "std_corr": (
                        float(values.std(ddof=1))
                        if len(values) >= 2
                        else None
                    ),
                    "q25_corr": float(values.quantile(0.25)),
                    "q75_corr": float(values.quantile(0.75)),
                    "positive_periods_pct": positive_pct,
                    "negative_periods_pct": negative_pct,
                    "sign_consistency_pct": max(
                        positive_pct,
                        negative_pct,
                    ),
                    "bootstrap_mean_ci95_low": ci_low,
                    "bootstrap_mean_ci95_high": ci_high,
                }
            )

    return pd.DataFrame(rows)


def build_hourly_correlations(
    df: pd.DataFrame,
    features: Sequence[str],
    horizons_ms: Sequence[int],
    *,
    min_group_n: int,
    max_realized_multiple: float | None,
) -> pd.DataFrame:
    rows = []

    if "hour" not in df.columns:
        return pd.DataFrame()

    for (
        symbol,
        date,
        hour,
    ), group in df.groupby(
        ["symbol", "date", "hour"],
        sort=False,
        dropna=False,
    ):
        if pd.isna(hour):
            continue

        for horizon_ms in horizons_ms:
            ret_col = f"mid_return_{horizon_ms}ms_bps"
            if ret_col not in group.columns:
                continue

            valid = horizon_mask(
                group,
                horizon_ms,
                max_realized_multiple=max_realized_multiple,
            )
            gh = group[valid]

            for feature in features:
                if feature not in gh.columns:
                    continue

                corr, n = safe_corr(
                    gh[feature],
                    gh[ret_col],
                    method="pearson",
                    min_n=min_group_n,
                )

                if corr is None:
                    continue

                rows.append(
                    {
                        "symbol": symbol,
                        "date": date,
                        "hour": int(hour),
                        "feature": feature,
                        "horizon_ms": horizon_ms,
                        "n": n,
                        "pearson_corr": corr,
                    }
                )

    return pd.DataFrame(rows)


def aggregate_hourly_stability(
    hourly: pd.DataFrame,
    *,
    bootstrap_reps: int,
    bootstrap_seed: int,
) -> pd.DataFrame:
    if hourly.empty:
        return pd.DataFrame()

    rows = []

    for (
        symbol,
        hour,
        feature,
        horizon_ms,
    ), group in hourly.groupby(
        ["symbol", "hour", "feature", "horizon_ms"],
        sort=False,
        dropna=False,
    ):
        values = pd.to_numeric(
            group["pearson_corr"],
            errors="coerce",
        ).dropna()

        if len(values) == 0:
            continue

        ci_low, ci_high = bootstrap_mean_ci(
            values.to_numpy(dtype=float),
            reps=bootstrap_reps,
            seed=(
                bootstrap_seed
                + int(horizon_ms)
                + int(hour) * 100
                + abs(hash(str(symbol) + feature)) % 100_000
            ),
        )

        positive_pct = float((values > 0).mean() * 100.0)
        negative_pct = float((values < 0).mean() * 100.0)

        rows.append(
            {
                "scope": "symbol_hour_daily_distribution",
                "symbol": symbol,
                "hour": int(hour),
                "feature": feature,
                "feature_family": feature_family(feature),
                "horizon_ms": horizon_ms,
                "correlation_metric": "pearson_corr",
                "n_periods": int(len(values)),
                "n_observations_total": int(
                    pd.to_numeric(
                        group["n"], errors="coerce"
                    ).fillna(0).sum()
                ),
                "mean_corr": float(values.mean()),
                "median_corr": float(values.median()),
                "std_corr": (
                    float(values.std(ddof=1))
                    if len(values) >= 2
                    else None
                ),
                "q25_corr": float(values.quantile(0.25)),
                "q75_corr": float(values.quantile(0.75)),
                "positive_periods_pct": positive_pct,
                "negative_periods_pct": negative_pct,
                "sign_consistency_pct": max(
                    positive_pct,
                    negative_pct,
                ),
                "bootstrap_mean_ci95_low": ci_low,
                "bootstrap_mean_ci95_high": ci_high,
            }
        )

    return pd.DataFrame(rows)


def build_temporal_stability(
    df: pd.DataFrame,
    correlations: pd.DataFrame,
    features: Sequence[str],
    horizons_ms: Sequence[int],
    *,
    min_group_n: int,
    max_realized_multiple: float | None,
    bootstrap_reps: int,
    bootstrap_seed: int,
) -> pd.DataFrame:
    daily = aggregate_correlation_stability(
        correlations,
        bootstrap_reps=bootstrap_reps,
        bootstrap_seed=bootstrap_seed,
    )

    hourly_raw = build_hourly_correlations(
        df,
        features,
        horizons_ms,
        min_group_n=min_group_n,
        max_realized_multiple=max_realized_multiple,
    )

    hourly = aggregate_hourly_stability(
        hourly_raw,
        bootstrap_reps=bootstrap_reps,
        bootstrap_seed=bootstrap_seed,
    )

    frames = [x for x in (daily, hourly) if not x.empty]
    if not frames:
        return pd.DataFrame()

    return pd.concat(frames, ignore_index=True, sort=False)


# =====================================================================
# FEATURE CATALOG
# =====================================================================

def build_feature_catalog(
    df: pd.DataFrame,
    features: Sequence[str],
) -> pd.DataFrame:
    rows = []

    for feature in features:
        values = pd.to_numeric(
            df[feature],
            errors="coerce",
        )

        rows.append(
            {
                "feature": feature,
                "family": feature_family(feature),
                "non_null": int(values.notna().sum()),
                "non_null_pct": float(values.notna().mean() * 100.0),
                "mean": safe_mean(values),
                "std": safe_std(values),
                "median": safe_median(values),
                "q01": safe_quantile(values, 0.01),
                "q05": safe_quantile(values, 0.05),
                "q95": safe_quantile(values, 0.95),
                "q99": safe_quantile(values, 0.99),
                "min": (
                    float(values.min())
                    if values.notna().any()
                    else None
                ),
                "max": (
                    float(values.max())
                    if values.notna().any()
                    else None
                ),
            }
        )

    return pd.DataFrame(rows)


# =====================================================================
# SUMMARY
# =====================================================================

def top_stability_records(
    stability: pd.DataFrame,
    *,
    limit: int = 20,
) -> list[dict[str, Any]]:
    if stability.empty:
        return []

    sample = stability[
        stability["scope"] == "symbol_daily_distribution"
    ].copy()

    sample = sample[
        sample["correlation_metric"] == "pearson_corr"
    ]

    if sample.empty:
        return []

    sample["abs_median_corr"] = sample["median_corr"].abs()

    sample = sample.sort_values(
        [
            "sign_consistency_pct",
            "abs_median_corr",
            "n_periods",
        ],
        ascending=[False, False, False],
    ).head(limit)

    columns = [
        "symbol",
        "feature",
        "horizon_ms",
        "n_periods",
        "median_corr",
        "mean_corr",
        "positive_periods_pct",
        "sign_consistency_pct",
        "bootstrap_mean_ci95_low",
        "bootstrap_mean_ci95_high",
    ]

    return sample[columns].replace(
        {np.nan: None}
    ).to_dict(orient="records")


def dataframe_shape_dict(df: pd.DataFrame) -> dict[str, int]:
    return {
        "rows": int(len(df)),
        "columns": int(len(df.columns)),
    }


# =====================================================================
# PIPELINE
# =====================================================================

def run_stage3(args: argparse.Namespace) -> dict[str, Any]:
    dataset_root = Path(args.dataset).resolve()
    output_root = (
        Path(args.output).resolve()
        if args.output
        else dataset_root
    )

    paths = discover_datasets(dataset_root)

    # -------------------------------------------------------------
    # 1. Leitura principal
    # -------------------------------------------------------------
    print("[1/10] Lendo book_features_stage2...")
    features = read_parquet_files(paths.features)
    features = ensure_date_hour(features)
    validate_unique_keys(
        features,
        dataset_name="book_features_stage2",
    )

    print("[2/10] Lendo OFI...")
    ofi = read_parquet_files(paths.ofi)
    validate_unique_keys(ofi, dataset_name="ofi")

    print("[3/10] Unindo Stage 2 + OFI...")
    events = merge_stage2_and_ofi(features, ofi)

    # -------------------------------------------------------------
    # 2. Filtro analítico
    # -------------------------------------------------------------
    print("[4/10] Aplicando filtros de qualidade...")
    events, filter_report = apply_analysis_filter(
        events,
        allow_locked=args.allow_locked,
        continuous_only=args.continuous_only,
    )

    bad_targets = load_bad_cross_file_targets(paths.continuity)

    events = assign_segment_id(
        events,
        bad_cross_file_targets=bad_targets,
    )

    # -------------------------------------------------------------
    # 3. Book deltas agregados
    # -------------------------------------------------------------
    print("[5/10] Agregando book_deltas...")
    delta_agg = aggregate_book_deltas(paths.deltas)

    if not delta_agg.empty:
        events = events.merge(
            delta_agg,
            on=KEYS,
            how="left",
            validate="one_to_one",
        )

    # -------------------------------------------------------------
    # 4. Tick 1 s
    # -------------------------------------------------------------
    print("[6/10] Integrando tick_1s...")
    tick_1s = prepare_tick_1s(paths.tick_1s)
    events = merge_tick_1s(events, tick_1s)

    # -------------------------------------------------------------
    # 5. Features Stage 3
    # -------------------------------------------------------------
    print("[7/10] Gerando normalizações e janelas rolling...")
    events = add_normalized_ofi(events)

    z_sources = [
        c for c in (
            "ofi_best_level",
            "ofi_l2_k1",
            "ofi_l2_k3",
            "ofi_l2_k5",
            "signed_volume_1s",
            "net_liquidity_pressure_total",
        )
        if c in events.columns
    ]

    events = add_expanding_zscores(
        events,
        z_sources,
        min_periods=args.zscore_min_periods,
    )

    events = add_rolling_features(
        events,
        windows_ms=ROLLING_WINDOWS_MS,
    )

    events = ensure_date_hour(events)

    # -------------------------------------------------------------
    # 6. Seleção de features
    # -------------------------------------------------------------
    requested_features = parse_csv_list(args.features)
    available = candidate_features(events)

    if requested_features is None:
        features_for_stats = available
    else:
        missing_requested = [
            f for f in requested_features
            if f not in events.columns
        ]
        if missing_requested:
            print(
                "AVISO: features solicitadas ausentes: "
                + ", ".join(missing_requested),
                file=sys.stderr,
            )
        features_for_stats = [
            f for f in requested_features
            if f in events.columns
        ]

    if not features_for_stats:
        raise RuntimeError(
            "Nenhuma feature numérica disponível para a Stage 3."
        )

    # Remove datas desconhecidas da inferência por símbolo-dia,
    # preservando a contagem no summary.
    unknown_date_rows = int(events["date"].isna().sum())
    analysis = events[events["date"].notna()].copy()

    # -------------------------------------------------------------
    # 7. Quatro produtos estatísticos
    # -------------------------------------------------------------
    print("[8/10] Correlações por ativo-dia...")
    correlations = build_correlations(
        analysis,
        features_for_stats,
        HORIZONS_MS,
        min_group_n=args.min_group_n,
        max_realized_multiple=args.max_realized_multiple,
    )

    print("[9/10] Quantis e regressões HAC...")
    quantiles = build_quantiles(
        analysis,
        features_for_stats,
        HORIZONS_MS,
        q=args.quantiles,
        min_group_n=args.min_group_n,
        max_realized_multiple=args.max_realized_multiple,
    )

    regressions = build_regressions(
        analysis,
        features_for_stats,
        HORIZONS_MS,
        min_group_n=args.min_group_n,
        max_realized_multiple=args.max_realized_multiple,
    )

    print("[10/10] Estabilidade temporal e bootstrap...")
    stability = build_temporal_stability(
        analysis,
        correlations,
        features_for_stats,
        HORIZONS_MS,
        min_group_n=args.min_group_n,
        max_realized_multiple=args.max_realized_multiple,
        bootstrap_reps=args.bootstrap_reps,
        bootstrap_seed=args.bootstrap_seed,
    )

    # -------------------------------------------------------------
    # 8. Escrita
    # -------------------------------------------------------------
    statistics_root = output_root / "statistics"

    correlation_path = (
        statistics_root
        / "correlations"
        / "correlations_by_symbol_day.parquet"
    )
    quantile_path = (
        statistics_root
        / "quantiles"
        / "feature_quantiles.parquet"
    )
    regression_path = (
        statistics_root
        / "regressions"
        / "regression_results.parquet"
    )
    stability_path = (
        statistics_root
        / "stability"
        / "temporal_stability.parquet"
    )

    write_parquet(correlations, correlation_path)
    write_parquet(quantiles, quantile_path)
    write_parquet(regressions, regression_path)
    write_parquet(stability, stability_path)

    # -------------------------------------------------------------
    # 9. Relatórios
    # -------------------------------------------------------------
    reports = output_root / "reports"
    reports.mkdir(parents=True, exist_ok=True)

    feature_catalog = build_feature_catalog(
        analysis,
        features_for_stats,
    )
    feature_catalog.to_csv(
        reports / "stage3_feature_catalog.csv",
        index=False,
    )

    summary: dict[str, Any] = {
        "stage": "Projeto Ticks Stage 3 — Estatística",
        "methodology_status": (
            "inferência preliminar por ativo-dia; "
            "não representa validação econômica"
        ),
        "inputs": {
            "dataset_root": str(dataset_root),
            "book_features_stage2_files": len(paths.features),
            "ofi_files": len(paths.ofi),
            "book_delta_files": len(paths.deltas),
            "tick_1s_files": len(paths.tick_1s),
            "cross_file_continuity_used": paths.continuity is not None,
        },
        "filter": {
            "input_rows": filter_report.input_rows,
            "after_book_event": filter_report.after_book_event,
            "after_book_valid": filter_report.after_book_valid,
            "after_crossed": filter_report.after_crossed,
            "after_locked": filter_report.after_locked,
            "after_mid": filter_report.after_mid,
            "after_market_phase": filter_report.after_market_phase,
            "final_rows": filter_report.final_rows,
            "continuous_filter_requested": bool(args.continuous_only),
            "continuous_filter_applied": (
                filter_report.continuous_filter_applied
            ),
            "allow_locked": bool(args.allow_locked),
            "unknown_date_rows_excluded_from_symbol_day_stats": (
                unknown_date_rows
            ),
        },
        "sample": {
            "analysis_rows": int(len(analysis)),
            "symbols": sorted(
                analysis["symbol"]
                .dropna()
                .astype(str)
                .unique()
                .tolist()
            ),
            "n_symbols": int(
                analysis["symbol"].nunique(dropna=True)
            ),
            "n_dates": int(
                analysis["date"].nunique(dropna=True)
            ),
            "n_symbol_dates": int(
                analysis[
                    ["symbol", "date"]
                ].drop_duplicates().shape[0]
            ),
            "n_sessions": int(
                analysis[
                    ["symbol", "session_id"]
                ].drop_duplicates().shape[0]
            ),
            "n_segments": int(
                analysis[
                    ["symbol", "session_id", "segment_id"]
                ].drop_duplicates().shape[0]
            ),
        },
        "features": {
            "count": len(features_for_stats),
            "names": features_for_stats,
            "rolling_windows_ms": list(ROLLING_WINDOWS_MS),
            "horizons_ms": list(HORIZONS_MS),
            "zscore_min_periods": args.zscore_min_periods,
        },
        "statistical_design": {
            "primary_group": "symbol x date",
            "correlations": ["Pearson", "Spearman"],
            "quantiles": args.quantiles,
            "regression": "OLS with HAC/Newey-West covariance",
            "multiple_testing": "Benjamini-Hochberg FDR",
            "stability": (
                "distribution of daily/hourly correlations "
                "with cluster bootstrap by day"
            ),
            "bootstrap_reps": args.bootstrap_reps,
            "bootstrap_seed": args.bootstrap_seed,
            "min_group_n": args.min_group_n,
            "max_realized_horizon_multiple": (
                args.max_realized_multiple
            ),
        },
        "outputs": {
            "correlations": {
                **dataframe_shape_dict(correlations),
                "path": str(correlation_path),
            },
            "quantiles": {
                **dataframe_shape_dict(quantiles),
                "path": str(quantile_path),
            },
            "regressions": {
                **dataframe_shape_dict(regressions),
                "path": str(regression_path),
            },
            "stability": {
                **dataframe_shape_dict(stability),
                "path": str(stability_path),
            },
        },
        "data_availability": {
            "book_deltas_used": not delta_agg.empty,
            "tick_1s_used": not tick_1s.empty,
        },
        "top_stable_associations": top_stability_records(
            stability,
            limit=20,
        ),
        "interpretation_constraints": [
            (
                "correlação não implica causalidade nem "
                "rentabilidade econômica"
            ),
            (
                "HAC reduz problemas de autocorrelação/heterocedasticidade "
                "mas não substitui desenho experimental"
            ),
            (
                "bootstrap é executado sobre estatísticas diárias, "
                "preservando dependência intra-dia"
            ),
            (
                "REMOVE representa remoção observada de liquidez, "
                "não cancelamento individual identificado"
            ),
            (
                "OFI L2 é proxy baseado em deltas de liquidez "
                "e não é declarado equivalente ao MLOFI canônico"
            ),
            (
                "retornos usam o primeiro estado observado em ou após "
                "o horizonte solicitado"
            ),
        ],
    }

    json_path = reports / "stage3_summary.json"
    with json_path.open("w", encoding="utf-8") as f:
        json.dump(
            summary,
            f,
            ensure_ascii=False,
            indent=2,
            default=str,
        )

    pd.json_normalize(summary, sep=".").to_csv(
        reports / "stage3_summary.csv",
        index=False,
    )

    return summary


# =====================================================================
# CLI
# =====================================================================

def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Projeto Ticks — Stage 3 estatística: "
            "correlações, quantis, regressões HAC e estabilidade."
        )
    )

    parser.add_argument(
        "--dataset",
        required=True,
        type=Path,
        help=(
            "Diretório raiz contendo derived/book_features_stage2, "
            "derived/ofi, derived/book_deltas e derived/tick_1s."
        ),
    )

    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help=(
            "Diretório de saída. Por padrão, usa o próprio --dataset."
        ),
    )

    parser.add_argument(
        "--features",
        type=str,
        default=None,
        help=(
            "Lista opcional separada por vírgulas. "
            "Se omitida, usa o catálogo padrão disponível."
        ),
    )

    parser.add_argument(
        "--quantiles",
        type=int,
        default=DEFAULT_QUANTILES,
        help=f"Número de quantis. Padrão: {DEFAULT_QUANTILES}.",
    )

    parser.add_argument(
        "--min-group-n",
        type=int,
        default=DEFAULT_MIN_GROUP_N,
        help=(
            "Mínimo de observações válidas por símbolo-dia/horizonte. "
            f"Padrão: {DEFAULT_MIN_GROUP_N}."
        ),
    )

    parser.add_argument(
        "--max-realized-multiple",
        type=float,
        default=5.0,
        help=(
            "Aceita target somente quando realized_horizon <= "
            "horizonte * valor. Use 0 para desabilitar. Padrão: 5."
        ),
    )

    parser.add_argument(
        "--allow-locked",
        action="store_true",
        help=(
            "Mantém books com spread zero. "
            "Por padrão, locked books são excluídos."
        ),
    )

    parser.add_argument(
        "--continuous-only",
        action="store_true",
        help=(
            "Se existir coluna market_phase, mantém apenas CONTINUOUS. "
            "Se a coluna não existir, não inventa a fase."
        ),
    )

    parser.add_argument(
        "--zscore-min-periods",
        type=int,
        default=50,
        help=(
            "Mínimo de eventos no z-score causal expanding. Padrão: 50."
        ),
    )

    parser.add_argument(
        "--bootstrap-reps",
        type=int,
        default=DEFAULT_BOOTSTRAP_REPS,
        help=(
            "Reamostragens para IC de estabilidade. "
            f"Padrão: {DEFAULT_BOOTSTRAP_REPS}."
        ),
    )

    parser.add_argument(
        "--bootstrap-seed",
        type=int,
        default=DEFAULT_BOOTSTRAP_SEED,
        help=(
            "Seed do bootstrap. "
            f"Padrão: {DEFAULT_BOOTSTRAP_SEED}."
        ),
    )

    return parser


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()

    if args.quantiles < 2:
        parser.error("--quantiles deve ser >= 2.")

    if args.min_group_n < 20:
        parser.error("--min-group-n deve ser >= 20.")

    if args.bootstrap_reps < 0:
        parser.error("--bootstrap-reps deve ser >= 0.")

    if args.zscore_min_periods < 2:
        parser.error("--zscore-min-periods deve ser >= 2.")

    if not math.isfinite(args.max_realized_multiple):
        parser.error("--max-realized-multiple deve ser finito.")

    if (
        args.max_realized_multiple is not None
        and args.max_realized_multiple <= 0
    ):
        args.max_realized_multiple = None

    summary = run_stage3(args)

    print()
    print("=" * 78)
    print("PROJETO TICKS — STAGE 3 ESTATÍSTICA CONCLUÍDA")
    print("=" * 78)
    print(
        f"Eventos analisados : "
        f"{summary['sample']['analysis_rows']:,}"
    )
    print(
        f"Ativos             : "
        f"{summary['sample']['n_symbols']}"
    )
    print(
        f"Dias               : "
        f"{summary['sample']['n_dates']}"
    )
    print(
        f"Ativo-dias         : "
        f"{summary['sample']['n_symbol_dates']}"
    )
    print(
        f"Segmentos          : "
        f"{summary['sample']['n_segments']}"
    )
    print(
        f"Features           : "
        f"{summary['features']['count']}"
    )
    print(
        f"Correlações        : "
        f"{summary['outputs']['correlations']['rows']:,} linhas"
    )
    print(
        f"Quantis            : "
        f"{summary['outputs']['quantiles']['rows']:,} linhas"
    )
    print(
        f"Regressões         : "
        f"{summary['outputs']['regressions']['rows']:,} linhas"
    )
    print(
        f"Estabilidade       : "
        f"{summary['outputs']['stability']['rows']:,} linhas"
    )
    print("=" * 78)


if __name__ == "__main__":
    main()

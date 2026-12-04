#!/usr/bin/env python3
"""
qbr_memory_engine.py
Complete Drop-In Out-of-Core Columnar Spooling & Streaming Aggregation Engine for QBR_Automate.

Place this file at:
  /CTM_backend/scripts/QBR_Automate/backend/api/qbr_memory_engine.py

Provides:
  1. ipv4_series_to_uint32 / uint32_to_ipv4_str
  2. CertifiedTopKAccumulator
  3. SchemaAutoProfiler
  4. QBRSpoolProxy
  5. ColumnarSpoolWriter
  6. StreamingAPIMixin (with iter_paginated_pages, fetch_paginated_to_spool,
     fetch_graphql_to_spool, and drop_disk_cache_if_exists)
"""

import gc
import os
import re
import time
import zlib
import pickle
import shutil
import struct
import hashlib
import logging
import tempfile
from pathlib import Path
from collections import Counter
from typing import Any, Callable, Dict, Iterable, Iterator, List, Optional, Tuple, Union

import numpy as np
import pandas as pd
from tqdm import tqdm

logger = logging.getLogger(__name__)

IPV4_REGEX = re.compile(r"^(?:\d{1,3}\.){3}\d{1,3}$")
MAGIC_HEADER = b"QBRS0004"


def ipv4_series_to_uint32(s: pd.Series) -> np.ndarray:
    """Vectorized conversion of dotted-quad IPv4 strings to 4-byte uint32 integers."""
    u_vals, inv = pd.factorize(s, sort=False)
    if len(u_vals) == 0:
        return np.zeros(len(s), dtype=np.uint32)
    parts = pd.Series(u_vals).astype(str).str.split(".", expand=True)
    if parts.shape[1] != 4:
        return np.zeros(len(s), dtype=np.uint32)
    p0 = pd.to_numeric(parts[0], errors="coerce").fillna(0).astype(np.uint32).to_numpy()
    p1 = pd.to_numeric(parts[1], errors="coerce").fillna(0).astype(np.uint32).to_numpy()
    p2 = pd.to_numeric(parts[2], errors="coerce").fillna(0).astype(np.uint32).to_numpy()
    p3 = pd.to_numeric(parts[3], errors="coerce").fillna(0).astype(np.uint32).to_numpy()
    u_packed = (p0 << 24) | (p1 << 16) | (p2 << 8) | p3
    out = np.zeros(len(s), dtype=np.uint32)
    valid = inv >= 0
    out[valid] = u_packed[inv[valid]]
    return out


def uint32_to_ipv4_str(val: int) -> str:
    """Format a 4-byte uint32 integer back into a dotted-quad IPv4 string."""
    val = int(val)
    return f"{(val >> 24) & 0xFF}.{(val >> 16) & 0xFF}.{(val >> 8) & 0xFF}.{val & 0xFF}"


class CertifiedTopKAccumulator:
    """
    Mergeable Space-Saving / Heavy-Hitter Sketch with guaranteed lower/upper bound certification.
    """

    def __init__(self, k_target: int = 25, capacity: int = 2500):
        self.k_target = k_target
        self.capacity = capacity
        self.counts: Counter = Counter()
        self.missed_base: Dict[Any, int] = {}
        self.global_untracked: int = 0

    def merge_partition_sketch(self, part_counts: Dict[Any, int], part_untracked_max: int) -> None:
        for k, v in part_counts.items():
            if k not in self.counts:
                self.missed_base[k] = self.global_untracked
            self.counts[k] += int(v)
        self.global_untracked += int(part_untracked_max)

        if len(self.counts) > self.capacity:
            top_items = self.counts.most_common(self.capacity)
            min_kept_count = top_items[-1][1]
            kept_dict = dict(top_items)
            self.counts = Counter(kept_dict)
            self.missed_base = {k: self.missed_base[k] for k in kept_dict}
            self.global_untracked = max(self.global_untracked, min_kept_count)

    def update_from_series(self, s: pd.Series) -> None:
        vc = s.value_counts(dropna=True)
        if len(vc) <= self.capacity:
            part_dict = dict(zip(vc.index.tolist(), vc.values.tolist()))
            untracked_max = 0
        else:
            top_vc = vc.iloc[:self.capacity]
            untracked_max = int(vc.iloc[self.capacity])
            part_dict = dict(zip(top_vc.index.tolist(), top_vc.values.tolist()))
        self.merge_partition_sketch(part_dict, untracked_max)

    def get_certified_top_k(self, k: Optional[int] = None) -> Tuple[List[Tuple[Any, int]], bool, int]:
        target = k or self.k_target
        top_all = self.counts.most_common(target + 1)
        top_k = top_all[:target]
        if not top_k:
            return [], True, 0
        kth_lb = top_k[-1][1]
        runner_up_ub = self.global_untracked
        if len(top_all) > target:
            rk, rc = top_all[target]
            runner_up_ub = max(runner_up_ub, rc + self.missed_base.get(rk, 0))
        is_certified = kth_lb >= runner_up_ub
        max_err = max((self.missed_base.get(k, 0) for k, _ in top_k), default=0)
        return top_k, is_certified, max_err


class SchemaAutoProfiler:
    """
    Zero-config schema profiler that inspects a pilot sample of records and determines
    optimal binary/categorical packing and byte-budgeted chunk size.
    """

    def __init__(self, required_cols: Optional[List[str]] = None, max_chunk_mb: float = 16.0):
        self.required_cols = required_cols
        self.max_chunk_mb = max_chunk_mb
        self.col_types: Dict[str, str] = {}
        self.adaptive_chunk_rows: int = 25_000
        self.is_fitted: bool = False

    def fit(self, sample_df: pd.DataFrame) -> "SchemaAutoProfiler":
        cols = [c for c in sample_df.columns if (self.required_cols is None or c in self.required_cols)]
        if not cols:
            cols = list(sample_df.columns)

        sub_df = sample_df[cols]
        raw_bytes_per_row = max(sub_df.memory_usage(deep=True).sum() / max(len(sub_df), 1), 1.0)

        for col in cols:
            s = sub_df[col]
            non_null = s.dropna()
            nunique = non_null.nunique()
            card_ratio = nunique / max(len(non_null), 1)

            if pd.api.types.is_bool_dtype(s):
                self.col_types[col] = "bool"
            elif pd.api.types.is_integer_dtype(s):
                c_min, c_max = (int(non_null.min()), int(non_null.max())) if len(non_null) else (0, 0)
                if 0 <= c_min and c_max <= 65535:
                    self.col_types[col] = "uint16"
                elif -2147483648 <= c_min and c_max <= 2147483647:
                    self.col_types[col] = "int32"
                else:
                    self.col_types[col] = "int64"
            elif pd.api.types.is_float_dtype(s):
                self.col_types[col] = "float32"
            else:
                sample_strs = non_null.astype(str).head(64)
                if len(sample_strs) > 0 and sample_strs.map(lambda x: bool(IPV4_REGEX.match(x))).mean() >= 0.9:
                    self.col_types[col] = "ipv4_uint32"
                else:
                    is_ts = False
                    if len(sample_strs) > 0 and any(ch in sample_strs.iloc[0] for ch in ("-", "/", "T", ":")):
                        try:
                            pd.to_datetime(sample_strs, errors="raise", format="mixed")
                            is_ts = True
                        except Exception:
                            is_ts = False
                    if is_ts:
                        self.col_types[col] = "epoch_int64"
                    elif nunique <= 127 and (card_ratio <= 0.25 or len(non_null) >= 100):
                        self.col_types[col] = "cat_int8"
                    elif nunique <= 16384 and card_ratio <= 0.60:
                        self.col_types[col] = "cat_int16"
                    else:
                        self.col_types[col] = "str"

        target_rows = int((self.max_chunk_mb * (1024 ** 2)) / raw_bytes_per_row)
        self.adaptive_chunk_rows = max(2_500, min(target_rows, 100_000))
        self.is_fitted = True
        return self

    def transform_chunk(self, raw_df: pd.DataFrame) -> pd.DataFrame:
        if not self.is_fitted:
            self.fit(raw_df.head(1000))
        cols = [c for c in self.col_types if c in raw_df.columns]
        out = pd.DataFrame(index=raw_df.index)
        for col in cols:
            kind = self.col_types[col]
            s = raw_df[col]
            if kind == "bool":
                out[col] = s.fillna(False).astype(bool)
            elif kind == "uint16":
                out[col] = pd.to_numeric(s, errors="coerce").fillna(0).astype(np.uint16)
            elif kind == "int32":
                out[col] = pd.to_numeric(s, errors="coerce").fillna(0).astype(np.int32)
            elif kind == "int64":
                out[col] = pd.to_numeric(s, errors="coerce").fillna(0).astype(np.int64)
            elif kind == "float32":
                out[col] = pd.to_numeric(s, errors="coerce").fillna(0.0).astype(np.float32)
            elif kind == "ipv4_uint32":
                out[col] = ipv4_series_to_uint32(s)
            elif kind == "epoch_int64":
                out[col] = (pd.to_datetime(s, errors="coerce", cache=True).fillna(pd.Timestamp(0)).astype("int64") // 10**9).astype(np.int64)
            elif kind in ("cat_int8", "cat_int16"):
                out[col] = s.astype("category")
            else:
                out[col] = s
        return out


def _encode_column_series(s: pd.Series, col_kind: str) -> bytes:
    if s.dtype.name == "category" or col_kind in ("cat_int8", "cat_int16"):
        cat = s if s.dtype.name == "category" else s.astype("category")
        code_dtype = np.int8 if len(cat.cat.categories) <= 127 else np.int16
        payload = {
            "type": "cat",
            "col_kind": col_kind,
            "code_dtype": str(np.dtype(code_dtype)),
            "categories": cat.cat.categories.tolist(),
            "codes": cat.cat.codes.to_numpy(dtype=code_dtype).tobytes(),
        }
    elif np.issubdtype(s.dtype, np.number) or s.dtype == bool:
        payload = {
            "type": "num",
            "col_kind": col_kind,
            "dtype": str(s.dtype),
            "data": s.to_numpy().tobytes(),
        }
    else:
        payload = {
            "type": "str",
            "col_kind": col_kind,
            "data": pickle.dumps(s.to_numpy(), protocol=pickle.HIGHEST_PROTOCOL),
        }
    return zlib.compress(pickle.dumps(payload, protocol=pickle.HIGHEST_PROTOCOL), level=1)


def _decode_column_blob(blob: bytes) -> Tuple[Any, str]:
    payload = pickle.loads(zlib.decompress(blob))
    col_kind = payload.get("col_kind", "str")
    if payload["type"] == "cat":
        c_dtype = np.dtype(payload.get("code_dtype", "int8"))
        codes = np.frombuffer(payload["codes"], dtype=c_dtype)
        return pd.Categorical.from_codes(codes, categories=payload["categories"]), col_kind
    elif payload["type"] == "num":
        return np.frombuffer(payload["data"], dtype=np.dtype(payload["dtype"])), col_kind
    else:
        return pickle.loads(payload["data"]), col_kind


class QBRSpoolProxy:
    """
    Lightweight (<1 KB RAM) Out-of-Core Data Proxy passed into `BaseSlideGenerator.update_slide(prs, data)`.
    """

    def __init__(
        self,
        spool_dir: Union[str, Path],
        profiler: Optional[SchemaAutoProfiler] = None,
        auto_cleanup: bool = False,
    ):
        self.spool_dir = Path(spool_dir)
        self.profiler = profiler or SchemaAutoProfiler()
        self.auto_cleanup = auto_cleanup
        self.part_files: List[Path] = []
        self.total_rows: int = 0
        self.columns: List[str] = []
        self.col_kinds: Dict[str, str] = {}
        self.refresh_metadata()

    def refresh_metadata(self) -> None:
        self.part_files = sorted(self.spool_dir.glob("part_*.parquet"))
        total = 0
        for pf in self.part_files:
            footer = self._read_footer(pf)
            total += footer["rows"]
            if not self.columns:
                self.columns = list(footer["index"].keys())
                self.col_kinds = footer.get("col_kinds", {})
        self.total_rows = total

    @staticmethod
    def _read_footer(part_path: Path) -> Dict[str, Any]:
        with open(part_path, "rb") as f:
            f.seek(-8, os.SEEK_END)
            footer_len = struct.unpack("<Q", f.read(8))[0]
            f.seek(-(8 + footer_len), os.SEEK_END)
            return pickle.loads(zlib.decompress(f.read(footer_len)))

    def _read_projected_partition(
        self,
        part_path: Path,
        cols: List[str],
        col_filters: Optional[Dict[str, Any]] = None,
    ) -> pd.DataFrame:
        footer = self._read_footer(part_path)
        col_index = footer["index"]
        n_rows = footer["rows"]
        mask = np.ones(n_rows, dtype=bool)
        loaded: Dict[str, Any] = {}

        with open(part_path, "rb") as f:
            if col_filters:
                for f_col, f_val in col_filters.items():
                    if f_col not in col_index:
                        continue
                    off, ln = col_index[f_col]
                    f.seek(off, os.SEEK_SET)
                    arr, kind = _decode_column_blob(f.read(ln))
                    loaded[f_col] = arr
                    if kind == "ipv4_uint32" and isinstance(f_val, str):
                        f_val = int(ipv4_series_to_uint32(pd.Series([f_val]))[0])
                    if callable(f_val):
                        mask &= np.asarray(f_val(pd.Series(arr)), dtype=bool)
                    elif isinstance(f_val, (list, tuple, set)):
                        mask &= pd.Series(arr).isin(f_val).to_numpy()
                    else:
                        mask &= (np.asarray(arr) == f_val)
                    if not mask.any():
                        return pd.DataFrame(columns=cols)

            for c in cols:
                if c not in loaded and c in col_index:
                    off, ln = col_index[c]
                    f.seek(off, os.SEEK_SET)
                    arr, _ = _decode_column_blob(f.read(ln))
                    loaded[c] = arr

        if col_filters:
            return pd.DataFrame({c: loaded[c][mask] for c in cols if c in loaded})
        return pd.DataFrame({c: loaded[c] for c in cols if c in loaded})

    def _format_display_value(self, col: str, val: Any) -> Any:
        kind = self.col_kinds.get(col) or self.profiler.col_types.get(col, "str")
        if kind == "ipv4_uint32" and isinstance(val, (int, np.integer)):
            return uint32_to_ipv4_str(int(val))
        if kind == "epoch_int64" and isinstance(val, (int, np.integer)):
            return pd.to_datetime(int(val), unit="s").strftime("%Y-%m-%d %H:%M:%S")
        return val

    def to_kpi_scalar(
        self,
        col: Optional[str] = None,
        agg: str = "count",
        col_filters: Optional[Dict[str, Any]] = None,
        decimals: int = 2,
    ) -> Union[int, float]:
        if agg == "count" and not col_filters:
            return self.total_rows

        total_cnt = 0
        total_sum = 0.0
        cur_min = None
        cur_max = None
        needed = [col] if col else ([next(iter(col_filters.keys()))] if col_filters else [self.columns[0]])

        for pf in self.part_files:
            if not col_filters and col:
                footer = self._read_footer(pf)
                num_roll = footer.get("rollup", {}).get("numeric", {}).get(col)
                if num_roll:
                    total_cnt += num_roll["count"]
                    total_sum += num_roll["sum"]
                    cur_min = num_roll["min"] if cur_min is None else min(cur_min, num_roll["min"])
                    cur_max = num_roll["max"] if cur_max is None else max(cur_max, num_roll["max"])
                    continue

            df_p = self._read_projected_partition(pf, needed, col_filters)
            if df_p.empty:
                continue
            total_cnt += len(df_p)
            if col and agg in ("sum", "mean", "avg", "min", "max"):
                s = df_p[col].dropna()
                if len(s):
                    total_sum += float(s.sum())
                    p_min, p_max = float(s.min()), float(s.max())
                    cur_min = p_min if cur_min is None else min(cur_min, p_min)
                    cur_max = p_max if cur_max is None else max(cur_max, p_max)
            del df_p

        if agg == "count":
            return total_cnt
        if agg == "sum":
            return round(total_sum, decimals)
        if agg in ("mean", "avg"):
            return round(total_sum / total_cnt, decimals) if total_cnt > 0 else 0.0
        if agg == "min":
            return round(cur_min, decimals) if cur_min is not None else 0.0
        if agg == "max":
            return round(cur_max, decimals) if cur_max is not None else 0.0
        raise ValueError(f"Unsupported aggregation: {agg}")

    def to_pie_or_donut_data(
        self,
        group_col: str,
        value_col: Optional[str] = None,
        agg: str = "count",
        top_n: Optional[int] = None,
        other_label: str = "Other",
        col_filters: Optional[Dict[str, Any]] = None,
    ) -> Tuple[List[str], List[float]]:
        acc = CertifiedTopKAccumulator(k_target=top_n or 200, capacity=2500)
        sum_counter: Counter = Counter()
        count_counter: Counter = Counter()

        needed = [group_col] + ([value_col] if value_col else [])
        for pf in self.part_files:
            if not col_filters and agg == "count":
                footer = self._read_footer(pf)
                sketch_info = footer.get("rollup", {}).get("sketches", {}).get(group_col)
                if sketch_info:
                    acc.merge_partition_sketch(sketch_info["counts"], sketch_info["untracked_max"])
                    continue

            df_p = self._read_projected_partition(pf, needed, col_filters)
            if df_p.empty:
                continue
            if agg == "count":
                acc.update_from_series(df_p[group_col])
            else:
                grp = df_p.groupby(group_col, observed=True)[value_col].agg(["count", "sum"])
                for k, row in grp.iterrows():
                    sum_counter[k] += float(row["sum"])
                    count_counter[k] += int(row["count"])
            del df_p

        if agg == "count":
            items, _, _ = acc.get_certified_top_k(k=len(acc.counts) if not top_n else len(acc.counts))
            pairs = [(str(self._format_display_value(group_col, k)), float(v)) for k, v in items]
        elif agg == "sum":
            pairs = [(str(self._format_display_value(group_col, k)), float(v)) for k, v in sum_counter.most_common()]
        elif agg in ("mean", "avg"):
            avg_items = [
                (str(self._format_display_value(group_col, k)), round(sum_counter[k] / count_counter[k], 2))
                for k in sum_counter if count_counter[k] > 0
            ]
            pairs = sorted(avg_items, key=lambda x: x[1], reverse=True)
        else:
            raise ValueError(f"Unsupported agg: {agg}")

        if top_n and len(pairs) > top_n:
            head = pairs[:top_n]
            tail_sum = sum(v for _, v in pairs[top_n:])
            if tail_sum > 0 and agg in ("count", "sum"):
                head.append((other_label, float(tail_sum)))
            pairs = head

        categories = [k for k, _ in pairs]
        values = [v for _, v in pairs]
        return categories, values

    def to_bar_or_line_data(
        self,
        category_col: str,
        series_col: Optional[str] = None,
        value_col: Optional[str] = None,
        agg: str = "count",
        top_categories: Optional[int] = None,
        category_order: Optional[List[str]] = None,
        col_filters: Optional[Dict[str, Any]] = None,
    ) -> Tuple[List[str], Dict[str, List[float]]]:
        if series_col is None:
            cats, vals = self.to_pie_or_donut_data(
                group_col=category_col,
                value_col=value_col,
                agg=agg,
                top_n=top_categories,
                other_label="Other",
                col_filters=col_filters,
            )
            return cats, {category_col: vals}

        needed = [category_col, series_col] + ([value_col] if value_col else [])
        partials = []
        for pf in self.part_files:
            df_p = self._read_projected_partition(pf, needed, col_filters)
            if df_p.empty:
                continue
            if agg == "count":
                p = df_p.groupby([category_col, series_col], observed=True).size().reset_index(name="val_sum")
                p["val_cnt"] = p["val_sum"]
            else:
                p = (
                    df_p.groupby([category_col, series_col], observed=True)[value_col]
                    .agg(val_cnt="count", val_sum="sum")
                    .reset_index()
                )
            partials.append(p)
            del df_p

        if not partials:
            return [], {}

        combined = (
            pd.concat(partials, ignore_index=True)
            .groupby([category_col, series_col], observed=True)
            .agg(val_cnt=("val_cnt", "sum"), val_sum=("val_sum", "sum"))
            .reset_index()
        )
        if agg in ("mean", "avg"):
            combined["metric"] = (combined["val_sum"] / combined["val_cnt"]).round(2)
        else:
            combined["metric"] = combined["val_sum"].astype(float)

        combined[category_col] = combined[category_col].map(lambda x: str(self._format_display_value(category_col, x)))
        combined[series_col] = combined[series_col].map(lambda x: str(self._format_display_value(series_col, x)))

        if category_order:
            categories = [str(c) for c in category_order]
        else:
            cat_totals = combined.groupby(category_col, observed=True)["metric"].sum().sort_values(ascending=False)
            if top_categories:
                cat_totals = cat_totals.head(top_categories)
            categories = [str(c) for c in cat_totals.index.tolist()]

        pivot = combined.pivot_table(
            index=category_col, columns=series_col, values="metric", aggfunc="sum", fill_value=0.0
        )
        pivot = pivot.reindex(categories, fill_value=0.0)
        series_data: Dict[str, List[float]] = {
            str(s_name): [float(x) for x in pivot[s_name].tolist()]
            for s_name in pivot.columns
        }
        return categories, series_data

    def to_table_data(
        self,
        group_cols: List[str],
        headers: Optional[List[str]] = None,
        k: int = 15,
        value_col: Optional[str] = None,
        agg: str = "count",
        col_filters: Optional[Dict[str, Any]] = None,
        include_header: bool = True,
    ) -> List[List[Any]]:
        if len(group_cols) == 1 and agg == "count":
            gcol = group_cols[0]
            acc = CertifiedTopKAccumulator(k_target=k, capacity=2500)
            for pf in self.part_files:
                if not col_filters:
                    footer = self._read_footer(pf)
                    sketch_info = footer.get("rollup", {}).get("sketches", {}).get(gcol)
                    if sketch_info:
                        acc.merge_partition_sketch(sketch_info["counts"], sketch_info["untracked_max"])
                        continue
                df_p = self._read_projected_partition(pf, [gcol], col_filters)
                if not df_p.empty:
                    acc.update_from_series(df_p[gcol])
                del df_p

            top_items, _, _ = acc.get_certified_top_k(k=k)
            rows = [[self._format_display_value(gcol, key), int(cnt)] for key, cnt in top_items]
            hdr = headers or [gcol, "Count"]
            return ([hdr] + rows) if include_header else rows

        needed = list(group_cols) + ([value_col] if value_col and value_col not in group_cols else [])
        partials = []
        for pf in self.part_files:
            df_p = self._read_projected_partition(pf, needed, col_filters)
            if df_p.empty:
                continue
            if agg == "count":
                p = df_p.groupby(group_cols, observed=True).size().reset_index(name="val_sum")
                p["val_cnt"] = p["val_sum"]
            else:
                p = (
                    df_p.groupby(group_cols, observed=True)[value_col]
                    .agg(val_cnt="count", val_sum="sum")
                    .reset_index()
                )
            partials.append(p)
            del df_p

        if not partials:
            hdr = headers or (list(group_cols) + [agg.capitalize()])
            return [hdr] if include_header else []

        combined = (
            pd.concat(partials, ignore_index=True)
            .groupby(group_cols, observed=True)
            .agg(val_cnt=("val_cnt", "sum"), val_sum=("val_sum", "sum"))
            .reset_index()
        )
        if agg in ("mean", "avg"):
            combined["metric"] = (combined["val_sum"] / combined["val_cnt"]).round(2)
        elif agg == "count":
            combined["metric"] = combined["val_cnt"].astype(int)
        else:
            combined["metric"] = combined["val_sum"].round(2)

        combined = combined.sort_values("metric", ascending=False).head(k)
        rows = []
        for _, r in combined.iterrows():
            row_vals = [self._format_display_value(c, r[c]) for c in group_cols] + [r["metric"]]
            rows.append(row_vals)
        hdr = headers or (list(group_cols) + [agg.capitalize()])
        return ([hdr] + rows) if include_header else rows

    def __len__(self) -> int:
        return self.total_rows

    def __bool__(self) -> bool:
        return self.total_rows > 0

    def __iter__(self) -> Iterator[Dict[str, Any]]:
        for pf in self.part_files:
            df_p = self._read_projected_partition(pf, self.columns)
            for col in self.columns:
                if self.col_kinds.get(col) == "ipv4_uint32":
                    df_p[col] = [uint32_to_ipv4_str(x) for x in df_p[col].to_numpy()]
            for record in df_p.to_dict(orient="records"):
                yield record
            del df_p

    def iter_dataframes(
        self,
        columns: Optional[List[str]] = None,
        col_filters: Optional[Dict[str, Any]] = None,
    ) -> Iterator[pd.DataFrame]:
        target_cols = columns or self.columns
        for pf in self.part_files:
            df_p = self._read_projected_partition(pf, target_cols, col_filters)
            if not df_p.empty:
                yield df_p

    def to_packed_dataframe(
        self,
        columns: Optional[List[str]] = None,
        col_filters: Optional[Dict[str, Any]] = None,
        format_ips: bool = True,
    ) -> pd.DataFrame:
        dfs = list(self.iter_dataframes(columns=columns, col_filters=col_filters))
        if not dfs:
            return pd.DataFrame(columns=columns or self.columns)
        df_out = pd.concat(dfs, ignore_index=True)
        del dfs
        if format_ips:
            for col in df_out.columns:
                if self.col_kinds.get(col) == "ipv4_uint32":
                    df_out[col] = pd.Series(
                        [uint32_to_ipv4_str(x) for x in df_out[col].to_numpy()],
                        dtype="category",
                    )
        return df_out

    def cleanup(self) -> None:
        if self.spool_dir.exists() and list(self.spool_dir.glob("part_*.parquet")):
            shutil.rmtree(self.spool_dir, ignore_errors=True)


class ColumnarSpoolWriter:
    """
    Out-of-core partition writer that streams incoming API page batches (`List[Dict[str, Any]]`)
    or DataFrames through `SchemaAutoProfiler` and writes indexed `.parquet` partitions.
    """

    def __init__(
        self,
        spool_dir: Union[str, Path],
        required_cols: Optional[List[str]] = None,
        max_chunk_mb: float = 16.0,
        sketch_capacity: int = 2500,
        overwrite: bool = True,
    ):
        self.spool_dir = Path(spool_dir)
        if overwrite and self.spool_dir.exists():
            shutil.rmtree(self.spool_dir, ignore_errors=True)
        self.spool_dir.mkdir(parents=True, exist_ok=True)

        self.profiler = SchemaAutoProfiler(required_cols=required_cols, max_chunk_mb=max_chunk_mb)
        self.sketch_capacity = sketch_capacity
        self.part_idx = 0
        self._buffer: List[Dict[str, Any]] = []
        self.peak_ingest_df_ram_mb: float = 0.0

    def append_records(self, records: List[Dict[str, Any]]) -> None:
        if not records:
            return
        self._buffer.extend(records)

        if not self.profiler.is_fitted and len(self._buffer) >= 500:
            pilot_df = pd.DataFrame(self._buffer[:1000])
            self.profiler.fit(pilot_df)
            del pilot_df

        chunk_target = self.profiler.adaptive_chunk_rows if self.profiler.is_fitted else 10_000
        while len(self._buffer) >= chunk_target:
            batch = self._buffer[:chunk_target]
            del self._buffer[:chunk_target]
            self._flush_batch_dicts(batch)
            del batch

    def append_dataframe(self, df_chunk: pd.DataFrame) -> None:
        if df_chunk.empty:
            return
        if not self.profiler.is_fitted:
            self.profiler.fit(df_chunk.head(1000))
        packed = self.profiler.transform_chunk(df_chunk)
        ram_mb = packed.memory_usage(deep=True).sum() / (1024 ** 2)
        self.peak_ingest_df_ram_mb = max(self.peak_ingest_df_ram_mb, ram_mb)
        self._write_packed_partition(packed)
        del packed
        gc.collect()

    def _flush_batch_dicts(self, batch: List[Dict[str, Any]]) -> None:
        raw_df = pd.DataFrame(batch)
        if not self.profiler.is_fitted:
            self.profiler.fit(raw_df.head(1000))
        packed = self.profiler.transform_chunk(raw_df)
        del raw_df
        ram_mb = packed.memory_usage(deep=True).sum() / (1024 ** 2)
        self.peak_ingest_df_ram_mb = max(self.peak_ingest_df_ram_mb, ram_mb)
        self._write_packed_partition(packed)
        del packed
        gc.collect()

    def _write_packed_partition(self, df_chunk: pd.DataFrame) -> None:
        part_path = self.spool_dir / f"part_{self.part_idx:04d}.parquet"
        self.part_idx += 1

        col_index: Dict[str, Tuple[int, int]] = {}
        col_kinds: Dict[str, str] = {}
        sketches: Dict[str, Dict[str, Any]] = {}
        numeric_rollups: Dict[str, Dict[str, Any]] = {}

        with open(part_path, "wb") as f:
            f.write(MAGIC_HEADER)
            for col in df_chunk.columns:
                s = df_chunk[col]
                kind = self.profiler.col_types.get(col, "str")
                col_kinds[col] = kind
                blob = _encode_column_series(s, kind)
                offset = f.tell()
                f.write(blob)
                col_index[col] = (offset, len(blob))

                if kind in ("uint16", "int32", "int64", "float32", "epoch_int64"):
                    non_null = s.dropna()
                    if len(non_null):
                        numeric_rollups[col] = {
                            "count": int(len(non_null)),
                            "sum": float(non_null.sum()),
                            "min": float(non_null.min()),
                            "max": float(non_null.max()),
                        }
                if kind in ("cat_int8", "cat_int16", "ipv4_uint32", "bool"):
                    vc = s.value_counts(dropna=True)
                    if len(vc) <= self.sketch_capacity:
                        counts_dict = dict(zip(vc.index.tolist(), vc.values.tolist()))
                        untracked_max = 0
                    else:
                        top_vc = vc.iloc[:self.sketch_capacity]
                        untracked_max = int(vc.iloc[self.sketch_capacity])
                        counts_dict = dict(zip(top_vc.index.tolist(), top_vc.values.tolist()))
                    sketches[col] = {"counts": counts_dict, "untracked_max": untracked_max}

            footer_payload = {
                "rows": len(df_chunk),
                "index": col_index,
                "col_kinds": col_kinds,
                "rollup": {
                    "numeric": numeric_rollups,
                    "sketches": sketches,
                },
            }
            footer_bytes = zlib.compress(
                pickle.dumps(footer_payload, protocol=pickle.HIGHEST_PROTOCOL),
                level=1,
            )
            f.write(footer_bytes)
            f.write(struct.pack("<Q", len(footer_bytes)))

    def finalize(self) -> QBRSpoolProxy:
        if self._buffer:
            self._flush_batch_dicts(self._buffer)
            self._buffer.clear()
        gc.collect()
        return QBRSpoolProxy(self.spool_dir, profiler=self.profiler)


class StreamingAPIMixin:
    """
    Drop-In Mixin for `BaseAPIClient` (api_client.py) and its 9 subclasses in `api_calls/`.
    """

    @staticmethod
    def drop_disk_cache_if_exists(spool_or_path: Any = "/tmp/qbr_spool_cache") -> None:
        """Deletes the Parquet spool directory from disk ONLY if it already exists on disk."""
        target_path = Path(spool_or_path.spool_dir) if hasattr(spool_or_path, "spool_dir") else Path(spool_or_path)
        if target_path.exists() and (
            list(target_path.glob("part_*.parquet")) or list(target_path.glob("spool_*/part_*.parquet"))
        ):
            shutil.rmtree(target_path, ignore_errors=True)
            logger.info(f"Dropped on-disk Parquet cache at {target_path}")

    def iter_paginated_pages(
        self,
        endpoint: str,
        params: Dict[str, Any],
        item_key: str = "data",
        progress_desc: str = "Fetching data",
        item_extractor: Optional[Callable[[Dict[str, Any]], Dict[str, Any]]] = None,
    ) -> Iterator[List[Dict[str, Any]]]:
        """
        Streams REST cursor pagination one page at a time with tqdm progress tracking,
        applying `item_extractor` immediately per page and freeing raw JSON responses.
        """
        initial_params = params.copy()
        initial_params.setdefault("limit", 1000)

        response = self.get(endpoint, initial_params)
        if not response or item_key not in response or not response.get(item_key):
            return

        pagination = response.get("pagination", {})
        total_items = pagination.get("totalItems", 0)
        next_cursor = pagination.get("nextCursor")

        with tqdm(total=total_items, desc=progress_desc, unit="item") as progress_bar:
            raw_items = response.get(item_key, [])
            del response
            progress_bar.update(len(raw_items))
            yield [item_extractor(x) for x in raw_items] if item_extractor else raw_items
            del raw_items

            while next_cursor:
                page_params = initial_params.copy()
                page_params["cursor"] = next_cursor
                page_response = None
                try:
                    page_response = self.get(endpoint, page_params, max_retries=5)
                except Exception as e:
                    logger.error(f"Pagination halted on {endpoint}: {e}")
                    break

                if not page_response:
                    break
                page_data = page_response.get(item_key, [])
                next_cursor = page_response.get("pagination", {}).get("nextCursor")
                del page_response
                if not page_data:
                    break
                progress_bar.update(len(page_data))
                yield [item_extractor(x) for x in page_data] if item_extractor else page_data
                del page_data

    def fetch_paginated_to_spool(
        self,
        endpoint: str,
        params: Dict[str, Any],
        item_key: str = "data",
        progress_desc: str = "Fetching data",
        item_extractor: Optional[Callable[[Dict[str, Any]], Dict[str, Any]]] = None,
        required_cols: Optional[List[str]] = None,
        cache_key: Optional[str] = None,
        force_refresh: bool = False,
        cache_timeout: int = 3600,
        base_spool_dir: Union[str, Path] = "/tmp/qbr_spool_cache",
        max_chunk_mb: float = 16.0,
    ) -> QBRSpoolProxy:
        """
        Streams all pages from `endpoint` directly into an out-of-core columnar spool.
        Reuses existing `.parquet` files on disk if they exist and are younger than `cache_timeout`.
        """
        if cache_key is None:
            api_tail = getattr(self, "api_key", "xxxx")[-4:]
            raw_key = f"{api_tail}_{endpoint}_{sorted(params.items())}"
            cache_key = hashlib.md5(raw_key.encode("utf-8")).hexdigest()

        digest = hashlib.sha256(cache_key.encode("utf-8")).hexdigest()[:16]
        spool_path = Path(base_spool_dir) / f"spool_{digest}"

        if not force_refresh and spool_path.exists() and list(spool_path.glob("part_*.parquet")):
            cache_age = time.time() - spool_path.stat().st_mtime
            if cache_age < cache_timeout:
                logger.info(f"Using on-disk Parquet spool at {spool_path} (age: {int(cache_age)}s)")
                return QBRSpoolProxy(spool_path)
            self.drop_disk_cache_if_exists(spool_path)

        writer = ColumnarSpoolWriter(
            spool_dir=spool_path,
            required_cols=required_cols,
            max_chunk_mb=max_chunk_mb,
            overwrite=True,
        )
        for page_items in self.iter_paginated_pages(
            endpoint=endpoint,
            params=params,
            item_key=item_key,
            progress_desc=progress_desc,
            item_extractor=item_extractor,
        ):
            writer.append_records(page_items)
            del page_items
        return writer.finalize()

    def fetch_graphql_to_spool(
        self,
        endpoint: str,
        payload_builder: Callable[[Optional[str]], Dict[str, Any]],
        page_extractor: Callable[[Dict[str, Any]], Tuple[List[Dict[str, Any]], Optional[str]]],
        required_cols: Optional[List[str]] = None,
        spool_dir: Optional[Union[str, Path]] = None,
        max_chunk_mb: float = 16.0,
    ) -> QBRSpoolProxy:
        """
        Streams GraphQL cursor pagination (e.g., `VulnRem_api` in `api_cve.py`) directly into a
        columnar spool in a single pass.
        """
        target_dir = Path(spool_dir) if spool_dir else Path(tempfile.mkdtemp(prefix="qbr_gql_spool_"))
        writer = ColumnarSpoolWriter(
            spool_dir=target_dir,
            required_cols=required_cols,
            max_chunk_mb=max_chunk_mb,
            overwrite=True,
        )
        after_cursor: Optional[str] = None
        while True:
            gql_payload = payload_builder(after_cursor)
            response = self.post(endpoint, json_data=gql_payload)
            if not response:
                break
            records, next_after = page_extractor(response)
            del response
            if records:
                writer.append_records(records)
                del records
            if not next_after:
                break
            after_cursor = next_after
        return writer.finalize()
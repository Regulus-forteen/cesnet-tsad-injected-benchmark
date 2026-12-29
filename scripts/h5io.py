"""h5io.py — CESNET-TimeSeries24 HDF5 (cesnet-tszoo 分发版) 读取层

职责：
  * SHA256 校验
  * 读时间轴（id_time + time）—— 含 HDF5 H5T_TIME 低层裸字节解析
  * 读实体清单与 [start,end) 行区间
  * 读稀疏数据表、读 ids_relationship

设计依据（2026-12 实测，见 docs/protocol.md §1）：
  * 源数据是稀疏表：只存有观测的行，没有 NaN
  * times 里的 time 字段是 HDF5 H5T_TIME，h5py 直接索引会
    TypeError: No NumPy equivalent for TypeTimeID exists
    → 走低层 dsid.read(mspace, fspace, buf, mtype=tid) 读裸字节
"""

from __future__ import annotations

import hashlib
from typing import Dict, List, Tuple

import h5py
import numpy as np

# 12 个度量列（h5 实测顺序）
METRIC_COLUMNS: Tuple[str, ...] = (
    "n_flows",
    "n_packets",
    "n_bytes",
    "n_dest_asn",
    "n_dest_ports",
    "n_dest_ip",
    "tcp_udp_ratio_packets",
    "tcp_udp_ratio_bytes",
    "dir_ratio_packets",
    "dir_ratio_bytes",
    "avg_duration",
    "avg_ttl",
)

COUNT_COLUMNS = ("n_flows", "n_packets", "n_bytes", "n_dest_ip", "n_dest_ports", "n_dest_asn")
RATIO_COLUMNS = (
    "tcp_udp_ratio_packets",
    "tcp_udp_ratio_bytes",
    "dir_ratio_packets",
    "dir_ratio_bytes",
)


def sha256_of_file(path: str, chunk: int = 1 << 20) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            b = f.read(chunk)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def verify_sha256(path: str, expected: str) -> bool:
    return sha256_of_file(path) == expected


def _compound_offsets(tid) -> Tuple[Dict[str, int], Dict[str, int]]:
    offs, sizes = {}, {}
    for i in range(tid.get_nmembers()):
        name = tid.get_member_name(i).decode()
        offs[name] = tid.get_member_offset(i)
        sizes[name] = tid.get_member_type(i).get_size()
    return offs, sizes


def _read_compound_raw(ds) -> Tuple[np.ndarray, Dict[str, int], Dict[str, int]]:
    """读 compound dataset 的裸字节（绕开 h5py 无法映射 H5T_TIME 的问题）"""
    dsid = ds.id
    tid = dsid.get_type()
    nrows = ds.shape[0]
    rec = tid.get_size()
    mspace = h5py.h5s.create_simple((nrows,))
    fspace = dsid.get_space()
    buf = np.zeros(nrows * rec, dtype=np.uint8)
    dsid.read(mspace, fspace, buf, mtype=tid)
    offs, sizes = _compound_offsets(tid)
    return buf.reshape(nrows, rec), offs, sizes


def read_time_axis(path: str) -> Tuple[np.ndarray, np.ndarray]:
    """返回 (id_time int32[], time int32[] epoch seconds)"""
    with h5py.File(path, "r") as f:
        ds = f["times/times_10_minutes"]
        arr, offs, sizes = _read_compound_raw(ds)

    def pick(name: str) -> np.ndarray:
        o, s = offs[name], sizes[name]
        chunk = np.ascontiguousarray(arr[:, o:o + s])
        if s == 4:
            return chunk.view("<i4").ravel()
        if s == 8:
            return chunk.view("<i8").ravel()
        raise ValueError(f"unexpected size {s} for {name}")

    return pick("id_time"), pick("time")


ID_NAME_BY_SOURCE = {
    "ip_addresses_full": "id_ip",
    "ip_addresses_sample": "id_ip",
    "institution_subnets": "id_institution_subnet",
    "institutions": "id_institution",
}


def id_name_for(source_type: str) -> str:
    return ID_NAME_BY_SOURCE[source_type]


def read_identifiers(path: str, source_type: str = "ip_addresses_sample") -> np.ndarray:
    with h5py.File(path, "r") as f:
        return f[f"{source_type}/identifiers"][id_name_for(source_type)][:]


def read_id_ranges(path: str, source_type: str = "ip_addresses_sample") -> np.ndarray:
    """结构化数组：<id_name>, start, end（该实体在 agg 表里的 [start,end) 行区间）"""
    with h5py.File(path, "r") as f:
        return f[f"{source_type}/id_ranges_agg_10_minutes"][:]


def read_ids_relationship(path: str) -> np.ndarray | None:
    """结构化数组：id_ip, id_institution, id_institution_subnet（非 IP 粒度源可能没有）"""
    with h5py.File(path, "r") as f:
        if "ids_relationship" not in f:
            return None
        return f["ids_relationship"][:]


def table_fields(path: str, source_type: str = "ip_addresses_sample") -> List[str]:
    with h5py.File(path, "r") as f:
        return list(f[f"{source_type}/agg_10_minutes"].dtype.names)


def read_table(path: str, columns: List[str] | None = None,
               source_type: str = "ip_addresses_sample") -> np.ndarray:
    """读 <source_type>/agg_10_minutes 稀疏表（all int/float，可被 h5py 直接映射）"""
    idn = id_name_for(source_type)
    with h5py.File(path, "r") as f:
        tab = f[f"{source_type}/agg_10_minutes"]
        if columns is None:
            return tab[:]
        names = [idn, "id_time"] + [c for c in columns if c not in (idn, "id_time")]
        return tab[:][names]


def dataset_summary(path: str, source_type: str = "ip_addresses_sample") -> Dict:
    out: Dict = {}
    idn = id_name_for(source_type)
    with h5py.File(path, "r") as f:
        out["root_keys"] = sorted(f.keys())
        out["n_times"] = int(f["times/times_10_minutes"].shape[0])
        out["n_identifiers"] = int(f[f"{source_type}/identifiers"].shape[0])
        out["n_table_rows"] = int(f[f"{source_type}/agg_10_minutes"].shape[0])
        out["table_fields"] = list(f[f"{source_type}/agg_10_minutes"].dtype.names)
        out["id_name"] = idn
    return out

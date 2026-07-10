"""
Configuración central del proyecto CasoFinal_GDM.

Versión adaptada para TLC Trip Record Data con lectura robusta de Parquet.

Problema resuelto:
Los Parquet de TLC cambian tipos entre meses/años:
- INT vs BIGINT
- BIGINT vs DOUBLE
- airport_fee vs Airport_fee
- columnas nuevas desde 2025 como cbd_congestion_fee

Por eso Bronze no debe leer todos los archivos juntos con mergeSchema.
El notebook lee archivo por archivo, normaliza nombres y castea a un esquema estable.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Dict, List, Optional

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    DoubleType,
    TimestampType,
)

# =========================
# Rutas principales
# =========================

PROJECT_PATH = Path(os.getenv("PROJECT_PATH", "/home/jovyan"))

RAW_PATH = os.getenv("RAW_PATH", "/data/raw")
BRONZE_PATH = os.getenv("BRONZE_PATH", "/data/bronze")
SILVER_PATH = os.getenv("SILVER_PATH", "/data/silver")
GOLD_PATH = os.getenv("GOLD_PATH", "/data/gold")

AUDIT_PATH = os.getenv("AUDIT_PATH", f"{BRONZE_PATH}/audit")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongodb:27017")


# =========================
# Servicios TLC
# =========================

SERVICE_CONFIG: Dict[str, Dict[str, str]] = {
    "yellow": {
        "raw_prefix": "yellow_tripdata",
        "description": "Yellow Taxi Trip Records",
        "bronze_path": f"{BRONZE_PATH}/yellow",
        "silver_path": f"{SILVER_PATH}/yellow",
    },
    "green": {
        "raw_prefix": "green_tripdata",
        "description": "Green Taxi / LPEP Trip Records",
        "bronze_path": f"{BRONZE_PATH}/green",
        "silver_path": f"{SILVER_PATH}/green",
    },
    "fhv": {
        "raw_prefix": "fhv_tripdata",
        "description": "For-Hire Vehicle Trip Records",
        "bronze_path": f"{BRONZE_PATH}/fhv",
        "silver_path": f"{SILVER_PATH}/fhv",
    },
    "fhvhv": {
        "raw_prefix": "fhvhv_tripdata",
        "description": "High Volume FHV Trip Records",
        "bronze_path": f"{BRONZE_PATH}/fhvhv",
        "silver_path": f"{SILVER_PATH}/fhvhv",
    },
}


# =========================
# Esquemas estables Bronze
# =========================
# Se usan nombres en minúscula para evitar problemas como Airport_fee vs airport_fee.

BRONZE_SCHEMAS: Dict[str, StructType] = {
    "yellow": StructType([
        StructField("vendorid", LongType(), True),
        StructField("tpep_pickup_datetime", TimestampType(), True),
        StructField("tpep_dropoff_datetime", TimestampType(), True),
        StructField("passenger_count", DoubleType(), True),
        StructField("trip_distance", DoubleType(), True),
        StructField("ratecodeid", DoubleType(), True),
        StructField("store_and_fwd_flag", StringType(), True),
        StructField("pulocationid", LongType(), True),
        StructField("dolocationid", LongType(), True),
        StructField("payment_type", DoubleType(), True),
        StructField("fare_amount", DoubleType(), True),
        StructField("extra", DoubleType(), True),
        StructField("mta_tax", DoubleType(), True),
        StructField("tip_amount", DoubleType(), True),
        StructField("tolls_amount", DoubleType(), True),
        StructField("improvement_surcharge", DoubleType(), True),
        StructField("total_amount", DoubleType(), True),
        StructField("congestion_surcharge", DoubleType(), True),
        StructField("airport_fee", DoubleType(), True),
        StructField("cbd_congestion_fee", DoubleType(), True),
    ]),

    "green": StructType([
        StructField("vendorid", LongType(), True),
        StructField("lpep_pickup_datetime", TimestampType(), True),
        StructField("lpep_dropoff_datetime", TimestampType(), True),
        StructField("store_and_fwd_flag", StringType(), True),
        StructField("ratecodeid", DoubleType(), True),
        StructField("pulocationid", LongType(), True),
        StructField("dolocationid", LongType(), True),
        StructField("passenger_count", DoubleType(), True),
        StructField("trip_distance", DoubleType(), True),
        StructField("fare_amount", DoubleType(), True),
        StructField("extra", DoubleType(), True),
        StructField("mta_tax", DoubleType(), True),
        StructField("tip_amount", DoubleType(), True),
        StructField("tolls_amount", DoubleType(), True),
        StructField("ehail_fee", DoubleType(), True),
        StructField("improvement_surcharge", DoubleType(), True),
        StructField("total_amount", DoubleType(), True),
        StructField("payment_type", DoubleType(), True),
        StructField("trip_type", DoubleType(), True),
        StructField("congestion_surcharge", DoubleType(), True),
        StructField("cbd_congestion_fee", DoubleType(), True),
    ]),

    "fhv": StructType([
        StructField("dispatching_base_num", StringType(), True),
        StructField("pickup_datetime", TimestampType(), True),
        StructField("dropoff_datetime", TimestampType(), True),
        StructField("pulocationid", LongType(), True),
        StructField("dolocationid", LongType(), True),
        StructField("sr_flag", DoubleType(), True),
        StructField("affiliated_base_number", StringType(), True),
    ]),

    "fhvhv": StructType([
        StructField("hvfhs_license_num", StringType(), True),
        StructField("dispatching_base_num", StringType(), True),
        StructField("originating_base_num", StringType(), True),
        StructField("request_datetime", TimestampType(), True),
        StructField("on_scene_datetime", TimestampType(), True),
        StructField("pickup_datetime", TimestampType(), True),
        StructField("dropoff_datetime", TimestampType(), True),
        StructField("pulocationid", LongType(), True),
        StructField("dolocationid", LongType(), True),
        StructField("trip_miles", DoubleType(), True),
        StructField("trip_time", LongType(), True),
        StructField("base_passenger_fare", DoubleType(), True),
        StructField("tolls", DoubleType(), True),
        StructField("bcf", DoubleType(), True),
        StructField("sales_tax", DoubleType(), True),
        StructField("congestion_surcharge", DoubleType(), True),
        StructField("airport_fee", DoubleType(), True),
        StructField("tips", DoubleType(), True),
        StructField("driver_pay", DoubleType(), True),
        StructField("shared_request_flag", StringType(), True),
        StructField("shared_match_flag", StringType(), True),
        StructField("access_a_ride_flag", StringType(), True),
        StructField("wav_request_flag", StringType(), True),
        StructField("wav_match_flag", StringType(), True),
        StructField("cbd_congestion_fee", DoubleType(), True),
    ]),
}


def create_spark_session(app_name: str = "CasoFinal_GDM_TLC") -> SparkSession:
    """
    Crea una SparkSession para el proyecto.
    """
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "4g"))
        .config("spark.executor.memory", os.getenv("SPARK_EXECUTOR_MEMORY", "4g"))
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return spark


def ensure_project_directories() -> None:
    """
    Crea las carpetas necesarias dentro de /data.
    """
    paths = [
        RAW_PATH,
        BRONZE_PATH,
        SILVER_PATH,
        GOLD_PATH,
        AUDIT_PATH,
    ]

    for cfg in SERVICE_CONFIG.values():
        paths.append(cfg["bronze_path"])
        paths.append(cfg["silver_path"])

    for path in paths:
        Path(path).mkdir(parents=True, exist_ok=True)


def get_service_from_filename(filename: str) -> Optional[str]:
    """
    Detecta el tipo de servicio a partir del nombre del archivo.
    """
    name = Path(filename).name.lower()

    # Importante: fhvhv antes que fhv.
    if name.startswith("fhvhv_tripdata"):
        return "fhvhv"
    if name.startswith("yellow_tripdata"):
        return "yellow"
    if name.startswith("green_tripdata"):
        return "green"
    if name.startswith("fhv_tripdata"):
        return "fhv"

    return None


def list_raw_files(service: Optional[str] = None) -> Dict[str, List[str]]:
    """
    Lista archivos Parquet dentro de RAW_PATH con estructura:
    /data/raw/<year>/<month>/*.parquet
    """
    raw = Path(RAW_PATH)
    result: Dict[str, List[str]] = {key: [] for key in SERVICE_CONFIG.keys()}

    if not raw.exists():
        return result

    for file in raw.rglob("*.parquet"):
        detected_service = get_service_from_filename(file.name)

        if detected_service is None:
            continue

        if service is not None and detected_service != service:
            continue

        result[detected_service].append(str(file))

    for key in result:
        result[key] = sorted(result[key])

    return result


def bronze_output_path(service: str) -> str:
    return SERVICE_CONFIG[service]["bronze_path"]


def silver_output_path(service: str) -> str:
    return SERVICE_CONFIG[service]["silver_path"]


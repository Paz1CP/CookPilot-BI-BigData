import argparse
import hashlib
import json
import shutil
import uuid
import zipfile
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession


FUENTES = {
    "planning": "dbo.fact_planning",
    "shopping": "dbo.fact_shopping_item",
    "cooking": "dbo.fact_cooking_session",
    "date": "dbo.dim_date",
    "category": "dbo.dim_category",
    "session_status": "dbo.dim_session_status",
    "users": "dbo.dim_user",
    "origins": "cooklist.list_item_origins",
}


def argumentos():
    p = argparse.ArgumentParser(description="Exportar el dataset de CookPilot a Parquet")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=1433)
    p.add_argument("--database", default="CookPilot")
    p.add_argument("--output", default=str(Path(__file__).resolve().parent / "cookpilot_snapshot_parquet"))
    p.add_argument("--zip-output")
    p.add_argument("--jdbc-jar")
    p.add_argument("--cores", type=int, default=2)
    a = p.parse_args()
    if not 1 <= a.port <= 65535:
        p.error("Puerto SQL Server no válido")
    if not 1 <= a.cores <= 64:
        p.error("--cores debe estar entre 1 y 64")
    if a.jdbc_jar and not Path(a.jdbc_jar).is_file():
        p.error("No existe el archivo indicado en --jdbc-jar")
    return a


def crear_spark(a):
    builder = (
        SparkSession.builder.appName("CookPilot-Exportar-Parquet")
        .master(f"local[{a.cores}]")
        .config("spark.sql.session.timeZone", "America/Lima")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if a.jdbc_jar:
        builder = builder.config("spark.jars", str(Path(a.jdbc_jar).resolve()))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def sha256(ruta):
    digest = hashlib.sha256()
    with ruta.open("rb") as archivo:
        for bloque in iter(lambda: archivo.read(1024 * 1024), b""):
            digest.update(bloque)
    return digest.hexdigest()


def exportar(spark, a, destino):
    jdbc_url = (
        f"jdbc:sqlserver://{a.host}:{a.port};databaseName={a.database};"
        "encrypt=true;trustServerCertificate=true;integratedSecurity=true;"
        "authenticationScheme=NativeAuthentication"
    )
    manifiesto = {
        "formato": "parquet",
        "version": 1,
        "fecha_exportacion_utc": datetime.now(timezone.utc).isoformat(),
        "origen": f"SQL Server {a.host}:{a.port}/{a.database}",
        "version_spark": spark.version,
        "tablas": {},
    }
    for clave, tabla in FUENTES.items():
        df = (
            spark.read.format("jdbc")
            .option("url", jdbc_url)
            .option("dbtable", tabla)
            .option("driver", "com.microsoft.sqlserver.jdbc.SQLServerDriver")
            .option("fetchsize", "10000")
            .load()
        )
        filas = df.count()
        df.coalesce(1).write.mode("errorifexists").parquet(str(destino / clave))
        archivos = []
        for ruta in sorted((destino / clave).rglob("*.parquet")):
            archivos.append({
                "ruta": ruta.relative_to(destino).as_posix(),
                "bytes": ruta.stat().st_size,
                "sha256": sha256(ruta),
            })
        if not archivos:
            raise RuntimeError(f"No se generó un archivo Parquet para {tabla}")
        manifiesto["tablas"][clave] = {
            "origen": tabla,
            "filas": filas,
            "numero_columnas": len(df.schema.fields),
            "columnas": [
                {"nombre": campo.name, "tipo_spark": campo.dataType.simpleString(), "nullable": campo.nullable}
                for campo in df.schema.fields
            ],
            "archivos": archivos,
        }
        print(f"{clave}: {filas:,} filas, {len(df.schema.fields)} columnas, {len(archivos)} archivo(s)", flush=True)
    (destino / "manifest.json").write_text(json.dumps(manifiesto, ensure_ascii=False, indent=2), encoding="utf-8")
    return manifiesto


def empaquetar(origen, temporal_zip, nombre_root):
    with zipfile.ZipFile(temporal_zip, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=6, allowZip64=True) as archivo:
        for ruta in sorted(origen.rglob("*.parquet")):
            archivo.write(ruta, arcname=(Path(nombre_root) / ruta.relative_to(origen)).as_posix())
        archivo.write(origen / "manifest.json", arcname=f"{nombre_root}/manifest.json")


def main():
    a = argumentos()
    destino = Path(a.output).expanduser().resolve()
    zip_destino = Path(a.zip_output).expanduser().resolve() if a.zip_output else destino.with_suffix(".zip")
    if destino == zip_destino or destino.exists() or zip_destino.exists():
        raise FileExistsError("El destino Parquet o ZIP ya existe. Indique otra ruta con --output o --zip-output")
    destino.parent.mkdir(parents=True, exist_ok=True)
    zip_destino.parent.mkdir(parents=True, exist_ok=True)
    temporal = destino.parent / f".{destino.name}.tmp-{uuid.uuid4().hex}"
    temporal_zip = zip_destino.parent / f".{zip_destino.name}.tmp-{uuid.uuid4().hex}"
    temporal.mkdir()
    spark = None
    try:
        spark = crear_spark(a)
        exportar(spark, a, temporal)
        empaquetar(temporal, temporal_zip, destino.name)
        temporal.rename(destino)
        temporal_zip.rename(zip_destino)
        print(f"Dataset Parquet: {destino}")
        print(f"Archivo para Colab: {zip_destino}")
    finally:
        if spark:
            spark.stop()
        if temporal.exists():
            shutil.rmtree(temporal)
        if temporal_zip.exists():
            temporal_zip.unlink()


if __name__ == "__main__":
    main()

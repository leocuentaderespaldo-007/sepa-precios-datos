import os
import ssl
import json
import zipfile
import requests
from requests.adapters import HTTPAdapter
import urllib3
import duckdb

# Desactivar advertencias de certificados antiguos de sitios .gob.ar
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

# Adaptador SSL para servidores del Estado con cifrado TLS antiguo
class GobArSSLAdapter(HTTPAdapter):
    def init_poolmanager(self, *args, **kwargs):
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        ctx.set_ciphers("DEFAULT@SECLEVEL=1")
        kwargs["ssl_context"] = ctx
        return super().init_poolmanager(*args, **kwargs)

def crear_sesion_gob():
    s = requests.Session()
    s.mount("https://", GobArSSLAdapter())
    s.headers.update({"User-Agent": "Mozilla/5.0 (compatible; SEPA-Pipeline/1.0)"})
    return s

sesion = crear_sesion_gob()

# Endpoints oficiales CKAN (Datos Argentina y Producción)
APIS_SEPA = [
    "https://datos.gob.ar/api/3/action/package_show?id=produccion-precios-claros---base-sepa",
    "https://datos.produccion.gob.ar/api/3/action/package_show?id=sepa-precios"
]

ZIP_PATH = "/tmp/sepa.zip"
EXTRACT_DIR = "/tmp/sepa_data"
OUTPUT_DIR = "data"
ESTADO_FILE = f"{OUTPUT_DIR}/ultima_actualizacion.json"

os.makedirs(EXTRACT_DIR, exist_ok=True)
os.makedirs(f"{OUTPUT_DIR}/nacional", exist_ok=True)
os.makedirs(f"{OUTPUT_DIR}/provincias", exist_ok=True)

def obtener_url_ultimo_zip():
    datos = None
    for api_url in APIS_SEPA:
        try:
            print(f"Consultando API: {api_url}")
            resp = sesion.get(api_url, timeout=60, verify=False)
            resp.raise_for_status()
            datos = resp.json()
            if datos.get("success"):
                break
        except Exception as e:
            print(f"Fallo en {api_url}: {e}")

    if not datos or not datos.get("success"):
        raise RuntimeError("No se pudo conectar con ninguna API de Datos Argentina.")

    recursos = datos["result"]["resources"]
    zips = [
        r for r in recursos
        if r.get("format", "").upper() == "ZIP" or r.get("url", "").lower().endswith(".zip")
    ]

    if not zips:
        raise RuntimeError("No se encontraron archivos ZIP en el dataset de SEPA.")

    zips.sort(key=lambda r: r.get("last_modified") or r.get("created") or "", reverse=True)
    ultimo = zips[0]
    return ultimo["url"], ultimo.get("last_modified") or ultimo.get("created") or ultimo["id"]

def ya_fue_procesado(fecha_recurso):
    if not os.path.exists(ESTADO_FILE):
        return False
    with open(ESTADO_FILE, "r", encoding="utf-8") as f:
        estado = json.load(f)
    return estado.get("ultima_fecha") == fecha_recurso

def guardar_estado(fecha_recurso, url):
    with open(ESTADO_FILE, "w", encoding="utf-8") as f:
        json.dump({"ultima_fecha": fecha_recurso, "url_procesada": url}, f, indent=2)

def descargar_y_extraer(url_zip):
    print(f"Descargando ZIP desde: {url_zip}")
    with sesion.get(url_zip, stream=True, timeout=240, verify=False) as r:
        r.raise_for_status()
        with open(ZIP_PATH, "wb") as f:
            for chunk in r.iter_content(chunk_size=65536):
                f.write(chunk)

    print("Descomprimiendo archivo principal...")
    with zipfile.ZipFile(ZIP_PATH, "r") as z:
        z.extractall(EXTRACT_DIR)

    for root, _, files in os.walk(EXTRACT_DIR):
        for file in files:
            if file.lower().endswith(".zip"):
                sub_zip = os.path.join(root, file)
                destino_sub = os.path.join(root, file[:-4])
                with zipfile.ZipFile(sub_zip, "r") as sz:
                    sz.extractall(destino_sub)

def procesar_con_duckdb():
    print("Iniciando procesamiento con DuckDB...")
    con = duckdb.connect(database=":memory:")
    con.execute("SET memory_limit='4GB';")
    con.execute("SET threads=4;")

    con.execute(f"""
        CREATE TABLE sucursales AS
        SELECT DISTINCT
            id_comercio,
            id_bandera,
            id_sucursal,
            sucursales_nombre AS nombre_sucursal,
            sucursales_localidad AS localidad,
            TRIM(sucursales_provincia) AS provincia
        FROM read_csv_auto('{EXTRACT_DIR}/**/sucursales.csv', union_by_name=true, ignore_errors=true)
        WHERE sucursales_provincia IS NOT NULL;
    """)

    con.execute("""
        CREATE TABLE corredores AS
        SELECT * FROM (VALUES
            ('AR-B', 'CENTRO_IND'),
            ('AR-C', 'CENTRO_IND'),
            ('AR-X', 'CENTRO_IND'),
            ('AR-S', 'CENTRO_IND'),
            ('AR-N', 'NEA_ORIGEN'),
            ('AR-W', 'NEA_ORIGEN'),
            ('AR-T', 'NOA_ORIGEN'),
            ('AR-A', 'NOA_ORIGEN'),
            ('AR-Y', 'NOA_ORIGEN'),
            ('AR-M', 'CUYO_ORIGEN'),
            ('AR-J', 'CUYO_ORIGEN')
        ) AS t(provincia, corredor);
    """)

    con.execute(f"""
        CREATE TABLE precios_raw AS
        SELECT
            LPAD(TRIM(CAST(p.id_producto AS VARCHAR)), 13, '0') AS ean,
            ANY_VALUE(p.productos_descripcion) OVER (PARTITION BY p.id_producto) AS descripcion,
            CAST(p.productos_precio_lista AS DOUBLE) AS precio_lista,
            TRY_CAST(p.productos_precio_referencia AS DOUBLE) AS precio_promo,
            s.provincia,
            COALESCE(c.corredor, 'INTERIOR') AS corredor,
            s.nombre_sucursal,
            s.localidad
        FROM read_csv_auto('{EXTRACT_DIR}/**/productos.csv', union_by_name=true, ignore_errors=true) p
        JOIN sucursales s
          ON p.id_comercio = s.id_comercio
         AND p.id_bandera = s.id_bandera
         AND p.id_sucursal = s.id_sucursal
        LEFT JOIN corredores c ON s.provincia = c.provincia
        WHERE CAST(p.productos_precio_lista AS DOUBLE) > 10
          AND LENGTH(TRIM(CAST(p.id_producto AS VARCHAR))) BETWEEN 8 AND 14;
    """)

    con.execute(f"""
        CREATE TABLE ref_nacional AS
        SELECT
            ean,
            MAX(descripcion) AS nombre,
            ROUND(QUANTILE_CONT(precio_lista, 0.25) FILTER (WHERE corredor = 'CENTRO_IND'), 2) AS ref_centro,
            ROUND(QUANTILE_CONT(precio_lista, 0.25) FILTER (WHERE corredor IN ('NEA_ORIGEN', 'NOA_ORIGEN', 'CUYO_ORIGEN')), 2) AS ref_regional,
            ROUND(QUANTILE_CONT(precio_lista, 0.15), 2) AS precio_base_origen
        FROM precios_raw
        GROUP BY ean
        HAVING COUNT(*) >= 15;

        COPY ref_nacional TO '{OUTPUT_DIR}/nacional/referencia_origen.json' (FORMAT JSON, ARRAY true);
    """)

    con.execute("""
        CREATE TABLE lista_provincial AS
        SELECT
            p.provincia,
            p.ean,
            ROUND(MEDIAN(p.precio_lista), 2) AS precio_lista_local,
            ROUND(((MEDIAN(p.precio_lista) - n.precio_base_origen) / NULLIF(n.precio_base_origen, 0)) * 100, 1) AS brecha_vs_origen_pct,
            COUNT(*) AS bocas_relevadas
        FROM precios_raw p
        JOIN ref_nacional n ON p.ean = n.ean
        GROUP BY p.provincia, p.ean, n.precio_base_origen;
    """)

    provincias = [r[0] for r in con.execute("SELECT DISTINCT provincia FROM lista_provincial").fetchall()]
    for prov in provincias:
        prov_dir = f"{OUTPUT_DIR}/provincias/{prov}"
        os.makedirs(prov_dir, exist_ok=True)

        con.execute(f"""
            COPY (
                SELECT ean, precio_lista_local, brecha_vs_origen_pct, bocas_relevadas
                FROM lista_provincial
                WHERE provincia = '{prov}'
            ) TO '{prov_dir}/lista_local.json' (FORMAT JSON, ARRAY true);
        """)

        con.execute(f"""
            COPY (
                SELECT
                    p.ean,
                    p.descripcion AS nombre,
                    p.nombre_sucursal AS comercio,
                    p.localidad,
                    p.precio_lista,
                    COALESCE(p.precio_promo, p.precio_lista) AS precio_oferta,
                    l.precio_lista_local AS precio_habitual_plaza,
                    ROUND(((l.precio_lista_local - COALESCE(p.precio_promo, p.precio_lista)) / NULLIF(l.precio_lista_local, 0)) * 100, 1) AS ahorro_pct
                FROM precios_raw p
                JOIN lista_provincial l ON p.provincia = l.provincia AND p.ean = l.ean
                WHERE p.provincia = '{prov}'
                  AND (
                      (p.precio_promo IS NOT NULL AND p.precio_promo > 0 AND p.precio_promo < p.precio_lista)
                      OR (p.precio_lista < l.precio_lista_local * 0.88)
                  )
                ORDER BY ahorro_pct DESC
            ) TO '{prov_dir}/radar_ofertas.json' (FORMAT JSON, ARRAY true);
        """)

    print(f"Listo. Se actualizaron {len(provincias)} provincias.")

if __name__ == "__main__":
    url_zip, fecha_recurso = obtener_url_ultimo_zip()
    if ya_fue_procesado(fecha_recurso):
        print(f"Sin cambios: la lista ({fecha_recurso}) ya fue procesada anteriormente.")
    else:
        descargar_y_extraer(url_zip)
        procesar_con_duckdb()
        guardar_estado(fecha_recurso, url_zip)

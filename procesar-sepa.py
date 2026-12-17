import os
import json
import zipfile
import subprocess
import duckdb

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

def descargar_con_curl(url, destino=None):
    cmd = [
        "curl", "-sS", "-L", "-k",
        "--http1.1",
        "--retry", "3",
        "--tlsv1.2",
        "--ciphers", "DEFAULT:@SECLEVEL=1",
        "-A", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
        "--connect-timeout", "30",
        "--max-time", "300",
        url
    ]
    if destino:
        cmd.extend(["-o", destino])
        subprocess.run(cmd, check=True)
        return None
    else:
        res = subprocess.run(cmd, capture_output=True, text=True, check=True)
        return res.stdout

def obtener_url_ultimo_zip():
    datos = None
    for api_url in APIS_SEPA:
        try:
            print(f"Consultando API: {api_url}")
            raw_json = descargar_con_curl(api_url)
            datos = json.loads(raw_json)
            if datos.get("success"):
                print("Conexión exitosa con la API.")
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
    descargar_con_curl(url_zip, destino=ZIP_PATH)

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

    cols_suc = {r[0] for r in con.execute(f"DESCRIBE SELECT * FROM read_csv_auto('{EXTRACT_DIR}/**/sucursales.csv', union_by_name=true, ignore_errors=true) LIMIT 1").fetchall()}
    col_bandera_suc = "banderas_descripcion" if "banderas_descripcion" in cols_suc else "''"

    con.execute(f"""
        CREATE TABLE sucursales AS
        SELECT DISTINCT
            id_comercio,
            id_bandera,
            id_sucursal,
            TRIM(COALESCE({col_bandera_suc}, '') || ' ' || COALESCE(sucursales_nombre, '')) AS nombre_sucursal,
            sucursales_localidad AS localidad,
            CASE
                WHEN UPPER(TRIM(sucursales_provincia)) IN ('AR-B', 'BUENOS AIRES') THEN 'AR-B'
                WHEN UPPER(TRIM(sucursales_provincia)) IN ('AR-C', 'CABA', 'CAPITAL FEDERAL', 'CIUDAD AUTONOMA DE BUENOS AIRES') THEN 'AR-C'
                WHEN UPPER(TRIM(sucursales_provincia)) IN ('AR-K', 'CATAMARCA') THEN 'AR-K'
                WHEN UPPER(TRIM(sucursales_provincia)) IN ('AR-H', 'CHACO') THEN 'AR-H'
                WHEN UPPER(TRIM(sucursales_provincia)) IN ('AR-U', 'CHUBUT') THEN 'AR-U'
                WHEN UPPER(TRIM(sucursales_provincia)) IN ('AR-X', 'CORDOBA', 'CÓRDOBA') THEN 'AR-X'
                WHEN UPPER(TRIM(sucursales_provincia)) IN ('AR-W', 'CORRIENTES') THEN 'AR-W'
                WHEN UPPER(TRIM(sucursales_provincia)) IN ('AR-E', 'ENTRE RIOS', 'ENTRE RÍOS') THEN 'AR-E'
                WHEN UPPER(TRIM(sucursales_provincia)) IN ('AR-P', 'FORMOSA') THEN 'AR-P'
                WHEN UPPER(TRIM(sucursales_provincia)) IN ('AR-Y', 'JUJUY') THEN 'AR-Y'
                WHEN UPPER(TRIM(sucursales_provincia)) IN ('AR-L', 'LA PAMPA') THEN 'AR-L'
                WHEN UPPER(TRIM(sucursales_provincia)) IN ('AR-F', 'LA RIOJA') THEN 'AR-F'
                WHEN UPPER(TRIM(sucursales_provincia)) IN ('AR-M', 'MENDOZA') THEN 'AR-M'
                WHEN UPPER(TRIM(sucursales_provincia)) IN ('AR-N', 'MISIONES') THEN 'AR-N'
                WHEN UPPER(TRIM(sucursales_provincia)) IN ('AR-Q', 'NEUQUEN', 'NEUQUÉN') THEN 'AR-Q'
                WHEN UPPER(TRIM(sucursales_provincia)) IN ('AR-R', 'RIO NEGRO', 'RÍO NEGRO') THEN 'AR-R'
                WHEN UPPER(TRIM(sucursales_provincia)) IN ('AR-A', 'SALTA') THEN 'AR-A'
                WHEN UPPER(TRIM(sucursales_provincia)) IN ('AR-J', 'SAN JUAN') THEN 'AR-J'
                WHEN UPPER(TRIM(sucursales_provincia)) IN ('AR-D', 'SAN LUIS') THEN 'AR-D'
                WHEN UPPER(TRIM(sucursales_provincia)) IN ('AR-Z', 'SANTA CRUZ') THEN 'AR-Z'
                WHEN UPPER(TRIM(sucursales_provincia)) IN ('AR-S', 'SANTA FE') THEN 'AR-S'
                WHEN UPPER(TRIM(sucursales_provincia)) IN ('AR-G', 'SANTIAGO DEL ESTERO') THEN 'AR-G'
                WHEN UPPER(TRIM(sucursales_provincia)) IN ('AR-V', 'TIERRA DEL FUEGO') THEN 'AR-V'
                WHEN UPPER(TRIM(sucursales_provincia)) IN ('AR-T', 'TUCUMAN', 'TUCUMÁN') THEN 'AR-T'
                ELSE NULL
            END AS provincia
        FROM read_csv_auto('{EXTRACT_DIR}/**/sucursales.csv', union_by_name=true, ignore_errors=true)
        WHERE sucursales_provincia IS NOT NULL;
    """)

    con.execute("DELETE FROM sucursales WHERE provincia IS NULL;")

    try:
        con.execute(f"""
            CREATE TABLE comercios AS
            SELECT DISTINCT
                id_comercio,
                id_bandera,
                TRIM(COALESCE(comercio_bandera_nombre, comercio_razon_social, '')) AS cadena
            FROM read_csv_auto('{EXTRACT_DIR}/**/comercio.csv', union_by_name=true, ignore_errors=true);

            UPDATE sucursales
            SET nombre_sucursal = TRIM(c.cadena || ' - ' || sucursales.nombre_sucursal)
            FROM comercios c
            WHERE sucursales.id_comercio = c.id_comercio
              AND sucursales.id_bandera = c.id_bandera
              AND c.cadena <> ''
              AND POSITION(LOWER(c.cadena) IN LOWER(sucursales.nombre_sucursal)) = 0;
        """)
    except Exception as e:
        print(f"Aviso: no se pudo cruzar comercio.csv ({e}), se mantiene sucursales_nombre.")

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

    cols_prod = {r[0] for r in con.execute(f"DESCRIBE SELECT * FROM read_csv_auto('{EXTRACT_DIR}/**/productos.csv', union_by_name=true, ignore_errors=true) LIMIT 1").fetchall()}
    expr_promo = "TRY_CAST(p.productos_precio_unitario_promo1 AS DOUBLE)" if "productos_precio_unitario_promo1" in cols_prod else "NULL::DOUBLE"
    expr_leyenda = "TRIM(CAST(p.productos_leyenda_promo1 AS VARCHAR))" if "productos_leyenda_promo1" in cols_prod else "NULL::VARCHAR"

    con.execute(f"""
        CREATE TABLE precios_raw AS
        SELECT
            LPAD(TRIM(CAST(p.id_producto AS VARCHAR)), 13, '0') AS ean,
            ANY_VALUE(p.productos_descripcion) OVER (PARTITION BY p.id_producto) AS descripcion,
            CAST(p.productos_precio_lista AS DOUBLE) AS precio_lista,
            {expr_promo} AS precio_promo,
            {expr_leyenda} AS leyenda_promo,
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
          AND LENGTH(TRIM(CAST(p.id_producto AS VARCHAR))) BETWEEN 8 AND 14
          AND NOT REGEXP_MATCHES(
              UPPER(COALESCE(p.productos_descripcion, '')),
              '(AURICULAR|PARLANTE|TELEVISOR|SMART TV|CELULAR|NOTEBOOK|TABLET|HELADERA|LAVARROPAS|MICROONDAS|AIRE ACONDICIONADO|VENTILADOR|ESTUFA|CALEFACTOR|SECADOR DE PELO|LICUADORA|BATIDORA|CAFETERA|TOSTADORA|FREIDORA|ASPIRADORA|MOUSE|TECLADO|CABLE USB|CARGADOR|JOYSTICK|IMPRESORA|MOTOSIERRA|TALADRO|AMOLADORA|LIJADORA|DESTORNILLADOR|MARTILLO|PINTURA|ESMALTE|BARNIZ|NEUMATICO|CUBIERTA|LLANTA|ACEITE MOTOR|LAVAPARABRISA|SILICONA AER|BATERIA AUTO|REMERA|PANTALON|JEAN|BUZO|CAMPERA|ZAPATILLA|ZAPATO|OJOTA|SANDALIA|BOXER|CORPIÑO|SABANA|ACOLCHADO|FRAZADA|ALMOHADA|TOALLA|TOALLON|REPASADOR|CORTINA|MANTEL|SILLON|COLCHON|SOMMIER|PLACARD|ESTANTERIA|BICICLETA|MONOPATIN|PILETA LONA|CARPA|GAZEBO|REPOSERA|JUGUETE|MUÑECA|VASO |VASOS |PLATO |PLATOS |COPA |COPAS |TAZA |TAZAS |JARRO |CUBIERTO|TENEDOR|CUCHILLO|CUCHARA|OLLA |SARTEN|CACEROLA|BIFERA|PAVA |TERMO |MATE |BOMBILLA|ASADERA|FUENTE VIDRIO|HERMETICO|TUPPER|ESCURRIDOR|CESTO BASURA|BALDE |MOPA |ESCOBILLON|TENDER|PERCHA|MOCHILA|CARTUCHERA|CARPETA |CUADERNO|RESMA A4|AGENDA |CALCULADORA|LAPICERA|BIROME|MARCADOR|PIEDRAS SANITARIAS|COLLAR PERRO|CORREA PERRO|CAMA MASCOTA)'
          );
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

        COPY ref_nacional TO '{OUTPUT_DIR}/nacional/referencia_origen.json.gz' (FORMAT JSON, ARRAY true, COMPRESSION GZIP);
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
            ) TO '{prov_dir}/lista_local.json.gz' (FORMAT JSON, ARRAY true, COMPRESSION GZIP);
        """)

        con.execute(f"""
            COPY (
                SELECT
                    p.ean,
                    MAX(p.descripcion) AS nombre,
                    p.nombre_sucursal AS comercio,
                    p.localidad,
                    MIN(p.precio_lista) AS precio_lista,
                    MIN(
                        CASE
                            WHEN p.precio_promo IS NOT NULL
                             AND p.precio_promo > (l.precio_lista_local * 0.35)
                             AND p.precio_promo < p.precio_lista
                            THEN p.precio_promo
                            ELSE p.precio_lista
                        END
                    ) AS precio_oferta,
                    MAX(NULLIF(p.leyenda_promo, '')) AS promo_texto,
                    l.precio_lista_local AS precio_habitual_plaza,
                    ROUND(
                        ((l.precio_lista_local - MIN(
                            CASE
                                WHEN p.precio_promo IS NOT NULL
                                 AND p.precio_promo > (l.precio_lista_local * 0.35)
                                 AND p.precio_promo < p.precio_lista
                                THEN p.precio_promo
                                ELSE p.precio_lista
                            END
                        )) / NULLIF(l.precio_lista_local, 0)) * 100, 1
                    ) AS ahorro_pct
                FROM precios_raw p
                JOIN lista_provincial l ON p.provincia = l.provincia AND p.ean = l.ean
                WHERE p.provincia = '{prov}'
                  AND (
                      (p.precio_promo IS NOT NULL AND p.precio_promo > (l.precio_lista_local * 0.35) AND p.precio_promo < p.precio_lista)
                      OR (p.precio_lista < l.precio_lista_local * 0.85 AND p.precio_lista > l.precio_lista_local * 0.35)
                  )
                GROUP BY p.ean, p.nombre_sucursal, p.localidad, l.precio_lista_local
                HAVING ahorro_pct BETWEEN 15.0 AND 65.0
                ORDER BY ahorro_pct DESC
                LIMIT 5000
            ) TO '{prov_dir}/radar_ofertas.json.gz' (FORMAT JSON, ARRAY true, COMPRESSION GZIP);
        """)

    print(f"Listo. Se actualizaron {len(provincias)} provincias en formato .json.gz.")

if __name__ == "__main__":
    url_zip, fecha_recurso = obtener_url_ultimo_zip()
    if ya_fue_procesado(fecha_recurso):
        print(f"Sin cambios: la lista ({fecha_recurso}) ya fue procesada anteriormente.")
    else:
        descargar_y_extraer(url_zip)
        procesar_con_duckdb()
        guardar_estado(fecha_recurso, url_zip)

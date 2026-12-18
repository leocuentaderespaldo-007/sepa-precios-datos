import os
import json
import shutil
import zipfile
import subprocess
import duckdb

APIS_MINORISTA = [
    "https://datos.gob.ar/api/3/action/package_show?id=produccion-precios-claros---base-sepa",
    "https://datos.produccion.gob.ar/api/3/action/package_show?id=sepa-precios"
]

APIS_MAYORISTA = [
    "https://datos.gob.ar/api/3/action/package_show?id=produccion-precios-claros---sepa-mayorista",
    "https://datos.produccion.gob.ar/api/3/action/package_show?id=precios-claros-sepa-mayoristas"
]

ZIP_MIN_PATH = "/tmp/sepa_min.zip"
ZIP_MAY_PATH = "/tmp/sepa_may.zip"
EXTRACT_MIN_DIR = "/tmp/sepa_data_min"
EXTRACT_MAY_DIR = "/tmp/sepa_data_may"
OUTPUT_DIR = "data"
ESTADO_FILE = f"{OUTPUT_DIR}/ultima_actualizacion.json"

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

def obtener_url_ultimo_zip(lista_apis, etiqueta):
    datos = None
    for api_url in lista_apis:
        try:
            print(f"Consultando API ({etiqueta}): {api_url}")
            raw_json = descargar_con_curl(api_url)
            datos = json.loads(raw_json)
            if datos.get("success"):
                print(f"Conexión exitosa ({etiqueta}).")
                break
        except Exception as e:
            print(f"Fallo en {api_url}: {e}")

    if not datos or not datos.get("success"):
        return None, None

    recursos = datos["result"]["resources"]
    zips = [
        r for r in recursos
        if r.get("format", "").upper() == "ZIP" or r.get("url", "").lower().endswith(".zip")
    ]
    if not zips:
        return None, None

    zips.sort(key=lambda r: r.get("last_modified") or r.get("created") or "", reverse=True)
    ultimo = zips[0]
    return ultimo["url"], ultimo.get("last_modified") or ultimo.get("created") or ultimo["id"]

def ya_fue_procesado(clave_version):
    if not os.path.exists(ESTADO_FILE):
        return False
    with open(ESTADO_FILE, "r", encoding="utf-8") as f:
        estado = json.load(f)
    return estado.get("ultima_fecha") == clave_version

def guardar_estado(clave_version, url_min, url_may):
    with open(ESTADO_FILE, "w", encoding="utf-8") as f:
        json.dump({
            "ultima_fecha": clave_version,
            "url_minorista": url_min,
            "url_mayorista": url_may
        }, f, indent=2)

def descargar_y_extraer(url_zip, zip_path, extract_dir):
    shutil.rmtree(extract_dir, ignore_errors=True)
    os.makedirs(extract_dir, exist_ok=True)
    print(f"Descargando ZIP en {zip_path}...")
    descargar_con_curl(url_zip, destino=zip_path)

    with zipfile.ZipFile(zip_path, "r") as z:
        z.extractall(extract_dir)

    for root, _, files in os.walk(extract_dir):
        for file in files:
            if file.lower().endswith(".zip"):
                sub_zip = os.path.join(root, file)
                destino_sub = os.path.join(root, file[:-4])
                with zipfile.ZipFile(sub_zip, "r") as sz:
                    sz.extractall(destino_sub)
def cargar_lote_en_duckdb(con, extract_dir, tabla_destino):
    cols_suc = {r[0] for r in con.execute(f"DESCRIBE SELECT * FROM read_csv_auto('{extract_dir}/**/sucursales.csv', union_by_name=true, ignore_errors=true) LIMIT 1").fetchall()}
    col_bandera_suc = "banderas_descripcion" if "banderas_descripcion" in cols_suc else "''"

    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE tmp_sucursales AS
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
        FROM read_csv_auto('{extract_dir}/**/sucursales.csv', union_by_name=true, ignore_errors=true)
        WHERE sucursales_provincia IS NOT NULL;
    """)
    con.execute("DELETE FROM tmp_sucursales WHERE provincia IS NULL;")

    try:
        con.execute(f"""
            CREATE OR REPLACE TEMP TABLE tmp_comercios AS
            SELECT DISTINCT
                id_comercio,
                id_bandera,
                TRIM(COALESCE(comercio_bandera_nombre, comercio_razon_social, '')) AS cadena
            FROM read_csv_auto('{extract_dir}/**/comercio.csv', union_by_name=true, ignore_errors=true);

            UPDATE tmp_sucursales
            SET nombre_sucursal = TRIM(c.cadena || ' - ' || tmp_sucursales.nombre_sucursal)
            FROM tmp_comercios c
            WHERE tmp_sucursales.id_comercio = c.id_comercio
              AND tmp_sucursales.id_bandera = c.id_bandera
              AND c.cadena <> ''
              AND POSITION(LOWER(c.cadena) IN LOWER(tmp_sucursales.nombre_sucursal)) = 0;
        """)
    except Exception:
        pass

    cols_prod = {r[0] for r in con.execute(f"DESCRIBE SELECT * FROM read_csv_auto('{extract_dir}/**/productos.csv', union_by_name=true, ignore_errors=true) LIMIT 1").fetchall()}

    partes_precio = []
    if "productos_precio_lista" in cols_prod:
        partes_precio.append("TRY_CAST(REPLACE(CAST(p.productos_precio_lista AS VARCHAR), ',', '.') AS DOUBLE)")
    if "precio_unitario_bulto_por_unidad_venta_con_iva" in cols_prod:
        partes_precio.append("TRY_CAST(REPLACE(CAST(p.precio_unitario_bulto_por_unidad_venta_con_iva AS VARCHAR), ',', '.') AS DOUBLE)")
    if "precio_bulto_con_iva" in cols_prod:
        partes_precio.append("TRY_CAST(REPLACE(CAST(p.precio_bulto_con_iva AS VARCHAR), ',', '.') AS DOUBLE)")

    expr_precio = f"COALESCE({', '.join(partes_precio)})" if partes_precio else "NULL::DOUBLE"

    expr_p1 = "TRY_CAST(REPLACE(CAST(p.productos_precio_unitario_promo1 AS VARCHAR), ',', '.') AS DOUBLE)" if "productos_precio_unitario_promo1" in cols_prod else ("TRY_CAST(REPLACE(CAST(p.productos_precio_unitario_con_iva_promo1 AS VARCHAR), ',', '.') AS DOUBLE)" if "productos_precio_unitario_con_iva_promo1" in cols_prod else "NULL::DOUBLE")
    expr_p2 = "TRY_CAST(REPLACE(CAST(p.productos_precio_unitario_promo2 AS VARCHAR), ',', '.') AS DOUBLE)" if "productos_precio_unitario_promo2" in cols_prod else ("TRY_CAST(REPLACE(CAST(p.productos_precio_unitario_con_iva_promo2 AS VARCHAR), ',', '.') AS DOUBLE)" if "productos_precio_unitario_con_iva_promo2" in cols_prod else "NULL::DOUBLE")
    expr_l1 = "NULLIF(TRIM(CAST(p.productos_leyenda_promo1 AS VARCHAR)), '')" if "productos_leyenda_promo1" in cols_prod else "NULL::VARCHAR"
    expr_l2 = "NULLIF(TRIM(CAST(p.productos_leyenda_promo2 AS VARCHAR)), '')" if "productos_leyenda_promo2" in cols_prod else "NULL::VARCHAR"

    con.execute(f"""
        CREATE TABLE {tabla_destino} AS
        SELECT
            LPAD(REGEXP_REPLACE(TRIM(CAST(p.id_producto AS VARCHAR)), '\\D', '', 'g'), 13, '0') AS ean,
            ANY_VALUE(p.productos_descripcion) OVER (PARTITION BY p.id_producto) AS descripcion,
            {expr_precio} AS precio_lista,
            {expr_p1} AS promo1,
            {expr_p2} AS promo2,
            {expr_l1} AS leyenda1,
            {expr_l2} AS leyenda2,
            s.provincia,
            COALESCE(c.corredor, 'INTERIOR') AS corredor,
            s.nombre_sucursal,
            s.localidad
        FROM read_csv_auto('{extract_dir}/**/productos.csv', union_by_name=true, ignore_errors=true, all_varchar=true) p
        JOIN tmp_sucursales s
          ON TRIM(CAST(p.id_comercio AS VARCHAR)) = TRIM(CAST(s.id_comercio AS VARCHAR))
         AND TRIM(CAST(p.id_bandera AS VARCHAR)) = TRIM(CAST(s.id_bandera AS VARCHAR))
         AND TRIM(CAST(p.id_sucursal AS VARCHAR)) = TRIM(CAST(s.id_sucursal AS VARCHAR))
        LEFT JOIN corredores c ON s.provincia = c.provincia
        WHERE {expr_precio} > 10
          AND LENGTH(REGEXP_REPLACE(TRIM(CAST(p.id_producto AS VARCHAR)), '\\D', '', 'g')) BETWEEN 8 AND 14
          AND REGEXP_MATCHES(
              UPPER(COALESCE(p.productos_descripcion, '')),
              '(GASEOSA|GASEO|AGUA |JUGO|CERVEZA|VINO|FERNET|APERITIVO|ENERGIZANTE|ISOTONICA|SOD[AE]|AMARG|SIDRA|CHAMPAGNE|WHISKY|VODKA|GIN |RON |LICOR|GALLETIT|GALL|ALFAJOR|CHOCOLAT|CHOC|CARAMEL|CHICLE|GOMIT|TURRON|OBLEA|BOMBOM|BIZCOCH|BUDIN|PAN DULCE|MAGDALENA|VAINILLA|TOSTAD|SNACK|PAPAS FRIT|CHIZITO|PALITO|MANI |YERBA|YERB|CAFE|TE |MATE COCIDO|AZUCAR|AZUC|EDULCORANTE|CACAO|HARINA|ARROZ|FIDEO|PASTA |POLENTA|PURE|P\\.TOMATE|ACEITE |VINAGRE|ACETO|SAL |MAYONESA|KETCHUP|MOSTAZA|SALSA |CONDIMENTO|ESPECIA|CALDO|SOPA|ATUN|SARDINA|CABALLA|ARVEJA|CHOCLO|LENTEJA|POROTO|GARBANZO|TOMATE|MERMELADA|DULCE DE LECHE|MIEL|CEREAL|AVENA|GRANOLA|PAN |PREPIZZA|TAPA EMPANADA|TAPA PASCUALINA|LECHE|YOGUR|MANTECA|MARGARINA|CREMA DE LECHE|QUESO|RICOTA|FLAN|POSTRE|DULCE DE BATATA|DULCE DE MEMBRILLO|JAMON|SALAME|MORTADELA|PALETA|SALCHICHA|HAMBURGUESA|MILANESA|POLLO|CARNE|ASADO|CHORIZO|MORCILLA|HUEVO|PAPA |CEBOLLA|ZANAHORIA|LECHUGA|BANANA|MANZANA|NARANJA|MANDARINA|LIMON|FRUTILLA|DURAZNO|PERA |UVA |PALTA|AJO|PIMIENTO|MORRON|ZAPALLO|BATATA|DETERGENTE|DETERG|LAVANDINA|LAVAND|DESINFECTANTE|JABON|SUAVIZANTE|LIMPIADOR|DESODORANTE|DESOD|ANTITRANSPIRANTE|SHAMPOO|SHAMP|ACONDICIONADOR|CREMA DENTAL|DENTIFRICO|CEPILLO DENTAL|ENJUAGUE BUCAL|TOALLA FEMENINA|TAMPON|PAÑAL|ALGODON|HISOPO|PAÑUELO|PAPEL HIGIENICO|ROLLO DE COCINA|SERVILLETA|BOLSA RESIDUO|ESPONJA|INSECTICIDA|REPELENTE|ESPIRAL|PRESERVATIVO|ANALGESICO|IBUPROFENO|PARACETAMOL|ASPIRINA|CURITA|ALCOHOL|PERVINOX|ALIMENTO PERRO|ALIMENTO GATO)'
          )
          AND NOT REGEXP_MATCHES(
              UPPER(COALESCE(p.productos_descripcion, '')),
              '(AURICULAR|PARLANTE|RADIO|TELEVISOR|SMART TV|CELULAR|NOTEBOOK|TABLET|HELADERA|LAVARROPAS|MICROONDAS|AIRE ACONDICIONADO|VENTILADOR|ESTUFA|CALEFACTOR|SECADOR|PLANCHA|LICUADORA|BATIDORA|CAFETERA|TOSTADORA|FREIDORA|ASPIRADORA|MOUSE|TECLADO|CABLE|CARGADOR|JOYSTICK|IMPRESORA|MOTOSIERRA|TALADRO|AMOLADORA|LIJADORA|DESTORNILLADOR|MARTILLO|TUBO|CARRETILLA|PINTURA|ESMALTE|BARNIZ|NEUMATICO|CUBIERTA|LLANTA|ACEITE MOTOR|LAVAPARABRISA|SILICONA AER|BATERIA AUTO|REMERA|PANTALON|SHORT|MUSCULOSA|GUARDAPOLVO|JEAN|BUZO|CAMPERA|ZAPATILLA|ZAPATO|OJOTA|SANDALIA|BOXER|CORPIÑO|TELA |SABANA|ACOLCHADO|FRAZADA|ALMOHADA|TOALLA |TOALLON|REPASADOR|CORTINA|MANTEL|SILLON|COLCHON|SOMMIER|PLACARD|ESTANTERIA|BICICLETA|MONOPATIN|PILETA|INFLABLE|BOTE|CARPA|GAZEBO|REPOSERA|VALIJA|MOCHILA|CARTUCHERA|JUGUETE|MUÑECA|GABBY|BUSHI|GLOBO|PULSERA|ADORNO|VASO |VASOS |PLATO |PLATOS |COPA |COPAS |TAZA |TAZAS |JARRO |CUBIERTO|TENEDOR|CUCHILLO|CUCHARA|OLLA |SARTEN|CACEROLA|BIFERA|PAVA |TERMO |BOMBILLA|ASADERA|FUENTE VIDRIO|HERMETICO|TUPPER|ESCURRIDOR|CESTO|BALDE |MOPA |ESCOBILLON|TENDER|PERCHA)'
          );
    """)

    total = con.execute(f"SELECT COUNT(*) FROM {tabla_destino}").fetchone()[0]
    print(f"Tabla {tabla_destino} cargada con {total} registros.")

def procesar_con_duckdb(tiene_mayorista):
    print("Iniciando procesamiento con DuckDB (Minorista + Mayorista)...")
    con = duckdb.connect(database=":memory:")
    con.execute("SET memory_limit='4GB';")
    con.execute("SET threads=4;")

    con.execute("""
        CREATE TABLE corredores AS
        SELECT * FROM (VALUES
            ('AR-B', 'CENTRO_IND'), ('AR-C', 'CENTRO_IND'), ('AR-X', 'CENTRO_IND'), ('AR-S', 'CENTRO_IND'),
            ('AR-N', 'NEA_ORIGEN'), ('AR-W', 'NEA_ORIGEN'),
            ('AR-T', 'NOA_ORIGEN'), ('AR-A', 'NOA_ORIGEN'), ('AR-Y', 'NOA_ORIGEN'),
            ('AR-M', 'CUYO_ORIGEN'), ('AR-J', 'CUYO_ORIGEN')
        ) AS t(provincia, corredor);
    """)

    cargar_lote_en_duckdb(con, EXTRACT_MIN_DIR, "precios_min")

    if tiene_mayorista:
        cargar_lote_en_duckdb(con, EXTRACT_MAY_DIR, "precios_may")
    else:
        con.execute("CREATE TABLE precios_may AS SELECT * FROM precios_min WHERE 1=0;")

    con.execute(f"""
        CREATE TABLE ref_nacional AS
        WITH may_nac AS (
            SELECT ean, MAX(descripcion) AS nombre_may, ROUND(QUANTILE_CONT(precio_lista, 0.05), 2) AS precio_mayorista_origen
            FROM precios_may
            GROUP BY ean
        ),
        min_nac AS (
            SELECT
                ean,
                MAX(descripcion) AS nombre,
                ROUND(QUANTILE_CONT(precio_lista, 0.25) FILTER (WHERE corredor = 'CENTRO_IND'), 2) AS ref_centro,
                ROUND(QUANTILE_CONT(precio_lista, 0.25) FILTER (WHERE corredor IN ('NEA_ORIGEN', 'NOA_ORIGEN', 'CUYO_ORIGEN')), 2) AS ref_regional,
                ROUND(QUANTILE_CONT(precio_lista, 0.15), 2) AS precio_base_origen
            FROM precios_min
            GROUP BY ean
            HAVING COUNT(*) >= 3
        )
        SELECT
            COALESCE(m.ean, y.ean) AS ean,
            COALESCE(m.nombre, y.nombre_may) AS nombre,
            m.ref_centro,
            m.ref_regional,
            COALESCE(m.precio_base_origen, y.precio_mayorista_origen) AS precio_base_origen,
            y.precio_mayorista_origen
        FROM min_nac m
        FULL OUTER JOIN may_nac y ON m.ean = y.ean;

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
        FROM precios_min p
        JOIN ref_nacional n ON p.ean = n.ean
        GROUP BY p.provincia, p.ean, n.precio_base_origen;
    """)

    provincias = [r[0] for r in con.execute("SELECT DISTINCT provincia FROM lista_provincial UNION SELECT DISTINCT provincia FROM precios_may").fetchall()]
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
                    m.ean,
                    MAX(m.descripcion) AS nombre,
                    ARG_MIN(m.nombre_sucursal, m.precio_lista) AS comercio_mayorista,
                    ARG_MIN(m.localidad, m.precio_lista) AS localidad,
                    ROUND(MIN(m.precio_lista), 2) AS precio_mayorista_local,
                    l.precio_lista_local AS precio_minorista_plaza,
                    ROUND(((l.precio_lista_local - MIN(m.precio_lista)) / NULLIF(l.precio_lista_local, 0)) * 100, 1) AS ahorro_vs_minorista_pct
                FROM precios_may m
                LEFT JOIN lista_provincial l ON m.provincia = l.provincia AND m.ean = l.ean
                WHERE m.provincia = '{prov}'
                GROUP BY m.ean, l.precio_lista_local
            ) TO '{prov_dir}/mayoristas_local.json.gz' (FORMAT JSON, ARRAY true, COMPRESSION GZIP);
        """)

        con.execute(f"""
            COPY (
                WITH ofertas_eval AS (
                    SELECT
                        p.ean,
                        p.descripcion,
                        p.nombre_sucursal,
                        p.localidad,
                        p.precio_lista,
                        l.precio_lista_local,
                        LEAST(
                            p.precio_lista,
                            CASE WHEN p.promo1 IS NOT NULL AND p.promo1 > (l.precio_lista_local * 0.35) AND p.promo1 < p.precio_lista THEN p.promo1 ELSE 999999999 END,
                            CASE WHEN p.promo2 IS NOT NULL AND p.promo2 > (l.precio_lista_local * 0.35) AND p.promo2 < p.precio_lista THEN p.promo2 ELSE 999999999 END
                        ) AS mejor_precio,
                        COALESCE(
                            CASE WHEN p.promo2 IS NOT NULL AND p.promo2 > (l.precio_lista_local * 0.35) AND p.promo2 < COALESCE(p.promo1, p.precio_lista) THEN p.leyenda2 ELSE NULL END,
                            p.leyenda1,
                            p.leyenda2
                        ) AS texto_promo
                    FROM precios_min p
                    JOIN lista_provincial l ON p.provincia = l.provincia AND p.ean = l.ean
                    WHERE p.provincia = '{prov}'
                )
                SELECT
                    ean,
                    MAX(descripcion) AS nombre,
                    nombre_sucursal AS comercio,
                    localidad,
                    MIN(precio_lista) AS precio_lista,
                    MIN(mejor_precio) AS precio_oferta,
                    MAX(texto_promo) AS promo_texto,
                    precio_lista_local AS precio_habitual_plaza,
                    ROUND(((precio_lista_local - MIN(mejor_precio)) / NULLIF(precio_lista_local, 0)) * 100, 1) AS ahorro_pct
                FROM ofertas_eval
                WHERE mejor_precio < precio_lista_local * 0.88
                GROUP BY ean, nombre_sucursal, localidad, precio_lista_local
                HAVING ahorro_pct BETWEEN 12.0 AND 65.0
                ORDER BY ahorro_pct DESC
                LIMIT 5000
            ) TO '{prov_dir}/radar_ofertas.json.gz' (FORMAT JSON, ARRAY true, COMPRESSION GZIP);
        """)

    print(f"Listo. Se actualizaron {len(provincias)} provincias con datos minoristas y mayoristas.")

if __name__ == "__main__":
    url_min, fecha_min = obtener_url_ultimo_zip(APIS_MINORISTA, "Minorista")
    if not url_min:
        raise RuntimeError("No se pudo obtener el ZIP minorista de SEPA.")

    url_may, fecha_may = obtener_url_ultimo_zip(APIS_MAYORISTA, "Mayorista")
    clave_version = f"{fecha_min}|{fecha_may or 'sin_may'}"

    if ya_fue_procesado(clave_version):
        print(f"Sin cambios: la versión ({clave_version}) ya fue procesada.")
    else:
        descargar_y_extraer(url_min, ZIP_MIN_PATH, EXTRACT_MIN_DIR)
        tiene_may = False
        if url_may:
            try:
                descargar_y_extraer(url_may, ZIP_MAY_PATH, EXTRACT_MAY_DIR)
                tiene_may = True
            except Exception as e:
                print(f"Aviso: falló descarga mayorista ({e}), continuando solo con minorista.")
        procesar_con_duckdb(tiene_may)
        guardar_estado(clave_version, url_min, url_may)

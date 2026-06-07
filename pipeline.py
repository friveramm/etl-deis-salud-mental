import io
import requests
import zipfile
import pandas as pd

def run_etl():
    print("Inicio del Pipeline ETL DEIS - Salud Mental 2026")
    
    # 1. EXTRACCIÓN: Descarga directa desde el permalink del Minsal
    url = "https://repositoriodeis.minsal.cl/SistemaAtencionesUrgencia/AtencionesUrgencia2026.zip"
    print("Descarga de datos acumulados desde el DEIS...")
    
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status() 
    except requests.exceptions.RequestException as e:
        print(f"Error al descargar los datos: {e}")
        return

    # 2. PROCESAMIENTO EN MEMORIA
    print("Descomprimiendo archivo en memoria RAM...")
    with zipfile.ZipFile(io.BytesIO(response.content)) as z:
        csv_name = z.namelist()[0]
        df_completo = pd.read_csv(
            z.open(csv_name), 
            sep=';', 
            encoding='latin-1', 
            # ID del establecimiento es de este estilo: 01-912
            dtype={'IdEstablecimiento': str}
        )

    print(f"Archivo original cargado. Total de filas: {len(df_completo)}")

    # 3. TRANSFORMACIÓN / FILTRADO: Lógica de negocio validada
    # 35: Lesiones autoinfligidas intencionalmente
    # 37-41: Atenciones ambulatorias específicas de salud mental
    # 42: Hospitalizaciones derivadas por trastornos mentales
    ids_salud_mental = [35, 37, 38, 39, 40, 41, 42]
    
    print("Filtrando registros de salud mental y hospitalizaciones...")
    df_filtrado = df_completo[df_completo['IdCausa'].isin(ids_salud_mental)].copy()

    # Selección de columnas de interés para optimizar la base de datos y Looker Studio
    columnas_interes = [
        'IdEstablecimiento', 'NEstablecimiento', 'IdCausa', 'GlosaCausa',
        'Total', 'Menores_1', 'De_1_a_4', 'De_5_a_14', 'De_15_a_64', 'De_65_y_mas',
        'fecha', 'NombreRegion', 'NombreComuna', 'GLOSATIPOESTABLECIMIENTO'
    ]
    
    df_final = df_filtrado[columnas_interes]
    
    print("ETL completado exitosamente.")
    print(f"Total de registros filtrados listos para almacenar: {len(df_final)}")
    
    return df_final

if __name__ == "__main__":
    df_datos = run_etl()
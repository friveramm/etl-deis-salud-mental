import io
import os
import sys
import requests
import zipfile
import pandas as pd
from sqlalchemy import create_engine
from sqlalchemy.types import VARCHAR

def run_etl():
    print("Inicio del Pipeline ETL DEIS - Salud Mental 2026")
    
    # 0. SEGURIDAD: Obtener la URI de conexión de las variables de entorno del sistema
    DATABASE_URL = os.getenv("DATABASE_URL")
    if not DATABASE_URL:
        print("Error crítico: La variable de entorno 'DATABASE_URL' no está configurada.")
        # Debugging: Mostrar un mensaje claro para el usuario final sobre cómo configurar la variable de entorno
        print("Por favor, ejecuta: export DATABASE_URL='tu_connection_string'")
        sys.exit(1)
    
    # Asegurar que la URI empiece con 'postgresql://' para compatibilidad con SQLAlchemy
    if DATABASE_URL.startswith("postgres://"):
        DATABASE_URL = DATABASE_URL.replace("postgres://", "postgresql://", 1)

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
        # Forzamos IdEstablecimiento a str por el formato con guion (ej. 01-912)
        df_completo = pd.read_csv(
            z.open(csv_name), 
            sep=';', 
            encoding='latin-1', 
            dtype={'IdEstablecimiento': str}
        )

    print(f"Archivo original cargado. Total de filas: {len(df_completo)}")

    # 3. TRANSFORMACIÓN / FILTRADO: Lógica de negocio de Salud Mental validada
    ids_salud_mental = [35, 37, 38, 39, 40, 41, 42]
    print("Filtrando registros de salud mental y hospitalizaciones...")
    df_filtrado = df_completo[df_completo['IdCausa'].isin(ids_salud_mental)].copy()

    # Selección de columnas de interés optimizadas para el modelo de negocio
    columnas_interes = [
        'IdEstablecimiento', 'NEstablecimiento', 'IdCausa', 'GlosaCausa',
        'Total', 'Menores_1', 'De_1_a_4', 'De_5_a_14', 'De_15_a_64', 'De_65_y_mas',
        'fecha', 'NombreRegion', 'NombreComuna', 'GLOSATIPOESTABLECIMIENTO'
    ]
    
    # Corrección 1. Agregar .copy() para poder modificar la columna sin alertas de Pandas
    df_final = df_filtrado[columnas_interes].copy()
    
    # Corrección 2. Forzar a Pandas a leer la fecha en formato chileno (Día/Mes/Año)
    print("Estandarizando el formato de fechas...")
    df_final['fecha'] = pd.to_datetime(df_final['fecha'], format='%d/%m/%Y')
    
    print(f"Transformación lista. Total registros a cargar: {len(df_final)}")

    # 4. CARGA: Inyección directa a PostgreSQL en Neon.tech
    print("Conectando con PostgreSQL en Neon Cloud...")
    try:
        # Creamos el motor de conexión de SQLAlchemy
        engine = create_engine(DATABASE_URL)
        
        print("Iniciando la carga de datos (Estrategia: Truncate and Load)...")
        # if_exists='replace' se encarga de truncar/reemplazar la tabla cada mañana con la data nueva
        df_final.to_sql(
            name='atenciones_salud_mental_2026',
            con=engine,
            if_exists='replace',
            index=False,
            chunksize=50000, 
            dtype={'IdEstablecimiento': VARCHAR(20)}
        )
        print("Carga completada con éxito en la nube.")
        
    except Exception as e:
        print(f"Error crítico durante la carga en la base de datos: {e}")
        return

    print("Pipeline ETL Completado Exitosamente")
    return df_final

if __name__ == "__main__":
    df_datos = run_etl()
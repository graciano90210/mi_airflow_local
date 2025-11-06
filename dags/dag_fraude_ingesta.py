import pandas as pd
from airflow.decorators import dag, task
from airflow.utils.dates import days_ago
import os

# --- 1. Definir Rutas (Paths) ---
# Esta es la ruta *DENTRO* del contenedor de Airflow.
# Como pusimos el CSV en la carpeta 'dags', esta es la ruta mágica.
AIRFLOW_HOME = os.getenv('AIRFLOW_HOME', '/opt/airflow')
RAW_DATA_PATH = os.path.join(AIRFLOW_HOME, 'dags', 'creditcard.csv')
SILVER_DATA_PATH = os.path.join(AIRFLOW_HOME, 'dags', 'transactions.parquet')


# --- 2. Definición del DAG ---
@dag(
    dag_id='fraude_01_ingesta_bronce_a_plata',
    description='Toma el CSV crudo y lo convierte a Parquet (Plata).',
    schedule_interval=None,  # No se ejecuta automáticamente (solo manual)
    start_date=days_ago(1),  # Fecha de inicio (ayer)
    catchup=False,  # No intentes correr ejecuciones pasadas
    tags=['fraude', 'proyecto', 'fase_1'],
)
def ingest_pipeline():
    """
    DAG para procesar datos de fraude de Bronce a Plata.
    """

    @task
    def leer_y_transformar_datos():
        """
        Lee el CSV crudo, renombra la columna y lo guarda como Parquet.
        """
        print(f"Leyendo datos crudos desde {RAW_DATA_PATH}...")
        try:
            df = pd.read_csv(RAW_DATA_PATH)
        except FileNotFoundError:
            print(f"¡Error! No se encontró el archivo en {RAW_DATA_PATH}")
            raise

        print(f"Datos crudos cargados: {df.shape[0]} filas.")

        print("Transformando datos (Nivel Plata)...")
        df_silver = df.copy()
        df_silver.rename(columns={'Class': 'is_fraud'}, inplace=True)

        print("Guardando datos 'Plata' en formato Parquet...")
        df_silver.to_parquet(SILVER_DATA_PATH, engine='pyarrow', index=False)

        print(f"¡Datos Plata guardados exitosamente en {SILVER_DATA_PATH}!")
        return SILVER_DATA_PATH

    # Esta es la única tarea en nuestro pipeline
    leer_y_transformar_datos()


# Esta línea "activa" el DAG para que Airflow lo vea
ingest_pipeline()
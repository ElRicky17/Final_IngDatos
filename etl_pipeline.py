import pandas as pd
import numpy as np
from pathlib import Path
import json
from datetime import datetime
import warnings
warnings.filterwarnings('ignore')

class ExportacionesETL: 
    def __init__(self, base_path="./data_lake"):
        self.base_path = Path(base_path)
        self.bronze_path = self.base_path / "bronze"
        self.silver_path = self.base_path / "silver"
        self.gold_path = self.base_path / "gold"
        
        #  estructura de carpetas
        for path in [self.bronze_path, self.silver_path, self.gold_path]:
            path.mkdir(parents=True, exist_ok=True)
        
        self.metadata = {
            'pipeline_version': '1.0',
            'execution_date': datetime.now().isoformat(),
            'transformations': []
        }
    
    def ingest_to_bronze(self, file_path, mes):    
        try:
            # Detectar tipo de archivo
            file_extension = Path(file_path).suffix.lower()
            
            if file_extension == '.csv':
                print("   Leyendo archivo CSV...")
                df = pd.read_csv(file_path, low_memory=False)
            elif file_extension in ['.xlsx', '.xls']:
                print("   Leyendo archivo Excel...")
                # Leer Excel la DIAN generalmente usa la primera hoja
                df = pd.read_excel(file_path, sheet_name=0, engine='openpyxl')
            else:
                raise ValueError(f"Formato no soportado: {file_extension}. Use CSV o XLSX")

            
            # Añadir metadata de ingesta
            df['_ingestion_date'] = datetime.now().isoformat()
            df['_source_file'] = Path(file_path).name
            
            # Guardar en Bronze
            output_path = self.bronze_path / f"exportaciones_{mes}.parquet"
            df.to_parquet(output_path, index=False)
            
            self.metadata['transformations'].append({
                'layer': 'bronze',
                'mes': mes,
                'records': len(df),
                'timestamp': datetime.now().isoformat()
            })
            
            print(f"Bronze: {len(df):,} registros guardados")
            return df
            
        except Exception as e:
            print(f" Error en Bronze: {e}")
            raise
    
    def transform_to_silver(self, mes):
        print(f"\n Transformación Silver - {mes}")
        
        # Leer desde Bronze
        bronze_file = self.bronze_path / f"exportaciones_{mes}.parquet"
        df = pd.read_parquet(bronze_file)
        
        initial_records = len(df)
        
        # 1. Limpieza de columnas
        df.columns = df.columns.str.strip().str.upper()
        
        # 2. Conversión de tipos de datos
        numeric_cols = ['VALOR_FOB_USD', 'VALOR_FOB_PESOS', 'PESO_NETO_KGS', 
                       'PESO_BRUTO_KGS', 'CANTIDAD_UNIDADES_FISICAS']
        
        for col in numeric_cols:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors='coerce')
        
        # 3. Validaciones de calidad
        df = df[df['VALOR_FOB_USD'].notna()]  # Eliminar registros sin valor FOB
        df = df[df['VALOR_FOB_USD'] > 0]  # Valores positivos
        
        # 4. Estandarización de fechas
        if 'FECHA_DECLARACION_EXPORTACION' in df.columns:
            df['FECHA_DECLARACION_EXPORTACION'] = pd.to_datetime(
                df['FECHA_DECLARACION_EXPORTACION'], 
                format='%Y%m%d', 
                errors='coerce'
            )
        
        # 5. Limpieza de texto
        text_cols = ['RAZON_SOCIAL_EXPORTADOR', 'PAIS_DESTINO_FINAL', 
                    'REGION_DE_ORIGEN', 'MODALIDAD_EXPORTACION']
        
        for col in text_cols:
            if col in df.columns:
                df[col] = df[col].str.strip().str.upper()
        
        # 6. Crear identificadores únicos
        df['ID_EXPORTACION'] = df.apply(
            lambda x: f"{x.get('FECHA_PROCESO', '')}_{x.get('NUMERO_SERIE', '')}_{x.get('NIT_EXPORTADOR', '')}", 
            axis=1
        )
        
        # 7. Metadata de calidad
        df['_quality_score'] = 1.0  # Todos pasaron validaciones básicas
        df['_processed_date'] = datetime.now().isoformat()
        
        # Guardar en Silver
        output_path = self.silver_path / f"exportaciones_{mes}_clean.parquet"
        df.to_parquet(output_path, index=False)
        
        records_cleaned = len(df)
        records_removed = initial_records - records_cleaned
        
        self.metadata['transformations'].append({
            'layer': 'silver',
            'mes': mes,
            'records_in': initial_records,
            'records_out': records_cleaned,
            'records_removed': records_removed,
            'removal_rate': f"{(records_removed/initial_records)*100:.2f}%"
        })
        
        print(f" Silver: {records_cleaned:,} registros limpios")
        print(f"   Removidos: {records_removed:,} ({(records_removed/initial_records)*100:.2f}%)")
        
        return df
    
    def aggregate_to_gold(self, meses):
        """
        Agregaciones y tablas analíticas - Capa Gold
        """
        print(f"\nAgregación Gold - {len(meses)} meses")
        
        # Leer todos los meses desde Silver
        dfs = []
        for mes in meses:
            silver_file = self.silver_path / f"exportaciones_{mes}_clean.parquet"
            if silver_file.exists():
                df = pd.read_parquet(silver_file)
                dfs.append(df)
        
        df_all = pd.concat(dfs, ignore_index=True)
        print(f"📊 Total registros: {len(df_all):,}")
        
        # Top Exportadores por Mes
        top_exportadores = df_all.groupby([
            'FECHA_PROCESO', 
            'NIT_EXPORTADOR', 
            'RAZON_SOCIAL_EXPORTADOR'
        ]).agg({
            'VALOR_FOB_USD': 'sum',
            'PESO_NETO_KGS': 'sum',
            'ID_EXPORTACION': 'count'
        }).reset_index()
        
        top_exportadores.columns = ['MES', 'NIT', 'RAZON_SOCIAL', 
                                    'VALOR_FOB_TOTAL_USD', 'PESO_TOTAL_KG', 'NUM_EXPORTACIONES']
        
        top_exportadores = top_exportadores.sort_values(
            ['MES', 'VALOR_FOB_TOTAL_USD'], 
            ascending=[True, False]
        )
        
        top_exportadores.to_parquet(
            self.gold_path / "top_exportadores_mensual.parquet", 
            index=False
        )
        
        # Valor FOB Mensual 
        valor_mensual = df_all.groupby('FECHA_PROCESO').agg({
            'VALOR_FOB_USD': 'sum',
            'VALOR_FOB_PESOS': 'sum',
            'ID_EXPORTACION': 'count',
            'PESO_NETO_KGS': 'sum'
        }).reset_index()
        
        valor_mensual.columns = ['MES', 'VALOR_FOB_USD', 'VALOR_FOB_PESOS', 
                                'NUM_EXPORTACIONES', 'PESO_TOTAL_KG']
        
        valor_mensual = valor_mensual.sort_values('MES')
        
        valor_mensual.to_parquet(
            self.gold_path / "valor_fob_mensual.parquet", 
            index=False
        )
        
        #  TABLA 3: Destinos Principales (últimos 6 meses) 
        # Obtener últimos 6 meses
        meses_ordenados = sorted(df_all['FECHA_PROCESO'].unique(), reverse=True)[:6]
        df_ultimos_6 = df_all[df_all['FECHA_PROCESO'].isin(meses_ordenados)]
        
        destinos = df_ultimos_6.groupby([
            'COD_PAIS_DESTINO', 
            'PAIS_DESTINO_FINAL'
        ]).agg({
            'VALOR_FOB_USD': 'sum',
            'PESO_NETO_KGS': 'sum',
            'ID_EXPORTACION': 'count',
            'NIT_EXPORTADOR': pd.Series.nunique
        }).reset_index()
        
        destinos.columns = ['COD_PAIS', 'PAIS', 'VALOR_FOB_USD', 
                           'PESO_KG', 'NUM_EXPORTACIONES', 'NUM_EXPORTADORES']
        
        destinos = destinos.sort_values('VALOR_FOB_USD', ascending=False)
        
        destinos.to_parquet(
            self.gold_path / "destinos_principales_6m.parquet", 
            index=False
        )
        
        # Productos (Subpartidas)
        productos = df_all.groupby('SUBPARTIDA').agg({
            'VALOR_FOB_USD': 'sum',
            'PESO_NETO_KGS': 'sum',
            'ID_EXPORTACION': 'count',
            'NIT_EXPORTADOR': pd.Series.nunique
        }).reset_index()
        
        productos.columns = ['SUBPARTIDA', 'VALOR_FOB_USD', 'PESO_KG', 
                            'NUM_EXPORTACIONES', 'NUM_EXPORTADORES']
        
        productos = productos.sort_values('VALOR_FOB_USD', ascending=False)
        
        productos.to_parquet(
            self.gold_path / "productos_top.parquet", 
            index=False
        )
        
        #Regiones de Origen
        regiones = df_all.groupby('REGION_DE_ORIGEN').agg({
            'VALOR_FOB_USD': 'sum',
            'PESO_NETO_KGS': 'sum',
            'ID_EXPORTACION': 'count',
            'NIT_EXPORTADOR': pd.Series.nunique
        }).reset_index()
        
        regiones.columns = ['REGION', 'VALOR_FOB_USD', 'PESO_KG', 
                           'NUM_EXPORTACIONES', 'NUM_EXPORTADORES']
        
        regiones = regiones.sort_values('VALOR_FOB_USD', ascending=False)
        
        regiones.to_parquet(
            self.gold_path / "regiones_origen.parquet", 
            index=False
        )
        
        self.metadata['transformations'].append({
            'layer': 'gold',
            'meses_procesados': len(meses),
            'tablas_creadas': 5,
            'total_records': len(df_all)
        })
        
        print("Gold: 5 tablas analíticas creadas")
        print(f"   - top_exportadores_mensual.parquet")
        print(f"   - valor_fob_mensual.parquet")
        print(f"   - destinos_principales_6m.parquet")
        print(f"   - productos_top.parquet")
        print(f"   - regiones_origen.parquet")
        
        return df_all
    
    def save_metadata(self):
        metadata_path = self.base_path / "pipeline_metadata.json"
        with open(metadata_path, 'w') as f:
            json.dump(self.metadata, f, indent=2)
        print(f"\n Metadata guardada en: {metadata_path}")
    
    def run_pipeline(self, csv_files_dict):
        
        meses = list(csv_files_dict.keys())
        
        for mes, csv_path in csv_files_dict.items():
            self.ingest_to_bronze(csv_path, mes)
        
        for mes in meses:
            self.transform_to_silver(mes)
        
        df_final = self.aggregate_to_gold(meses)

        self.save_metadata()
        
        return df_final



if __name__ == "__main__":

    # Configurar archivos de entrada
    csv_files = {
        '202507': './datos_dian/07_Exportaciones_2025_Julio.xlsx',
        '202508': './datos_dian/08_Exportaciones_2025_Agosto.xlsx',
        '202509': './datos_dian/09_Exportaciones_2025_Septiembre.xlsx'
    }
    
    # Crear y ejecutar pipeline
    etl = ExportacionesETL(base_path="./data_lake")
    df_final = etl.run_pipeline(csv_files)
    
    print(f"\n Dataset final: {len(df_final):,} registros")

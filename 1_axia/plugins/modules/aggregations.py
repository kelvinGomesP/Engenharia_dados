"""
Agregações e criação de vistas de negócio para a camada Gold
Tabelas prontas para Power BI
"""

import os
import pandas as pd
import numpy as np
from datetime import datetime
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def create_business_views(silver_dir: str, gold_dir: str):
    """Cria tabelas de negócio agregadas da Silver para Gold"""
    
    os.makedirs(gold_dir, exist_ok=True)
    
    # ========== TABELAS DIMENSIONAIS ==========
    
    # Dimensão Clientes
    if os.path.exists(f"{silver_dir}/KNA1_cleaned.parquet"):
        df_customers = pd.read_parquet(f"{silver_dir}/KNA1_cleaned.parquet")
        df_customers = df_customers.rename(columns={
            'kunnr': 'customer_id',
            'name1': 'customer_name',
            'ort01': 'city',
            'land1': 'country'
        })
        df_customers = df_customers[['customer_id', 'customer_name', 'city', 'country']].drop_duplicates()
        df_customers.to_parquet(f"{gold_dir}/dim_customers.parquet", index=False)
        logger.info(f"✓ dim_customers criada ({len(df_customers)} registros)")
    
    # Dimensão Fornecedores
    if os.path.exists(f"{silver_dir}/LFA1_cleaned.parquet"):
        df_suppliers = pd.read_parquet(f"{silver_dir}/LFA1_cleaned.parquet")
        df_suppliers = df_suppliers.rename(columns={
            'lifnr': 'supplier_id',
            'name1': 'supplier_name',
            'ort01': 'city',
            'land1': 'country'
        })
        df_suppliers = df_suppliers[['supplier_id', 'supplier_name', 'city', 'country']].drop_duplicates()
        df_suppliers.to_parquet(f"{gold_dir}/dim_suppliers.parquet", index=False)
        logger.info(f"✓ dim_suppliers criada ({len(df_suppliers)} registros)")
    
    # Dimensão Materiais
    if os.path.exists(f"{silver_dir}/MARA_cleaned.parquet"):
        df_materials = pd.read_parquet(f"{silver_dir}/MARA_cleaned.parquet")
        df_materials = df_materials.rename(columns={
            'matnr': 'material_id',
            'maktx': 'material_name',
            'meins': 'unit',
            'matkl': 'material_group'
        })
        df_materials = df_materials[['material_id', 'material_name', 'unit', 'material_group']].drop_duplicates()
        df_materials.to_parquet(f"{gold_dir}/dim_materials.parquet", index=False)
        logger.info(f"✓ dim_materials criada ({len(df_materials)} registros)")
    
    # Dimensão Data
    date_range = pd.date_range(start='2020-01-01', end=datetime.now(), freq='D')
    df_date = pd.DataFrame({
        'date': date_range,
        'year': date_range.year,
        'month': date_range.month,
        'day': date_range.day,
        'week': date_range.isocalendar().week,
        'quarter': date_range.quarter,
        'day_of_week': date_range.day_name(),
        'is_weekend': date_range.dayofweek.isin([5, 6])
    })
    df_date.to_parquet(f"{gold_dir}/dim_date.parquet", index=False)
    logger.info(f"✓ dim_date criada ({len(df_date)} registros)")
    
    # ========== TABELAS DE FATOS ==========
    
    # Fato Vendas
    if os.path.exists(f"{silver_dir}/VBAK_cleaned.parquet") and os.path.exists(f"{silver_dir}/VBAP_cleaned.parquet"):
        df_vbak = pd.read_parquet(f"{silver_dir}/VBAK_cleaned.parquet")
        df_vbap = pd.read_parquet(f"{silver_dir}/VBAP_cleaned.parquet")
        
        df_sales = df_vbak.merge(df_vbap, on='vbeln')
        df_sales['sales_amount'] = pd.to_numeric(df_sales.get('netwr', 0), errors='coerce').fillna(0)
        df_sales['quantity'] = pd.to_numeric(df_sales.get('kwmeng', 0), errors='coerce').fillna(0)
        df_sales['sale_date'] = pd.to_datetime(df_sales.get('erdat', datetime.now()), errors='coerce')
        
        fact_sales = df_sales[[
            'vbeln', 'kunnr', 'matnr', 'sale_date', 'quantity', 'sales_amount'
        ]].drop_duplicates()
        
        fact_sales.columns = ['order_id', 'customer_id', 'material_id', 'date', 'quantity', 'amount']
        fact_sales = fact_sales.dropna(subset=['date'])
        
        fact_sales.to_parquet(f"{gold_dir}/fact_sales.parquet", index=False)
        logger.info(f"✓ fact_sales criada ({len(fact_sales)} registros)")
    
    # Fato Compras
    if os.path.exists(f"{silver_dir}/EKKO_cleaned.parquet") and os.path.exists(f"{silver_dir}/EKPO_cleaned.parquet"):
        df_ekko = pd.read_parquet(f"{silver_dir}/EKKO_cleaned.parquet")
        df_ekpo = pd.read_parquet(f"{silver_dir}/EKPO_cleaned.parquet")
        
        df_purchases = df_ekko.merge(df_ekpo, on='ebeln')
        df_purchases['purchase_amount'] = pd.to_numeric(df_purchases.get('netwr', 0), errors='coerce').fillna(0)
        df_purchases['quantity'] = pd.to_numeric(df_purchases.get('menge', 0), errors='coerce').fillna(0)
        df_purchases['purchase_date'] = pd.to_datetime(df_purchases.get('erdat', datetime.now()), errors='coerce')
        
        fact_purchases = df_purchases[[
            'ebeln', 'lifnr', 'matnr', 'purchase_date', 'quantity', 'purchase_amount'
        ]].drop_duplicates()
        
        fact_purchases.columns = ['po_id', 'supplier_id', 'material_id', 'date', 'quantity', 'amount']
        fact_purchases = fact_purchases.dropna(subset=['date'])
        
        fact_purchases.to_parquet(f"{gold_dir}/fact_purchases.parquet", index=False)
        logger.info(f"✓ fact_purchases criada ({len(fact_purchases)} registros)")
    
    # ========== TABELAS RESUMIDAS ==========
    
    # Resumo Vendas por Cliente (Top 10)
    if os.path.exists(f"{gold_dir}/fact_sales.parquet"):
        fact_sales = pd.read_parquet(f"{gold_dir}/fact_sales.parquet")
        
        summary_customers = fact_sales.groupby('customer_id').agg({
            'amount': ['sum', 'mean', 'count'],
            'quantity': 'sum'
        }).round(2)
        
        summary_customers.columns = ['total_sales', 'avg_sale', 'num_orders', 'total_qty']
        summary_customers = summary_customers.sort_values('total_sales', ascending=False).head(10)
        summary_customers.to_parquet(f"{gold_dir}/summary_top_customers.parquet")
        logger.info(f"✓ summary_top_customers criada")
    
    # Resumo Vendas por Período
    if os.path.exists(f"{gold_dir}/fact_sales.parquet"):
        fact_sales = pd.read_parquet(f"{gold_dir}/fact_sales.parquet")
        
        fact_sales['year_month'] = pd.to_datetime(fact_sales['date']).dt.to_period('M')
        
        summary_period = fact_sales.groupby('year_month').agg({
            'amount': 'sum',
            'quantity': 'sum',
            'order_id': 'count'
        }).round(2)
        
        summary_period.columns = ['total_sales', 'total_qty', 'num_orders']
        summary_period.to_parquet(f"{gold_dir}/summary_sales_by_month.parquet")
        logger.info(f"✓ summary_sales_by_month criada")
    
    logger.info("✓ Todas as tabelas de negócio foram criadas!")

if __name__ == "__main__":
    create_business_views('/data/silver', '/data/gold')

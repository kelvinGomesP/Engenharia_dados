"""
Transformações e limpeza de dados para a camada Silver
"""

import pandas as pd
import numpy as np
from typing import List, Optional
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class DataCleaner:
    """Limpa e transforma dados brutos"""
    
    @staticmethod
    def remove_duplicates(df: pd.DataFrame, subset: Optional[List[str]] = None) -> pd.DataFrame:
        """Remove linhas duplicadas"""
        initial_rows = len(df)
        df = df.drop_duplicates(subset=subset)
        removed = initial_rows - len(df)
        
        if removed > 0:
            logger.info(f"✓ {removed} linhas duplicadas removidas")
        
        return df
    
    @staticmethod
    def handle_nulls(df: pd.DataFrame, strategy: str = 'drop') -> pd.DataFrame:
        """
        Trata valores nulos
        
        Estratégias:
        - 'drop': Remove linhas com nulos
        - 'fill': Preenche com 0 ou string vazia
        - 'ffill': Preenchimento forward
        """
        initial_nulls = df.isnull().sum().sum()
        
        if strategy == 'drop':
            df = df.dropna()
        elif strategy == 'fill':
            df = df.fillna(value=0)
        elif strategy == 'ffill':
            df = df.fillna(method='ffill')
        
        final_nulls = df.isnull().sum().sum()
        
        if initial_nulls > 0:
            logger.info(f"✓ {initial_nulls} nulos tratados (restam: {final_nulls})")
        
        return df
    
    @staticmethod
    def standardize_columns(df: pd.DataFrame) -> pd.DataFrame:
        """
        Padroniza nomes de colunas
        - Minúsculas
        - Sem espaços
        - Sem caracteres especiais
        """
        df.columns = (df.columns
                     .str.lower()
                     .str.replace(' ', '_')
                     .str.replace('[^a-z0-9_]', '', regex=True))
        
        logger.info(f"✓ Colunas padronizadas: {list(df.columns)}")
        
        return df
    
    @staticmethod
    def validate_types(df: pd.DataFrame) -> pd.DataFrame:
        """
        Valida e converte tipos de dados
        """
        for col in df.columns:
            # Tentar converter para número
            if df[col].dtype == 'object':
                try:
                    df[col] = pd.to_numeric(df[col], errors='coerce')
                except:
                    pass
            
            # Tentar converter para data
            if df[col].dtype == 'object' and col.lower().endswith('data'):
                try:
                    df[col] = pd.to_datetime(df[col], errors='coerce')
                except:
                    pass
        
        logger.info(f"✓ Tipos de dados validados")
        
        return df
    
    @staticmethod
    def remove_outliers(df: pd.DataFrame, numeric_columns: Optional[List[str]] = None,
                       method: str = 'iqr') -> pd.DataFrame:
        """
        Remove outliers usando IQR ou Z-score
        """
        if numeric_columns is None:
            numeric_columns = df.select_dtypes(include=[np.number]).columns
        
        removed = 0
        
        for col in numeric_columns:
            if method == 'iqr':
                Q1 = df[col].quantile(0.25)
                Q3 = df[col].quantile(0.75)
                IQR = Q3 - Q1
                lower = Q1 - 1.5 * IQR
                upper = Q3 + 1.5 * IQR
                
                removed += len(df[(df[col] < lower) | (df[col] > upper)])
                df = df[(df[col] >= lower) & (df[col] <= upper)]
            
            elif method == 'zscore':
                z_scores = np.abs((df[col] - df[col].mean()) / df[col].std())
                removed += len(df[z_scores > 3])
                df = df[z_scores <= 3]
        
        if removed > 0:
            logger.info(f"✓ {removed} outliers removidos")
        
        return df
    
    @staticmethod
    def format_currency(df: pd.DataFrame, columns: List[str]) -> pd.DataFrame:
        """Formata colunas monetárias"""
        for col in columns:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors='coerce')
        
        logger.info(f"✓ Colunas monetárias formatadas")
        
        return df

# Exemplo de uso
if __name__ == "__main__":
    df_sample = pd.DataFrame({
        'Nome': ['João', 'Maria', 'João', None],
        'Valor': ['100.50', '200', 'abc', '300'],
        'Data Venda': ['2024-01-01', '2024-01-02', '2024-01-03', '2024-01-04']
    })
    
    cleaner = DataCleaner()
    df_clean = cleaner.remove_duplicates(df_sample)
    df_clean = cleaner.handle_nulls(df_clean)
    df_clean = cleaner.standardize_columns(df_clean)
    df_clean = cleaner.validate_types(df_clean)
    
    print(df_clean)

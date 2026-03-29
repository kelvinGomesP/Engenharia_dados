"""
Conector para Power BI - Push dados via REST API
Requer token de autenticação Microsoft
"""

import os
import requests
import pandas as pd
from typing import Optional
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class PowerBIConnector:
    """Conecta e carrega dados para Power BI"""
    
    def __init__(self, 
                 workspace_id: Optional[str] = None,
                 dataset_id: Optional[str] = None,
                 access_token: Optional[str] = None):
        """
        Inicializa conector Power BI
        
        Args:
            workspace_id: ID do workspace no Power BI
            dataset_id: ID do dataset no Power BI
            access_token: Token de acesso Microsoft (alternativa: usar env var POWERBI_TOKEN)
        """
        self.workspace_id = workspace_id or os.getenv('POWERBI_WORKSPACE_ID')
        self.dataset_id = dataset_id or os.getenv('POWERBI_DATASET_ID')
        self.access_token = access_token or os.getenv('POWERBI_TOKEN')
        
        self.base_url = "https://api.powerbi.com/v1.0/myorg"
        self.headers = {
            'Authorization': f'Bearer {self.access_token}',
            'Content-Type': 'application/json'
        }
        
        if not self.access_token:
            logger.warning("⚠ Token Power BI não configurado. Modo: Exportação para CSV")
    
    def get_datasets(self) -> list:
        """Lista datasets do workspace"""
        try:
            url = f"{self.base_url}/groups/{self.workspace_id}/datasets"
            response = requests.get(url, headers=self.headers)
            response.raise_for_status()
            return response.json().get('value', [])
        except Exception as e:
            logger.error(f"Erro ao listar datasets: {str(e)}")
            return []
    
    def create_dataset(self, dataset_name: str, tables_config: dict) -> str:
        """
        Cria novo dataset no Power BI
        
        Args:
            dataset_name: Nome do dataset
            tables_config: Configuração das tabelas
        
        Returns:
            ID do dataset criado
        """
        try:
            url = f"{self.base_url}/groups/{self.workspace_id}/datasets"
            
            payload = {
                "name": dataset_name,
                "tables": tables_config
            }
            
            response = requests.post(url, json=payload, headers=self.headers)
            response.raise_for_status()
            
            dataset_id = response.json().get('id')
            logger.info(f"✓ Dataset '{dataset_name}' criado: {dataset_id}")
            return dataset_id
        
        except Exception as e:
            logger.error(f"Erro ao criar dataset: {str(e)}")
            return None
    
    def push_data(self, table_name: str, df: pd.DataFrame) -> bool:
        """
        Empurra dados para uma tabela no Power BI
        
        Args:
            table_name: Nome da tabela
            df: DataFrame com dados
        
        Returns:
            True se bem-sucedido, False caso contrário
        """
        if not self.access_token or not self.dataset_id:
            logger.warning(f"⚠ Não foi possível fazer push para '{table_name}'. Token ou Dataset ID faltando.")
            return False
        
        try:
            # Converter DataFrame para formato Power BI
            rows = []
            for _, row in df.iterrows():
                row_data = {}
                for col in df.columns:
                    value = row[col]
                    
                    # Converter tipos de dados
                    if pd.isna(value):
                        row_data[col] = None
                    elif isinstance(value, pd.Timestamp):
                        row_data[col] = value.isoformat()
                    elif isinstance(value, (int, float)):
                        row_data[col] = value
                    else:
                        row_data[col] = str(value)
                
                rows.append(row_data)
            
            # API Power BI para inserir dados
            url = f"{self.base_url}/groups/{self.workspace_id}/datasets/{self.dataset_id}/tables/{table_name}/rows"
            
            payload = {
                "rows": rows
            }
            
            response = requests.post(url, json=payload, headers=self.headers)
            response.raise_for_status()
            
            logger.info(f"✓ {len(rows)} registros carregados em '{table_name}'")
            return True
        
        except Exception as e:
            logger.error(f"Erro ao carregar dados em '{table_name}': {str(e)}")
            return False
    
    def export_to_csv(self, df: pd.DataFrame, filename: str, output_dir: str = '/data/export_powerbi'):
        """
        Exporta DataFrame para CSV
        Útil quando API Power BI não está disponível
        """
        try:
            os.makedirs(output_dir, exist_ok=True)
            filepath = os.path.join(output_dir, f"{filename}.csv")
            
            df.to_csv(filepath, index=False, encoding='utf-8')
            logger.info(f"✓ Dados exportados para: {filepath}")
            
            return filepath
        
        except Exception as e:
            logger.error(f"Erro ao exportar CSV: {str(e)}")
            return None
    
    def refresh_dataset(self) -> bool:
        """Força atualização do dataset no Power BI"""
        if not self.dataset_id:
            return False
        
        try:
            url = f"{self.base_url}/groups/{self.workspace_id}/datasets/{self.dataset_id}/refreshes"
            response = requests.post(url, headers=self.headers)
            response.raise_for_status()
            
            logger.info(f"✓ Dataset {self.dataset_id} agendado para refresh")
            return True
        
        except Exception as e:
            logger.error(f"Erro ao fazer refresh: {str(e)}")
            return False


# Autenticação via Azure AD (necessário para obter token)
def get_powerbi_token(tenant_id: str, client_id: str, client_secret: str) -> str:
    """
    Obtém token de acesso para Power BI
    
    Requer app registrado no Azure AD com permissões Power BI
    """
    try:
        url = f"https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token"
        
        data = {
            'client_id': client_id,
            'scope': 'https://analysis.windows.net/powerbi/api/.default',
            'client_secret': client_secret,
            'grant_type': 'client_credentials'
        }
        
        response = requests.post(url, data=data)
        response.raise_for_status()
        
        token = response.json().get('access_token')
        logger.info("✓ Token Power BI obtido com sucesso")
        return token
    
    except Exception as e:
        logger.error(f"Erro ao obter token: {str(e)}")
        return None


if __name__ == "__main__":
    # Teste básico
    connector = PowerBIConnector()
    
    # Exemplo: exportar CSV
    df_test = pd.DataFrame({
        'id': [1, 2, 3],
        'name': ['Produto A', 'Produto B', 'Produto C'],
        'valor': [100.50, 200.00, 150.75]
    })
    
    connector.export_to_csv(df_test, "test_export")

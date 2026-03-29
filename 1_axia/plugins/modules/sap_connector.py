"""
Módulo de conexão com SAP via RFC
Requer biblioteca pyrfc instalada
"""

import os
from typing import List, Dict, Any
import pandas as pd
from dotenv import load_dotenv

load_dotenv()

class SAPConnector:
    """Conecta ao SAP e extrai dados via RFC"""
    
    def __init__(self):
        try:
            from pyrfc import Connection
            self.Connection = Connection
        except ImportError:
            raise ImportError("pyrfc não instalado. Execute: pip install pyrfc")
        
        self.conn = None
        self.connect()
    
    def connect(self):
        """Estabelece conexão com SAP"""
        try:
            self.conn = self.Connection(
                ashost=os.getenv('SAP_HOST', 'localhost'),
                sysnr=os.getenv('SAP_SYSNR', '00'),
                client=os.getenv('SAP_CLIENT', '100'),
                user=os.getenv('SAP_USER', 'usuario'),
                passwd=os.getenv('SAP_PASSWORD', 'senha'),
                lang=os.getenv('SAP_LANG', 'PT'),
            )
            print("✓ Conectado ao SAP com sucesso")
        except Exception as e:
            print(f"✗ Erro ao conectar ao SAP: {str(e)}")
            raise
    
    def extract_table(self, table_name: str, fields: List[str] = None, 
                     where_clause: str = None) -> pd.DataFrame:
        """
        Extrai dados de uma tabela SAP
        
        Args:
            table_name: Nome da tabela SAP (ex: EKKO, VBAK)
            fields: Lista de campos específicos (None = todos)
            where_clause: Cláusula WHERE (opcional)
        
        Returns:
            DataFrame com dados da tabela
        """
        try:
            # Chamar RFC_READ_TABLE do SAP
            if where_clause:
                result = self.conn.call(
                    'RFC_READ_TABLE',
                    QUERY_TABLE=table_name,
                    ROWCOUNT=999999,
                    OPTIONS=[{'TEXT': where_clause}],
                )
            else:
                result = self.conn.call(
                    'RFC_READ_TABLE',
                    QUERY_TABLE=table_name,
                    ROWCOUNT=999999,
                )
            
            # Converter resultado para DataFrame
            data = [dict(zip([f['FIELDNAME'] for f in result['FIELDS']], 
                           row.values())) 
                   for row in result['DATA']]
            
            df = pd.DataFrame(data)
            print(f"✓ Tabela {table_name}: {len(df)} registros extraídos")
            
            return df
        
        except Exception as e:
            print(f"✗ Erro ao extrair {table_name}: {str(e)}")
            return pd.DataFrame()
    
    def extract_bapi(self, bapi_name: str, parameters: Dict[str, Any]) -> Dict:
        """
        Chama um BAPI específico do SAP
        """
        try:
            result = self.conn.call(bapi_name, **parameters)
            print(f"✓ BAPI {bapi_name} executada com sucesso")
            return result
        except Exception as e:
            print(f"✗ Erro ao chamar BAPI {bapi_name}: {str(e)}")
            return {}
    
    def close(self):
        """Fecha conexão com SAP"""
        if self.conn:
            self.conn.close()
            print("✓ Conexão com SAP fechada")


# Exemplo de uso para testes
if __name__ == "__main__":
    try:
        connector = SAPConnector()
        
        # Testar extração de tabela
        # df = connector.extract_table('MARA')  # Materiais
        # print(df.head())
        
        connector.close()
    except Exception as e:
        print(f"Erro: {e}")

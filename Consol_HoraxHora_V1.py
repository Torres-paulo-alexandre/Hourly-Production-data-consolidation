#Processamento de dados
import pandas as pd
import numpy as np
from typing import Optional, List, Literal, Any

#Conectar com SQL
import pymssql
from pymssql import Error
from contextlib import contextmanager

#Trabalhar com tempo e data
import time as tm
from datetime import datetime , timedelta

#Bibliotecas de Log
import os
import logging
import sys

#Trabalhar com .json
import json
from pathlib import Path

def carregar_config(File_json : str):
    """Simple function to load .json with sensitive data

    Args:
        File_json (str): Path to .json

    Returns:
        Any: the information in the .json file
    """
    with open(File_json, 'r', encoding='utf-8') as arquivo:
        config = json.load(arquivo)
    return config

def setup_logging():
    """Função para settar o sistema de log

    Returns:
        logger: executor das funções de log
    """
    # Cria diretório de logs se não existir
    log_dir = './logs/HoraxHora_logs'
    if not os.path.exists(log_dir):
        os.makedirs(log_dir)
    
    # Nome do arquivo de log com data
    reference_name = "HoraxHora"
    log_filename = f"{log_dir}/{reference_name}_{datetime.now().strftime('%Y%m%d')}.log"
    
    # Configura o logger
    logger = logging.getLogger()
    logger.setLevel(logging.INFO)
    
    # Formato do log
    formatter = logging.Formatter('%(asctime)s - %(levelname)s - %(message)s')
    
    # Handler para arquivo
    file_handler = logging.FileHandler(log_filename)
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)
    
    # Handler para console (útil para docker logs)
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setFormatter(formatter)
    logger.addHandler(console_handler)
    
    return logger

logger = setup_logging()

Var_load = carregar_config("Variables.json")

@contextmanager
def get_connection(server : str, user : str, password : str, database : str, port : str):
    """Função de conecção ao servidor SQL

    Args:
        server (str): servidor
        user (str): usuário de acesso ao banco
        password (str): senha do usuário
        database (str): banco de dados
        port (str): porta de acesso ao servidor

    Yields:
        Connection[TupleRow]: Conecção com o servior SQL
    """
    conn = None
    try:
        conn = pymssql.connect(
            server=server, user=user, password=password,
            database=database, port=port, timeout=30
        )
        yield conn
        conn.commit()
    except Exception:
        if conn:
            conn.rollback()
        raise
    finally:
        if conn:
            conn.close()

def execute_query(config : dict[str, str] ,sql_query: str, params: Optional[tuple] = None,max_retries: int = 5, delay: int = 10) -> pd.DataFrame:
    """
    Executa query com retry automático
    
    Args:
        config: array de conexão com o banco de dados, informações host, banco, user etc.
        sql_query: Query SQL
        params: Parâmetros (para queries parametrizadas)
        max_retries: Número máximo de tentativas
        delay: Delay entre tentativas (segundos)
    """

    
    for attempt in range(max_retries):
        try:
            with get_connection(**config) as conn:
                logger.info(f"Executando query (tentativa {attempt + 1}/{max_retries})")
                df = pd.read_sql(sql_query, conn, params=params) # type: ignore
                
                if df.empty:
                    logger.warning(f"Query retornou vazia")
                    if attempt < max_retries - 1:
                        tm.sleep(delay)
                        continue
                
                logger.info(f"Query executada: {len(df)} linhas")
                return df
                
        except Exception as e:
            logger.error(f"Erro na tentativa {attempt + 1}: {type(e).__name__}: {e}")
            if attempt < max_retries - 1:
                tm.sleep(delay)
            else:
                raise
    
    return pd.DataFrame()

def get_query(config: dict[str, str],dt_table: str, table_columns: List[str]) -> pd.DataFrame:
    """Função geral de transformar query SQL em dataframe

    Args:
        config (dict[str, str]): array de conexão com o banco de dados, informações host, banco, user etc.
        dt_table (str): nome da tabela SQL que se quer buscar.
        table_columns (List[str]): lista de nome das colunas para facilitar debug.

    Raises:
        ValueError: Verifica se é inserido algum comando a mais, além de somente o nome da tabela.

    Returns:
        pd.DataFrame: retorna a query SQL como dataframe.
    """
    # Validar nome da tabela (segurança)
    if not dt_table.replace('_', '').isalnum():
        raise ValueError(f"Nome de tabela inválido: {dt_table}")
    
    sql = f"""
    SET DATEFORMAT DMY
    SELECT * FROM [dbo].[{dt_table}]
    """
    
    df = execute_query(config,sql)
    
    if not df.empty and len(df.columns) == len(table_columns):
        df.columns = table_columns
        logger.info(f"Query de {dt_table} carregada: {df.shape}")
        return df
    elif not df.empty:
        logger.warning(f"Número de colunas não corresponde: esperado {len(table_columns)}, recebido {len(df.columns)}\nRetornando Dataframe vazio no formato correto.")
        return pd.DataFrame(columns=table_columns)
    else:
        logger.warning(f"Dataframe veio vazio!")
        return pd.DataFrame(columns=table_columns)

def converter_valor_sql(valor: Any) -> Any:
    """Converte o valor de uma variável para o seu equivalente compatível com SQL

    Args:
        valor (Any): Valor a converter

    Returns:
        Any: Valor convertido
    """
    if valor is None:
        return None
    
    # Tratar NaN/NaT
    if pd.isna(valor):
        return None
    
    # Tipos numpy/pandas para tipos nativos
    if isinstance(valor, (np.integer, np.int64)): #type: ignore
        return int(valor)
    elif isinstance(valor, (np.floating, np.float64)):
        return float(valor)
    elif isinstance(valor, np.bool_):
        return bool(valor)
    elif isinstance(valor, (pd.Timestamp, pd.DatetimeIndex)):
        return valor.to_pydatetime()
    elif isinstance(valor, (pd._libs.tslibs.timestamps.Timestamp)): #type: ignore
        return valor.to_pydatetime()
    elif isinstance(valor, (pd._libs.tslibs.nattype.NaTType)): #type: ignore
        return None
    elif isinstance(valor, (np.ndarray, pd.Series)):
        # Se for uma série/array, pegar o primeiro valor ou None
        if len(valor) > 0:
            return converter_valor_sql(valor[0])
        return None
    
    return valor

def insert_data(config : dict[str,str], dt_table: str, dt_columns : str,df : pd.DataFrame, max_retries: int = 5, delay: int = 10):
    """Function to insert data in a SQL table, while making sure no duplicates exist.

    Args:
        config (dict[str,str]): config file to connect to server
        dt_table (str): Target table
        dt_columns (str): Columns of said table
        df (pd.DataFrame): new data to insert
        max_retries (int, optional): Dictates the max attemp. Defaults to 5.
        delay (int, optional): delay of retries. Defaults to 10.
    """
    for attempt in range(max_retries):
        
        try:
            if df.empty:
                logger.warning(f"O dataframe {dt_table} veio Vazio!")
                raise

            with get_connection(**config) as conn:
                cursor = conn.cursor()
                
                dt_rmv = converter_valor_sql(datetime.now().replace(minute=0, second=0, microsecond=0))
                insert_df = dt_table

                cursor.execute(f"DELETE FROM {insert_df} WHERE DATE_TIME = '{dt_rmv}'")

                for i in range(len(df)):
                    for j in range(len(df.columns)):
                        
                        if j == 0:
                            Nom_Maq = converter_valor_sql(df.iloc[i,j])
                            
                        elif j == 1:
                            Cod_sod = converter_valor_sql(df.iloc[i,j])

                        elif j == 2:
                            Nom_cell = converter_valor_sql(df.iloc[i,j])

                        elif j == 3:
                            pr = converter_valor_sql(df.iloc[i,j])
                        
                        elif j == 4:
                            pp = converter_valor_sql(df.iloc[i,j])
                        
                        elif j == 5:
                            adr = converter_valor_sql(df.iloc[i,j])

                        elif j == 6:
                            hd = converter_valor_sql(df.iloc[i,j])
                        
                        elif j == 7:
                            dtp = converter_valor_sql(df.iloc[i,j])

                        elif j == 8:
                            dt_ger = converter_valor_sql(df.iloc[i,j])
                        
                        elif j == 9:
                            prod = converter_valor_sql(df.iloc[i,j])
                        
                        elif j == 10:
                            ferr = converter_valor_sql(df.iloc[i,j])
                        
                        elif j == 11:
                            manu = converter_valor_sql(df.iloc[i,j])
                        
                        elif j == 12:
                            logi = converter_valor_sql(df.iloc[i,j])
                        
                        elif j == 13:
                            eng = converter_valor_sql(df.iloc[i,j])

                        elif j ==14:
                            qual = converter_valor_sql(df.iloc[i,j])
                        
                        else:
                            dt = converter_valor_sql(df.iloc[i,j])
                    
                    df_columms = dt_columns
                    insert_query_head = f"INSERT INTO {insert_df} {df_columms}"
                    insert_query_values = "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"
                    insert_query = insert_query_head + insert_query_values
                    cursor.execute(insert_query,(Nom_Maq, Cod_sod, Nom_cell, pr, pp, adr, hd, dtp, dt_ger, prod, ferr, manu, logi, eng, qual, dt))
                
                logger.info(f"Novos {len(df)} gravados no servidor!")

                return
        
        except pymssql.Error as e:
            logger.error(f"❌ Erro durante a inserção: {e}", exc_info=True)
            if conn:
                conn.rollback()
                logger.info("↩️ Rollback realizado devido ao erro")
        except Exception as e:
            logger.error(f"Erro na tentativa {attempt + 1}: {type(e).__name__}: {e}", exc_info=True)
            if attempt < max_retries - 1:
                tm.sleep(delay)
            else:
                raise
        finally:
            if cursor:
                cursor.close()
            if conn:
                conn.close()

def get_excel_df(filepath : str,sheet_name : str,sheet_columns : list[str],head : int) -> pd.DataFrame:
    """Função de transformar excel em dataframe

    Args:
        filepath (str): Caminho absoluto ou relativo do arquivo
        sheet_name (str): nome da planilha que se quer caregar do arquivo
        sheet_columns (list[str]): lista das colunas que se esperaria, para que se setorne um dataframe vazio no memso formato do original em caso de erro
        head (int): cabeçalho da planilha a ser removido

    Raises:
        FileNotFoundError: Erro caso o arquivo ou a planilha não tenha sido encontrada.

    Returns:
        pd.DataFrame: dataframe carregado da planilha
    """    
    try:
        if not os.path.exists(filepath):
            raise FileNotFoundError(f"Arquivo não encontrado: {filepath}")
        machines_df = pd.read_excel(
                            io = filepath,
                            sheet_name=sheet_name,
                            header = head
                        )
        logger.info(f"DataFrame carregado: {machines_df.shape}")
        return machines_df
    except FileNotFoundError as e:
        logger.error(f"Arquivo não encontrado: {e}", exc_info=True)
        return pd.DataFrame(columns=sheet_columns)
        
    except ValueError as e:
        logger.error(f"Planilha não encontrada: {e}", exc_info=True)
        return pd.DataFrame(columns=sheet_columns)
        
    except Exception as e:
        logger.error(f"Erro inesperado ao carregar planilha: {e}", exc_info=True)
        return pd.DataFrame(columns=sheet_columns)

def get_excel_df_multfont(caminhos : list[str], sheet_name : str, colunas : list[str] , header : int) -> pd.DataFrame:
    """Function to load excel as dataframe, from multiple fonts

    Args:
        caminhos (list[str]): list of the paths of the file
        sheet_name (str): The name of the wanted sheet
        colunas (list[str]): columns of the file for the case it doesn't load
        header (int):int of the header of excel

    Returns:
        pd.DataFrame: The dataframe generated by the excel file or a empty dataframe in the same format
    """
    for i , caminho in enumerate(caminhos,1):
        try:
            logger.info(f"Tentativa {i}: Carregando arquivo de {caminho}")
            df = pd.read_excel(caminho, sheet_name=sheet_name, header=header) #type:ignore
            if df.empty:
                logger.warning(f"Arquivo {caminho} está vazio")
                continue
            logger.info(f"Arquivo carregado com sucesso de: {caminho}")
            return df
        except FileNotFoundError:
            logger.warning(f"Arquivo não encontrado em: {caminho}")
            
        except PermissionError:
            logger.warning(f"Sem permissão para ler: {caminho}")
            
        except OSError as e:
            logger.warning(f"Erro de rede/OS ao acessar {caminho}: {e}")
            
        except Exception as e:
            logger.error(f"Erro inesperado ao carregar {caminho}: {e}")
    
    logger.error(f"Não foi possível carregar arquivo de nenhuma das {len(caminhos)} fontes")
    logger.info(f"Retornando DataFrame vazio com {len(colunas)} colunas")
    
    return pd.DataFrame(columns=colunas)

def Consol_stops(paradas : pd.DataFrame, machines : pd.DataFrame,stop_types_df : pd.DataFrame) -> pd.DataFrame:
    """Função para consolidar as paradas no formato de apresentação do Hora x Hora

    Args:
        paradas (pd.DataFrame): Dataframe de Paradas
        machines (pd.DataFrame): Series das Máquinas

    Raises:
        ValueError: Não há dataframe de Paradas
        ValueError: Não há dataframe de Máquinas   
        ValueError: Não há dataframe de Tipos de Parada  

    Returns:
        pd.DataFrame: Dataframe com as paradas consolidadas por nome de máquina.
    """
    if paradas.empty:
        logger.warning(f"DataFrame de 'paradas' está vazio")
        raise ValueError("DataFrame de 'paradas' está vazio")
    if machines.empty:
        logger.warning(f"DataFrame de 'máquinas' está vazio")
        raise ValueError("DataFrame de 'máquinas' está vazio")
    if stop_types_df.empty:
        logger.warning(f"DataFrame de 'Tipos de Paradas' está vazio")
        raise ValueError("DataFrame de 'Tipos de Parada' está vazio")
    

    time_now = datetime.now().strftime("%H:00")
    time_limit = datetime.now().strftime("%H:59")

    cd = Var_load["Tables_Server_1"]["table_1_columns"][0]
    mq = Var_load["Tables_Server_1"]["table_1_columns"][1]
    hi = Var_load["Tables_Server_1"]["table_1_columns"][6]
    hf = Var_load["Tables_Server_1"]["table_1_columns"][7]

    paradas = paradas.drop(columns=[Var_load["Tables_Server_1"]["table_1_columns"][5],Var_load["Tables_Server_1"]["table_1_columns"][8],Var_load["Tables_Server_1"]["table_1_columns"][9]])
    paradas = paradas[paradas[hi] != paradas[hf]]
    #paradas[Var_load["Tables_Server_1"]["table_1_columns"][6]] = pd.to_datetime(paradas[Var_load["Tables_Server_1"]["table_1_columns"][6]], errors='coerce', format="%H:%M")
    paradas = paradas[paradas[hi] >= time_now]
    paradas = paradas[paradas[hf] <= time_limit]
    paradas[cd] = np.where(
            (paradas[cd] >= 99),
            18,
            paradas[cd]
        )

    paradas[Var_load["Data_mod"]["New_stop_colums"][0]] = pd.to_timedelta(paradas[hi].astype(str) + ':00', errors='coerce')
    paradas[Var_load["Data_mod"]["New_stop_colums"][1]] = pd.to_timedelta(paradas[hf].astype(str) + ':00', errors='coerce')
    paradas[Var_load["Data_mod"]["New_stop_colums"][2]] = paradas[Var_load["Data_mod"]["New_stop_colums"][1]] - paradas[Var_load["Data_mod"]["New_stop_colums"][0]]

    stop_types_columns = Var_load["Paths_Excel"]["sheet_columns_2"]
    
    unplanned_stops_df = stop_types_df[stop_types_df[stop_types_columns[5]] == False]
    unplanned_stops_df = unplanned_stops_df.loc[ : , [ stop_types_columns[0], stop_types_columns[7] ]]
    planned_stops_df = stop_types_df[stop_types_df[stop_types_columns[5]] == True]
    planned_stops_df = planned_stops_df.loc[ : , [ stop_types_columns[0]]]

    filtered_paradas_general_df = paradas[paradas[cd].isin(unplanned_stops_df[stop_types_columns[0]])]
    general_dowtime = filtered_paradas_general_df.groupby(filtered_paradas_general_df[mq], as_index=False)[Var_load["Data_mod"]["New_stop_colums"][2]].sum()
    general_dowtime[Var_load["Data_mod"]["New_stop_colums"][2]] = general_dowtime[Var_load["Data_mod"]["New_stop_colums"][2]].dt.total_seconds() / 3600

    planned_stops_df_consol = paradas[paradas[cd].isin(planned_stops_df[cd])]
    planned_stops_df_consol = planned_stops_df_consol.groupby(planned_stops_df_consol[mq], as_index=False)[Var_load["Data_mod"]["New_stop_colums"][2]].sum()
    planned_stops_df_consol[Var_load["Data_mod"]["New_stop_colums"][2]] = planned_stops_df_consol[Var_load["Data_mod"]["New_stop_colums"][2] ].dt.total_seconds() / 3600
    planned_stops_df_consol = planned_stops_df_consol.rename(columns={Var_load["Data_mod"]["New_stop_colums"][2] : Var_load["Data_mod"]["New_stop_colums"][3]})
    general_dowtime = pd.merge(
                planned_stops_df_consol,
                general_dowtime,
                on= Var_load["Tables_Server_1"]["table_1_columns"][1],
                indicator=False,
                how='outer'
            )

    for i in range(len(Var_load["Dictionarios"]["Sectors"])):
        
        sector_stops_df = unplanned_stops_df[unplanned_stops_df[Var_load["Paths_Excel"]["sheet_columns_2"][1]] == Var_load["Dictionarios"]["Sectors"][i]]

        filtered_paradas_df = paradas[paradas[cd].isin(sector_stops_df[Var_load["Paths_Excel"]["sheet_columns_2"][0]])]

        sumarized_df = filtered_paradas_df.groupby(filtered_paradas_df[mq], as_index=False)[Var_load["Data_mod"]["New_stop_colums"][2]].sum()
        sumarized_df = sumarized_df.rename(columns={Var_load["Data_mod"]["New_stop_colums"][2] : Var_load["Dictionarios"]["Sectors"][i]})
        sumarized_df[Var_load["Dictionarios"]["Sectors"][i]] = sumarized_df[Var_load["Dictionarios"]["Sectors"][i]].dt.total_seconds() / 3600
        general_dowtime = pd.merge(
                general_dowtime,
                sumarized_df,
                on= Var_load["Tables_Server_1"]["table_1_columns"][1],
                indicator=False,
                how='outer'
            )
    
    machines = machines.rename(columns={ Var_load["Tables_Server_1"]["table_2_columns"][3] : Var_load["Tables_Server_1"]["table_1_columns"][1]})
    machines = machines[Var_load["Tables_Server_1"]["table_1_columns"][1]]
    general_dowtime = pd.merge(
        machines,
        general_dowtime,
        on=Var_load["Tables_Server_1"]["table_1_columns"][1],
        how='outer'
        )

    general_dowtime = general_dowtime.fillna(0)

    logger.info(f"Query de Paradas foi consolidada: {general_dowtime.shape}")
    #print(f"Os dados de Downtime Geral carregados foram:\n{general_dowtime}")

    return general_dowtime

def Consol_adhesion(prodution : pd.DataFrame, machines : pd.DataFrame) -> pd.DataFrame:
    """Função para consolidar os dados de Produção

    Args:
        prodution (pd.DataFrame): Dataframe com os dados de produção.
        machines (pd.DataFrame): dataframe com os nomes de todas as máquinas e seu setor

    Raises:
        ValueError: Não há dataframe de Produção
        ValueError: Não há dataframe de Máquinas

    Returns:
        pd.DataFrame: Dataframe com as informações consolidadas
    """
    if prodution.empty:
        logger.warning(f"DataFrame de 'Produção' está vazio")
        raise ValueError("DataFrame de 'Produção' está vazio")
    elif machines.empty:
        logger.warning(f"DataFrame de 'máquinas' está vazio")
        raise ValueError("DataFrame de 'máquinas' está vazio")


    data_agora = datetime.now().strftime("%Y-%m-%d")
    time_now = datetime.now().strftime("%H:00")

    mach_p = Var_load["Tables_Server_1"]["table_3_columns"][0]
    code_p = Var_load["Tables_Server_1"]["table_3_columns"][2]
    real_p = Var_load["Tables_Server_1"]["table_3_columns"][4]
    pred_p = Var_load["Tables_Server_1"]["table_3_columns"][5]
    disp_p = Var_load["Tables_Server_1"]["table_3_columns"][8]
    hour_p = Var_load["Tables_Server_1"]["table_3_columns"][11]
    date_p = Var_load["Tables_Server_1"]["table_3_columns"][12]
    
    
    prodution[date_p] = pd.to_datetime(prodution[date_p], format = "%Y-%m-%d")
    prodution = prodution[prodution[date_p] == data_agora]
    prodution = prodution[prodution[hour_p] == time_now]
    
    machines = machines.rename(columns={ Var_load["Tables_Server_1"]["table_2_columns"][3] : mach_p})
    machines_temp = machines.loc[ : , mach_p]

    prodution_real_df = prodution.groupby(prodution[mach_p],as_index=False)[real_p].sum()
    prodution_real_df = pd.merge(
        prodution_real_df,
        machines_temp,
        on=mach_p,
        how='outer'
    )
    
    prodution_pred_temp_df = prodution.loc[ : , [mach_p , pred_p , disp_p]]
    prodution_pred_temp_df[disp_p] = prodution_pred_temp_df[disp_p] / 60
    prodution_pred_temp_df["temp"] = prodution_pred_temp_df[pred_p] * prodution_pred_temp_df[disp_p]
    prodution_pred_temp_df = prodution_pred_temp_df.drop(columns=[pred_p])
    prodution_pred_temp_df = prodution_pred_temp_df.rename(columns={"temp" : pred_p})
    prodution_pred_df = prodution_pred_temp_df.groupby(prodution_pred_temp_df[mach_p],as_index=False)[pred_p].sum()
    prodution_pred_df = pd.merge(
        prodution_pred_df,
        machines_temp,
        on=mach_p,
        how="outer"
    )
    
    """prodution_pred_df[pred_p] = np.where(
        prodution_pred_df[pred_p] == 0,
        100,
        prodution_pred_df[pred_p]
    )"""
    eff_df = pd.merge(
        prodution_real_df,
        prodution_pred_df,
        on=mach_p,
        how='outer'
    )
    eff_df["Adr"] = (eff_df[real_p] / eff_df[pred_p]) #* 100
    eff_df["Adr"] = np.where(
        eff_df["Adr"] > 1,
        1,
        eff_df["Adr"]
    )
    
    
    prodution_cod_df= prodution.drop_duplicates(subset=[code_p,mach_p])
    prodution_cod_df = prodution_cod_df.groupby(prodution_cod_df[mach_p],as_index=False)[code_p].agg(lambda x: ", ".join(x))
    cel_temp = machines.loc[ : , [Var_load["Tables_Server_1"]["table_2_columns"][1],mach_p]]
    prodution_cod_df = pd.merge(
        prodution_cod_df,
        cel_temp,
        on=mach_p,
        how="outer"
    )

    eff_df = pd.merge(
        prodution_cod_df,
        eff_df,
        on=mach_p,
        how='outer'
    )

    eff_df[code_p] = eff_df[code_p].fillna("Não Cadastrado")
    eff_df[real_p] = eff_df[real_p].fillna(0)
    eff_df[pred_p] = eff_df[pred_p].fillna(0)
    eff_df[real_p] = np.where(
        eff_df[real_p] > 2 * eff_df[pred_p],
        eff_df[real_p]/2,
        eff_df[real_p]
    )
    eff_df[real_p] = eff_df[real_p].round().astype(int)
    eff_df[pred_p] = eff_df[pred_p].round().astype(int)
    eff_df["Adr"] = eff_df["Adr"].fillna(0)

    logger.info(f"O dataframe de Aderência foi consolidado:{eff_df.shape}.")
    return eff_df

def Consol_HD(hd_df : pd.DataFrame)-> pd.DataFrame:
    """Função para consolidar o dataframe de Disponibilidade

    Args:
        hd_df (pd.DataFrame): Dataframe com as informações de Disponibilidade e Máquinas

    Raises:
        ValueError: O dataframe de Disponibilidade veio vazio

    Returns:
        pd.DataFrame: Dataframe de Disponibilidade Consolidado
    """
    if hd_df.empty:
        logger.warning(f"DataFrame de 'Disponibilidade' está vazio")
        raise ValueError("DataFrame de 'Disponibilidade' está vazio")
    
    
    data_agora = datetime.now().strftime("%d-%m-%Y")
    hora_agora = datetime.now().strftime("%H:00")

    cel = Var_load["Tables_Server_1"]["table_2_columns"][1]
    mach = Var_load["Tables_Server_1"]["table_2_columns"][3]
    hd_col = Var_load["Tables_Server_1"]["table_2_columns"][7]
    date_p = Var_load["Tables_Server_1"]["table_2_columns"][4]
    hora_p = Var_load["Tables_Server_1"]["table_2_columns"][5]
    
    #hd_df[date_p] = pd.to_datetime(hd_df[date_p], format = "%d-%m-%Y")
    
    hd_df = hd_df[hd_df[cel] != "Geral"]
    hd_df = hd_df[hd_df[date_p] == data_agora]
    hd_df = hd_df[hd_df[hora_p] == hora_agora]

    machines_df = hd_df.drop_duplicates(subset=mach)
    machines_df = machines_df.loc[: , [ cel , mach ]]

    hd_df = hd_df.groupby(hd_df[mach],as_index=False)[hd_col].sum()
    hd_df[hd_col] = hd_df[hd_col] /3600

    hd_df = pd.merge(
        machines_df,
        hd_df,
        on=mach,
        how='outer'
    )

    hd_df[hd_col] = hd_df[hd_col].fillna(0)

    logger.info(f"O dataframe de Horas Disponíveis foi consolidado: {hd_df.shape}")
    return hd_df

def Consol_HxH(HxH_prod : pd.DataFrame , HxH_disp : pd.DataFrame , HxH_stops : pd.DataFrame) -> pd.DataFrame:
    """Função para consolidar o dataframe do Hora x Hora

    Args:
        HxH_prod (pd.DataFrame): Dataframe de Produção HxH Consolidado
        HxH_disp (pd.DataFrame): Dataframe de Disponibilidade HxH Consolidado
        HxH_stops (pd.DataFrame): Dataframe de Paradas HxH Consolidado

    Raises:
        ValueError: Dataframe de Produção HxH Consolidado veio vazio
        ValueError: Dataframe de Disponibilidade HxH Consolidado veio vazio
        ValueError: Dataframe de Paradas HxH Consolidado veio vazio

    Returns:
        pd.DataFrame: Dataframe Hora x Hora Consolidado
    """
    if HxH_prod.empty:
        logger.warning(f"DataFrame de 'Produção' está vazio")
        raise ValueError("DataFrame de 'Produção' está vazio")
    if HxH_disp.empty:
        logger.warning(f"DataFrame de 'Disponibilidade' está vazio")
        raise ValueError("DataFrame de 'Disponibilidade' está vazio")
    if HxH_stops.empty:
        logger.warning(f"DataFrame de 'Paradas' está vazio")
        raise ValueError("DataFrame de 'Paradas' está vazio")
    

    reference = Var_load["Tables_Server_1"]["table_1_columns"][1]
    mach_col_df1 = Var_load["Tables_Server_1"]["table_3_columns"][0]
    mach_col_df2 = Var_load["Tables_Server_1"]["table_2_columns"][3]

    HxH_disp = HxH_disp.drop(columns=[Var_load["Tables_Server_1"]["table_2_columns"][1]])

    HxH_general = pd.merge(
        HxH_prod.rename(columns={ mach_col_df1 : reference}),
        HxH_disp.rename(columns={ mach_col_df2 : reference}),
        on=reference,
        how="outer"
    )
    HxH_general = pd.merge(
        HxH_general,
        HxH_stops,
        on=Var_load["Tables_Server_1"]["table_1_columns"][1],
        how="outer"
    )
    HxH_general["Date_time"] = datetime.now().replace(minute=0, second=0, microsecond=0)

    HxH_general[Var_load["Tables_Server_1"]["table_2_columns"][1]] = HxH_general[Var_load["Tables_Server_1"]["table_2_columns"][1]].str.replace(Var_load["Data_mod"]["Informations"][0], '', regex=False)
    HxH_general[Var_load["Tables_Server_1"]["table_2_columns"][1]] = HxH_general[Var_load["Tables_Server_1"]["table_2_columns"][1]].str.replace(Var_load["Data_mod"]["Informations"][1], Var_load["Data_mod"]["Informations"][2], regex=False)

    for i in range(len(HxH_general.columns)):
        column = HxH_general.iloc[:,i]
        if i <3 and i < HxH_general.shape[1]:
            HxH_general.iloc[:,i] = column.fillna("Não Cadastrado")
        elif i>=3 and i < HxH_general.shape[1]:
            HxH_general.iloc[:,i] = column.fillna(0)
        else:
            logger.error(f"Linha inválida: {i}")
    
    logger.info(f"Os dados de Hora x Hora foram consolidados: {HxH_general.shape}")
    return HxH_general

def main():
    """The main function to do the dataprocessing
    """
    try:
        config_1= { 
            "server" : Var_load["Server_1"]["host"],
            "database" : Var_load["Server_1"]["database_1"],
            "user" : Var_load["Server_1"]["user_1"],
            "password" : Var_load["Server_1"]["password_1"],
            "port" : Var_load["Server_1"]["port"]
        }

        oee_table = Var_load["Tables_Server_1"]["table_2"]
        oee_columns = Var_load["Tables_Server_1"]["table_2_columns"]
        Oee_df = get_query(config_1,oee_table,oee_columns)
        #print(f"Os dados de OEE carregados foram:\n{Oee_df}")

        hxh_disp = Consol_HD(Oee_df)

        stops_table = Var_load["Tables_Server_1"]["table_1"]
        stops_columns = Var_load["Tables_Server_1"]["table_1_columns"]
        paradas = get_query(config_1,stops_table,stops_columns)
        #print(f"Os dados de paradas carregados foram:\n{paradas}")

        stop_types_path = Var_load["Paths_Excel"]["path_file_2"]
        stop_types_sheet = Var_load["Paths_Excel"]["sheet_name_2"]
        stop_types_columns = Var_load["Paths_Excel"]["sheet_columns_2"]
        stop_types_header = Var_load["Paths_Excel"]["header_2"]
        stop_types_df = get_excel_df_multfont(stop_types_path,stop_types_sheet,stop_types_columns,stop_types_header)

        HxH_stops = Consol_stops( paradas , hxh_disp , stop_types_df)

        txhr_table = Var_load["Tables_Server_1"]["table_3"]
        txhr_columns = Var_load["Tables_Server_1"]["table_3_columns"]
        txhr_df = get_query(config_1,txhr_table,txhr_columns)
        #print(f"Os dados de Taxa/Hora carregados foram:\n{txhr_df}")

        HxH_prod = Consol_adhesion(txhr_df,hxh_disp)

        HxH_general = Consol_HxH(HxH_prod,hxh_disp,HxH_stops)
        #print(f"Os dados Hora x Hora consolidados foram:\n{HxH_general}")

        config_2 = {
            "server" : Var_load["Server_2"]["host"],
            "database" : Var_load["Server_2"]["database_1"],
            "user" : Var_load["Server_2"]["user_1"],
            "password" : Var_load["Server_2"]["password_1"],
            "port" : Var_load["Server_2"]["port"]
        }

        tabela = Var_load["Tables_Server_2"]["table_1"]
        tabela_columns = Var_load["Tables_Server_2"]["table_1_columns_conifg"]

        insert_data(config_2,tabela,tabela_columns,HxH_general)

    except Exception as e:
        logger.error(f"Erro: {e}", exc_info=True)

if __name__ == "__main__":
    try:
        while True:
            time_init = datetime.now()
            logger.info("Programa Iniciado!")
            main()
            time_endi = datetime.now()
            time_prog = time_endi - time_init
            logger.info(f"O programa foi finalizado!\nO tempo de execução de: {time_prog}.")
            tm.sleep(57)
    except KeyboardInterrupt:
        logger.info("Programa interrompido pelo usuário")

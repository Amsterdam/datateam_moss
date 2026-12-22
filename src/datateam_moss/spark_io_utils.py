import pytz
from datetime import datetime
from databricks.sdk.runtime import *
from typing import *
import re

from pyspark.sql.types import *
import pyspark.sql.types as T
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from datateam_moss.logger import get_logger

logger = get_logger("__spark_io_utils__")

def sla_tabel_op_catalog(df: DataFrame, catalog: str, schema: str, tabel_naam: str, operatie: str, keuze: str):
    """
    Sla een DataFrame op als een tabel in een Databricks catalogus met specifieke opties.

    Parameters:
    df (DataFrame): De DataFrame die moet worden opgeslagen.
    catalog (str): De catalogus waarin de tabel moet worden opgeslagen.
    schema (str): Het schema waarin de tabel moet worden opgeslagen.
    tabel_naam (str): De naam van de tabel die moet worden opgeslagen.
    operatie (str): De operatie die moet worden uitgevoerd ('mergeSchema' of 'overwriteSchema').
    keuze (str): De keuze voor de operatie ('true' of 'false').

    Returns:
    None
    """
    if operatie not in ["mergeSchema", "overwriteSchema"]:
        raise ValueError("Ongeldige operatie. Kies uit 'mergeSchema' of 'overwriteSchema'.")
    
    if keuze not in ["true", "false"]:
        raise ValueError("Ongeldige keuze. Kies uit 'true' of 'false'.")

    options = {operatie: keuze}

    if operatie == "mergeSchema" and keuze == "true":
        df.write.option("mergeSchema", "true").mode("overwrite").saveAsTable(f"{catalog}.{schema}.{tabel_naam}")
    elif operatie == "mergeSchema" and keuze == "false":
        df.write.option("mergeSchema", "false").mode("overwrite").saveAsTable(f"{catalog}.{schema}.{tabel_naam}")
    elif operatie == "overwriteSchema" and keuze == "true":
        df.write.option("overwriteSchema", "true").mode("overwrite").saveAsTable(f"{catalog}.{schema}.{tabel_naam}")
    elif operatie == "overwriteSchema" and keuze == "false":
        df.write.option("overwriteSchema", "false").mode("overwrite").saveAsTable(f"{catalog}.{schema}.{tabel_naam}")


def del_meerdere_tabellen_catalog(catalog: str, schema: str, tabellen_filter: str, uitsluiten_tabellen: str = None):
    """
    Verwijder meerdere tabellen uit de catalogus.

    Args:
        catalog (str): Naam van de catalogus.
        schema (str): Naam van het schema.
        tabellen_filter (str): Filter voor tabellen die moeten worden verwijderd: "alles" of "prefix in tabelnaam"
        uitsluiten_tabellen (str, optional): Tabellen om uit te sluiten van verwijdering. Standaard is None.

    Raises:
        ValueError: Als er geen tabellen zijn die overeenkomen met het opgegeven filter.

    Returns:
        None
    """

    # Combineer catalogus en schema
    schema_catalog = f"{catalog}.{schema}"
    
    # Haal metadata op uit de Unity Catalog
    tabellen_catalog = spark.sql(f"SHOW TABLES IN {schema_catalog}")

    # Maak een set van alle tabellen in het opgegeven schema
    set_tabellen_catalog = {row["tableName"] for row in tabellen_catalog.collect()}

    # Filter de tabellen op basis van de gegeven filter
    if tabellen_filter == "alles":
        set_tabellen_catalog_filter = set_tabellen_catalog
    else:
        set_tabellen_catalog_filter = {table for table in set_tabellen_catalog if tabellen_filter in table}

    # Verwijder de tabellen die in uitsluiten_tabellen staan, als deze parameter is meegegeven
    if uitsluiten_tabellen:
        uitsluiten_set = set(uitsluiten_tabellen.split(","))
        set_tabellen_catalog_filter -= uitsluiten_set

    # Controleer of er tabellen zijn die voldoen aan het opgegeven filter
    if not set_tabellen_catalog_filter:
        raise ValueError("Er bestaan geen tabellen met het opgegeven tabellen_filter. Vul de parameter uitsluiten_tabellen aan of geef een ander filter op.")
    
    # Print de geselecteerde tabellen
    print("Geselecteerde tabellen voor verwijdering:", set_tabellen_catalog_filter)
    
    # Vraag om bevestiging voor verwijdering van de tabellen
    verwijder_check = input("Je staat op het punt om deze tabellen te verwijderen uit de CATALOG. Typ 'ja' om de tabellen te verwijderen -> ")
    
    # Verwijder de geselecteerde tabellen indien bevestigd
    if verwijder_check.lower() == "ja":
        for table in set_tabellen_catalog_filter:
            spark.sql(f"DROP TABLE {schema_catalog}.{table}")
        print("De opgegeven tabellen zijn correct verwijderd.") 
    else:
        print("Verwijdering geannuleerd.")
    return

def schrijf_naar_metatabel(catalogus: str, meta_schema: str, tabel_schema: str, tabel_naam: str, script_naam: str, controle: str, controle_waarde: str, meta_tabel_naam: str):
    """
    Schrijft gegevens naar de meta-tabel in de opgegeven catalogus en schema.

    Args:
        catalogus (str): De naam van de catalogus waarin de meta-tabel zich bevindt.
        meta_schema (str): De naam van het schema waarin de meta-tabel zich bevindt.
        tabel_schema (str): De naam van het schema van de tabel waarvoor de gegevens worden toegevoegd.
        tabel_naam (str): De naam van de tabel waarvoor de gegevens worden toegevoegd.
        script_naam (str): De naam van het script dat de gegevens toevoegt.
        controle (str): Informatie over de controle.
        controle_waarde (str): De waarde van de controle.
        meta_tabel_naam (str): De naam van de meta-tabel waar gegevens worden opgeslagen.

    Returns:
        None
    """
    try: 
        meta_tabel_df = spark.read.table(f"{catalogus}.{meta_schema}.{meta_tabel_naam}")
        data = [(catalogus, tabel_schema, tabel_naam, script_naam, controle, controle_waarde)]
        kolommen = ["table_catalog", "table_schema", "table_name", "script", "controle", "controle_waarde"]
        temp_tabel = spark.createDataFrame(data, kolommen)
        union_df = meta_tabel_df.union(temp_tabel)

        updated_df = (union_df
                    .select([F.when(F.col(c) == "", None).otherwise(F.col(c)).alias(c) for c in union_df.columns])
                    .na.drop(how="all").distinct())

        updated_df.write.saveAsTable(f"{catalogus}.{meta_schema}.{meta_tabel_naam}", mode="overwrite")
    
    except:
        data = [(catalogus, tabel_schema, tabel_naam, script_naam, controle, controle_waarde)]
        kolommen = ["table_catalog", "table_schema", "table_name", "script", "controle", "controle_waarde"]
        temp_tabel = spark.createDataFrame(data, kolommen)
        temp_tabel.write.saveAsTable(f"{catalogus}.{meta_schema}.{meta_tabel_naam}", mode="overwrite")

def convert_datetime_format(input_format):
    """
    Converteert het opmaakoptie voor datum en tijd van het datetime (format)  naar het PySpark format.
    
    Args:
        input_format (str): De invoeropmaakoptie voor datum en tijd.
    
    Returns:
        str: De geconverteerde opmaakoptie voor datum en tijd.
    """
    # Mapt de formatting van de package: datetime -> PySpark formatting
    format_mapping = {
        "%Y": "yyyy",
        "%m": "MM",
        "%d": "dd",
        "%H": "HH",
        "%M": "mm",
        "%S": "ss"
    }

    # Vervang opmaaktekens in de opgegeven string
    for char, replacement in format_mapping.items():
        input_format = input_format.replace(char, replacement)
    
    return(input_format)

def tijdzone_amsterdam(tijdformaat="%Y-%m-%d %H:%M:%S", date_string_timestamp="timestamp"):
    """Haalt de huidige tijd op en converteert deze naar het opgegeven tijdsformaat en de tijdzone van Amsterdam.
    """
    converted_format = convert_datetime_format(tijdformaat)
    amsterdam_tz = pytz.timezone('Europe/Amsterdam')
    huidige_datum = datetime.now(amsterdam_tz).strftime(tijdformaat)

    if date_string_timestamp == "string":
        return huidige_datum
    elif date_string_timestamp == "timestamp":
        return F.to_timestamp(F.lit(huidige_datum), converted_format)
    elif date_string_timestamp == "date":
        return F.to_date(F.lit(huidige_datum), converted_format)

def vind_scheidingsteken(bestandspad, scheidingstekens=[',', ';', '\t', '|']):
    """
    Probeert het juiste scheidingsteken (delimiter) te vinden voor een CSV-bestand door verschillende mogelijke scheidingstekens te testen.

    Deze functie leest het CSV-bestand met elk gegeven scheidingsteken en controleert of het resulterende DataFrame
    meer dan één kolom bevat. Indien ja, wordt aangenomen dat het gevonden scheidingsteken correct is.

    Args:
        bestandspad (str): Het pad naar het CSV-bestand in the UC.
        scheidingstekens (list): Lijst van mogelijke scheidingstekens om te testen. Standaard zijn dit: [',', ';', '\t', '|'].
    """
    for scheidingsteken in scheidingstekens:
        try:
            df = spark.read.csv(bestandspad, sep=scheidingsteken, header=True)
            if len(df.columns) > 1:
                return scheidingsteken, df.columns
        except Exception:
            continue
    return None, None

def _parse_spark_type(type_str: str) -> DataType:
    """
    Deze functie parset datatypes om te bepalen of er een precision of scale in zit. 
    Dit is noodzakelijk zodat de json datatype DecimalType() wordt omgezet naar default precision namelijk 10,0,
    terwijl DecimalType(10,2) wordt behouden met de juiste precision en scale.

    Args:
        type_str (str):
            Het datatype dat geparsed dient te worden.

    Returns:
        DataType: Pyspark datatype

    Raises:
        KeyError:
            Indien een kolomtype niet wordt gevonden in de interne mapping van
            ondersteunde typen.
    """

    type_mapping = {
        "StringType": StringType,
        "LongType": LongType,
        "BooleanType": BooleanType,
        "TimestampType": TimestampType,
        "DoubleType": DoubleType,
        "IntegerType": IntegerType,
        "DecimalType": DecimalType,
        "DateType": DateType
    }

    #Geeft een match als een type is gevonden, anders lege string
    match = re.match(r"(\w+)\((.*?)\)", type_str)
    if not match:
        raise KeyError(f"Invalid type format '{type_str}'")

    #type_name is alles voor de haakjes, args alles erna dus "10,2"
    type_name, args = match.groups()

    if type_name not in type_mapping:
        raise KeyError(f"Unknown type '{type_name}'")

    if args.strip() == "":
        return type_mapping[type_name]()
    else:
        parsed_args = [int(a.strip()) for a in args.split(",")]
        return type_mapping[type_name](*parsed_args)
    

def create_table_from_ddl(
    spark: SparkSession, 
    table_definition: Dict[str, Any], 
    full_table_name: str,
    genereer_sid: bool = False
) -> None:
    """
    Maakt een Delta-tabel aan in Spark op basis van een DDL-definitie, tenzij de tabel al bestaat.

    Args:
        spark (SparkSession): De actieve SparkSession.
        table_definition (Dict[str, Any]): 
            Dictionary met minimaal een "columns"-sleutel. 
            "columns" moet een lijst bevatten van kolomdefinities in het formaat:
            - name (str): Naam van de kolom
            - type (str): Spark datatype als string, bv. "StringType()"
            - nullable (bool): Of de kolom null-waarden toestaat
        full_table_name (str): Volledig gekwalificeerde tabelnaam, bijv. "catalog.schema.table".
        genereer_sid (bool, optional): Of een "sid" kolom moet worden gegenereerd. Defaults is False.
        voorbeeld_table_def = {
            "tabel_1_naam": {
            "columns": [
            {"name": "kolom1", "type": "IntegerType()", "nullable": True},
            {"name": "kolom2", "type": "IntegerType()", "nullable": True}
            ]
            }
        }
 
    Returns:
        None
    """

    if spark.catalog.tableExists(full_table_name):
        logger.info(f"Tabel {full_table_name} bestaat al. Er wordt niets gedaan.")
        return
    
    # Parse tabelnaam
    table_name_only = full_table_name.split(".")[-1]

    # Bouw kolommenlijst
    columns_ddl = []
    for col in table_definition["columns"]:
        col_type: str = col.get("type", None)
        spark_type = _parse_spark_type(col_type)

        type_str = str(spark_type)

        # specifieke fixes eerst
        if isinstance(spark_type, DecimalType):
            type_str = f"DECIMAL({spark_type.precision},{spark_type.scale})"
        else:
            type_str = type_str.replace("Type()", "").replace("Type", "")

        col_def = f"`{col['name']}` {type_str.upper()}"
        
        if not col.get("nullable", True):
            col_def += " NOT NULL"
        columns_ddl.append(col_def)
    
    # Eventueel SID kolom toevoegen
    if genereer_sid:
        prefixes = ("d_", "f_", "h_", "dlt_", "ref_", "cln_")
        if table_name_only.startswith(prefixes):
            entity_name = table_name_only.split("_", 1)[1]
        else:
            entity_name = table_name_only


        sid_col = f"`sid_{entity_name}` BIGINT GENERATED BY DEFAULT AS IDENTITY (START WITH 1 INCREMENT BY 1)"
        columns_ddl.insert(0, sid_col)  # zet SID vooraan
    
    # Combineer alles in CREATE TABLE DDL
    ddl = f"""
    CREATE TABLE {full_table_name} (
        {', '.join(columns_ddl)}
    )
    USING DELTA
    """
    logger.info(ddl)
    # Maak de tabel aan
    spark.sql(ddl)
    print(f"Tabel {full_table_name} is aangemaakt{' met SID' if genereer_sid else ''}.")


def add_new_columns_to_table(spark: SparkSession, full_table_name: str, table_definition: dict) -> None:
    """Voegt kolommen uit de definitie toe die nog niet in de tabel bestaan,
    in één ALTER TABLE."""
    existing_fields = spark.table(full_table_name).schema.fields
    existing_columns = {f.name.lower() for f in existing_fields}

    # De SID-kolom staat niet in de definitie, maar moet wel vooraan blijven.
    sid_column = next(
        (f.name for f in existing_fields if f.name.lower().startswith("sid_")),
        None,
    )
    sql_clauses = []
    added_columns = []
    previous_column = sid_column

    # Bepaal de kolommen die nog niet bestaan en de positie die ze moeten krijgen.
    for col in table_definition["columns"]:
        name = col["name"]
        if name.lower() not in existing_columns:
            dtype = eval(col["type"], {"__builtins__": {}}, vars(T)).simpleString()
            position = f"AFTER `{previous_column}`" if previous_column else "FIRST"
            sql_clauses.append(f"`{name}` {dtype} {position}")
            added_columns.append(name)
        previous_column = name
        
    # Plak de sql clauses aan elkaar en voer alter table uit
    if sql_clauses:
        query = f"ALTER TABLE {full_table_name} ADD COLUMNS (\n  " + ",\n  ".join(sql_clauses) + "\n)"
        spark.sql(query)
        logger.info(f"Added columns {added_columns} to table {full_table_name}")

        
def create_or_update_table(spark: SparkSession, full_table_name: str, table_definition: dict, genereer_sid: bool = False) -> None:
    """Maakt de tabel aan als hij nog niet bestaat, en voegt anders
    ontbrekende kolommen uit de definitie toe."""
    if spark.catalog.tableExists(full_table_name):
        add_new_columns_to_table(spark=spark, 
                                 full_table_name=full_table_name, 
                                 table_definition=table_definition)
    else:
        create_table_from_ddl(spark=spark, 
                              full_table_name=full_table_name, 
                              table_definition=table_definition, 
                              genereer_sid=genereer_sid)


def create_stringtype_dataframe_from_list(spark, data: List) -> DataFrame:
    """
    Converteert een lijst van dictionaries naar een PySpark DataFrame, waarbij alles als string wordt opgeslagen om de data zo ruw mogelijk op te halen.

    Parameters:
        spark (SparkSession): De actieve SparkSession.
        data (list): Lijst met data om in de DataFrame te laden.
    
    Returns:
        DataFrame: Een PySpark DataFrame met het opgegeven schema en data.
    """

    if not isinstance(data, list):
        raise TypeError("Parameter 'data' moet een lijst zijn.")

    if len(data) == 0:
        raise ValueError("Parameter 'data' mag niet leeg zijn.")

    schema = StructType([
    StructField(col, StringType(), True) 
    for col in data[0].keys()
        ])

    try:
        df = spark.createDataFrame(data, schema=schema)
    except Exception as e:
        raise Exception(f'Fout bij het converteren van de data naar een PySpark DataFrame: {e}')

    return df

def add_metadata_columns_to_dataframe(df: DataFrame, m_columns: List, runtime: datetime, bron: str = None) -> DataFrame:
    """
    Voegt metadata-kolommen toe aan een PySpark DataFrame.

    Parameters:
        df (DataFrame): De PySpark DataFrame waarop de metadata-kolommen moeten worden toegevoegd.
        m_columns (List): Een lijst met kolomnamen die moeten worden toegevoegd als metadata-kolommen. 
        runtime (str): De runtime van de notebook
        bron (str): De bron van de data

    Returns:
        DataFrame: Een PySpark DataFrame met de toegevoegde metadata-kolommen.
    """
    runtime_str = runtime.strftime("%Y%m%d%H%M%S")

    if not isinstance(m_columns, list):
        raise TypeError("Parameter 'columns' moet een lijst zijn.")
    if not isinstance(runtime, datetime):
        raise TypeError("Parameter 'runtime' moet een datetime object zijn.")

    if "m_geldig_van" in m_columns:
        df = df.withColumn("m_geldig_van", F.to_timestamp(F.lit("1900-12-31")))
    if "m_geldig_tot" in m_columns:
        df = df.withColumn("m_geldig_tot", F.to_timestamp(F.lit("9000-12-31")))
    if "m_is_actief" in m_columns:
        df = df.withColumn("m_is_actief", F.lit(True))
    if "m_aangemaakt_op" in m_columns:
        df = df.withColumn("m_aangemaakt_op", F.to_timestamp(F.lit(runtime)))
    if "m_gewijzigd_op" in m_columns:
        df = df.withColumn("m_gewijzigd_op", F.to_timestamp(F.lit(runtime)))
    if "m_bijgewerkt_op" in m_columns:
        df = df.withColumn("m_bijgewerkt_op", F.to_timestamp(F.lit(runtime)))
    if "m_bron" in m_columns:
        df = df.withColumn("m_bron", F.lit(bron))
    if "m_runid" in m_columns:
        df = df.withColumn("m_runid", F.lit(runtime_str))
    
    return df

def write_to_table(
    df: DataFrame, 
    target_table: str,
    mode: str = "overwrite",
    schema_evolution_strategy: Dict[str, str] = {"mergeSchema": "false"}
) -> None:
    """
    Schrijft een dataframe naar een opgegeven tabel in Spark met schema-evolutie-opties.

    Parameters:
        df (DataFrame): Het dataframe dat moet worden weggeschreven.
        target_table (str): De volledige naam van de doel-tabel inc. catalog en schema.
        mode (str): De schrijfmethode (bijv. "overwrite", "append", "error", "ignore").
                    Standaard is "overwrite".
        schema_evolution_strategy (Dict[str, str]): Opties voor schema-evolutie, zoals {"mergeSchema": "false"}.
                    Standaard bevat het {"mergeSchema": "false"}.

    Raises:
        ValueError: Als de target_table niet is opgegeven.
        Exception: Als er een fout optreedt tijdens het schrijven.
    """
    if not target_table:
        raise ValueError("De target_table is niet opgegeven. Schrijven wordt gestopt.")

    # Zorg ervoor dat "mergeSchema" standaard op "false" staat als het niet is meegegeven
    schema_evolution_strategy.setdefault("mergeSchema", "false")

    try:
        logger.info(f"Start schrijven naar tabel {target_table} met mode '{mode}' en schema-evolutie {schema_evolution_strategy}.")

        # Pas de schema-evolutie-opties toe en schrijf het dataframe naar de tabel
        writer = df.write
        for key, value in schema_evolution_strategy.items():
            writer = writer.option(key, value)
        
        writer.mode(mode).saveAsTable(target_table)
        
        logger.info(f"Data succesvol geschreven naar tabel {target_table}.")
    except Exception as e:
        logger.error(f"Fout bij het schrijven naar tabel {target_table}: {e}")
        raise  # Laat de fout opnieuw opgooien om de pipeline te laten stoppen

def get_columns_by_type(
    table_schema: Dict[str, Any],
    spark_type_name: str,
) -> List[str]:
    """
    Haal alle kolomnamen uit het schema op die overeenkomen met het opgegeven Spark-type.

    Args:
        table_schema: Definitie van het tabelschema met een collectie van kolommen.
        spark_type_name: Naam van het Spark-type waarop gefilterd wordt
            (bijvoorbeeld ``"DateType()"``).
    """
    return [
        c["name"]
        for c in table_schema.get("columns", [])
        if c["type"] == spark_type_name
    ]
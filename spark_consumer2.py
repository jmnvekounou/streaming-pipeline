import logging
from cassandra.cluster import Cluster
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, expr
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql.functions import explode, split, lower, regexp_replace

# Configuration du logging
logging.basicConfig(level=logging.INFO)

def create_keyspace(session):
    """
        Cette fonction cree le keyspace s'il nexiste pas.
        Ici le parametre SimpleStrategy est utilisée pour signifie un seul cluster
        Nous utilisons de replication
    """
    session.execute("""
        CREATE KEYSPACE IF NOT EXISTS spacex_data
        WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '1'};
    """)
    print("Keyspace 'spacex_data' vérifié/créé.")

def create_table(session):
    # Creation de la table articles si elle n'existe
    session.execute("""
    CREATE TABLE IF NOT EXISTS spacex_data.flights (
        id UUID PRIMARY KEY,
        name TEXT,
        flight_number TEXT,
        success TEXT,        
        details TEXT,
        date_utc TEXT,
        date_local TEXT,
        date_precision TEXT,
        upcoming TEXT,
        rocket_id TEXT,
        flight_id TEXT);
    """)
    print("Table 'flights' vérifiée/créée.")

    
    # Creation de la table des mots-clés pour agrégation
    """
    session.execute("""
    #CREATE TABLE IF NOT EXISTS spacex_data.word_counts (
    #    word TEXT PRIMARY KEY,
    #    count BIGINT);
    """)
    logging.info("Tables Cassandra vérifiées.")
    """

def create_spark_connection():
    """
        Fonction de connexion a spark avec configuration de cassandra comme database host
    """
    s_conn = None
    try:
        # Correction : Assure-toi que les versions correspondent à ton installation Spark
        s_conn = SparkSession.builder \
            .appName('SparkDataStreaming') \
            .config('spark.jars.packages', 
                    "com.datastax.spark:spark-cassandra-connector_2.12:3.2.0,"
                    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.0") \
            .config('spark.cassandra.connection.host', 'cassandra') \
            .getOrCreate()

        s_conn.sparkContext.setLogLevel("ERROR")
        logging.info("Connexion Spark établie avec succès!")
    except Exception as e:
        logging.error(f"Erreur session Spark : {e}")
    return s_conn

def connect_to_kafka(spark_conn):
    # Connexion a Kafka
    spark_df = None
    try:
        spark_df = spark_conn.readStream \
            .format('kafka') \
            .option('kafka.bootstrap.servers', 'broker:29092') \
            .option('subscribe', 'spacex') \
            .option('startingOffsets', 'earliest') \
            .load()
        logging.info("Dataframe Kafka créé avec succès")
    except Exception as e:
        logging.warning(f"Erreur Kafka : {e}")

    return spark_df

def create_cassandra_connection():
    try:
        cluster = Cluster(['cassandra'])
        return cluster.connect()
    except Exception as e:
        logging.error(f"Erreur connexion Cassandra : {e}")
        return None

def create_selection_df_from_kafka(spark_df):
    # Schéma correspondant exactement aux données envoyées par le script précédent
    schema = StructType([
        StructField("name", StringType(), True),
        StructField("flight_number", StringType(), True),
        StructField("success", StringType(), True),
        StructField("details", StringType(), True),
        StructField("date_utc", StringType(), True), 
        StructField("date_local", StringType(), True), 
        StructField("date_precision", StringType(), True), 
        StructField("upcoming", StringType(), True), 
        StructField("rocket_id", StringType(), True), 
        StructField("flight_id", StringType(), True),
    ])

    
    sel = spark_df.selectExpr("CAST(value AS STRING)") \
        .select(from_json(col('value'), schema).alias('data')).select("data.*")

    # Mapping des colonnes JSON vers colonnes Cassandra
    sel = sel.withColumnRenamed("publishedAt", "published_date")
    
    return sel

if __name__ == "__main__":
    spark_conn = create_spark_connection()

    if spark_conn is not None:
        spark_df = connect_to_kafka(spark_conn)
        
        if spark_df is not None:
            selection_df = create_selection_df_from_kafka(spark_df)
            
            # Initialisation Cassandra pour s'assurer que les tables existent
            session = create_cassandra_connection()
            if session:
                create_keyspace(session)
                create_table(session)
                session.shutdown() # On ferme la session manuelle, Spark gèrera la sienne

            # Génération de l'ID et écriture
            # Note: uuid() dans Spark SQL génère une chaîne, le connecteur Cassandra la convertira
            final_df = selection_df.withColumn("id", expr("uuid()"))

            # Écriture des articles
            final_df = selection_df.withColumn("id", expr("uuid()"))
            query_flights = (final_df.writeStream
                .format("org.apache.spark.sql.cassandra")
                .option('checkpointLocation', '/tmp/checkpoint_articles')
                .option('keyspace', 'spacex_data')
                .option('table', 'flights')
                .outputMode("append")
                .start())

            spark_conn.streams.awaitAnyTermination()


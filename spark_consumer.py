import logging
from cassandra.cluster import Cluster
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, expr
from pyspark.sql.types import StructType, StructField, StringType

# Configuration du logging
logging.basicConfig(level=logging.INFO)

# Creation du Keyspace news_data
def create_keyspace(session):
    session.execute("""
        CREATE KEYSPACE IF NOT EXISTS news_data
        WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '1'};
    """)
    print("Keyspace 'news_data' créé.")

# Creation de la table articles dans la base de donnees news_data
def create_table(session):
    session.execute("""
    CREATE TABLE IF NOT EXISTS news_data.articles (
        id UUID PRIMARY KEY,
        name TEXT,
        author TEXT,
        title TEXT,
        description TEXT,
        published_date TEXT,
        address_url TEXT);
    """)
    print("Table 'articles' créée.")

"""
    Cette fonction essaye de recuperer une session Spark
    si tout se passe bien la session est retournée
    sinon un message d'erreur est affiché et 'None' est retourné
"""
def create_spark_session():
    spark_session = None

    try:
        # Initialisation et recuperation d'une session spark
        spark_session = SparkSession.builder \
            .appName('SparkDataStreaming') \
            .config('spark.jars.packages', 
                    "com.datastax.spark:spark-cassandra-connector_2.12:3.2.0,"
                    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.0") \
            .config('spark.cassandra.connection.host', 'cassandra') \
            .getOrCreate()

        spark_session.sparkContext.setLogLevel("ERROR")
        logging.info("Session Spark établie avec succès!")
    except Exception as e:
        # Affichage d'erreur de session
        logging.error(f"Erreur session Spark : {e}")
    return spark_session

def connect_to_kafka(spark_connexion):
    spark_df = None

    try:
        spark_df = spark_connexion.readStream \
            .format('kafka') \
            .option('kafka.bootstrap.servers', 'broker:29092') \
            .option('subscribe', 'news_api') \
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
        StructField("author", StringType(), True),
        StructField("title", StringType(), True),
        StructField("description", StringType(), True),
        StructField("publishedAt", StringType(), True), # Nom dans le JSON
        StructField("url", StringType(), True),        # Nom dans le JSON
    ])
    
    sel = spark_df.selectExpr("CAST(value AS STRING)") \
        .select(from_json(col('value'), schema).alias('data')).select("data.*")

    # Mapping des colonnes JSON vers colonnes Cassandra
    sel = sel.withColumnRenamed("publishedAt", "published_date") \
             .withColumnRenamed("url", "address_url")
    
    return sel

if __name__ == "__main__":
    spark_connexion = create_spark_session()

    if spark_connexion is not None:
        spark_df = connect_to_kafka(spark_connexion)
        
        if spark_df is not None:
            selection_df = create_selection_df_from_kafka(spark_df)
            
            # Initialisation Cassandra
            session = create_cassandra_connection()
            if session:
                create_keyspace(session)
                create_table(session)
                session.shutdown() # Fermeture manuelle de la session

            # Génération de l'ID et écriture
            final_df = selection_df.withColumn("id", expr("uuid()"))

            logging.info("Démarrage du streaming vers Cassandra...")

            streaming_query = (final_df.writeStream
                               .format("org.apache.spark.sql.cassandra")
                               .option('checkpointLocation', '/tmp/checkpoint')
                               .option('keyspace', 'news_data')
                               .option('table', 'articles')
                               .outputMode("append")
                               .start())

            streaming_query.awaitTermination()

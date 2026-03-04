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
        CREATE KEYSPACE IF NOT EXISTS news_data
        WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '1'};
    """)
    print("Keyspace 'news_data' vérifié/créé.")

def create_table(session):
    # Creation de la table articles si elle n'existe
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
    print("Table 'articles' vérifiée/créée.")

    
    # Creation de la table des mots-clés pour agrégation
    session.execute("""
    CREATE TABLE IF NOT EXISTS news_data.word_counts (
        word TEXT PRIMARY KEY,
        count BIGINT);
    """)
    logging.info("Tables Cassandra vérifiées.")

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
        StructField("publishedAt", StringType(), True), 
        StructField("url", StringType(), True),
    ])
    
    sel = spark_df.selectExpr("CAST(value AS STRING)") \
        .select(from_json(col('value'), schema).alias('data')).select("data.*")

    # Mapping des colonnes JSON vers colonnes Cassandra
    sel = sel.withColumnRenamed("publishedAt", "published_date") \
             .withColumnRenamed("url", "address_url")
    
    return sel

def write_to_cassandra_batch(batch_df, batch_id):
    """
        Cette fonction est appelée pour chaque micro-batch généré par Spark.
    """
    # On écrit ici le résultat de l'agrégation dans la table word_counts
    batch_df.write \
        .format("org.apache.spark.sql.cassandra") \
        .option("keyspace", "news_data") \
        .option("table", "word_counts") \
        .mode("append") \
        .save()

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

            # Préparation des mots-clés
            words_df = selection_df.withColumn("word", explode(split(lower(col("title")), "\\s+"))) \
                .withColumn("word", regexp_replace(col("word"), "[^a-z]", "")) \
                .filter("length(word) > 3")
            
            # Agrégation
            word_counts_df = words_df.groupBy("word").count()

            # Écriture des articles
            final_df = selection_df.withColumn("id", expr("uuid()"))
            query_articles = (final_df.writeStream
                .format("org.apache.spark.sql.cassandra")
                .option('checkpointLocation', '/tmp/checkpoint_articles')
                .option('keyspace', 'news_data')
                .option('table', 'articles')
                .outputMode("append")
                .start())

            # Écriture des mots-clés via foreachBatch
            query_stats = (word_counts_df.writeStream
                .foreachBatch(write_to_cassandra_batch) 
                .outputMode("update") 
                .option('checkpointLocation', '/tmp/checkpoint_stats')
                .start())

            spark_conn.streams.awaitAnyTermination()


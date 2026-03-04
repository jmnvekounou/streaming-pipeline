import json
import logging
import time
import requests
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    'owner': 'Moise',
    'start_date': datetime(2026, 3, 2, 15, 40)
}


def get_data(url):
    """
    Fonction qui recupere a partir d'un API les donnees sur
    les vols de spacex

    Elle recoit un url et envoie une requete vers l'url et
    retourne le resultat

    Args:
    url (chaine de caractere) : l'url

    Returns:
        dict: Les donnees sur le vol spacial si reussi
        None: si echec
    """
    try:
        response = requests.get(url, timeout=10)
        response.raise_for_status() # Vérifie si la requête a réussi
        return response.json() # Renvoie directement la liste de dictionnaires
    except Exception as e:
        print(f"Erreur lors de l'appel API : {e}")
        return None

def format_data(res):
    if not res:
        return None

    # Structure réelle de NewsAPI
    data = {
        'name': res.get('name'),
        'flight_number': res.get('flight_number'),
        'success': res.get('success'),
        'date_utc': res.get('date_utc'),
        'date_local': res.get('date_local'),
        'date_precision': res.get('date_precision'),
        'upcoming': res.get('upcoming'),
        'rocket_id': res.get('rocket'),        
        'details': res.get('details'),
        'flight_id': res.get('id')
    }
    return data

def stream_data():   
    from kafka import KafkaProducer
        
    producer = KafkaProducer(
        bootstrap_servers=['broker:29092'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        max_block_ms=5000
    ) 
    
    url = "https://api.spacexdata.com/v4/launches"

    try:
        launches = get_data(url)
            
        if launches:
            for launch in launches:
                formatted = format_data(launch)
                if formatted:
                    logging.info(f"Envoi vol : {formatted['name']}")
                    producer.send('spacex', value=formatted)
                
            # On flush après la boucle pour envoyer le lot complet
            producer.flush()
            logging.info("Lot de données envoyé avec succès.")
            
        # On marque une pause pour ne pas saturer l'API et le CPU
        logging.info("Attente de 60 secondes avant le prochain appel...")

    except Exception as e:
        logging.error(f"Une erreur s'est produite : {e}")
        time.sleep(15) # Attendre un peu avant de réessayer en cas d'erreur


# Définition du DAG qui declenche l'execution de stream_data
with DAG(
    'spacex_automation',
    default_args=default_args,
    schedule='@daily',
    catchup=False
) as dag:

    streaming_task = PythonOperator(
        task_id='stream_data_from_api',
        python_callable=stream_data
    )

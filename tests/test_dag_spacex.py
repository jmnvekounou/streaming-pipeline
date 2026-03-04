import sys
import os
import pytest
from unittest.mock import patch, MagicMock
from airflow.models import DagBag

# Ajout du dossier 'dags' au chemin de recherche de Python
print(os.path.abspath(os.path.join(os.path.dirname(__file__), '../dags')))
print()
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../dags')))
from kafka_producer import get_data, format_data, stream_data

## --- Tests unitaires ---
def test_format_data_success():
    """Vérifie que le formattage extrait les bons champs"""
    mock_flight = {
        'name': 'Test-CRS-24',
        'flight_number': '124',
        'success': 'true',
        'date_utc': '2021-12-21T10:06:00.000Z',
        'date_local': '2021-12-21T05:06:00-05:00',
        'date_precision': 'hour',        
        'upcoming': 'false',
        'rocket': '5e9d0d95eda69973a809d1ec',
        'details': 'Data test launch rocket details',
        'id': '6161d2006db1a92bfba85356'
    }

    expected_output = {
        'name': 'Test-CRS-24',
        'flight_number': '124',
        'success': 'true',
        'date_utc': '2021-12-21T10:06:00.000Z',
        'date_local': '2021-12-21T05:06:00-05:00',
        'date_precision': 'hour',        
        'upcoming': 'false',
        'rocket_id': '5e9d0d95eda69973a809d1ec',
        'details': 'Data test launch rocket details',
        'flight_id': '6161d2006db1a92bfba85356'
    }
    
    result = format_data(mock_flight)
    assert result == expected_output

@patch('kafka_producer.requests.get')
def test_get_data_api_call(mock_get):
    # On simule une réponse JSON de l'API
    mock_get.return_value.status_code = 200
    mock_get.return_value.json.return_value = [{"id": "123", "name": "Starlink"}]
    
    data = get_data("https://fakeurl.com")
    
    assert len(data) == 1
    assert data[0]['id'] == "123"
    
@patch('kafka_producer.get_data')
@patch('kafka.KafkaProducer')    
def test_stream_data_calls_send(mock_kafka_class, mock_get_data):
    # 1. Configuration du mock API
    mock_get_data.return_value = [{
        'name': 'Test-CRS-24',
        'rocket': '5e9d0d95eda69973a809d1ec',
        'id': '6161d2006db1a92bfba85356'
    }]

    # 2. Configuration du mock Kafka
    mock_producer_instance = mock_kafka_class.return_value

    # 3. Exécution
    try:
        stream_data()
    except Exception as e:
        print(f"Impossible de simuler stream_data: {e}")
    
    # 4. Assertions style Pytest
    assert mock_producer_instance.send.called is True
    
    args, kwargs = mock_producer_instance.send.call_args
    assert args[0] == 'spacex'
    assert kwargs['value']['name'] == 'Test-CRS-24'


def test_dag_integrity():
    dagbag = DagBag(dag_folder='/opt/airflow/dags', include_examples=False)
    dag = dagbag.get_dag('spacex_automation')
    
    assert dagbag.import_errors == {}
    assert dag is not None
    assert len(dag.tasks) == 1
    assert dag.tasks[0].task_id == 'stream_data_from_api'


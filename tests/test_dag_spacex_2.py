import sys
import os
import unittest
import json
from unittest.mock import patch, MagicMock

# Import spécifique pour Airflow
from airflow.models import DagBag

# Ajout du dossier 'dags' au chemin de recherche de Python
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../dags')))

from kafka_producer import get_data, format_data, stream_data

class TestSpaceXPipeline(unittest.TestCase):

    ## Test de la récupération des données
    @patch('requests.get')
    def test_get_data_success(self, mock_get):
        # On simule une réponse API réussie
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = [{"name": "Falcon 1"}]
        mock_get.return_value = mock_response

        result = get_data("http://fakeurl.com")
        
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]['name'], "Falcon 1")

    ## Test du formatage des données
    def test_format_data(self):
        raw_data = {
            "name": "Starlink",
            "flight_number": 101,
            "success": True,
            "rocket": "5e9d0d95eda69973a809d1ec",
            "id": "abc123"
        }
        
        formatted = format_data(raw_data)
        
        # On vérifie que les clés correspondent à notre besoin
        self.assertEqual(formatted['name'], "Starlink")
        self.assertEqual(formatted['rocket_id'], "5e9d0d95eda69973a809d1ec")
        self.assertEqual(formatted['flight_id'], "abc123")
        self.assertIn('date_utc', formatted)

    ## Test de l'erreur API
    @patch('requests.get')
    def test_get_data_failure(self, mock_get):
        mock_get.side_effect = Exception("Timeout")
        result = get_data("http://fakeurl.com")
        self.assertIsNone(result)

    ## Test de l'envoi Kafka
    @patch('kafka_producer.get_data')
    @patch('kafka.KafkaProducer')    
    def test_stream_data_calls_send(self, mock_kafka_class, mock_get_data):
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
            self.fail(f"stream_data a levé une exception inattendue : {e}")
        
        # 4. Assertions
        self.assertTrue(mock_producer_instance.send.called)
        
        args, kwargs = mock_producer_instance.send.call_args
        self.assertEqual(args[0], 'spacex')
        self.assertEqual(kwargs['value']['name'], 'Test-CRS-24')

    ## Test de l'intégrité du DAG Airflow
    def test_dag_integrity(self):
        # On charge les DAGs du dossier spécifié
        dagbag = DagBag(dag_folder='/opt/airflow/dags', include_examples=False)
        dag = dagbag.get_dag('spacex_automation')
        
        self.assertEqual(dagbag.import_errors, {})
        self.assertIsNotNone(dag)
        self.assertEqual(len(dag.tasks), 1)
        self.assertEqual(dag.tasks[0].task_id, 'stream_data_from_api')

if __name__ == '__main__':
    unittest.main()
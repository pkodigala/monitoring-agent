import os
import sys
import json
import time
import logging
import subprocess
from dataclasses import dataclass
from datetime import datetime

import psycopg2
import schedule
from kafka import KafkaProducer, KafkaConsumer
from dotenv import load_dotenv

# --- Basic Setup ---
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [%(name)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
load_dotenv()

# --- Configuration from Environment Variables ---
DB_HOST = os.getenv("DB_HOST")
DB_PORT = os.getenv("DB_PORT")
DB_NAME = os.getenv("DB_NAME")
DB_USER = os.getenv("DB_USER")
DB_PASSWORD = os.getenv("DB_PASSWORD")
KAFKA_BROKERS = os.getenv("KAFKA_BROKERS")
QOS_TOPIC = os.getenv("QOS_TOPIC")
ALERT_TOPIC = os.getenv("ALERT_TOPIC")
AGENT_HOSTNAME = os.getenv("AGENT_HOSTNAME", "default-host")


@dataclass
class CheckConfig:
    """Represents a single monitoring task."""
    name: str
    command: str
    interval: int
    threshold: float
    operator: str
    severity: str


def get_db_connection():
    """Establishes a connection to the PostgreSQL database."""
    while True:
        try:
            conn = psycopg2.connect(
                host=DB_HOST,
                port=DB_PORT,
                dbname=DB_NAME,
                user=DB_USER,
                password=DB_PASSWORD,
            )
            logging.info("Successfully connected to the database.")
            return conn
        except psycopg2.OperationalError as e:
            logging.error(f"Could not connect to database: {e}. Retrying in 5 seconds...")
            time.sleep(5)


def get_checks_for_host(db_conn) -> list[CheckConfig]:
    """Fetches all active checks for the agent's hostname from the DB."""
    query = """
        SELECT ct.check_name, ct.command, cc.run_interval_seconds, cc.threshold_value, cc.threshold_operator, cc.alert_severity
        FROM configured_checks cc
        JOIN servers s ON cc.server_id = s.server_id
        JOIN check_templates ct ON cc.template_id = ct.template_id
        WHERE s.hostname = %s AND cc.is_enabled = TRUE AND s.is_active = TRUE;
    """
    configs = []
    try:
        with db_conn.cursor() as cursor:
            cursor.execute(query, (AGENT_HOSTNAME,))
            rows = cursor.fetchall()
            for row in rows:
                configs.append(CheckConfig(*row))
        logging.info(f"Found {len(configs)} checks for host '{AGENT_HOSTNAME}'.")
        return configs
    except Exception as e:
        logging.error(f"Failed to fetch check configurations: {e}")
        return []


def create_kafka_producer():
    """Creates a Kafka producer, retrying until successful."""
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BROKERS.split(','),
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8'),
                retries=5,
            )
            logging.info("Successfully connected to Kafka.")
            return producer
        except Exception as e:
            logging.error(f"Could not connect to Kafka: {e}. Retrying in 5 seconds...")
            time.sleep(5)


def check_threshold(value: float, threshold: float, operator: str) -> bool:
    """Evaluates if a value has breached a threshold."""
    if operator == '>': return value > threshold
    if operator == '<': return value < threshold
    if operator == '>=': return value >= threshold
    if operator == '<=': return value <= threshold
    if operator == '==': return value == threshold
    return False


def run_check(config: CheckConfig, producer: KafkaProducer):
    """Executes a single check, parses the result, and sends data to Kafka."""
    logging.info(f"Executing check: {config.name}")
    try:
        # Execute the command
        result = subprocess.run(config.command, shell=True, capture_output=True, text=True, check=True)
        value_str = result.stdout.strip()
        value = float(value_str)

        # 1. Send QoS Metric
        metric = {
            "timestamp": datetime.utcnow().isoformat() + "Z",
            "hostname": AGENT_HOSTNAME,
            "metric": config.name,
            "value": value,
            "units": "%" # Assuming percentage for this POC
        }
        producer.send(QOS_TOPIC, key=AGENT_HOSTNAME, value=metric)
        logging.info(f"Sent metric to '{QOS_TOPIC}': {metric}")

        # 2. Check threshold and send alert if needed
        if check_threshold(value, config.threshold, config.operator):
            alert = {
                "timestamp": datetime.utcnow().isoformat() + "Z",
                "hostname": AGENT_HOSTNAME,
                "alert_name": f"{config.name.replace('_', ' ').title()} Threshold Breached",
                "check_name": config.name,
                "value": value,
                "threshold": config.threshold,
                "operator": config.operator,
                "severity": config.severity,
                "details": f"Metric '{config.name}' on host '{AGENT_HOSTNAME}' reported value {value:.2f}, which breached the threshold of {config.operator} {config.threshold}.",
            }
            producer.send(ALERT_TOPIC, key=AGENT_HOSTNAME, value=alert)
            logging.warning(f"ALERT! Sent alert to '{ALERT_TOPIC}': {alert}")

        producer.flush()

    except subprocess.CalledProcessError as e:
        logging.error(f"Command for check '{config.name}' failed with exit code {e.returncode}: {e.stderr}")
    except (ValueError, TypeError) as e:
        logging.error(f"Could not parse output to float for check '{config.name}': {e}")
    except Exception as e:
        logging.error(f"An unexpected error occurred during check '{config.name}': {e}")


def run_agent():
    """Main function for the agent: fetches config and schedules jobs."""
    logging.info(f"Starting monitoring agent for host: {AGENT_HOSTNAME}")
    db_conn = get_db_connection()
    producer = create_kafka_producer()
    
    # In a real-world scenario, you would periodically re-fetch this config.
    # For this POC, we fetch once at startup.
    check_configs = get_checks_for_host(db_conn)

    if not check_configs:
        logging.warning("No checks configured for this host. Agent will be idle.")
        return

    for config in check_configs:
        # Use a lambda to capture the current state of 'config' and 'producer'
        schedule.every(config.interval).seconds.do(
            lambda c=config, p=producer: run_check(c, p)
        )

    logging.info("All checks have been scheduled. Starting main loop.")
    while True:
        schedule.run_pending()
        time.sleep(1)


def run_consumer():
    """A simple consumer to print messages from Kafka for demonstration."""
    logging.info("Starting simple Kafka consumer...")
    while True:
        try:
            consumer = KafkaConsumer(
                QOS_TOPIC,
                ALERT_TOPIC,
                bootstrap_servers=KAFKA_BROKERS.split(','),
                auto_offset_reset='earliest', # Start reading from the beginning
                group_id='poc-consumer-group',
                value_deserializer=lambda m: json.loads(m.decode('utf-8'))
            )
            logging.info(f"Consumer subscribed to topics: {QOS_TOPIC}, {ALERT_TOPIC}")
            for message in consumer:
                logging.info(f"CONSUMED from topic '{message.topic}': {message.value}")
        except Exception as e:
            logging.error(f"Consumer error: {e}. Retrying in 5 seconds...")
            time.sleep(5)


if __name__ == "__main__":
    # Simple command-line argument to switch between agent and consumer mode
    if len(sys.argv) > 1 and sys.argv[1] == '--consumer':
        run_consumer()
    else:
        run_agent()


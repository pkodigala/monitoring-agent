# Python Monitoring Agent POC

This project is a Proof of Concept (POC) for a server monitoring agent written in Python.

The system consists of:
- **PostgreSQL**: A database to store monitoring configurations (commands, thresholds).
- **Kafka**: A message bus to receive QoS metrics and alert events.
- **Monitoring Agent**: A Python application that runs on a "server," fetches its configuration from the DB, executes commands, and sends data to Kafka.
- **Simple Consumer**: A basic Python script included in the agent to demonstrate that messages are arriving in Kafka.

## How to Run

1.  **Prerequisites**: You must have Docker and Docker Compose installed on your machine.

2.  **Start the Services**: Navigate to the root directory (`python-monitoring-poc/`) in your terminal and run:

    ```bash
    docker-compose up --build
    ```

    This command will:
    - Build the `agent` Docker image.
    - Start containers for PostgreSQL, Zookeeper, Kafka, and our agent.
    - The PostgreSQL container will automatically run the `init.sql` script to create the necessary tables and insert sample monitoring checks.

3.  **Observe the Output**:
    - In the terminal output from `docker-compose`, you will see logs from all services.
    - Look for logs from the `agent` service. You should see it:
        - Connecting to the database.
        - Fetching its 2 configured checks (`cpu_usage` and `memory_usage`).
        - Executing the checks every 10 seconds.
        - Sending QoS metrics to the `qos-metrics` topic.
        - Sending alerts to the `events-alerts` topic if a threshold is breached.
    - You will also see logs from the `simple-consumer` service, printing the messages it reads from both Kafka topics.

4.  **Stopping the Services**:
    - Press `Ctrl+C` in the terminal where `docker-compose` is running.
    - To remove the containers and network, run:
    ```bash
    docker-compose down
    ```

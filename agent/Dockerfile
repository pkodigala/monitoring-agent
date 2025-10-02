# Use an official Python runtime as a parent image.
# Using 'slim-bookworm' for a smaller, more modern image size.
FROM python:3.9-slim-bookworm

# Set the working directory in the container
WORKDIR /app

# Install system dependencies needed for monitoring commands (top, free)
RUN apt-get update && apt-get install -y procps && \
    rm -rf /var/lib/apt/lists/*

# Copy the dependencies file to the working directory
COPY requirements.txt .

# Install the dependencies
RUN pip install --no-cache-dir -r requirements.txt

# Copy the rest of the application's code into the working directory
COPY . .

# Define the default command to run the application (the agent)
CMD ["python", "main.py"]
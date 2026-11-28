# Use an official Python image
FROM python:3.11

# Set the working directory
WORKDIR /app

# Copy project files into the container
COPY requirements.txt /app/requirements.txt
COPY . /app

# Install dependencies
RUN pip install --no-cache-dir -r requirements.txt

# Run the consumer
CMD ["python", "gtfs_consumer.py"]

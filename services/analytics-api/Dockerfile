# Use an official lightweight Python image
FROM python:3.11

# Set the working directory inside the container
WORKDIR /app

# Copy the project files into the container
COPY . /app

# Install dependencies
RUN pip install --no-cache-dir -r requirements.txt

# Expose the WebSocket server port
EXPOSE 8000

# Start the API service using uvicorn
#CMD ["uvicorn", "src.analytics_server:app", "--host", "0.0.0.0", "--port", "8000"]
CMD ["sh", "-c", "python -m src.analytics_server"]


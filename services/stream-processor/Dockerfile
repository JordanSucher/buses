# Use an official lightweight Python image
FROM python:3.11

# Set the working directory inside the container
WORKDIR /app

# Copy the project files into the container
COPY . /app

# Install dependencies
RUN pip install --no-cache-dir -r requirements.txt

# Expose the WebSocket server port
EXPOSE 8001

# Run the WebSocket server
#CMD ["uvicorn", "websocket_server:app", "--host", "0.0.0.0", "--port", "8001"]
CMD ["sh", "-c", "python -m src.websocket_server"]


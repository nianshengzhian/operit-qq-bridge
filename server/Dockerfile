FROM python:3.12-slim
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg && rm -rf /var/lib/apt/lists/*
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY bridge.py .
RUN useradd --create-home bridge && mkdir -p /app/data /home/bridge/.cache && chown -R bridge:bridge /app /home/bridge
USER bridge
EXPOSE 6199
CMD ["python", "bridge.py"]

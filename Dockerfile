FROM apache/spark:3.5.1-python3

USER root

RUN apt-get update && apt-get install -y python3-pip && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

RUN mkdir -p data/raw data/bronze data/silver data/gold logs

RUN chmod +x scripts/*.sh

CMD ["tail", "-f", "/dev/null"]
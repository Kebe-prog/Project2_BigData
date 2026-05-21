FROM python:3.11-slim

WORKDIR /app

RUN pip install confluent-kafka numpy

COPY transaction_generator.py .

CMD ["python", "-u", "transaction_generator.py"]
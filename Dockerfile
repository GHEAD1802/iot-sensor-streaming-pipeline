FROM python:3.12-slim
WORKDIR /app
COPY . .
CMD ["sh", "-c", "python src/stream_processor.py --simulate && python -m unittest discover -s tests -v"]

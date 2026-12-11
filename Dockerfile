FROM python:3.12-slim
WORKDIR /app
COPY . .
EXPOSE 8765
CMD ["python3","-m","orquestra.cli","serve","--port","8765","--db","/data/orquestra.db"]
